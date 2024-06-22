"""End-to-end behaviour on the seeded test-size data."""

from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import pytest
from conftest import REBALANCE_EVERY, Env

from killpoint.compare import (
    dedup_bound,
    emitted_ticks,
    read_idents,
    read_windows,
    reconcile,
    unexplained,
    windows_equal,
)
from killpoint.config import AT_LEAST_ONCE, AT_MOST_ONCE, EXACTLY_ONCE, RunConfig
from killpoint.experiments import compare_modes, crash_plan, torture
from killpoint.faults import KILL_POINTS, FaultPlan
from killpoint.runner import RunResult, run_stream
from killpoint.sink import dump_billing


def cfg(**kw) -> RunConfig:
    return RunConfig(rebalance_every=REBALANCE_EVERY, **kw)


def run(env: Env, tmp: Path, config: RunConfig, plan: FaultPlan | None = None) -> RunResult:
    return run_stream(env.log_path, tmp, env.rated, config, plan)


def planned_run(env: Env, tmp: Path, seed: int = 1) -> tuple[RunResult, RunResult]:
    base, plan = crash_plan(env.log_path, env.rated, tmp / "plan", cfg(), seed, 8)
    return base, run(env, tmp / "crashed", cfg(), plan)


# -- no-crash runs ---------------------------------------------------------------


def test_no_crash_run_equals_the_oracle(env: Env, tmp_path: Path) -> None:
    res = run(env, tmp_path, RunConfig())
    got = read_windows(res.billing)
    assert got.equals(
        env.oracle_for(RunConfig()).windows
    )  # same keys, same integer Wh, same counts
    assert got.height > 100
    assert res.crashes == [] and res.restarts == 1
    assert res.total_wh == env.oracle_for(RunConfig()).total_wh


def test_no_crash_run_with_rebalances_equals_the_oracle_and_consumes_each_offset_once(
    env: Env, tmp_path: Path
) -> None:
    res = run(env, tmp_path, cfg())
    assert windows_equal(res.billing, env.oracle_for(cfg()))
    assert res.counters["consumed"] == env.records.height
    assert {e["member"] for e in res.trace} == {"m0", "m1", "m2"}
    consumed = {}
    for e in res.trace:
        for p, off in e["next_offsets"].items():
            consumed[p] = max(consumed.get(p, 0), off)
    ends = env.records.group_by("partition").len().sort("partition")
    assert [consumed[p] for p in ends["partition"]] == ends["len"].to_list()


def test_run_ends_with_every_window_finalised_and_no_operator_state_left(
    env: Env, tmp_path: Path
) -> None:
    res = run(env, tmp_path, RunConfig())
    conn = sqlite3.connect(res.billing)
    snapshots = [row[0] for row in conn.execute("SELECT snapshot FROM operator_state")]
    conn.close()
    assert snapshots and all('"windows":[]' in s and '"dedup":[]' in s for s in snapshots)


# -- exactly-once under crashes ------------------------------------------------------


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_torture_run_matches_the_oracle_at_every_kill_point(
    make_env, tmp_path: Path, seed: int
) -> None:
    env = make_env(seed)
    summary = torture(
        env.log_path,
        env.rated,
        env.oracle_for(cfg()),
        env.records,
        tmp_path,
        cfg(),
        seed,
        per_point=8,
    )
    assert 46 <= summary["crashes"] <= 50
    assert all(summary["crashes_by_point"][p] >= 6 for p in KILL_POINTS)
    assert summary["restarts"] == summary["crashes"] + 1
    assert summary["matches_oracle"]
    assert summary["billed_wh"] == summary["oracle_wh"] == env.oracle_for(cfg()).total_wh
    assert summary["identical_to_crash_free"]
    assert summary["counters"]["consumed"] == env.records.height
    assert summary["dedup"]["violations"] == 0


def test_crashes_are_actually_injected_where_the_plan_says(env: Env, tmp_path: Path) -> None:
    base, res = planned_run(env, tmp_path)
    assert len(res.crashes) == 48
    assert res.crashes_by_point() == dict.fromkeys(KILL_POINTS, 8)
    hit = {(c.point, c.occurrence) for c in res.crashes}
    base_plan = FaultPlan.seeded(1, base.occurrences, 8)
    assert hit == {(p, n) for p, ns in base_plan.crashes.items() for n in ns}


def test_same_seed_and_fault_plan_give_a_byte_identical_billing_dump(
    env: Env, tmp_path: Path
) -> None:
    _, plan = crash_plan(env.log_path, env.rated, tmp_path / "plan", cfg(), 3, 8)
    a = run(env, tmp_path / "a", cfg(), plan.fresh())
    b = run(env, tmp_path / "b", cfg(), plan.fresh())
    dump_a, dump_b = dump_billing(a.billing), dump_billing(b.billing)
    assert dump_a == dump_b and len(dump_a) > 10_000
    other = run(env, tmp_path / "c", cfg(), FaultPlan.seeded(99, a.occurrences, 8))
    assert dump_billing(other.billing) == dump_a  # exactly-once: crashes leave no trace


# -- comparison modes -----------------------------------------------------------------


def test_at_least_once_overbills_and_at_most_once_underbills_under_the_same_plan(
    env: Env, tmp_path: Path
) -> None:
    summary = compare_modes(
        env.log_path, env.rated, env.oracle_for(cfg()), env.records, tmp_path, cfg(), 1, 8
    )
    rows = {r["mode"]: r for r in summary["modes"]}
    assert rows[EXACTLY_ONCE]["difference_wh"] == 0
    assert rows[AT_LEAST_ONCE]["difference_wh"] > 0
    assert rows[AT_MOST_ONCE]["difference_wh"] < 0
    for row in rows.values():
        assert row["crashes"] == 48
        assert row["difference_wh"] == row["reprocessed_wh"] - row["skipped_wh"]
    assert rows[AT_LEAST_ONCE]["difference_wh"] == rows[AT_LEAST_ONCE]["reprocessed_wh"]
    assert rows[AT_LEAST_ONCE]["skipped_wh"] == 0
    assert (
        rows[AT_MOST_ONCE]["difference_wh"]
        == -rows[AT_MOST_ONCE]["skipped_wh"] + (rows[AT_MOST_ONCE]["reprocessed_wh"])
    )
    assert rows[AT_MOST_ONCE]["skipped_wh"] > rows[AT_MOST_ONCE]["reprocessed_wh"]


def test_mode_differences_are_exactly_the_readings_the_harness_logged(
    env: Env, tmp_path: Path
) -> None:
    _, plan = crash_plan(env.log_path, env.rated, tmp_path / "plan", cfg(), 2, 8)
    for mode in (AT_LEAST_ONCE, AT_MOST_ONCE):
        res = run(env, tmp_path / mode, cfg(mode=mode), plan.fresh())
        rec = reconcile(res.billing, env.oracle_for(cfg()))
        assert rec.billed_wh - rec.oracle_wh == rec.reprocessed_wh - rec.skipped_wh
        assert rec.billed_wh == res.total_wh
        bad_repro, bad_skip = unexplained(rec, res, env.records)
        if mode == AT_LEAST_ONCE:
            assert res.replayed_records > 0 and rec.reprocessed_readings > 0
            assert rec.skipped_readings == 0
            assert bad_repro == 0  # every re-billed reading was in a logged replay range
        else:
            assert res.skipped_records + res.lost_state_readings > 0
            assert rec.skipped_readings > 0
            assert bad_skip == 0  # every missing reading was polled-or-in-memory at a crash


def test_comparison_modes_without_crashes_also_match_the_oracle(env: Env, tmp_path: Path) -> None:
    for mode in (AT_LEAST_ONCE, AT_MOST_ONCE):
        res = run(env, tmp_path / mode, cfg(mode=mode))
        assert windows_equal(res.billing, env.oracle_for(cfg())), mode


# -- what the stream processor must get right ------------------------------------------


@pytest.mark.parametrize("crashing", [False, True])
def test_exactly_the_generators_duplicate_resends_are_dropped(
    env: Env, tmp_path: Path, crashing: bool
) -> None:
    dup = env.truth["duplicates"]
    if crashing:
        _, res = planned_run(env, tmp_path)
    else:
        res = run(env, tmp_path, cfg())
    c = res.counters
    assert c["dup_memory"] + c["dup_durable"] == dup["total"]
    assert c["dup_durable"] == dup["resent_after_window_finalised"] > 0
    assert c["dup_memory"] == dup["resent_within_seconds"]
    assert env.oracle_for(cfg()).duplicates == dup["total"]


def test_late_readings_are_exactly_the_beyond_lateness_set(env: Env, tmp_path: Path) -> None:
    _, res = planned_run(env, tmp_path)
    late = {tuple(r) for r in read_idents(res.billing, "late_readings").rows()}
    truth = {tuple(i) for i in env.truth["offline"]["beyond_lateness_ids"]}
    assert late == truth and len(late) > 20
    billed = {tuple(r) for r in read_idents(res.billing, "billed_readings").rows()}
    assert late.isdisjoint(billed)
    # The resends of readings billed before the outage arrive late too, but are duplicates.
    off = env.truth["offline"]
    resent = {
        (r["charger_id"], r["reading_seq"])
        for r in env.dataset.readings
        if r["copy"] == 1
        and r["site_id"] == off["site"]
        and r["event_ts"] < off["outage_start_ts"]
        and r["arrival_ts"] >= off["flush_ts"]
    }
    assert resent and resent.isdisjoint(late) and resent <= billed


def test_within_lateness_readings_of_the_offline_site_are_billed(env: Env, tmp_path: Path) -> None:
    res = run(env, tmp_path, RunConfig())
    off = env.truth["offline"]
    billed = {tuple(r) for r in read_idents(res.billing, "billed_readings").rows()}
    buffered = {
        (r["charger_id"], r["reading_seq"])
        for r in env.dataset.readings
        if r["copy"] == 0
        and r["site_id"] == off["site"]
        and off["outage_start_ts"] <= r["event_ts"] < off["flush_ts"]
    }
    late = {tuple(i) for i in off["beyond_lateness_ids"]}
    assert len(buffered & billed) == off["within_lateness"]
    assert buffered - late == buffered & billed


def test_the_twelve_spikes_are_rejected_and_in_no_sum(env: Env, tmp_path: Path) -> None:
    _, res = planned_run(env, tmp_path)
    spikes = {tuple(s) for s in env.truth["spikes"]}
    rejected = {tuple(r) for r in read_idents(res.billing, "rejected_readings").rows()}
    assert len(spikes) == 12 and rejected == spikes
    billed = {tuple(r) for r in read_idents(res.billing, "billed_readings").rows()}
    assert billed.isdisjoint(spikes)
    conn = sqlite3.connect(res.billing)
    sums = conn.execute(
        "SELECT (SELECT SUM(energy_wh) FROM window_energy), "
        "(SELECT SUM(energy_wh) FROM billed_readings)"
    ).fetchone()
    conn.close()
    assert sums[0] == sums[1] == env.oracle_for(cfg()).total_wh


@pytest.mark.parametrize("seed", [1, 2])
def test_idle_detection_lets_other_partitions_finalise_during_the_gap(
    make_env, tmp_path: Path, seed: int
) -> None:
    env = make_env(seed)
    idle = env.truth["idle"]
    tick_s = RunConfig().tick_s

    def windows_in_gap(detect: bool):
        res = run(env, tmp_path / str(detect), RunConfig(idle_detection=detect))
        start = math.ceil((idle["last_arrival_before_gap"] - res.clock_start) / tick_s)
        end = math.ceil((idle["first_arrival_after_gap"] - res.clock_start) / tick_s)
        e = emitted_ticks(res.billing)
        return e.filter((e["emitted_tick"] > start) & (e["emitted_tick"] < end)), start, end, res

    on, start, end, res_on = windows_in_gap(True)
    other = on.filter(on["partition"] != idle["partition"])
    assert end - start >= 38  # about twenty minutes of 30 s polls
    assert other.height > 0
    assert other["emitted_tick"].min() > start + RunConfig().idle_polls - 1
    off, _, _, res_off = windows_in_gap(False)
    assert off.height == 0
    # With detection off the held-back windows come out when the partition wakes up.
    e = emitted_ticks(res_off.billing)
    assert e.filter(e["emitted_tick"] == end).height > 0
    # The tables still agree: idle detection only changes when windows are emitted.
    assert windows_equal(res_on.billing, env.oracle_for(RunConfig(idle_detection=True)))
    assert windows_equal(res_off.billing, env.oracle_for(RunConfig(idle_detection=False)))


def test_dedup_state_stays_within_its_bound_at_every_poll(env: Env, tmp_path: Path) -> None:
    _, res = planned_run(env, tmp_path)
    bound = dedup_bound(res.trace, env.records)
    assert bound.polls == len(res.trace) > 300
    assert bound.violations == 0
    assert 0 < bound.max_observed <= bound.bound_at_max
    unique = env.truth["readings_unique"]
    assert bound.max_observed < unique  # bounded by the horizon, not by the stream length


def test_dedup_bound_check_flags_a_set_that_outgrows_it(env: Env) -> None:
    entry = {
        "member": "m0",
        "tick": 0,
        "watermark": None,
        "dedup_size": env.truth["readings_unique"] + 1,
        "next_offsets": {0: 10},
    }
    assert dedup_bound([entry], env.records).violations == 1


def test_crash_between_the_window_writes_and_the_state_writes_leaves_nothing_behind(
    env: Env, tmp_path: Path
) -> None:
    plan = FaultPlan({"mid_sink_txn": {5, 40, 120, 121}})
    res = run(env, tmp_path, cfg(), plan)
    assert res.crashes_by_point() == {"mid_sink_txn": 4}
    assert windows_equal(res.billing, env.oracle_for(cfg()))
    assert res.counters["consumed"] == env.records.height
