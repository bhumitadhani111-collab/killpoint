"""Where the per-partition oracle and the operator disagree, and the oracle that does not.

The operator classifies a reading against its member's watermark floor, which
excludes idle partitions and takes the minimum over the member's own partitions.
A per-partition running maximum ignores both. These hand-built logs sit exactly
where that matters; the member-replay oracle must agree with the operator on all
of them, and the per-partition oracle is pinned to its known divergence.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from conftest import Env

from killpoint.compare import read_idents, windows_equal
from killpoint.config import EPOCH0, RunConfig
from killpoint.log import PartitionedLog, partition_for
from killpoint.oracle import compute, oracle_for_log, read_log_frame
from killpoint.runner import run_stream

T0 = EPOCH0
RATED_W = 7_200


def key_in(partition: int, prefix: str) -> str:
    return next(k for k in (f"{prefix}{i}" for i in range(500)) if partition_for(k, 2) == partition)


def reading(charger: str, seq: int, ts: int, arrival: int) -> tuple[int, int, str, int, dict]:
    payload = {
        "charger_id": charger,
        "site_id": "SITE",
        "session_id": f"S-{charger}",
        "reading_seq": seq,
        "interval_s": 30,
        "energy_wh": 10,
        "arrival_ts": arrival,
    }
    return arrival, seq, charger, ts, payload


def build_log(path: Path, rows: list[tuple[int, int, str, int, dict]]) -> dict[str, int]:
    log = PartitionedLog(path, partitions=2)
    log.append_many([(c, ts, pl) for _, _, c, ts, pl in sorted(rows, key=lambda r: r[:3])])
    log.close()
    return {row[2]: RATED_W for row in rows}


def late_ids(billing: Path) -> set[tuple[str, int]]:
    return {tuple(r) for r in read_idents(billing, "late_readings").rows()}


def oracle_late(df, rated, cfg: RunConfig | None) -> set[tuple[str, int]]:
    return {tuple(r) for r in compute(df, rated, member_replay=cfg).late.rows()}


def test_a_partition_idling_across_the_lateness_boundary(tmp_path: Path) -> None:
    a, b = key_in(0, "A"), key_in(1, "B")
    rows = [reading(a, i, T0 + 30 * i, T0 + 30 * i + 1) for i in range(140)]
    rows.append(reading(b, 0, T0 + 100, T0 + 101))
    rows.append(reading(b, 1, T0 + 200, T0 + 3000))  # straggler for window 0, long after idle
    src = tmp_path / "log.db"
    rated = build_log(src, rows)
    df = read_log_frame(src)
    straggler = {(b, 1)}

    on = RunConfig(idle_detection=True)
    res = run_stream(src, tmp_path / "on", rated, on)
    assert late_ids(res.billing) == straggler  # partition b was excluded as idle
    assert oracle_late(df, rated, on) == straggler  # member replay agrees
    assert oracle_late(df, rated, None) == set()  # known divergence of the per-partition oracle
    assert windows_equal(res.billing, oracle_for_log(src, rated, on))

    off = RunConfig(idle_detection=False)
    res = run_stream(src, tmp_path / "off", rated, off)
    assert late_ids(res.billing) == set()  # the silent partition holds the watermark back
    assert oracle_late(df, rated, off) == set()
    assert windows_equal(res.billing, oracle_for_log(src, rated, off))


def test_a_lagging_busy_partition_holds_back_the_member_minimum(tmp_path: Path) -> None:
    a, b = key_in(0, "A"), key_in(1, "B")
    rows = [reading(a, i, T0 + 30 * i, T0 + 30 * i + 1) for i in range(140)]
    # Partition b keeps polling (never idle) but its event time stays at T0 + 100.
    rows += [reading(b, k, T0 + 100, T0 + 101 + 150 * k) for k in range(28)]
    rows.append(reading(a, 1000, T0 + 200, T0 + 3000))  # straggler on the fast partition
    src = tmp_path / "log.db"
    rated = build_log(src, rows)
    df = read_log_frame(src)
    cfg = RunConfig()

    res = run_stream(src, tmp_path / "run", rated, cfg)
    assert late_ids(res.billing) == set()  # the member watermark follows partition b
    assert oracle_late(df, rated, cfg) == set()
    assert oracle_late(df, rated, None) == {(a, 1000)}  # per-partition oracle calls it late
    assert windows_equal(res.billing, oracle_for_log(src, rated, cfg))


def test_classification_uses_the_floor_at_the_start_of_the_poll(tmp_path: Path) -> None:
    """A straggler delivered in the same poll as the record that moves the watermark is
    still judged against the earlier watermark."""
    a = key_in(0, "A")
    rows = [reading(a, i, T0 + 30 * i, T0 + 30 * i + 1) for i in range(40)]
    # One poll sees both the record that jumps event time past the boundary and the
    # straggler behind it.
    rows.append(reading(a, 100, T0 + 4000, T0 + 2000))
    rows.append(reading(a, 101, T0 + 150, T0 + 2000))
    src = tmp_path / "log.db"
    rated = build_log(src, rows)
    df = read_log_frame(src)
    cfg = RunConfig()
    res = run_stream(src, tmp_path / "run", rated, cfg)
    assert late_ids(res.billing) == set()
    assert oracle_late(df, rated, cfg) == set()
    assert oracle_late(df, rated, None) == {(a, 101)}  # running max has already jumped


@pytest.mark.parametrize("seed", [1, 2])
@pytest.mark.parametrize(
    "cfg",
    [
        RunConfig(),
        RunConfig(rebalance_every=12),
        RunConfig(idle_detection=False),
        RunConfig(rebalance_every=12, idle_detection=False),
        RunConfig(max_records=40),
    ],
    ids=["single", "rebalance", "no-idle", "rebalance-no-idle", "small-polls"],
)
def test_member_replay_oracle_equals_the_processor_on_generated_data(
    make_env, tmp_path: Path, seed: int, cfg: RunConfig
) -> None:
    env: Env = make_env(seed)
    res = run_stream(env.log_path, tmp_path, env.rated, cfg)
    oracle = env.oracle_for(cfg)
    assert windows_equal(res.billing, oracle)
    assert late_ids(res.billing) == {tuple(r) for r in oracle.late.rows()}
    assert res.counters["dup_memory"] + res.counters["dup_durable"] == oracle.duplicates
    assert res.counters["rejected"] == oracle.rejected.height
