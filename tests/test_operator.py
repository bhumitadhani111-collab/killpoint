"""Hand-computed fixtures for the windowed operator."""

from __future__ import annotations

from killpoint.config import EPOCH0
from killpoint.log import Record
from killpoint.operator import (
    END_OF_STREAM,
    OperatorConfig,
    PartitionState,
    finalise_all,
    process_batch,
)

RATED = {"A": 7_200, "B": 7_200}  # 7.2 kW -> at most 60 Wh per 30 s interval
CFG = OperatorConfig()
T0 = EPOCH0  # a window start


def rec(p: int, off: int, charger: str, seq: int, ts: int, wh: int, session: str = "S1") -> Record:
    payload = {
        "charger_id": charger,
        "reading_seq": seq,
        "energy_wh": wh,
        "interval_s": 30,
        "session_id": session,
    }
    return Record("readings", p, off, charger, ts, payload)


def run(states, batches, tick=0, cfg=CFG, known=lambda ident: False):
    return process_batch(states, batches, tick, cfg, RATED, known)


def test_readings_are_summed_into_fifteen_minute_windows_per_session() -> None:
    st = {0: PartitionState(0)}
    recs = [
        rec(0, 0, "A", 0, T0 + 10, 50),
        rec(0, 1, "A", 1, T0 + 40, 55),
        rec(0, 2, "A", 2, T0 + 899, 60),
        rec(0, 3, "A", 3, T0 + 900, 20),  # next window
        rec(0, 4, "B", 0, T0 + 50, 30, session="S2"),
    ]
    run(st, {0: recs})
    out = finalise_all(st, 1, CFG)
    rows = {
        (w.session_id, w.window_start - T0): (w.energy_wh, len(w.readings)) for w in out.windows
    }
    assert rows == {("S1", 0): (165, 3), ("S1", 900): (20, 1), ("S2", 0): (30, 1)}


def test_validation_rejects_energy_above_rated_power_times_interval() -> None:
    st = {0: PartitionState(0)}
    out = run(st, {0: [rec(0, 0, "A", 0, T0, 60), rec(0, 1, "A", 1, T0 + 30, 61)]})
    assert [r[:2] for r in out.rejected] == [("A", 1)]
    assert out.counters["rejected"] == 1
    flushed = finalise_all(st, 1, CFG)
    assert flushed.windows[0].energy_wh == 60


def test_rejected_readings_still_advance_the_partition_clock() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 500, 999)]})
    assert st[0].max_ts == T0 + 500


def test_in_memory_dedup_counts_a_resent_reading_once() -> None:
    st = {0: PartitionState(0)}
    out = run(
        st,
        {0: [rec(0, 0, "A", 7, T0, 40), rec(0, 1, "A", 7, T0, 40), rec(0, 2, "A", 8, T0 + 30, 41)]},
    )
    assert out.counters["dup_memory"] == 1
    flushed = finalise_all(st, 1, CFG)
    assert (flushed.windows[0].energy_wh, len(flushed.windows[0].readings)) == (81, 2)


def test_member_watermark_is_the_minimum_partition_watermark_minus_the_bound() -> None:
    st = {0: PartitionState(0), 1: PartitionState(1)}
    out = run(st, {0: [rec(0, 0, "A", 0, T0 + 5000, 10)], 1: [rec(1, 0, "B", 0, T0 + 3000, 10)]})
    assert out.watermark == T0 + 3000 - 120


def test_window_finalises_when_the_watermark_reaches_end_plus_lateness() -> None:
    st = {0: PartitionState(0)}
    out = run(st, {0: [rec(0, 0, "A", 0, T0 + 10, 10)]})
    assert out.windows == []
    # window [T0, T0+900) is final once watermark >= T0 + 900 + 600, i.e. max_ts >= T0 + 1620
    out = run(st, {0: [rec(0, 1, "A", 1, T0 + 1619, 10, session="S2")]}, tick=1)
    assert out.windows == []
    out = run(st, {0: [rec(0, 2, "A", 2, T0 + 1620, 10, session="S2")]}, tick=2)
    assert [(w.session_id, w.window_start, w.energy_wh, w.emitted_tick) for w in out.windows] == [
        ("S1", T0, 10, 2)
    ]
    assert ("A", 0) not in st[0].dedup  # evicted with its window


def test_late_reading_is_a_duplicate_if_the_durable_index_knows_it() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 3000, 10)]})  # watermark far past window 0
    out = run(
        st,
        {0: [rec(0, 1, "A", 5, T0 + 10, 10), rec(0, 2, "A", 6, T0 + 20, 11)]},
        tick=1,
        known=lambda ident: ident == ("A", 5),
    )
    assert out.counters["dup_durable"] == 1
    assert [row[:2] for row in out.late] == [("A", 6)]
    assert out.windows == []


def test_a_late_reading_seen_twice_in_one_batch_is_recorded_once() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 3000, 10)]})
    out = run(st, {0: [rec(0, 1, "A", 9, T0, 10), rec(0, 2, "A", 9, T0, 10)]}, tick=1)
    assert len(out.late) == 1 and out.counters["dup_durable"] == 1


def test_a_straggler_inside_the_lateness_bound_still_joins_its_window() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 10, 10), rec(0, 1, "A", 1, T0 + 1000, 10)]})
    run(st, {0: [rec(0, 2, "A", 2, T0 + 1300, 10)]}, tick=1)  # watermark T0+1180 < T0+1500
    out = run(st, {0: [rec(0, 3, "A", 3, T0 + 100, 25)]}, tick=2)
    assert out.late == []
    flushed = finalise_all(st, 3, CFG)
    first = next(w for w in flushed.windows if w.window_start == T0)
    assert first.energy_wh == 10 + 25


def test_watermark_never_decreases_when_a_partition_returns_from_idle() -> None:
    cfg = OperatorConfig(idle_polls=2)
    st = {0: PartitionState(0), 1: PartitionState(1)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 100, 10)], 1: [rec(1, 0, "B", 0, T0 + 100, 10)]}, 0, cfg)
    wms = []
    for tick in range(1, 5):  # partition 1 stays silent, partition 0 moves on
        out = run(st, {0: [rec(0, tick, "A", tick, T0 + 100 + 1000 * tick, 10)]}, tick, cfg)
        wms.append(out.watermark)
    assert wms[-1] == T0 + 100 + 4000 - 120  # partition 1 was excluded as idle
    out = run(st, {1: [rec(1, 1, "B", 1, T0 + 200, 10, session="S3")]}, 5, cfg)
    assert out.watermark == wms[-1]  # the late partition cannot pull the watermark back


def test_idle_detection_off_lets_a_silent_partition_hold_the_watermark() -> None:
    cfg = OperatorConfig(idle_polls=None)
    st = {0: PartitionState(0), 1: PartitionState(1)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 100, 10)], 1: [rec(1, 0, "B", 0, T0 + 100, 10)]}, 0, cfg)
    for tick in range(1, 20):
        out = run(st, {0: [rec(0, tick, "A", tick, T0 + 100 + 1000 * tick, 10)]}, tick, cfg)
    assert out.watermark == T0 + 100 - 120


def test_idle_counter_counts_consecutive_empty_polls_and_resets() -> None:
    st = {0: PartitionState(0), 1: PartitionState(1)}
    for tick in range(3):
        run(st, {0: [rec(0, tick, "A", tick, T0 + tick, 10)]}, tick)
    assert st[1].idle_polls == 3 and st[0].idle_polls == 0
    run(st, {1: [rec(1, 0, "B", 0, T0, 10)]}, 3)
    assert st[1].idle_polls == 0


def test_a_partition_that_never_saw_a_record_holds_the_watermark_until_idle() -> None:
    cfg = OperatorConfig(idle_polls=3)
    st = {0: PartitionState(0), 1: PartitionState(1)}
    out = run(st, {0: [rec(0, 0, "A", 0, T0 + 5000, 10)]}, 0, cfg)
    assert out.watermark is None
    for tick in range(1, 3):
        out = run(st, {}, tick, cfg)
    assert out.watermark == T0 + 5000 - 120


def test_snapshot_round_trips_open_windows_dedup_and_counters() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 10, 10), rec(0, 1, "A", 1, T0 + 950, 12, "S2")]})
    snap = st[0].snapshot()
    back = PartitionState.restore(0, st[0].next_offset, snap)
    assert back.snapshot() == snap
    assert back.dedup == st[0].dedup and back.max_ts == st[0].max_ts
    assert back.windows[("S2", T0 + 900)].readings == [("A", 1, 12, 1)]
    assert PartitionState.restore(3, 9, None).next_offset == 9


def test_low_water_is_the_oldest_offset_still_in_an_open_window() -> None:
    st = PartitionState(0, next_offset=40)
    assert st.low_water() == 40
    states = {0: st}
    run(states, {0: [rec(0, 12, "A", 0, T0, 10), rec(0, 13, "A", 1, T0 + 30, 10)]})
    assert st.low_water() == 12


def test_finalise_all_flushes_everything_in_window_order() -> None:
    st = {0: PartitionState(0)}
    run(st, {0: [rec(0, 0, "A", 0, T0 + 1000, 10, "S2"), rec(0, 1, "A", 1, T0 + 5, 10, "S1")]})
    out = finalise_all(st, 9, CFG)
    assert [(w.window_start - T0, w.session_id) for w in out.windows] == [(0, "S1"), (900, "S2")]
    assert out.watermark == END_OF_STREAM and out.dedup_size == 0
