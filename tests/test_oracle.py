from __future__ import annotations

import polars as pl

from killpoint.config import EPOCH0
from killpoint.log import PartitionedLog
from killpoint.oracle import compute, oracle_for_log, read_log_frame

T0 = EPOCH0
RATED = {"A": 7_200, "B": 7_200}


def frame(rows: list[tuple]) -> pl.DataFrame:
    cols = [
        "partition",
        "offset",
        "event_ts",
        "charger_id",
        "reading_seq",
        "energy_wh",
        "session_id",
    ]
    df = pl.DataFrame(rows, schema=cols, orient="row")
    return df.with_columns(interval_s=pl.lit(30, dtype=pl.Int64), arrival_ts=pl.lit(0))


def test_oracle_applies_validation_dedup_and_lateness() -> None:
    rows = [
        (0, 0, T0 + 10, "A", 0, 50, "S1"),
        (0, 1, T0 + 40, "A", 1, 61, "S1"),  # over 60 Wh: rejected
        (0, 2, T0 + 70, "A", 2, 40, "S1"),
        (0, 3, T0 + 70, "A", 2, 40, "S1"),  # resend of seq 2
        (0, 4, T0 + 3000, "A", 3, 10, "S1"),  # pushes the partition watermark to T0+2880
        (0, 5, T0 + 100, "A", 4, 33, "S1"),  # window 0 ended at T0+900, +600 <= 2880: late
        (0, 6, T0 + 3010, "A", 5, 5, "S1"),
    ]
    res = compute(frame(rows), RATED)
    got = {
        (r["window_start"] - T0): (r["energy_wh"], r["readings"]) for r in res.windows.to_dicts()
    }
    assert got == {0: (90, 2), 2700: (15, 2)}
    assert res.late.rows() == [("A", 4)]
    assert res.rejected.rows() == [("A", 1)]
    assert res.duplicates == 1
    assert res.total_wh == 105


def test_watermark_is_replayed_per_partition() -> None:
    rows = [
        (0, 0, T0 + 5000, "A", 0, 10, "S1"),  # partition 0 races ahead
        (1, 0, T0 + 10, "B", 0, 10, "S2"),
        (1, 1, T0 + 20, "B", 1, 10, "S2"),  # partition 1's own watermark is still low
    ]
    res = compute(frame(rows), RATED)
    assert res.late.height == 0
    assert res.windows.height == 2


def test_a_late_resend_is_a_duplicate_not_a_late_reading() -> None:
    rows = [
        (0, 0, T0 + 10, "A", 0, 50, "S1"),
        (0, 1, T0 + 3000, "A", 1, 10, "S1"),
        (0, 2, T0 + 10, "A", 0, 50, "S1"),  # same reading resent after the window is final
    ]
    res = compute(frame(rows), RATED)
    assert res.late.height == 0 and res.duplicates == 1


def test_read_log_frame_round_trips_the_log(tmp_path) -> None:
    log = PartitionedLog(tmp_path / "l.db", partitions=2)
    payload = {
        "charger_id": "A",
        "session_id": "S1",
        "reading_seq": 0,
        "interval_s": 30,
        "energy_wh": 50,
        "arrival_ts": T0 + 12,
    }
    log.append("A", T0 + 10, payload)
    log.close()
    df = read_log_frame(tmp_path / "l.db")
    assert df.height == 1 and df["event_ts"][0] == T0 + 10 and df["arrival_ts"][0] == T0 + 12
    assert oracle_for_log(tmp_path / "l.db", RATED).total_wh == 50
