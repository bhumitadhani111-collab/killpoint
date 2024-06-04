"""Checks that tie a billing database back to the oracle and the log."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from .config import LATENESS_S, WINDOW_S
from .oracle import OracleResult

WINDOW_COLUMNS = ["session_id", "window_start", "energy_wh", "readings"]


def _query(path: Path | str, sql: str, schema: dict[str, Any]) -> pl.DataFrame:
    conn = sqlite3.connect(str(path))
    try:
        rows = conn.execute(sql).fetchall()
    finally:
        conn.close()
    return pl.DataFrame(rows, schema=schema, orient="row")


def read_windows(billing: Path | str) -> pl.DataFrame:
    return _query(
        billing,
        "SELECT session_id, window_start, energy_wh, readings FROM window_energy "
        "ORDER BY session_id, window_start",
        {
            "session_id": pl.String,
            "window_start": pl.Int64,
            "energy_wh": pl.Int64,
            "readings": pl.Int64,
        },
    )


def read_idents(billing: Path | str, table: str) -> pl.DataFrame:
    return _query(
        billing,
        f"SELECT charger_id, reading_seq FROM {table} ORDER BY charger_id, reading_seq",
        {"charger_id": pl.String, "reading_seq": pl.Int64},
    )


def windows_equal(billing: Path | str, oracle: OracleResult) -> bool:
    return read_windows(billing).equals(oracle.windows.select(WINDOW_COLUMNS))


def emitted_ticks(billing: Path | str) -> pl.DataFrame:
    return _query(
        billing,
        'SELECT session_id, window_start, "partition", emitted_tick FROM window_energy '
        "ORDER BY emitted_tick, session_id, window_start",
        {
            "session_id": pl.String,
            "window_start": pl.Int64,
            "partition": pl.Int64,
            "emitted_tick": pl.Int64,
        },
    )


@dataclass
class Reconciliation:
    billed_wh: int
    oracle_wh: int
    reprocessed_wh: int
    skipped_wh: int
    reprocessed_readings: int
    skipped_readings: int
    reprocessed: pl.DataFrame  # charger_id, reading_seq, extra, energy_wh
    skipped: pl.DataFrame  # charger_id, reading_seq, oracle_wh

    @property
    def difference_wh(self) -> int:
        return self.billed_wh - self.oracle_wh


def reconcile(billing: Path | str, oracle: OracleResult) -> Reconciliation:
    """Explain billed - oracle reading by reading.

    Every reading the oracle bills is billed once. A reading billed more often
    than that, or one the oracle does not bill at all (admitted after a restart
    forgot it was late or a duplicate), adds to `reprocessed_wh`. A reading the
    oracle bills that never reached a window adds to `skipped_wh`. By
    construction billed - oracle = reprocessed - skipped.
    """
    billed = _query(
        billing,
        "SELECT charger_id, reading_seq, COUNT(*), MAX(energy_wh) FROM billed_readings "
        "GROUP BY charger_id, reading_seq",
        {
            "charger_id": pl.String,
            "reading_seq": pl.Int64,
            "copies": pl.Int64,
            "energy_wh": pl.Int64,
        },
    )
    total = _query(
        billing, "SELECT COALESCE(SUM(energy_wh), 0) FROM window_energy", {"s": pl.Int64}
    )
    wanted = oracle.billed.rename({"energy_wh": "oracle_wh"})
    joined = billed.join(wanted, on=["charger_id", "reading_seq"], how="full", coalesce=True)
    joined = joined.with_columns(
        copies=pl.col("copies").fill_null(0),
        in_oracle=pl.col("oracle_wh").is_not_null(),
    )
    repro = joined.filter(pl.col("copies") > 0).with_columns(
        extra=pl.when(pl.col("in_oracle")).then(pl.col("copies") - 1).otherwise(pl.col("copies"))
    )
    repro = repro.filter(pl.col("extra") > 0)
    skipped = joined.filter(pl.col("in_oracle") & (pl.col("copies") == 0))
    return Reconciliation(
        billed_wh=int(total["s"][0]),
        oracle_wh=oracle.total_wh,
        reprocessed_wh=int((repro["extra"] * repro["energy_wh"]).sum() or 0),
        skipped_wh=int(skipped["oracle_wh"].sum() or 0),
        reprocessed_readings=int(repro["extra"].sum() or 0),
        skipped_readings=skipped.height,
        reprocessed=repro.select("charger_id", "reading_seq", "extra", "energy_wh"),
        skipped=skipped.select("charger_id", "reading_seq", "oracle_wh"),
    )


def _located(idents: pl.DataFrame, records: pl.DataFrame) -> pl.DataFrame:
    """Every log position of the given readings (a reading can sit at several)."""
    return idents.select("charger_id", "reading_seq").join(
        records.select("partition", "offset", "charger_id", "reading_seq"),
        on=["charger_id", "reading_seq"],
        how="left",
    )


def _in_any_range(frame: pl.DataFrame, ranges: Sequence[tuple[int, int, int]]) -> pl.DataFrame:
    """Readings with at least one log position inside one of the (partition, from, to) ranges."""
    if not ranges:
        return frame.head(0)
    hit = pl.any_horizontal(
        [
            (pl.col("partition") == p) & (pl.col("offset") >= a) & (pl.col("offset") < b)
            for p, a, b in ranges
        ]
    )
    return frame.filter(hit).select("charger_id", "reading_seq").unique()


def unexplained(recon: Reconciliation, result: Any, records: pl.DataFrame) -> tuple[int, int]:
    """Readings the harness's crash log does not account for.

    Returns (reprocessed, skipped) counts. A reprocessed reading must sit in a
    log range the harness logged as replayed after a crash. A skipped reading
    must sit in a range logged as polled-but-not-applied or among the readings
    that were in open windows in memory when a crash happened. At-most-once also
    re-admits readings its restarted state no longer remembers as late or
    duplicate; only the skipped side is checked there.
    """
    replayed_hits = _in_any_range(_located(recon.reprocessed, records), result.replayed_ranges)
    lost = [(p, o, o + 1) for p, o in result.lost_offsets]
    skipped_hits = _in_any_range(_located(recon.skipped, records), [*result.skipped_ranges, *lost])
    return (
        recon.reprocessed.height - replayed_hits.height,
        recon.skipped.height - skipped_hits.height,
    )


@dataclass
class DedupBound:
    polls: int
    max_observed: int
    bound_at_max: int
    max_bound: int
    violations: int


def dedup_bound(
    trace: Sequence[dict[str, Any]],
    records: pl.DataFrame,
    window_s: int = WINDOW_S,
    lateness_s: int = LATENESS_S,
) -> DedupBound:
    """Compare the dedup set's size at every poll with its theoretical bound.

    The set holds only readings whose window is not finalised, and a window is
    finalised once the watermark is at or past window_end + lateness. So a held
    reading has event_ts > watermark - lateness - window length. The bound at a
    poll is the number of distinct readings consumed so far above that line.
    """
    frame = records.select("partition", "offset", "event_ts", "charger_id", "reading_seq")
    horizon = lateness_s + window_s
    max_obs = bound_at_max = max_bound = violations = 0
    for entry in trace:
        nxt = entry["next_offsets"]
        if not nxt:
            continue
        consumed = frame.filter(
            pl.any_horizontal(
                [(pl.col("partition") == p) & (pl.col("offset") < off) for p, off in nxt.items()]
            )
        )
        wm = entry["watermark"]
        if wm is not None:
            consumed = consumed.filter(pl.col("event_ts") > wm - horizon)
        bound = consumed.select(pl.struct("charger_id", "reading_seq").n_unique()).item()
        observed = entry["dedup_size"]
        if observed > bound:
            violations += 1
        max_bound = max(max_bound, bound)
        if observed > max_obs or (observed == max_obs and bound > bound_at_max):
            max_obs, bound_at_max = observed, bound
    return DedupBound(len(trace), max_obs, bound_at_max, max_bound, violations)
