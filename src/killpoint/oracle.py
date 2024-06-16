"""The batch oracle: the same rules as the streaming operator, computed in Polars.

Rules applied, in order, to every record of the log:

1. validation: energy above the charger's rated power x interval is rejected;
2. dedup: the first arrival of a (charger_id, reading_seq) wins, later copies are
   duplicates (all copies of a reading are byte-identical, so which copy wins
   does not change a sum);
3. lateness: a non-duplicate reading is late when its window's end plus the
   allowed lateness is at or below the replayed watermark;
4. everything else is summed into (session_id, window_start) windows.

Two ways to replay the watermark:

* `member_replay=None`: one watermark per partition, the running maximum event
  time of everything earlier in the partition minus the out-of-orderness bound.
  Simple, but it is not what the operator uses: it ignores idle exclusion, the
  batch-start floor and the per-member minimum.
* `member_replay=<RunConfig>`: replay the group itself on the same simulated
  clock (`replay_member_floors`): poll quotas, range assignment and scheduled
  rebalances, idle exclusion, the minimum over a member's own non-idle
  partitions, the never-decreasing floor carried by each partition, and
  classification against the floor at the start of each poll. The replay shares
  no code with `operator.py`, so agreement between the two is evidence rather
  than construction.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from .config import LATENESS_S, OUT_OF_ORDER_S, TOPIC, WINDOW_S, RunConfig
from .log import range_assign

LOG_SCHEMA = {
    "partition": pl.Int64,
    "offset": pl.Int64,
    "event_ts": pl.Int64,
    "charger_id": pl.String,
    "session_id": pl.String,
    "reading_seq": pl.Int64,
    "interval_s": pl.Int64,
    "energy_wh": pl.Int64,
    "arrival_ts": pl.Int64,
}


def read_log_frame(path: Path | str, topic: str = TOPIC) -> pl.DataFrame:
    """Every record of the log as a flat frame."""
    conn = sqlite3.connect(str(path))
    try:
        rows = conn.execute(
            'SELECT "partition", "offset", event_ts, payload FROM records WHERE topic=? '
            'ORDER BY "partition", "offset"',
            (topic,),
        ).fetchall()
    finally:
        conn.close()
    data: dict[str, list] = {k: [] for k in LOG_SCHEMA}
    for p, off, ts, payload in rows:
        pl_ = json.loads(payload)
        data["partition"].append(p)
        data["offset"].append(off)
        data["event_ts"].append(ts)
        for k in ("charger_id", "session_id", "reading_seq", "interval_s", "energy_wh"):
            data[k].append(pl_[k])
        data["arrival_ts"].append(pl_.get("arrival_ts", 0))
    return pl.DataFrame(data, schema=LOG_SCHEMA)


@dataclass
class OracleResult:
    windows: pl.DataFrame  # session_id, window_start, energy_wh, readings
    billed: pl.DataFrame  # charger_id, reading_seq, energy_wh (readings inside the windows)
    late: pl.DataFrame  # charger_id, reading_seq
    rejected: pl.DataFrame  # charger_id, reading_seq
    duplicates: int

    @property
    def total_wh(self) -> int:
        return int(self.windows["energy_wh"].sum() or 0)


def replay_member_floors(
    records: pl.DataFrame,
    cfg: RunConfig,
    out_of_order_s: int = OUT_OF_ORDER_S,
) -> list[int | None]:
    """The watermark each record is classified against, replaying the group.

    Returns one value per row of `records` sorted by (partition, offset): the
    member watermark floor in force at the start of the poll that delivers it
    (None before any watermark exists).
    """
    df = records.sort(["partition", "offset"])
    parts = sorted(df["partition"].unique().to_list())
    ts: dict[int, list[int]] = {}
    arrival: dict[int, list[int]] = {}
    for p in parts:
        sub = df.filter(pl.col("partition") == p)
        ts[p] = sub["event_ts"].to_list()
        arrival[p] = sub["arrival_ts"].to_list()
    floors: dict[int, list[int | None]] = {p: [None] * len(ts[p]) for p in parts}
    n_parts = max(parts) + 1 if parts else 0
    pos = dict.fromkeys(parts, 0)
    max_ts: dict[int, int | None] = dict.fromkeys(parts, None)
    idle = dict.fromkeys(parts, 0)
    part_floor: dict[int, int | None] = dict.fromkeys(parts, None)
    clock_start = int(df["arrival_ts"].min()) if df.height else 0
    idle_polls = cfg.operator_idle_polls
    epoch = 0
    tick = 0
    while any(pos[p] < len(ts[p]) for p in parts):
        target = cfg.epoch_for_tick(tick)
        while epoch < target:
            epoch += 1
        assignment = range_assign(cfg.members_for_epoch(epoch), n_parts)
        now = clock_start + tick * cfg.tick_s
        for member in sorted(assignment):
            owned = [p for p in assignment[member] if p in pos]
            if not owned:
                continue
            quota = max(1, cfg.max_records // len(assignment[member]))
            held = [part_floor[p] for p in owned if part_floor[p] is not None]
            floor = max(held) if held else None
            for p in owned:
                start = pos[p]
                stop = start
                while stop < len(ts[p]) and stop - start < quota and arrival[p][stop] <= now:
                    stop += 1
                idle[p] = 0 if stop > start else idle[p] + 1
                for i in range(start, stop):
                    floors[p][i] = floor
                    if max_ts[p] is None or ts[p][i] > max_ts[p]:
                        max_ts[p] = ts[p][i]
                pos[p] = stop
            active = [p for p in owned if idle_polls is None or idle[p] < idle_polls]
            if active and all(max_ts[p] is not None for p in active):
                candidate = min(max_ts[p] for p in active) - out_of_order_s  # type: ignore[type-var]
                if floor is None or candidate > floor:
                    floor = candidate
            for p in owned:
                part_floor[p] = floor
        tick += 1
    return [f for p in parts for f in floors[p]]


def compute(
    records: pl.DataFrame,
    rated_w: dict[str, int],
    window_s: int = WINDOW_S,
    lateness_s: int = LATENESS_S,
    out_of_order_s: int = OUT_OF_ORDER_S,
    member_replay: RunConfig | None = None,
) -> OracleResult:
    rated = pl.DataFrame(
        {"charger_id": list(rated_w), "rated_w": list(rated_w.values())},
        schema={"charger_id": pl.String, "rated_w": pl.Int64},
    )
    ordered = records.sort(["partition", "offset"])
    if member_replay is not None:
        floors = pl.Series(
            "wm_before", replay_member_floors(ordered, member_replay), dtype=pl.Int64
        )
        ordered = ordered.with_columns(floors)
    else:
        ordered = ordered.with_columns(
            wm_before=pl.col("event_ts").cum_max().shift(1).over("partition") - out_of_order_s
        )
    df = (
        ordered.join(rated, on="charger_id", how="left")
        .sort(["partition", "offset"])
        .with_columns(
            window_start=pl.col("event_ts") - pl.col("event_ts") % window_s,
            rejected=pl.col("energy_wh") * 3600 > pl.col("rated_w") * pl.col("interval_s"),
        )
    )
    rejected = df.filter(pl.col("rejected")).select("charger_id", "reading_seq")
    valid = df.filter(~pl.col("rejected")).with_columns(
        occurrence=pl.int_range(pl.len()).over(["charger_id", "reading_seq"])
    )
    duplicates = valid.filter(pl.col("occurrence") > 0)
    firsts = valid.filter(pl.col("occurrence") == 0).with_columns(
        late=(pl.col("window_start") + window_s + lateness_s <= pl.col("wm_before")).fill_null(
            False
        )
    )
    late = firsts.filter(pl.col("late")).select("charger_id", "reading_seq")
    on_time = firsts.filter(~pl.col("late"))
    windows = (
        on_time.group_by(["session_id", "window_start"])
        .agg(energy_wh=pl.col("energy_wh").sum(), readings=pl.len())
        .with_columns(pl.col("readings").cast(pl.Int64))
        .sort(["session_id", "window_start"])
    )
    billed = on_time.select("charger_id", "reading_seq", "energy_wh")
    return OracleResult(windows, billed, late, rejected, duplicates.height)


def oracle_for_log(
    log_path: Path | str, rated_w: dict[str, int], member_replay: RunConfig | None = None
) -> OracleResult:
    return compute(read_log_frame(log_path), rated_w, member_replay=member_replay)
