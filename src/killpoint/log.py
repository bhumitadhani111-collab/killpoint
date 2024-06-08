"""A SQLite-backed partitioned log with consumer groups (no broker).

`records` holds the log itself. Offsets are contiguous per partition from 0.
Producers choose the partition with a stable hash of the key. A consumer group
has members, a range assignment that `rebalance()` recomputes, and committed
offsets in `group_offsets`.

Each record's payload carries an `arrival_ts`. `poll(..., now=...)` only returns
records that have arrived by `now`, which lets a run replay a six-hour stream on
a simulated clock: a partition with no new arrivals polls empty, and that is
what idle detection counts.
"""

from __future__ import annotations

import json
import sqlite3
import zlib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import GROUP, TOPIC

SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    topic TEXT NOT NULL,
    "partition" INTEGER NOT NULL,
    "offset" INTEGER NOT NULL,
    key TEXT NOT NULL,
    event_ts INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (topic, "partition", "offset")
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS group_offsets (
    "group" TEXT NOT NULL,
    topic TEXT NOT NULL,
    "partition" INTEGER NOT NULL,
    "offset" INTEGER NOT NULL,
    PRIMARY KEY ("group", topic, "partition")
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS group_members (
    "group" TEXT NOT NULL,
    member TEXT NOT NULL,
    PRIMARY KEY ("group", member)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS group_assignment (
    "group" TEXT NOT NULL,
    topic TEXT NOT NULL,
    "partition" INTEGER NOT NULL,
    member TEXT NOT NULL,
    PRIMARY KEY ("group", topic, "partition")
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS group_generation (
    "group" TEXT NOT NULL PRIMARY KEY,
    generation INTEGER NOT NULL
) WITHOUT ROWID;
"""


def partition_for(key: str, partitions: int) -> int:
    """Stable replacement for `hash(key) % partitions` (str hashing is salted)."""
    return zlib.crc32(key.encode("utf-8")) % partitions


def range_assign(members: Sequence[str], partitions: int) -> dict[str, list[int]]:
    """Kafka-style range assignment: contiguous partition ranges, sorted members."""
    ordered = sorted(members)
    if not ordered:
        return {}
    base, extra = divmod(partitions, len(ordered))
    out: dict[str, list[int]] = {}
    nxt = 0
    for i, member in enumerate(ordered):
        count = base + (1 if i < extra else 0)
        out[member] = list(range(nxt, nxt + count))
        nxt += count
    return out


@dataclass(frozen=True, slots=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: str
    event_ts: int
    payload: dict[str, Any]


class PartitionedLog:
    def __init__(self, path: Path | str, topic: str = TOPIC, partitions: int = 4) -> None:
        self.path = str(path)
        self.topic = topic
        self.conn = sqlite3.connect(self.path, isolation_level=None)
        self.conn.executescript(SCHEMA)
        self.partitions = self._stored_partitions(partitions)
        self._next = self.end_offsets()

    def _stored_partitions(self, default: int) -> int:
        row = self.conn.execute(
            'SELECT MAX("partition") FROM records WHERE topic=?', (self.topic,)
        ).fetchone()
        return max(default, row[0] + 1) if row and row[0] is not None else default

    def close(self) -> None:
        self.conn.close()

    # -- producing ---------------------------------------------------------

    def append(self, key: str, event_ts: int, payload: dict[str, Any]) -> tuple[int, int]:
        return self.append_many([(key, event_ts, payload)])[0]

    def append_many(
        self, entries: Iterable[tuple[str, int, dict[str, Any]]]
    ) -> list[tuple[int, int]]:
        """Append records, assigning contiguous offsets per partition."""
        placed: list[tuple[int, int]] = []
        rows = []
        for key, event_ts, payload in entries:
            p = partition_for(key, self.partitions)
            off = self._next.get(p, 0)
            self._next[p] = off + 1
            placed.append((p, off))
            rows.append(
                (
                    self.topic,
                    p,
                    off,
                    key,
                    event_ts,
                    json.dumps(payload, sort_keys=True, separators=(",", ":")),
                )
            )
        self.conn.execute("BEGIN")
        self.conn.executemany("INSERT INTO records VALUES (?,?,?,?,?,?)", rows)
        self.conn.execute("COMMIT")
        return placed

    # -- reading -----------------------------------------------------------

    def end_offsets(self) -> dict[int, int]:
        rows = self.conn.execute(
            'SELECT "partition", MAX("offset") + 1 FROM records WHERE topic=? GROUP BY "partition"',
            (self.topic,),
        ).fetchall()
        return {p: n for p, n in rows}

    def read(self, partition: int, start: int, limit: int) -> list[Record]:
        rows = self.conn.execute(
            'SELECT "offset", key, event_ts, payload FROM records '
            'WHERE topic=? AND "partition"=? AND "offset">=? ORDER BY "offset" LIMIT ?',
            (self.topic, partition, start, limit),
        ).fetchall()
        return [Record(self.topic, partition, o, k, ts, json.loads(pl)) for o, k, ts, pl in rows]

    def arrival_bounds(self) -> tuple[int, int]:
        """(first, last) arrival_ts over the log. Arrivals are monotone per partition."""
        firsts, lasts = [], []
        for p, end in self.end_offsets().items():
            first = self.read(p, 0, 1)
            last = self.read(p, end - 1, 1)
            if first and "arrival_ts" in first[0].payload:
                firsts.append(first[0].payload["arrival_ts"])
                lasts.append(last[0].payload["arrival_ts"])
        if not firsts:
            return 0, 0
        return min(firsts), max(lasts)


class ConsumerGroup:
    """Membership, range assignment and committed offsets for one group."""

    def __init__(self, log: PartitionedLog, group: str = GROUP) -> None:
        self.log = log
        self.group = group
        self.conn = log.conn

    def reset(self) -> None:
        for table in ("group_offsets", "group_members", "group_assignment", "group_generation"):
            self.conn.execute(f'DELETE FROM {table} WHERE "group"=?', (self.group,))

    # -- membership ----------------------------------------------------------

    def join(self, member: str) -> None:
        self.conn.execute(
            'INSERT OR IGNORE INTO group_members("group", member) VALUES (?,?)',
            (self.group, member),
        )

    def leave(self, member: str) -> None:
        self.conn.execute(
            'DELETE FROM group_members WHERE "group"=? AND member=?', (self.group, member)
        )

    def members(self) -> list[str]:
        rows = self.conn.execute(
            'SELECT member FROM group_members WHERE "group"=? ORDER BY member', (self.group,)
        ).fetchall()
        return [r[0] for r in rows]

    # -- assignment ----------------------------------------------------------

    @property
    def generation(self) -> int:
        row = self.conn.execute(
            'SELECT generation FROM group_generation WHERE "group"=?', (self.group,)
        ).fetchone()
        return row[0] if row else 0

    def rebalance(self) -> dict[str, list[int]]:
        """Recompute the range assignment from the current members."""
        assignment = range_assign(self.members(), self.log.partitions)
        self.conn.execute("BEGIN")
        self.conn.execute(
            'DELETE FROM group_assignment WHERE "group"=? AND topic=?',
            (self.group, self.log.topic),
        )
        for member, parts in assignment.items():
            for p in parts:
                self.conn.execute(
                    "INSERT INTO group_assignment VALUES (?,?,?,?)",
                    (self.group, self.log.topic, p, member),
                )
        self.conn.execute(
            'INSERT INTO group_generation("group", generation) VALUES (?, 1) '
            'ON CONFLICT("group") DO UPDATE SET generation = generation + 1',
            (self.group,),
        )
        self.conn.execute("COMMIT")
        return assignment

    def assignment(self, member: str) -> list[int]:
        rows = self.conn.execute(
            'SELECT "partition" FROM group_assignment '
            'WHERE "group"=? AND topic=? AND member=? ORDER BY "partition"',
            (self.group, self.log.topic, member),
        ).fetchall()
        return [r[0] for r in rows]

    # -- offsets -------------------------------------------------------------

    def committed(self, partition: int) -> int:
        row = self.conn.execute(
            'SELECT "offset" FROM group_offsets WHERE "group"=? AND topic=? AND "partition"=?',
            (self.group, self.log.topic, partition),
        ).fetchone()
        return row[0] if row else 0

    def commit(self, offsets: dict[int, int]) -> None:
        self.conn.execute("BEGIN")
        for p, off in offsets.items():
            self.conn.execute(
                'INSERT INTO group_offsets("group", topic, "partition", "offset") '
                "VALUES (?,?,?,?) "
                'ON CONFLICT("group", topic, "partition") DO UPDATE SET "offset"=excluded."offset"',
                (self.group, self.log.topic, p, off),
            )
        self.conn.execute("COMMIT")

    # -- polling -------------------------------------------------------------

    def poll(
        self,
        member: str,
        max_records: int,
        now: int | None = None,
        positions: dict[int, int] | None = None,
    ) -> dict[int, list[Record]]:
        """Records of the member's partitions in offset order.

        Every assigned partition gets an equal share of `max_records` (at least
        one), so one busy partition cannot starve the others. The result has a key
        for every assigned partition, empty when nothing is available. Starting
        points come from `positions` when given (a member that tracks its own
        position) and from the committed offsets otherwise. With `now`, records
        whose `arrival_ts` is later than `now` are not visible yet.
        """
        parts = self.assignment(member)
        out: dict[int, list[Record]] = {}
        if not parts:
            return out
        quota = max(1, max_records // len(parts))
        for p in parts:
            start = positions[p] if positions and p in positions else self.committed(p)
            recs = self.log.read(p, start, quota)
            if now is not None:
                visible = []
                for r in recs:
                    if r.payload.get("arrival_ts", 0) > now:
                        break
                    visible.append(r)
                recs = visible
            out[p] = recs
        return out
