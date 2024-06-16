"""The billing database and its transactions.

In exactly-once mode one transaction writes the finalised windows, the readings
they contain, rejected and late readings, counters, the per-partition operator
state and the per-partition input offsets. A crash anywhere before COMMIT leaves
none of it, so a restart resumes from state and offsets that agree with the
output already published.

The at-least-once and at-most-once comparison modes use the same tables without
the uniqueness constraints (they append) and never write operator state or
input offsets.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Iterable
from pathlib import Path

from .operator import BatchOutput, Ident, PartitionState

TABLES = (
    "window_energy",
    "billed_readings",
    "late_readings",
    "rejected_readings",
    "counters",
    "operator_state",
    "sink_offsets",
    "member_state",
)


def _schema(unique: bool) -> str:
    pk = lambda cols: f", PRIMARY KEY ({cols})" if unique else ""  # noqa: E731
    return f"""
CREATE TABLE IF NOT EXISTS window_energy (
    session_id TEXT NOT NULL,
    window_start INTEGER NOT NULL,
    charger_id TEXT NOT NULL,
    "partition" INTEGER NOT NULL,
    energy_wh INTEGER NOT NULL,
    readings INTEGER NOT NULL,
    emitted_tick INTEGER NOT NULL{pk("session_id, window_start")}
);
CREATE TABLE IF NOT EXISTS billed_readings (
    charger_id TEXT NOT NULL,
    reading_seq INTEGER NOT NULL,
    session_id TEXT NOT NULL,
    window_start INTEGER NOT NULL,
    energy_wh INTEGER NOT NULL{pk("charger_id, reading_seq")}
);
CREATE INDEX IF NOT EXISTS billed_ident ON billed_readings (charger_id, reading_seq);
CREATE TABLE IF NOT EXISTS late_readings (
    charger_id TEXT NOT NULL,
    reading_seq INTEGER NOT NULL,
    session_id TEXT NOT NULL,
    event_ts INTEGER NOT NULL,
    energy_wh INTEGER NOT NULL,
    window_start INTEGER NOT NULL{pk("charger_id, reading_seq")}
);
CREATE INDEX IF NOT EXISTS late_ident ON late_readings (charger_id, reading_seq);
CREATE TABLE IF NOT EXISTS rejected_readings (
    charger_id TEXT NOT NULL,
    reading_seq INTEGER NOT NULL,
    session_id TEXT NOT NULL,
    event_ts INTEGER NOT NULL,
    energy_wh INTEGER NOT NULL,
    interval_s INTEGER NOT NULL,
    rated_w INTEGER NOT NULL{pk("charger_id, reading_seq")}
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT NOT NULL PRIMARY KEY,
    value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS operator_state (
    "partition" INTEGER NOT NULL PRIMARY KEY,
    snapshot TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sink_offsets (
    "partition" INTEGER NOT NULL PRIMARY KEY,
    "offset" INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS member_state (
    member TEXT NOT NULL PRIMARY KEY,
    last_tick INTEGER NOT NULL,
    closed INTEGER NOT NULL
);
"""


class BillingSink:
    def __init__(self, path: Path | str, unique: bool = True) -> None:
        self.path = str(path)
        self.conn = sqlite3.connect(self.path, isolation_level=None)
        self.conn.executescript(_schema(unique))

    def close(self) -> None:
        self.conn.close()

    # -- transaction control -------------------------------------------------

    def begin(self) -> None:
        self.conn.execute("BEGIN IMMEDIATE")

    def commit(self) -> None:
        self.conn.execute("COMMIT")

    def rollback(self) -> None:
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK")

    # -- writes (call between begin and commit) --------------------------------

    def write_output(self, out: BatchOutput) -> None:
        c = self.conn
        for w in out.windows:
            c.execute(
                "INSERT INTO window_energy VALUES (?,?,?,?,?,?,?)",
                (
                    w.session_id,
                    w.window_start,
                    w.charger_id,
                    w.partition,
                    w.energy_wh,
                    len(w.readings),
                    w.emitted_tick,
                ),
            )
            c.executemany(
                "INSERT INTO billed_readings VALUES (?,?,?,?,?)",
                [(ch, seq, w.session_id, w.window_start, wh) for ch, seq, wh, _ in w.readings],
            )
        c.executemany("INSERT INTO late_readings VALUES (?,?,?,?,?,?)", out.late)
        c.executemany(
            "INSERT OR IGNORE INTO rejected_readings VALUES (?,?,?,?,?,?,?)", out.rejected
        )
        c.executemany(
            "INSERT INTO counters(name, value) VALUES (?,?) "
            "ON CONFLICT(name) DO UPDATE SET value = value + excluded.value",
            sorted(out.counters.items()),
        )

    def write_state(self, states: Iterable[PartitionState]) -> None:
        for st in states:
            self.conn.execute(
                'INSERT INTO operator_state("partition", snapshot) VALUES (?,?) '
                'ON CONFLICT("partition") DO UPDATE SET snapshot = excluded.snapshot',
                (st.partition, st.snapshot()),
            )
            self.conn.execute(
                'INSERT INTO sink_offsets("partition", "offset") VALUES (?,?) '
                'ON CONFLICT("partition") DO UPDATE SET "offset" = excluded."offset"',
                (st.partition, st.next_offset),
            )

    def write_member(self, member: str, tick: int, closed: bool) -> None:
        self.conn.execute(
            "INSERT INTO member_state(member, last_tick, closed) VALUES (?,?,?) "
            "ON CONFLICT(member) DO UPDATE SET last_tick = excluded.last_tick, "
            "closed = excluded.closed",
            (member, tick, int(closed)),
        )

    # -- reads ---------------------------------------------------------------------

    def known(self, ident: Ident) -> bool:
        """Is this reading already billed or already in the late set (durable index)?"""
        row = self.conn.execute(
            "SELECT 1 FROM billed_readings WHERE charger_id=? AND reading_seq=? "
            "UNION ALL SELECT 1 FROM late_readings WHERE charger_id=? AND reading_seq=? LIMIT 1",
            (*ident, *ident),
        ).fetchone()
        return row is not None

    def load_state(self, partition: int) -> PartitionState:
        """Restore a partition's operator state and input offset from the database."""
        off = self.conn.execute(
            'SELECT "offset" FROM sink_offsets WHERE "partition"=?', (partition,)
        ).fetchone()
        snap = self.conn.execute(
            'SELECT snapshot FROM operator_state WHERE "partition"=?', (partition,)
        ).fetchone()
        return PartitionState.restore(partition, off[0] if off else 0, snap[0] if snap else None)

    def member_state(self, member: str) -> tuple[int, bool] | None:
        row = self.conn.execute(
            "SELECT last_tick, closed FROM member_state WHERE member=?", (member,)
        ).fetchone()
        return (row[0], bool(row[1])) if row else None

    def counter(self, name: str) -> int:
        row = self.conn.execute("SELECT value FROM counters WHERE name=?", (name,)).fetchone()
        return row[0] if row else 0

    def counters(self) -> dict[str, int]:
        return {k: v for k, v in self.conn.execute("SELECT name, value FROM counters ORDER BY 1")}

    def total_wh(self) -> int:
        row = self.conn.execute("SELECT COALESCE(SUM(energy_wh), 0) FROM window_energy").fetchone()
        return int(row[0])


def dump_billing(path: Path | str) -> str:
    """Deterministic text dump of every table, rows in a canonical order."""
    conn = sqlite3.connect(str(path))
    try:
        lines: list[str] = []
        for table in TABLES:
            cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
            lines.append(f"-- {table} ({', '.join(cols)})")
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            for row in sorted(rows, key=lambda r: tuple(str(v) for v in r)):
                lines.append(repr(row))
        return "\n".join(lines) + "\n"
    finally:
        conn.close()
