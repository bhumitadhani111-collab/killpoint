from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from killpoint.operator import BatchOutput, PartitionState, WindowRow
from killpoint.sink import BillingSink, dump_billing


def output() -> BatchOutput:
    out = BatchOutput(tick=3)
    out.windows.append(WindowRow("S1", 900, "A", 0, 120, [("A", 0, 50, 0), ("A", 1, 70, 1)], 3))
    out.late.append(("A", 9, "S0", 5, 40, 0))
    out.rejected.append(("A", 4, "S1", 950, 999, 30, 7200))
    out.counters.update({"consumed": 4, "late": 1})
    return out


@pytest.fixture
def sink(tmp_path: Path):
    s = BillingSink(tmp_path / "billing.db")
    yield s
    s.close()


def test_rolled_back_transaction_leaves_no_trace(sink: BillingSink) -> None:
    state = PartitionState(0, next_offset=7)
    sink.begin()
    sink.write_output(output())
    sink.write_state([state])
    sink.write_member("m0", 3, False)
    sink.rollback()
    assert sink.total_wh() == 0
    assert sink.counters() == {}
    assert sink.load_state(0).next_offset == 0
    assert sink.member_state("m0") is None


def test_committed_transaction_writes_windows_state_and_offsets_together(
    sink: BillingSink,
) -> None:
    state = PartitionState(0, next_offset=7, max_ts=950)
    sink.begin()
    sink.write_output(output())
    sink.write_state([state])
    sink.write_member("m0", 3, False)
    sink.commit()
    assert sink.total_wh() == 120
    assert sink.counters() == {"consumed": 4, "late": 1}
    restored = sink.load_state(0)
    assert (restored.next_offset, restored.max_ts) == (7, 950)
    assert sink.member_state("m0") == (3, False)
    n = sink.conn.execute("SELECT COUNT(*) FROM billed_readings").fetchone()[0]
    assert n == 2


def test_counters_accumulate_across_transactions(sink: BillingSink) -> None:
    for _ in range(2):
        out = BatchOutput(tick=0)
        out.counters["consumed"] = 5
        sink.begin()
        sink.write_output(out)
        sink.commit()
    assert sink.counter("consumed") == 10


def test_exactly_once_tables_reject_a_second_copy_of_a_window(sink: BillingSink) -> None:
    sink.begin()
    sink.write_output(output())
    sink.commit()
    sink.begin()
    with pytest.raises(sqlite3.IntegrityError):
        sink.write_output(output())
    sink.rollback()
    assert sink.total_wh() == 120


def test_append_mode_allows_repeated_windows(tmp_path: Path) -> None:
    s = BillingSink(tmp_path / "append.db", unique=False)
    for _ in range(2):
        out = output()
        out.late.clear()
        s.begin()
        s.write_output(out)
        s.commit()
    assert s.total_wh() == 240
    s.close()


def test_known_checks_billed_and_late_indexes(sink: BillingSink) -> None:
    sink.begin()
    sink.write_output(output())
    sink.commit()
    assert sink.known(("A", 0)) and sink.known(("A", 1))  # billed
    assert sink.known(("A", 9))  # late
    assert not sink.known(("A", 4))  # rejected readings are in neither index
    assert not sink.known(("B", 0))


def test_dump_is_independent_of_row_insertion_order(tmp_path: Path) -> None:
    dumps = []
    for i, order in enumerate((("S1", "S2"), ("S2", "S1"))):
        s = BillingSink(tmp_path / f"b{i}.db")
        s.begin()
        for sid in order:
            seq = int(sid[1:])
            out = BatchOutput(tick=1)
            out.windows.append(WindowRow(sid, 0, "A", 0, 10, [("A", seq, 10, 0)], 1))
            s.write_output(out)
        s.commit()
        s.close()
        dumps.append(dump_billing(tmp_path / f"b{i}.db"))
    assert dumps[0] == dumps[1] != ""
