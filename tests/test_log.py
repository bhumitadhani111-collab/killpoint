from __future__ import annotations

import zlib
from pathlib import Path

import pytest

from killpoint.log import ConsumerGroup, PartitionedLog, partition_for, range_assign


@pytest.fixture
def opened():
    """Every log opened through this fixture is closed at the end of the test."""
    logs: list[PartitionedLog] = []

    def open_log(path: Path, partitions: int = 4) -> PartitionedLog:
        log = PartitionedLog(path, partitions=partitions)
        logs.append(log)
        return log

    yield open_log
    for log in logs:
        log.close()


@pytest.fixture
def make_log(opened):
    def build(path: Path, n: int = 40, partitions: int = 4) -> PartitionedLog:
        log = opened(path, partitions)
        log.append_many([(f"k{i}", 1000 + i, {"n": i}) for i in range(n)])
        return log

    return build


def test_partition_for_is_the_stable_crc32() -> None:
    assert partition_for("CH-01-01", 4) == zlib.crc32(b"CH-01-01") % 4
    assert partition_for("CH-01-01", 4) == partition_for("CH-01-01", 4)
    assert all(0 <= partition_for(f"c{i}", 4) < 4 for i in range(50))


def test_offsets_are_contiguous_per_partition_from_zero(tmp_path: Path, make_log) -> None:
    log = make_log(tmp_path / "log.db", n=200)
    ends = log.end_offsets()
    assert sum(ends.values()) == 200
    for p, end in ends.items():
        offsets = [r.offset for r in log.read(p, 0, 1000)]
        assert offsets == list(range(end))


def test_records_land_in_the_partition_of_their_key(tmp_path: Path, make_log) -> None:
    log = make_log(tmp_path / "log.db", n=60)
    for p in log.end_offsets():
        for rec in log.read(p, 0, 1000):
            assert partition_for(rec.key, 4) == p


def test_append_returns_the_assigned_position(tmp_path: Path, opened) -> None:
    log = opened(tmp_path / "log.db")
    p, off = log.append("same-key", 5, {"x": 1})
    p2, off2 = log.append("same-key", 6, {"x": 2})
    assert (p2, off, off2) == (p, 0, 1)


def test_poll_returns_assigned_partitions_in_offset_order(tmp_path: Path, make_log) -> None:
    log = make_log(tmp_path / "log.db", n=120)
    group = ConsumerGroup(log)
    group.join("a")
    group.join("b")
    assert group.rebalance() == {"a": [0, 1], "b": [2, 3]}
    batch = group.poll("a", max_records=1000)
    assert sorted(batch) == [0, 1]
    for recs in batch.values():
        assert [r.offset for r in recs] == sorted(r.offset for r in recs)
        assert [r.offset for r in recs] == list(range(len(recs)))


def test_poll_splits_the_quota_evenly_over_partitions(tmp_path: Path, make_log) -> None:
    log = make_log(tmp_path / "log.db", n=200)
    group = ConsumerGroup(log)
    group.join("a")
    group.rebalance()
    batch = group.poll("a", max_records=20)
    assert all(len(recs) == 5 for recs in batch.values())


def test_committed_offsets_resume_across_connections(tmp_path: Path, make_log, opened) -> None:
    path = tmp_path / "log.db"
    log = make_log(path, n=80)
    group = ConsumerGroup(log)
    group.join("a")
    group.rebalance()
    first = group.poll("a", max_records=40)
    group.commit({p: recs[-1].offset + 1 for p, recs in first.items() if recs})
    log.close()

    log2 = opened(path)
    group2 = ConsumerGroup(log2)
    second = group2.poll("a", max_records=1000)
    for p, recs in second.items():
        assert recs[0].offset == len(first[p])
    assert sum(len(r) for r in first.values()) + sum(len(r) for r in second.values()) == 80


def test_poll_only_shows_records_that_have_arrived(tmp_path: Path, opened) -> None:
    log = opened(tmp_path / "log.db", partitions=1)
    log.append_many([(f"k{i}", i, {"arrival_ts": 100 + 10 * i}) for i in range(10)])
    group = ConsumerGroup(log)
    group.join("a")
    group.rebalance()
    assert [r.offset for r in group.poll("a", 100, now=129)[0]] == [0, 1, 2]
    assert group.poll("a", 100, now=99)[0] == []
    assert len(group.poll("a", 100, now=10_000)[0]) == 10


def test_range_assignment_is_contiguous_and_sorted() -> None:
    assert range_assign(["m1", "m0", "m2"], 4) == {"m0": [0, 1], "m1": [2], "m2": [3]}
    assert range_assign(["m0"], 4) == {"m0": [0, 1, 2, 3]}
    assert range_assign([], 4) == {}


def test_rebalance_midrun_processes_every_offset_exactly_once(tmp_path: Path, make_log) -> None:
    log = make_log(tmp_path / "log.db", n=400)
    group = ConsumerGroup(log)
    seen: list[tuple[int, int]] = []
    positions: dict[int, int] = {}

    def consume(member: str, rounds: int) -> None:
        for _ in range(rounds):
            batch = group.poll(member, 12, positions=positions)
            for p, recs in batch.items():
                for r in recs:
                    seen.append((p, r.offset))
                    positions[p] = r.offset + 1

    group.join("m0")
    group.join("m1")
    group.rebalance()
    for _ in range(3):
        consume("m0", 1)
        consume("m1", 1)
    group.leave("m1")
    group.join("m2")
    group.join("m3")
    group.rebalance()
    for _ in range(40):
        for m in group.members():
            consume(m, 1)
    assert len(seen) == len(set(seen)) == 400
    assert group.generation == 2
    expected = {(p, o) for p, end in log.end_offsets().items() for o in range(end)}
    assert set(seen) == expected
