"""Seeded fault injection: crashes raised at named kill points."""

from __future__ import annotations

import random
from collections import Counter
from collections.abc import Mapping

AFTER_POLL = "after_poll"
AFTER_STATE_UPDATE = "after_state_update"
MID_SINK_TXN = "mid_sink_txn"
BEFORE_SINK_COMMIT = "before_sink_commit"
AFTER_SINK_COMMIT = "after_sink_commit"
AFTER_REBALANCE = "after_rebalance"

KILL_POINTS = (
    AFTER_POLL,
    AFTER_STATE_UPDATE,
    MID_SINK_TXN,
    BEFORE_SINK_COMMIT,
    AFTER_SINK_COMMIT,
    AFTER_REBALANCE,
)


class Crash(Exception):
    """Raised at a kill point to simulate the process dying right there."""

    def __init__(self, point: str, occurrence: int) -> None:
        super().__init__(f"crash at {point} (occurrence {occurrence})")
        self.point = point
        self.occurrence = occurrence


class FaultPlan:
    """Which occurrences of which kill points crash.

    The plan outlives every processor instance: occurrence counters keep
    counting across restarts, so each planned crash fires exactly once and a
    restarted processor does not trip over the crash that killed its
    predecessor.
    """

    def __init__(self, crashes: Mapping[str, frozenset[int] | set[int]] | None = None) -> None:
        self.crashes: dict[str, frozenset[int]] = {}
        for point, occurrences in (crashes or {}).items():
            if point not in KILL_POINTS:
                raise ValueError(f"unknown kill point: {point}")
            self.crashes[point] = frozenset(occurrences)
        self.counts: Counter[str] = Counter()
        self.fired: list[tuple[str, int]] = []

    @classmethod
    def none(cls) -> FaultPlan:
        return cls()

    @classmethod
    def seeded(cls, seed: int, available: Mapping[str, int], per_point: int = 8) -> FaultPlan:
        """Spread `per_point` crashes over each kill point's occurrences.

        `available` is the number of times each point is reached in a crash-free
        run. The occurrences are split into `per_point` equal strata and one
        crash is drawn from each, so the crashes cover the whole stream instead of
        clustering at the start.
        """
        rng = random.Random(seed)
        crashes: dict[str, set[int]] = {}
        for point in KILL_POINTS:
            n = int(available.get(point, 0))
            if n <= 0:
                continue
            k = min(per_point, n)
            picks: set[int] = set()
            for i in range(k):
                lo = 1 + (i * n) // k
                hi = (i + 1) * n // k
                picks.add(rng.randint(lo, max(lo, hi)))
            crashes[point] = picks
        return cls(crashes)

    def fresh(self) -> FaultPlan:
        """The same crash schedule with the counters reset."""
        return FaultPlan(self.crashes)

    def hit(self, point: str) -> None:
        self.counts[point] += 1
        n = self.counts[point]
        if n in self.crashes.get(point, ()):
            self.fired.append((point, n))
            raise Crash(point, n)

    @property
    def planned(self) -> int:
        return sum(len(v) for v in self.crashes.values())

    def fired_by_point(self) -> dict[str, int]:
        c = Counter(p for p, _ in self.fired)
        return {p: c.get(p, 0) for p in KILL_POINTS}

    def to_dict(self) -> dict[str, list[int]]:
        return {p: sorted(v) for p, v in sorted(self.crashes.items())}
