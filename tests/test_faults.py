from __future__ import annotations

import pytest

from killpoint.faults import KILL_POINTS, Crash, FaultPlan


def test_plan_crashes_at_the_nth_occurrence_once() -> None:
    plan = FaultPlan({"after_poll": {2, 4}})
    plan.hit("after_poll")
    with pytest.raises(Crash) as info:
        plan.hit("after_poll")
    assert (info.value.point, info.value.occurrence) == ("after_poll", 2)
    plan.hit("after_poll")  # occurrence 3: counters survive the crash
    with pytest.raises(Crash):
        plan.hit("after_poll")
    plan.hit("after_poll")
    assert plan.fired == [("after_poll", 2), ("after_poll", 4)]
    assert plan.counts["after_poll"] == 5


def test_points_count_independently() -> None:
    plan = FaultPlan({"after_sink_commit": {1}})
    for _ in range(5):
        plan.hit("after_poll")
    with pytest.raises(Crash):
        plan.hit("after_sink_commit")


def test_unknown_kill_point_is_rejected() -> None:
    with pytest.raises(ValueError):
        FaultPlan({"during_lunch": {1}})


def test_seeded_plan_spreads_crashes_over_the_whole_stream() -> None:
    available = {p: 400 for p in KILL_POINTS}
    plan = FaultPlan.seeded(5, available, per_point=8)
    for point in KILL_POINTS:
        picks = sorted(plan.crashes[point])
        assert len(picks) == 8
        assert picks[0] <= 50 and picks[-1] > 350
        assert all(b - a >= 1 for a, b in zip(picks, picks[1:], strict=False))
    assert plan.planned == 8 * len(KILL_POINTS) == 48


def test_seeded_plan_is_deterministic_and_seed_dependent() -> None:
    available = {p: 300 for p in KILL_POINTS}
    assert FaultPlan.seeded(1, available).to_dict() == FaultPlan.seeded(1, available).to_dict()
    assert FaultPlan.seeded(1, available).to_dict() != FaultPlan.seeded(2, available).to_dict()


def test_seeded_plan_caps_at_the_occurrences_available() -> None:
    plan = FaultPlan.seeded(1, {"after_rebalance": 3, "after_poll": 0}, per_point=8)
    assert plan.crashes == {"after_rebalance": frozenset({1, 2, 3})}


def test_fresh_plan_replays_the_same_schedule() -> None:
    plan = FaultPlan({"after_poll": {1}})
    with pytest.raises(Crash):
        plan.hit("after_poll")
    again = plan.fresh()
    assert again.fired == [] and again.crashes == plan.crashes
    with pytest.raises(Crash):
        again.hit("after_poll")
