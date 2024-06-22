from __future__ import annotations

from collections import Counter

from killpoint.config import EPOCH0, INTERVAL_S, SynthConfig
from killpoint.log import partition_for
from killpoint.synth import generate, window_start

FULL = generate(SynthConfig.full(7))
SMALL = generate(SynthConfig.small(1))


def _cap(ds, charger_id: str) -> int:
    return ds.rated_w[charger_id] * INTERVAL_S // 3600


def test_generation_is_deterministic() -> None:
    again = generate(SynthConfig.small(1))
    assert again.readings == SMALL.readings
    assert again.truth == SMALL.truth
    assert generate(SynthConfig.small(2)).readings != SMALL.readings


def test_full_config_matches_the_documented_size() -> None:
    assert len(FULL.chargers) == 120
    assert len({c["site_id"] for c in FULL.chargers}) == 15
    assert 550 <= FULL.truth["sessions"] <= 650
    assert 35_000 <= FULL.truth["readings_total"] <= 42_000
    assert FULL.truth["partitions"] == 4


def test_small_config_matches_the_tests_size() -> None:
    assert len(SMALL.chargers) == 40
    assert 3_000 <= SMALL.truth["readings_total"] <= 4_000
    span = max(r["event_ts"] for r in SMALL.readings) - EPOCH0
    assert span <= 90 * 60


def test_readings_every_thirty_seconds_per_session() -> None:
    by_session: dict[str, list[int]] = {}
    for r in SMALL.readings:
        if r["copy"] == 0:
            by_session.setdefault(r["session_id"], []).append(r["event_ts"])
    for stamps in by_session.values():
        stamps.sort()
        assert {b - a for a, b in zip(stamps, stamps[1:], strict=False)} <= {INTERVAL_S}


def test_exactly_twelve_spikes_exceed_the_rated_power_and_nothing_else_does() -> None:
    spikes = {tuple(s) for s in FULL.truth["spikes"]}
    assert len(spikes) == 12
    over = {
        (r["charger_id"], r["reading_seq"])
        for r in FULL.readings
        if r["energy_wh"] * 3600 > FULL.rated_w[r["charger_id"]] * r["interval_s"]
    }
    assert over == spikes


def test_duplicate_resends_are_four_percent_with_bounded_delay() -> None:
    originals = {(r["charger_id"], r["reading_seq"]): r for r in FULL.readings if r["copy"] == 0}
    copies = [r for r in FULL.readings if r["copy"] == 1]
    assert len(copies) == FULL.truth["duplicates"]["total"]
    random_resends = FULL.truth["duplicates"]["resent_within_seconds"]
    assert 0.038 <= random_resends / len(originals) <= 0.042
    delays = []
    for c in copies:
        o = originals[(c["charger_id"], c["reading_seq"])]
        assert c["energy_wh"] == o["energy_wh"] and c["event_ts"] == o["event_ts"]
        delays.append(c["arrival_ts"] - o["arrival_ts"])
    within = [d for d in delays if d <= 120]
    assert len(within) == random_resends and min(within) >= 1


def test_delivery_is_out_of_order_by_at_most_ninety_plus_network_delay() -> None:
    offline = SMALL.truth["offline"]
    newest: dict[int, int] = {}
    worst = 0
    reordered = 0
    for r in SMALL.readings:
        if r["copy"] == 1:
            continue
        if r["site_id"] == offline["site"] and r["arrival_ts"] >= offline["flush_ts"]:
            continue
        p = partition_for(r["charger_id"], 4)
        behind = newest.get(p, 0) - r["event_ts"]
        if behind > 0:
            reordered += 1
        worst = max(worst, behind)
        newest[p] = max(newest.get(p, 0), r["event_ts"])
    assert reordered > 50
    assert worst <= 90 + 8 + INTERVAL_S


def test_offline_site_flushes_after_forty_minutes_with_some_beyond_lateness() -> None:
    off = SMALL.truth["offline"]
    assert off["flush_ts"] - off["outage_start_ts"] == 40 * 60
    assert off["beyond_lateness"] > 20 and off["within_lateness"] > 20
    assert off["buffered"] == off["beyond_lateness"] + off["within_lateness"]
    buffered = [
        r
        for r in SMALL.readings
        if r["site_id"] == off["site"]
        and off["outage_start_ts"] <= r["event_ts"] < off["flush_ts"]
        and r["copy"] == 0
    ]
    assert all(off["flush_ts"] <= r["arrival_ts"] <= off["flush_ts"] + 45 for r in buffered)
    # The lateness boundary falls in the middle of a window, 7.5 minutes from either edge.
    assert (off["flush_ts"] - EPOCH0 - 120 - 600) % 900 == 450
    ids = {tuple(i) for i in off["beyond_lateness_ids"]}
    cutoff = off["flush_ts"] - 120 - 600
    for r in buffered:
        late = window_start(r["event_ts"]) + 900 + 600 <= off["flush_ts"] - 120
        assert late == ((r["charger_id"], r["reading_seq"]) in ids)
        assert (window_start(r["event_ts"]) + 900 <= cutoff - 450) == late


def test_resends_of_delivered_readings_arrive_after_their_window_is_finalised() -> None:
    off = FULL.truth["offline"]
    late_copies = [
        r
        for r in FULL.readings
        if r["copy"] == 1
        and r["site_id"] == off["site"]
        and r["event_ts"] < off["outage_start_ts"]
        and r["arrival_ts"] >= off["flush_ts"]
    ]
    assert len(late_copies) == FULL.truth["duplicates"]["resent_after_window_finalised"] > 0


def test_one_partition_is_silent_for_about_twenty_minutes() -> None:
    for ds in (SMALL, FULL):
        idle = ds.truth["idle"]
        assert 1100 <= idle["gap_s"] <= 1300
        arrivals = [
            r["arrival_ts"]
            for r in ds.readings
            if partition_for(r["charger_id"], 4) == idle["partition"]
        ]
        inside = [
            a
            for a in arrivals
            if idle["last_arrival_before_gap"] < a < idle["first_arrival_after_gap"]
        ]
        assert inside == []
        other = Counter(partition_for(r["charger_id"], 4) for r in ds.readings)
        assert all(n > 500 for n in other.values())
