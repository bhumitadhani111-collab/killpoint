"""Shared constants and configuration dataclasses."""

from __future__ import annotations

from dataclasses import dataclass

TOPIC = "readings"
GROUP = "billing"

# 2026-03-02T00:00:00Z. A multiple of the window length, so window starts are
# multiples of WINDOW_S from this origin as well as from the Unix epoch.
EPOCH0 = 1_772_409_600

WINDOW_S = 900
LATENESS_S = 600
OUT_OF_ORDER_S = 120
INTERVAL_S = 30

EXACTLY_ONCE = "exactly_once"
AT_LEAST_ONCE = "at_least_once"
AT_MOST_ONCE = "at_most_once"
MODES = (EXACTLY_ONCE, AT_LEAST_ONCE, AT_MOST_ONCE)

# Group membership cycles through these sets, one step per scheduled rebalance.
# With four partitions the range assignment moves partitions between members
# every time.
MEMBER_SETS: tuple[tuple[str, ...], ...] = (
    ("m0", "m1"),
    ("m0",),
    ("m0", "m1", "m2"),
    ("m1", "m2"),
)
SINGLE_MEMBER: tuple[str, ...] = ("m0",)


@dataclass(frozen=True)
class SynthConfig:
    """Parameters of the seeded charger-reading generator."""

    seed: int = 7
    sites: int = 15
    chargers_per_site: int = 8
    duration_s: int = 6 * 3600
    sessions: int = 600
    session_mean_s: int = 33 * 60
    partitions: int = 4
    duplicate_rate: float = 0.04
    out_of_order_rate: float = 0.12
    out_of_order_max_s: int = 90
    offline_s: int = 40 * 60
    spikes: int = 12
    idle_s: int = 20 * 60

    @classmethod
    def full(cls, seed: int = 7) -> SynthConfig:
        return cls(seed=seed)

    @classmethod
    def small(cls, seed: int = 7) -> SynthConfig:
        return cls(
            seed=seed,
            sites=5,
            chargers_per_site=8,
            duration_s=90 * 60,
            sessions=62,
            session_mean_s=28 * 60,
        )


@dataclass(frozen=True)
class RunConfig:
    """Parameters of one stream-processing run."""

    mode: str = EXACTLY_ONCE
    max_records: int = 240
    tick_s: int = 30
    idle_polls: int = 6
    idle_detection: bool = True
    rebalance_every: int = 0

    @property
    def operator_idle_polls(self) -> int | None:
        return self.idle_polls if self.idle_detection else None

    @property
    def initial_members(self) -> tuple[str, ...]:
        return MEMBER_SETS[0] if self.rebalance_every else SINGLE_MEMBER

    def members_for_epoch(self, epoch: int) -> tuple[str, ...]:
        if not self.rebalance_every:
            return SINGLE_MEMBER
        return MEMBER_SETS[epoch % len(MEMBER_SETS)]

    def epoch_for_tick(self, tick: int) -> int:
        return tick // self.rebalance_every if self.rebalance_every else 0
