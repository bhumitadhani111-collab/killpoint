"""The windowed operator: validation, dedup, watermarks and window finalisation.

`process_batch` is a function of (partition states, one poll's records, the
member's watermark floor). It does no I/O: the sink and the crash harness decide
what is durable. Everything that must survive a restart lives in
`PartitionState`, which has a JSON snapshot.

Rules
-----
* Windows are 15-minute tumbling event-time windows keyed by
  (session_id, window_start). They sum `energy_wh` and count readings.
* Each partition's watermark is its newest event time minus the out-of-orderness
  bound. A member's watermark is the minimum over its non-idle partitions. It
  never decreases: partitions returning from idle or moving between members
  cannot pull it back, because every partition snapshot carries the member
  watermark it was last processed under (`wm_floor`).
* A partition is idle after `idle_polls` consecutive polls without records.
* A window is finalised once the member watermark reaches window_end + lateness.
* A reading whose window is already finalised takes the late path: if the
  durable billed-readings index knows it, it is a duplicate; otherwise it goes
  to `late_readings` for the billing-correction process.
* The in-memory dedup set holds (charger_id, reading_seq) only for readings in
  open windows, so it is bounded by the readings of the last
  lateness + window length of event time.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

from .config import LATENESS_S, OUT_OF_ORDER_S, WINDOW_S
from .log import Record

Ident = tuple[str, int]
# charger_id, reading_seq, energy_wh, log offset
ReadingRef = tuple[str, int, int, int]

# Larger than any event time; used when the stream has ended and every open
# window must be flushed.
END_OF_STREAM = 1 << 60


@dataclass(frozen=True)
class OperatorConfig:
    window_s: int = WINDOW_S
    lateness_s: int = LATENESS_S
    out_of_order_s: int = OUT_OF_ORDER_S
    idle_polls: int | None = 6  # None disables idle detection


@dataclass
class OpenWindow:
    session_id: str
    window_start: int
    charger_id: str
    energy_wh: int = 0
    readings: list[ReadingRef] = field(default_factory=list)


@dataclass
class PartitionState:
    partition: int
    next_offset: int = 0
    max_ts: int | None = None
    idle_polls: int = 0
    wm_floor: int | None = None
    windows: dict[tuple[str, int], OpenWindow] = field(default_factory=dict)
    dedup: set[Ident] = field(default_factory=set)

    def snapshot(self) -> str:
        """JSON of everything except `next_offset`, which the sink stores separately."""
        windows = [
            [w.session_id, w.window_start, w.charger_id, w.energy_wh, [list(r) for r in w.readings]]
            for _, w in sorted(self.windows.items(), key=lambda kv: (kv[0][1], kv[0][0]))
        ]
        body = {
            "max_ts": self.max_ts,
            "idle_polls": self.idle_polls,
            "wm_floor": self.wm_floor,
            "windows": windows,
            "dedup": sorted([c, s] for c, s in self.dedup),
        }
        return json.dumps(body, sort_keys=True, separators=(",", ":"))

    @classmethod
    def restore(cls, partition: int, next_offset: int, snapshot: str | None) -> PartitionState:
        st = cls(partition=partition, next_offset=next_offset)
        if not snapshot:
            return st
        body = json.loads(snapshot)
        st.max_ts = body["max_ts"]
        st.idle_polls = body["idle_polls"]
        st.wm_floor = body["wm_floor"]
        for session_id, wstart, charger, energy, refs in body["windows"]:
            st.windows[(session_id, wstart)] = OpenWindow(
                session_id, wstart, charger, energy, [(c, s, e, o) for c, s, e, o in refs]
            )
        st.dedup = {(c, s) for c, s in body["dedup"]}
        return st

    def low_water(self) -> int:
        """Lowest log offset still needed to rebuild this state by replay."""
        offsets = [r[3] for w in self.windows.values() for r in w.readings]
        return min(offsets) if offsets else self.next_offset

    def open_readings(self) -> int:
        return sum(len(w.readings) for w in self.windows.values())


@dataclass
class WindowRow:
    session_id: str
    window_start: int
    charger_id: str
    partition: int
    energy_wh: int
    readings: list[ReadingRef]
    emitted_tick: int


@dataclass
class BatchOutput:
    tick: int
    windows: list[WindowRow] = field(default_factory=list)
    # charger_id, reading_seq, session_id, event_ts, energy_wh, window_start
    late: list[tuple[str, int, str, int, int, int]] = field(default_factory=list)
    # charger_id, reading_seq, session_id, event_ts, energy_wh, interval_s, rated_w
    rejected: list[tuple[str, int, str, int, int, int, int]] = field(default_factory=list)
    counters: Counter[str] = field(default_factory=Counter)
    watermark: int | None = None
    dedup_size: int = 0


def window_floor(ts: int, window_s: int = WINDOW_S) -> int:
    return ts - ts % window_s


def member_floor(states: Mapping[int, PartitionState]) -> int | None:
    floors = [s.wm_floor for s in states.values() if s.wm_floor is not None]
    return max(floors) if floors else None


def is_idle(state: PartitionState, cfg: OperatorConfig) -> bool:
    return cfg.idle_polls is not None and state.idle_polls >= cfg.idle_polls


def _advance_watermark(
    states: Mapping[int, PartitionState], floor: int | None, cfg: OperatorConfig
) -> int | None:
    active = [s for s in states.values() if not is_idle(s, cfg)]
    if active and all(s.max_ts is not None for s in active):
        candidate = min(s.max_ts for s in active if s.max_ts is not None) - cfg.out_of_order_s
        if floor is None or candidate > floor:
            floor = candidate
    return floor


def _finalise(
    states: Mapping[int, PartitionState], wm: int | None, cfg: OperatorConfig, tick: int
) -> list[WindowRow]:
    if wm is None:
        return []
    rows: list[WindowRow] = []
    for state in states.values():
        done = [
            key
            for key, w in state.windows.items()
            if w.window_start + cfg.window_s + cfg.lateness_s <= wm
        ]
        for key in done:
            w = state.windows.pop(key)
            for charger, seq, _wh, _off in w.readings:
                state.dedup.discard((charger, seq))
            rows.append(
                WindowRow(
                    w.session_id,
                    w.window_start,
                    w.charger_id,
                    state.partition,
                    w.energy_wh,
                    w.readings,
                    tick,
                )
            )
    rows.sort(key=lambda r: (r.window_start, r.session_id))
    return rows


def process_batch(
    states: dict[int, PartitionState],
    batches: Mapping[int, list[Record]],
    tick: int,
    cfg: OperatorConfig,
    rated_w: Mapping[str, int],
    known: Callable[[Ident], bool],
) -> BatchOutput:
    """Apply one poll's records to the member's partition states."""
    out = BatchOutput(tick=tick)
    floor = member_floor(states)
    pending_late: set[Ident] = set()

    for state in states.values():
        state.idle_polls = 0 if batches.get(state.partition) else state.idle_polls + 1

    for p in sorted(states):
        state = states[p]
        for rec in batches.get(p, ()):
            out.counters["consumed"] += 1
            state.next_offset = rec.offset + 1
            ts = rec.event_ts
            if state.max_ts is None or ts > state.max_ts:
                state.max_ts = ts
            pl = rec.payload
            charger, seq, wh = pl["charger_id"], pl["reading_seq"], pl["energy_wh"]
            session_id, interval = pl["session_id"], pl["interval_s"]
            rated = rated_w[charger]
            if wh * 3600 > rated * interval:
                out.rejected.append((charger, seq, session_id, ts, wh, interval, rated))
                out.counters["rejected"] += 1
                continue
            ident = (charger, seq)
            wstart = window_floor(ts, cfg.window_s)
            if floor is not None and wstart + cfg.window_s + cfg.lateness_s <= floor:
                if ident in pending_late or known(ident):
                    out.counters["dup_durable"] += 1
                else:
                    pending_late.add(ident)
                    out.late.append((charger, seq, session_id, ts, wh, wstart))
                    out.counters["late"] += 1
                continue
            if ident in state.dedup:
                out.counters["dup_memory"] += 1
                continue
            state.dedup.add(ident)
            window = state.windows.get((session_id, wstart))
            if window is None:
                window = OpenWindow(session_id, wstart, charger)
                state.windows[(session_id, wstart)] = window
            window.energy_wh += wh
            window.readings.append((charger, seq, wh, rec.offset))

    wm = _advance_watermark(states, floor, cfg)
    out.watermark = wm
    out.windows = _finalise(states, wm, cfg, tick)
    for state in states.values():
        state.wm_floor = wm
    out.dedup_size = sum(len(s.dedup) for s in states.values())
    return out


def finalise_all(states: dict[int, PartitionState], tick: int, cfg: OperatorConfig) -> BatchOutput:
    """End of stream: flush every open window."""
    out = BatchOutput(tick=tick)
    out.windows = _finalise(states, END_OF_STREAM, cfg, tick)
    out.watermark = END_OF_STREAM
    out.dedup_size = sum(len(s.dedup) for s in states.values())
    return out
