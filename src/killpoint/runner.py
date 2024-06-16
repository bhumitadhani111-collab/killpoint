"""The processing cluster and the crash-and-restart harness.

A `Cluster` is one process incarnation: it hosts the group's members, polls on a
simulated clock (tick N happens at `clock_start + N * tick_s`) and writes to the
sink. `run_stream` runs incarnations until the log is drained: every time a
`Crash` is raised at a kill point it throws the incarnation away (rolling back
any open transaction), builds a fresh one and continues.

Three delivery modes share the same operator code and differ only in how output,
state and offsets are made durable:

exactly_once   one transaction in billing.db holds windows, readings, operator
               state and input offsets; restart restores all of them from there
at_least_once  windows are appended in their own transaction, offsets (held back
               to the oldest reading still in an open window) are committed
               afterwards, and state is rebuilt by replaying from them
at_most_once   offsets are committed at poll time, state is in memory only
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import AT_LEAST_ONCE, AT_MOST_ONCE, EXACTLY_ONCE, RunConfig
from .faults import (
    AFTER_POLL,
    AFTER_REBALANCE,
    AFTER_SINK_COMMIT,
    AFTER_STATE_UPDATE,
    BEFORE_SINK_COMMIT,
    MID_SINK_TXN,
    Crash,
    FaultPlan,
)
from .log import ConsumerGroup, PartitionedLog
from .operator import (
    BatchOutput,
    OperatorConfig,
    PartitionState,
    finalise_all,
    process_batch,
)
from .sink import BillingSink

MAX_TICKS = 200_000


@dataclass
class CrashRecord:
    point: str
    occurrence: int
    tick: int
    incarnation: int


@dataclass
class RunResult:
    mode: str
    config: RunConfig
    billing: Path
    clock_start: int
    crashes: list[CrashRecord]
    incarnations: int
    trace: list[dict[str, Any]]
    occurrences: dict[str, int]
    counters: dict[str, int]
    total_wh: int
    replayed_records: int = 0
    skipped_records: int = 0
    lost_state_readings: int = 0
    # What the harness logged at each crash (comparison modes), as log positions:
    replayed_ranges: list[tuple[int, int, int]] = field(default_factory=list)  # (p, from, to)
    skipped_ranges: list[tuple[int, int, int]] = field(default_factory=list)
    lost_offsets: list[tuple[int, int]] = field(default_factory=list)  # (p, offset)

    @property
    def restarts(self) -> int:
        return self.incarnations

    def crashes_by_point(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for c in self.crashes:
            out[c.point] = out.get(c.point, 0) + 1
        return out


@dataclass
class Cluster:
    cfg: RunConfig
    op_cfg: OperatorConfig
    rated_w: dict[str, int]
    plan: FaultPlan
    log: PartitionedLog
    group: ConsumerGroup
    sink: BillingSink
    clock_start: int
    start_tick: int
    trace: list[dict[str, Any]]
    tick: int = 0
    states: dict[int, PartitionState] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.mode = self.cfg.mode
        self.end = self.log.end_offsets()
        self.tick = self.start_tick
        for p in range(self.log.partitions):
            if self.mode == EXACTLY_ONCE:
                self.states[p] = self.sink.load_state(p)
            else:
                self.states[p] = PartitionState(p, next_offset=self.group.committed(p))

    # -- clock and epochs --------------------------------------------------------

    def now(self, tick: int) -> int:
        return self.clock_start + tick * self.cfg.tick_s

    def _epoch(self) -> int:
        return self.group.generation - 1

    def _epoch_start(self) -> int:
        return self._epoch() * self.cfg.rebalance_every if self.cfg.rebalance_every else 0

    def _member_last_tick(self, member: str) -> int:
        info = self.sink.member_state(member)
        stored = info[0] if info else -1
        return max(stored, self._epoch_start() - 1)

    def resume_tick(self) -> int:
        """Where this incarnation continues: from durable member state if there is any."""
        if self.mode != EXACTLY_ONCE:
            return self.start_tick
        return min(self._member_last_tick(m) for m in self.group.members()) + 1

    # -- group management ---------------------------------------------------------

    def maybe_rebalance(self, tick: int) -> None:
        target = self.cfg.epoch_for_tick(tick)
        while self._epoch() < target:
            wanted = set(self.cfg.members_for_epoch(self._epoch() + 1))
            for m in self.group.members():
                if m not in wanted:
                    self.group.leave(m)
            for m in sorted(wanted):
                self.group.join(m)
            self.group.rebalance()
            if self.mode == EXACTLY_ONCE:
                # New owners restore partition state and offsets from billing.db.
                self.states = {p: self.sink.load_state(p) for p in range(self.log.partitions)}
            self.plan.hit(AFTER_REBALANCE)

    # -- one poll for one member -----------------------------------------------------

    def step(self, member: str, tick: int) -> None:
        if self.mode == EXACTLY_ONCE and self._member_last_tick(member) >= tick:
            return
        parts = self.group.assignment(member)
        mstates = {p: self.states[p] for p in parts}
        batches = self.group.poll(
            member,
            self.cfg.max_records,
            now=self.now(tick),
            positions={p: s.next_offset for p, s in mstates.items()},
        )
        if self.mode == AT_MOST_ONCE:
            self.group.commit({p: recs[-1].offset + 1 for p, recs in batches.items() if recs})
        self.plan.hit(AFTER_POLL)
        out = process_batch(mstates, batches, tick, self.op_cfg, self.rated_w, self.sink.known)
        self.trace.append(
            {
                "member": member,
                "tick": tick,
                "watermark": out.watermark,
                "dedup_size": out.dedup_size,
                "next_offsets": {p: s.next_offset for p, s in mstates.items()},
                "windows": len(out.windows),
            }
        )
        self.plan.hit(AFTER_STATE_UPDATE)
        self._commit(member, tick, out, mstates, closed=False)
        if self.mode == EXACTLY_ONCE:
            self.group.commit({p: s.next_offset for p, s in mstates.items()})  # advisory
        elif self.mode == AT_LEAST_ONCE:
            self.group.commit({p: s.low_water() for p, s in mstates.items()})

    def _commit(
        self,
        member: str,
        tick: int,
        out: BatchOutput,
        mstates: dict[int, PartitionState],
        closed: bool,
    ) -> None:
        self.sink.begin()
        self.sink.write_output(out)
        self.plan.hit(MID_SINK_TXN)  # windows are written, state and offsets are not yet
        if self.mode == EXACTLY_ONCE:
            self.sink.write_state(mstates.values())
            self.sink.write_member(member, tick, closed)
        self.plan.hit(BEFORE_SINK_COMMIT)  # inside the open transaction
        self.sink.commit()
        self.plan.hit(AFTER_SINK_COMMIT)

    def close_members(self, tick: int) -> None:
        """End of stream: every member flushes its open windows."""
        for member in self.group.members():
            if self.mode == EXACTLY_ONCE:
                info = self.sink.member_state(member)
                if info and info[1]:
                    continue
            mstates = {p: self.states[p] for p in self.group.assignment(member)}
            out = finalise_all(mstates, tick, self.op_cfg)
            self.plan.hit(AFTER_STATE_UPDATE)
            self._commit(member, tick, out, mstates, closed=True)

    # -- main loop -----------------------------------------------------------------------

    def drained(self) -> bool:
        return all(self.states[p].next_offset >= self.end.get(p, 0) for p in self.states)

    def _some_member_is_ahead(self, tick: int) -> bool:
        """Did a crashed incarnation already complete `tick` for some member?

        Then `tick` was a working tick in the original timeline, and the members
        still owing it must run it before the stream is declared drained, or the
        closing tick (recorded with the flushed windows) would depend on where
        the crash happened.
        """
        if self.mode != EXACTLY_ONCE:
            return False
        for member in self.group.members():
            info = self.sink.member_state(member)
            if info and not info[1] and info[0] >= tick:
                return True
        return False

    def run(self) -> None:
        tick = self.resume_tick()
        self.tick = tick
        while not self.drained() or self._some_member_is_ahead(tick):
            if tick > MAX_TICKS:
                raise RuntimeError("stream did not drain")
            self.tick = tick
            self.maybe_rebalance(tick)
            for member in self.group.members():
                self.step(member, tick)
            tick += 1
        self.tick = tick
        self.close_members(tick)

    # -- bookkeeping at a crash --------------------------------------------------------

    def crash_report(self) -> dict[str, list[tuple[int, ...]]]:
        """What the dying incarnation took with it (comparison modes only).

        replayed: log ranges that will be consumed again (at-least-once)
        skipped:  log ranges whose offsets were committed but never applied
                  (at-most-once)
        lost:     offsets of readings that sat in open windows in memory
        """
        out: dict[str, list[tuple[int, ...]]] = {"replayed": [], "skipped": [], "lost": []}
        if self.mode == EXACTLY_ONCE:
            return out
        for p, st in self.states.items():
            committed = self.group.committed(p)
            if self.mode == AT_LEAST_ONCE and st.next_offset > committed:
                out["replayed"].append((p, committed, st.next_offset))
            if self.mode == AT_MOST_ONCE and committed > st.next_offset:
                out["skipped"].append((p, st.next_offset, committed))
            out["lost"].extend((p, r[3]) for w in st.windows.values() for r in w.readings)
        return out


def run_stream(
    source_log: Path,
    workdir: Path,
    rated_w: dict[str, int],
    cfg: RunConfig,
    plan: FaultPlan | None = None,
    keep_log: bool = False,
) -> RunResult:
    """Run the processor over a copy of `source_log`, restarting after every crash."""
    plan = plan or FaultPlan.none()
    workdir.mkdir(parents=True, exist_ok=True)
    log_path = workdir / "log.db"
    billing = workdir / "billing.db"
    shutil.copyfile(source_log, log_path)
    billing.unlink(missing_ok=True)

    log = PartitionedLog(log_path)
    group = ConsumerGroup(log)
    group.reset()
    for m in cfg.initial_members:
        group.join(m)
    group.rebalance()
    clock_start, _ = log.arrival_bounds()
    log.close()

    op_cfg = OperatorConfig(idle_polls=cfg.operator_idle_polls)
    crashes: list[CrashRecord] = []
    trace: list[dict[str, Any]] = []
    replayed: list[tuple[int, int, int]] = []
    skipped: list[tuple[int, int, int]] = []
    lost: list[tuple[int, int]] = []
    start_tick = 0
    incarnations = 0
    counters: dict[str, int] = {}
    total_wh = 0

    while True:
        incarnations += 1
        log = PartitionedLog(log_path)
        group = ConsumerGroup(log)
        sink = BillingSink(billing, unique=cfg.mode == EXACTLY_ONCE)
        cluster = Cluster(
            cfg, op_cfg, rated_w, plan, log, group, sink, clock_start, start_tick, trace
        )
        try:
            cluster.run()
            counters = sink.counters()
            total_wh = sink.total_wh()
            sink.close()
            log.close()
            break
        except Crash as crash:
            crashes.append(CrashRecord(crash.point, crash.occurrence, cluster.tick, incarnations))
            report = cluster.crash_report()
            replayed += report["replayed"]  # type: ignore[arg-type]
            skipped += report["skipped"]  # type: ignore[arg-type]
            lost += report["lost"]  # type: ignore[arg-type]
            sink.rollback()
            sink.close()
            log.close()
            start_tick = cluster.tick

    if not keep_log:
        log_path.unlink(missing_ok=True)
    return RunResult(
        mode=cfg.mode,
        config=cfg,
        billing=billing,
        clock_start=clock_start,
        crashes=crashes,
        incarnations=incarnations,
        trace=trace,
        occurrences=dict(plan.counts),
        counters=counters,
        total_wh=total_wh,
        replayed_records=sum(b - a for _, a, b in replayed),
        skipped_records=sum(b - a for _, a, b in skipped),
        lost_state_readings=len(lost),
        replayed_ranges=replayed,
        skipped_ranges=skipped,
        lost_offsets=lost,
    )
