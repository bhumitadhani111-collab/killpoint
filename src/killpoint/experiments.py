"""The two experiments behind `torture` and `compare-modes`, as plain functions."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from typing import Any

import polars as pl

from .compare import dedup_bound, reconcile, unexplained, windows_equal
from .config import EXACTLY_ONCE, MODES, RunConfig
from .faults import KILL_POINTS, FaultPlan
from .oracle import OracleResult
from .runner import RunResult, run_stream
from .sink import dump_billing


def crash_plan(
    log_path: Path,
    rated_w: dict[str, int],
    workdir: Path,
    cfg: RunConfig,
    seed: int,
    per_point: int,
) -> tuple[RunResult, FaultPlan]:
    """A crash-free exactly-once run counts how often each kill point is reached;
    the plan spreads `per_point` crashes over those occurrences."""
    base = run_stream(log_path, workdir / "crash-free", rated_w, replace(cfg, mode=EXACTLY_ONCE))
    return base, FaultPlan.seeded(seed, base.occurrences, per_point)


def torture(
    log_path: Path,
    rated_w: dict[str, int],
    oracle: OracleResult,
    records: pl.DataFrame,
    workdir: Path,
    cfg: RunConfig,
    seed: int,
    per_point: int = 8,
) -> dict[str, Any]:
    cfg = replace(cfg, mode=EXACTLY_ONCE)
    base, plan = crash_plan(log_path, rated_w, workdir, cfg, seed, per_point)
    result = run_stream(log_path, workdir / "crashed", rated_w, cfg, plan)
    bound = dedup_bound(result.trace, records)
    summary = {
        "seed": seed,
        "crashes_per_point_requested": per_point,
        "rebalance_every": cfg.rebalance_every,
        "crashes": len(result.crashes),
        "restarts": result.restarts,
        "crashes_by_point": {p: result.crashes_by_point().get(p, 0) for p in KILL_POINTS},
        "occurrences": {p: base.occurrences.get(p, 0) for p in KILL_POINTS},
        "billed_wh": result.total_wh,
        "oracle_wh": oracle.total_wh,
        "windows": oracle.windows.height,
        "matches_oracle": windows_equal(result.billing, oracle),
        "identical_to_crash_free": dump_billing(result.billing) == dump_billing(base.billing),
        "counters": result.counters,
        "dedup": {
            "polls": bound.polls,
            "max_observed": bound.max_observed,
            "bound_at_max": bound.bound_at_max,
            "max_bound": bound.max_bound,
            "violations": bound.violations,
        },
    }
    shutil.rmtree(workdir / "crash-free", ignore_errors=True)
    return summary


def compare_modes(
    log_path: Path,
    rated_w: dict[str, int],
    oracle: OracleResult,
    records: pl.DataFrame,
    workdir: Path,
    cfg: RunConfig,
    seed: int,
    per_point: int = 8,
) -> dict[str, Any]:
    base, plan = crash_plan(log_path, rated_w, workdir, cfg, seed, per_point)
    shutil.rmtree(workdir / "crash-free", ignore_errors=True)
    rows = []
    for mode in MODES:
        result = run_stream(
            log_path, workdir / mode, rated_w, replace(cfg, mode=mode), plan.fresh()
        )
        rec = reconcile(result.billing, oracle)
        if mode == EXACTLY_ONCE:
            unexplained_counts = (0, 0)
        else:
            unexplained_counts = unexplained(rec, result, records)
        rows.append(
            {
                "mode": mode,
                "crashes": len(result.crashes),
                "restarts": result.restarts,
                "billed_wh": rec.billed_wh,
                "oracle_wh": rec.oracle_wh,
                "difference_wh": rec.difference_wh,
                "reprocessed_wh": rec.reprocessed_wh,
                "skipped_wh": rec.skipped_wh,
                "reprocessed_readings": rec.reprocessed_readings,
                "skipped_readings": rec.skipped_readings,
                "replayed_records": result.replayed_records,
                "skipped_records": result.skipped_records,
                "lost_state_readings": result.lost_state_readings,
                "unexplained_reprocessed": unexplained_counts[0],
                "unexplained_skipped": unexplained_counts[1],
                "matches_oracle": windows_equal(result.billing, oracle),
                "crashes_by_point": {p: result.crashes_by_point().get(p, 0) for p in KILL_POINTS},
            }
        )
    return {"seed": seed, "oracle_wh": oracle.total_wh, "plan": plan.to_dict(), "modes": rows}
