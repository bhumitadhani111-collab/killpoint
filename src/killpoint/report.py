"""Rendering of the saved experiment summaries."""

from __future__ import annotations

from typing import Any

from rich.console import Console
from rich.table import Table

from .faults import KILL_POINTS


def modes_table(summary: dict[str, Any]) -> Table:
    table = Table(title="compare-modes: same crash plan, three delivery modes")
    for col in ("mode", "crashes", "restarts", "Wh billed", "oracle Wh", "difference"):
        table.add_column(col, justify="left" if col == "mode" else "right")
    for row in summary["modes"]:
        table.add_row(
            row["mode"],
            str(row["crashes"]),
            str(row["restarts"]),
            f"{row['billed_wh']:,}",
            f"{row['oracle_wh']:,}",
            f"{row['difference_wh']:+,}",
        )
    return table


def kwh_table(summary: dict[str, Any]) -> Table:
    table = Table(title="kWh billed per mode vs the oracle")
    for col in ("mode", "kWh billed", "oracle kWh", "reprocessed kWh", "skipped kWh"):
        table.add_column(col, justify="left" if col == "mode" else "right")
    for row in summary["modes"]:
        table.add_row(
            row["mode"],
            f"{row['billed_wh'] / 1000:,.3f}",
            f"{row['oracle_wh'] / 1000:,.3f}",
            f"{row['reprocessed_wh'] / 1000:,.3f}",
            f"{row['skipped_wh'] / 1000:,.3f}",
        )
    return table


def kill_point_table(summary: dict[str, Any]) -> Table:
    table = Table(title="crashes by kill point (exactly_once torture run)")
    table.add_column("kill point")
    table.add_column("crashes", justify="right")
    table.add_column("times reached", justify="right")
    for point in KILL_POINTS:
        table.add_row(
            point,
            str(summary["crashes_by_point"][point]),
            f"{summary['occurrences'][point]:,}",
        )
    table.add_row("total", str(summary["crashes"]), "")
    return table


def dedup_line(summary: dict[str, Any]) -> str:
    d = summary["dedup"]
    verdict = "within the bound at every poll" if d["violations"] == 0 else "BOUND VIOLATED"
    return (
        f"dedup state: max observed {d['max_observed']:,}, bound at that poll "
        f"{d['bound_at_max']:,} (largest bound {d['max_bound']:,}); "
        f"{d['polls']:,} polls checked, {verdict}"
    )


def torture_lines(summary: dict[str, Any]) -> list[str]:
    verdict = "identical" if summary["matches_oracle"] else "DIFFERENT"
    same = "identical" if summary["identical_to_crash_free"] else "DIFFERENT"
    return [
        f"{summary['crashes']} crashes, {summary['restarts']} processor instances started",
        f"window_energy vs oracle: {verdict} "
        f"({summary['billed_wh']:,} Wh billed, {summary['oracle_wh']:,} Wh oracle, "
        f"{summary['windows']:,} windows)",
        f"billing.db vs the crash-free run: {same}",
        dedup_line(summary),
    ]


def render_report(
    console: Console, modes: dict[str, Any] | None, torture: dict[str, Any] | None
) -> None:
    if modes:
        console.print(kwh_table(modes))
    if torture:
        console.print(kill_point_table(torture))
        console.print(f"{torture['crashes']} crashes, {torture['restarts']} instances started")
        console.print(dedup_line(torture))
