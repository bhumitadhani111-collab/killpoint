"""Command line interface: generate, produce, run, torture, compare-modes, report."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from . import report as report_mod
from .compare import windows_equal
from .config import MODES, RunConfig, SynthConfig
from .experiments import compare_modes as compare_modes_experiment
from .experiments import crash_plan
from .experiments import torture as torture_experiment
from .log import PartitionedLog
from .oracle import oracle_for_log, read_log_frame
from .runner import run_stream
from .synth import generate as generate_dataset
from .synth import load_dataset, produce_to_log, write_dataset

app = typer.Typer(
    help="Exactly-once windowed billing over a SQLite log, crashed at every kill point.",
    no_args_is_help=True,
    add_completion=False,
)
console = Console(width=110)

Data = Annotated[Path, typer.Option("--data", help="Directory written by `generate`.")]
Work = Annotated[Path, typer.Option("--work", help="Working directory for logs and results.")]
Seed = Annotated[int, typer.Option("--seed", help="Seed (generator or fault plan).")]
Rebalance = Annotated[
    int,
    typer.Option("--rebalance-every", help="Rebalance every N polls (0: never, one member)."),
]
PerPoint = Annotated[
    int, typer.Option("--crashes-per-point", help="Crashes injected at each kill point.")
]


def _log_path(work: Path) -> Path:
    path = work / "log.db"
    if not path.exists():
        raise typer.BadParameter(f"{path} not found; run `killpoint produce` first")
    return path


@app.command()
def generate(
    seed: Seed = 7,
    out: Annotated[Path, typer.Option("--out", help="Output directory.")] = Path("data"),
    small: Annotated[bool, typer.Option("--small", help="Test-size config.")] = False,
) -> None:
    """Write chargers.csv, readings.csv and truth.json."""
    cfg = SynthConfig.small(seed) if small else SynthConfig.full(seed)
    ds = generate_dataset(cfg)
    write_dataset(ds, out)
    t = ds.truth
    console.print(
        f"wrote {t['readings_total']:,} readings ({t['readings_unique']:,} unique, "
        f"{t['duplicates']['total']:,} duplicate resends, {len(t['spikes'])} spikes) "
        f"from {len(ds.chargers)} chargers to {out}/"
    )


@app.command()
def produce(data: Data = Path("data"), work: Work = Path("work")) -> None:
    """Append every reading to the partitioned log `work/log.db`, keyed by charger."""
    ds = load_dataset(data)
    work.mkdir(parents=True, exist_ok=True)
    path = work / "log.db"
    path.unlink(missing_ok=True)
    log = PartitionedLog(path, partitions=ds.truth["partitions"])
    n = produce_to_log(ds, log)
    ends = log.end_offsets()
    log.close()
    sizes = ", ".join(f"p{p}={ends[p]:,}" for p in sorted(ends))
    console.print(f"produced {n:,} records to {path}: {sizes}")


@app.command()
def run(
    data: Data = Path("data"),
    work: Work = Path("work"),
    mode: Annotated[str, typer.Option("--mode", help=f"One of {', '.join(MODES)}.")] = MODES[0],
    rebalance_every: Rebalance = 20,
    idle_detection: Annotated[bool, typer.Option("--idle-detection/--no-idle-detection")] = True,
    crashes_per_point: PerPoint = 0,
    seed: Seed = 7,
) -> None:
    """Process the log to the end and compare the result with the oracle."""
    if mode not in MODES:
        raise typer.BadParameter(f"mode must be one of {', '.join(MODES)}")
    log_path = _log_path(work)
    rated = load_dataset(data).rated_w
    cfg = RunConfig(mode=mode, rebalance_every=rebalance_every, idle_detection=idle_detection)
    oracle = oracle_for_log(log_path, rated, cfg)
    plan = None
    if crashes_per_point > 0:
        _, plan = crash_plan(log_path, rated, work / "run", cfg, seed, crashes_per_point)
    result = run_stream(log_path, work / "run" / mode, rated, cfg, plan)
    console.print(
        f"{mode}: {result.total_wh:,} Wh billed, oracle {oracle.total_wh:,} Wh, "
        f"{len(result.crashes)} crashes, {result.restarts} instances"
    )
    console.print(f"counters: {json.dumps(result.counters, sort_keys=True)}")
    same = windows_equal(result.billing, oracle)
    console.print(
        "window_energy equals the oracle" if same else "window_energy DIFFERS from oracle"
    )
    console.print(f"billing database: {result.billing}")


@app.command()
def torture(
    data: Data = Path("data"),
    work: Work = Path("work"),
    seed: Seed = 7,
    crashes_per_point: PerPoint = 8,
    rebalance_every: Rebalance = 20,
) -> None:
    """Crash the exactly-once processor at every kill point and check the result."""
    log_path = _log_path(work)
    rated = load_dataset(data).rated_w
    cfg = RunConfig(rebalance_every=rebalance_every)
    oracle = oracle_for_log(log_path, rated, cfg)
    summary = torture_experiment(
        log_path,
        rated,
        oracle,
        read_log_frame(log_path),
        work / "torture",
        cfg,
        seed,
        crashes_per_point,
    )
    (work / "torture.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    console.print(report_mod.kill_point_table(summary))
    for line in report_mod.torture_lines(summary):
        console.print(line)


@app.command("compare-modes")
def compare_modes(
    data: Data = Path("data"),
    work: Work = Path("work"),
    seed: Seed = 7,
    crashes_per_point: PerPoint = 8,
    rebalance_every: Rebalance = 20,
) -> None:
    """Run all three delivery modes under the same crash plan."""
    log_path = _log_path(work)
    rated = load_dataset(data).rated_w
    cfg = RunConfig(rebalance_every=rebalance_every)
    oracle = oracle_for_log(log_path, rated, cfg)
    summary = compare_modes_experiment(
        log_path,
        rated,
        oracle,
        read_log_frame(log_path),
        work / "modes",
        cfg,
        seed,
        crashes_per_point,
    )
    (work / "modes.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    console.print(report_mod.modes_table(summary))
    for row in summary["modes"]:
        if row["mode"] == "at_least_once":
            console.print(
                f"at_least_once re-billed {row['reprocessed_readings']:,} readings "
                f"({row['reprocessed_wh']:,} Wh) replayed after {row['crashes']} crashes"
            )
        if row["mode"] == "at_most_once":
            console.print(
                f"at_most_once lost {row['skipped_readings']:,} readings "
                f"({row['skipped_wh']:,} Wh) that were polled or held in memory at a crash"
            )


@app.command()
def report(work: Work = Path("work")) -> None:
    """Print the saved results of `compare-modes` and `torture`."""
    modes_path, torture_path = work / "modes.json", work / "torture.json"
    modes = json.loads(modes_path.read_text()) if modes_path.exists() else None
    tort = json.loads(torture_path.read_text()) if torture_path.exists() else None
    if modes is None and tort is None:
        raise typer.BadParameter("no results found; run `compare-modes` and `torture` first")
    report_mod.render_report(console, modes, tort)


if __name__ == "__main__":
    app()
