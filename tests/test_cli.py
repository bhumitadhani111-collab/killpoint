from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from killpoint.cli import app
from killpoint.faults import KILL_POINTS

runner = CliRunner()
ANSI = re.compile(r"\x1b\[[0-9;]*m")


@pytest.fixture(scope="module")
def workspace(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("cli")
    data, work = root / "data", root / "work"
    result = runner.invoke(app, ["generate", "--seed", "3", "--small", "--out", str(data)])
    assert result.exit_code == 0, result.output
    result = runner.invoke(app, ["produce", "--data", str(data), "--work", str(work)])
    assert result.exit_code == 0, result.output
    return {"data": data, "work": work}


def invoke(workspace: dict[str, Path], *args: str):
    base = ["--data", str(workspace["data"]), "--work", str(workspace["work"])]
    return runner.invoke(app, [args[0], *base, *args[1:]])


def test_generate_writes_the_three_files_and_truth(workspace: dict[str, Path]) -> None:
    data = workspace["data"]
    assert {p.name for p in data.iterdir()} == {"chargers.csv", "readings.csv", "truth.json"}
    truth = json.loads((data / "truth.json").read_text())
    assert truth["seed"] == 3 and len(truth["spikes"]) == 12


def test_produce_fills_the_partitioned_log(workspace: dict[str, Path]) -> None:
    assert (workspace["work"] / "log.db").stat().st_size > 100_000


def test_run_reports_agreement_with_the_oracle(workspace: dict[str, Path]) -> None:
    result = invoke(workspace, "run", "--rebalance-every", "12")
    assert result.exit_code == 0, result.output
    assert "window_energy equals the oracle" in result.output
    assert "0 crashes" in result.output


def test_run_with_crashes_still_agrees_with_the_oracle(workspace: dict[str, Path]) -> None:
    result = invoke(workspace, "run", "--rebalance-every", "12", "--crashes-per-point", "2")
    assert result.exit_code == 0, result.output
    assert "12 crashes" in result.output
    assert "window_energy equals the oracle" in result.output


def test_run_rejects_an_unknown_mode(workspace: dict[str, Path]) -> None:
    result = invoke(workspace, "run", "--mode", "exactly_twice")
    assert result.exit_code != 0


def test_torture_report_lists_every_kill_point(workspace: dict[str, Path]) -> None:
    result = invoke(workspace, "torture", "--rebalance-every", "12", "--crashes-per-point", "3")
    assert result.exit_code == 0, result.output
    # CI sets GITHUB_ACTIONS, so Rich emits colour codes and wraps at 80 columns.
    text = " ".join(ANSI.sub("", result.output).split())
    for point in KILL_POINTS:
        assert point in text
    assert "billing.db vs the crash-free run: identical" in text
    saved = json.loads((workspace["work"] / "torture.json").read_text())
    assert saved["crashes"] == 18 and saved["matches_oracle"]


def test_compare_modes_prints_the_table_and_report_reads_it_back(
    workspace: dict[str, Path],
) -> None:
    result = invoke(
        workspace, "compare-modes", "--rebalance-every", "12", "--crashes-per-point", "3"
    )
    assert result.exit_code == 0, result.output
    for word in ("exactly_once", "at_least_once", "at_most_once", "oracle Wh", "difference"):
        assert word in result.output
    rows = {
        r["mode"]: r for r in json.loads((workspace["work"] / "modes.json").read_text())["modes"]
    }
    assert rows["at_least_once"]["difference_wh"] > 0 > rows["at_most_once"]["difference_wh"]
    report = runner.invoke(app, ["report", "--work", str(workspace["work"])])
    assert report.exit_code == 0, report.output
    assert "kWh billed" in report.output and "dedup state" in report.output


def test_report_without_results_is_an_error(tmp_path: Path) -> None:
    result = runner.invoke(app, ["report", "--work", str(tmp_path)])
    assert result.exit_code != 0
