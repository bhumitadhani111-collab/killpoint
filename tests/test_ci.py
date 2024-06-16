from __future__ import annotations

from pathlib import Path

import yaml

CI = Path(__file__).resolve().parent.parent / ".github" / "workflows" / "ci.yml"


def test_ci_workflow_parses_and_runs_lint_format_and_tests_on_two_pythons() -> None:
    doc = yaml.safe_load(CI.read_text())
    job = doc["jobs"]["test"]
    assert job["runs-on"] == "ubuntu-latest"
    assert job["strategy"]["matrix"]["python-version"] == ["3.12", "3.13"]
    runs = [step.get("run") for step in job["steps"] if "run" in step]
    assert runs == [
        'pip install -e ".[dev]"',
        "ruff check .",
        "ruff format --check .",
        "pytest -q",
    ]
