"""Tests for scripts/legibility/transcript-check-predicate.sh -- the gate each
link of the legibility-transcript-check-<project> recurrence chains runs
(task 4681).

The launcher runs the detector with --predicate under `uv run --no-sync`,
resolving uv through scripts/lib/resolve_uv.sh. Every row pins UV_BIN, that
ladder's documented seam, to a scripts/tests/conftest.py::fake_recorder, so no
row runs uv or the detector.
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REPO = Path(__file__).resolve().parents[2]
LAUNCHER = REPO / "scripts" / "legibility" / "transcript-check-predicate.sh"


def _run_launcher(fake_recorder, *args: str, exit_code: int = 0):
    recorder = fake_recorder("fake-uv", exit_code=exit_code)
    env = {**os.environ, "UV_BIN": str(recorder.path)}
    result = subprocess.run(
        [str(LAUNCHER), *args], env=env, capture_output=True, text=True, timeout=30,
    )
    return result, recorder


def _diag(result) -> str:
    return f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}"


def test_launcher_is_executable():
    assert os.access(LAUNCHER, os.X_OK), f"{LAUNCHER} is not executable; run: chmod +x {LAUNCHER}"


def test_launcher_runs_the_detector_predicate_for_the_named_project(fake_recorder):
    result, recorder = _run_launcher(fake_recorder, "dark_factory")

    assert result.returncode == 0, _diag(result)
    (argv,) = recorder.calls()
    assert argv == [
        "run", "--no-sync", "--project", f"{REPO}/shared",
        "python", f"{REPO}/scripts/legibility/check_transcript_persistence.py",
        "--predicate", "--project-id", "dark_factory",
    ]
    assert recorder.envs()[0]["PYTHONPATH"].split(os.pathsep)[0] == f"{REPO}/scripts"


@pytest.mark.parametrize("exit_code", [0, 1])
def test_launcher_exits_with_the_detector_exit_status(fake_recorder, exit_code):
    result, _recorder = _run_launcher(fake_recorder, "reify", exit_code=exit_code)

    assert result.returncode == exit_code, _diag(result)


@pytest.mark.parametrize("args", [(), ("dark_factory", "reify")], ids=["none", "two"])
def test_launcher_refuses_anything_but_one_project_id(fake_recorder, args):
    result, recorder = _run_launcher(fake_recorder, *args)

    assert result.returncode == 2, _diag(result)
    assert "usage" in result.stderr.lower(), _diag(result)
    assert recorder.calls() == []
