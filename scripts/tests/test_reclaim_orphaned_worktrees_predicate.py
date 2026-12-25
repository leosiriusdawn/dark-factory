"""Tests for scripts/reclaim-orphaned-worktrees-predicate.sh -- the gate each
link of the orphaned-worktree-reclaim recurrence chain runs (task 4681).

The predicate execs scripts/reclaim-orphaned-worktrees.sh with --predicate, so
it reads the fleet's roots exactly as the wrapper does. An autouse fixture
(scripts/tests/conftest.py::fake_fused_memory_unit) answers the wrapper's
`systemctl show` with a unit declaring two roots, so no row reads the host's
unit. The RECLAIM_ORPHANED_WT_CMD seam rows record the argv and env the sweep
receives; the end-to-end rows run the real reclaim script under python3.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest
from fused_memory_unit_environment import unit_environment_line

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

PREDICATE = Path(__file__).parent.parent / "reclaim-orphaned-worktrees-predicate.sh"
RECLAIM_SCRIPT = PREDICATE.parent / "reclaim_orphaned_worktrees.py"

_ROOTS_VAR = "DASHBOARD_KNOWN_PROJECT_ROOTS"
_UNIT_ROOTS = "/srv/a,/srv/b"


@pytest.fixture(autouse=True)
def fake_unit(fake_fused_memory_unit):
    fake_fused_memory_unit(unit_environment_line(f"{_ROOTS_VAR}={_UNIT_ROOTS}"))


def _run_predicate(*args: str, env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(PREDICATE), *args], env=env, capture_output=True, text=True, timeout=120,
    )


def _env_without_seam() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if key != "RECLAIM_ORPHANED_WT_CMD"}


def _run_with_recorder(fake_recorder, *args: str, exit_code: int = 0):
    recorder = fake_recorder("fake-reclaim-recorder", exit_code=exit_code)
    env = _env_without_seam()
    env["PATH"] = f"{recorder.bin_dir}{os.pathsep}{env['PATH']}"
    env["RECLAIM_ORPHANED_WT_CMD"] = "fake-reclaim-recorder"
    return _run_predicate(*args, env=env), recorder


def _diag(result) -> str:
    return f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}"


def _summary(result) -> dict:
    return json.loads(result.stdout.splitlines()[-1])


def test_predicate_is_executable():
    assert os.access(PREDICATE, os.X_OK), f"{PREDICATE} is not executable; run: chmod +x {PREDICATE}"


def test_predicate_runs_the_reclaim_through_the_wrapper_with_predicate_first(fake_recorder):
    result, recorder = _run_with_recorder(fake_recorder, "--check", "--min-age-hours", "72")

    assert result.returncode == 0, _diag(result)
    (argv,) = recorder.calls()
    assert Path(argv[0]).resolve() == RECLAIM_SCRIPT.resolve()
    assert argv[1:] == ["--predicate", "--check", "--min-age-hours", "72"]
    assert recorder.envs()[0][_ROOTS_VAR] == _UNIT_ROOTS


@pytest.mark.parametrize("exit_code", [0, 1])
def test_predicate_exits_with_the_reclaim_exit_status(fake_recorder, exit_code):
    result, _recorder = _run_with_recorder(fake_recorder, exit_code=exit_code)

    assert result.returncode == exit_code, _diag(result)


def test_predicate_fails_on_a_root_that_is_not_a_git_checkout(tmp_path):
    not_a_repo = tmp_path / "plain"
    not_a_repo.mkdir()

    result = _run_predicate("--repo", str(not_a_repo), env=_env_without_seam())

    assert result.returncode == 1, _diag(result)
    summary = _summary(result)
    assert summary["clean"] is False
    assert summary["refused_roots"] == [str(not_a_repo)]


def test_predicate_passes_on_a_checkout_with_no_parkings(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    for args in (
        ["init", "-q", "-b", "main"],
        ["-c", "user.email=t@example.com", "-c", "user.name=T",
         "commit", "-q", "--allow-empty", "--no-verify", "-m", "initial"],
    ):
        subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, timeout=30)

    result = _run_predicate("--repo", str(repo), env=_env_without_seam())

    assert result.returncode == 0, _diag(result)
    summary = _summary(result)
    assert summary["clean"] is True
    assert summary["roots"] == 1
