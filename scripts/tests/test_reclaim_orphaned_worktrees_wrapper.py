"""Tests for scripts/reclaim-orphaned-worktrees.sh -- the nightly reclaim of
.worktrees-orphaned/ parkings across every known project root (task 2980,
S24 eta).

The wrapper reads the fleet's roots from the installed fused-memory.service
through scripts/lib/known_project_roots.sh, then execs the stdlib-only reclaim
script that sits beside it. An autouse fixture puts a fake `systemctl` first
on PATH. Its `show` answer is an Environment line from
scripts/tests/fused_memory_unit_environment.py::unit_environment_line, and the
fixture deletes any inherited DASHBOARD_KNOWN_PROJECT_ROOTS, so no row reads
the host's unit. The RECLAIM_ORPHANED_WT_CMD seam points at a
`scripts/tests/conftest.py::fake_recorder`, whose envs() show which roots the
sweep received.
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
from fused_memory_unit_environment import unit_environment_line

pytestmark = pytest.mark.medium

WRAPPER = Path(__file__).parent.parent / "reclaim-orphaned-worktrees.sh"
RECLAIM_SCRIPT = WRAPPER.parent / "reclaim_orphaned_worktrees.py"

_ROOTS_VAR = "DASHBOARD_KNOWN_PROJECT_ROOTS"
_UNIT_ROOTS = "/srv/a,/srv/b"


@pytest.fixture(autouse=True)
def fake_unit(tmp_path, monkeypatch, fake_recorder):
    """A fake `systemctl` first on PATH, its unit declaring two roots; returns its installer.

    _run_wrapper copies os.environ, so every row inherits the fake and none
    reaches the host's real systemctl. A row calls the installer with another
    Environment line; re-installing starts a fresh call log.
    """
    bin_dir = tmp_path / "systemctl-bin"

    def _install(environment_line: str = unit_environment_line(f"{_ROOTS_VAR}={_UNIT_ROOTS}")):
        return fake_recorder(
            "systemctl", bin_dir=bin_dir, exit_code=1,
            replies={"show": {"stdout": environment_line, "exit_code": 0}},
        )

    _install()
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.delenv(_ROOTS_VAR, raising=False)
    return _install


def _run_wrapper(fake_recorder, *args, exit_code=0, extra_env=None):
    """Run the wrapper with *args*, its reclaim command replaced by a fake recorder."""
    recorder = fake_recorder("fake-reclaim-recorder", exit_code=exit_code)

    env = dict(os.environ)
    env["PATH"] = f"{recorder.bin_dir}{os.pathsep}{env['PATH']}"
    env["RECLAIM_ORPHANED_WT_CMD"] = "fake-reclaim-recorder"
    if extra_env:
        env.update(extra_env)

    result = subprocess.run(
        ["bash", str(WRAPPER), *args],
        env=env, capture_output=True, text=True, timeout=30,
    )
    return result, recorder


def _diag(result) -> str:
    return f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}"


def test_wrapper_is_executable():
    assert os.access(WRAPPER, os.X_OK), (
        f"Expected {WRAPPER} to be executable (os.X_OK); it is not. "
        f"Run: chmod +x {WRAPPER}"
    )


def test_wrapper_sweeps_every_root_the_fused_memory_unit_declares(fake_recorder):
    result, recorder = _run_wrapper(fake_recorder)

    assert result.returncode == 0, _diag(result)
    calls = recorder.calls()
    assert len(calls) == 1, f"calls={calls!r}"
    (argv,) = calls
    assert len(argv) == 1, f"argv={argv!r}"
    assert Path(argv[0]).resolve() == RECLAIM_SCRIPT.resolve()
    assert "--repo" not in argv
    assert recorder.envs()[0][_ROOTS_VAR] == _UNIT_ROOTS


def test_wrapper_passes_arguments_through(fake_recorder):
    result, recorder = _run_wrapper(fake_recorder, "--repo", "/x", "--check")

    assert result.returncode == 0, _diag(result)
    (argv,) = recorder.calls()
    assert Path(argv[0]).resolve() == RECLAIM_SCRIPT.resolve()
    assert argv[1:] == ["--repo", "/x", "--check"]


def test_wrapper_still_sweeps_when_the_unit_declares_no_roots(fake_recorder, fake_unit):
    fake_unit(unit_environment_line())

    result, recorder = _run_wrapper(fake_recorder)

    assert result.returncode == 0, _diag(result)
    assert len(recorder.calls()) == 1, f"calls={recorder.calls()!r}"
    assert _ROOTS_VAR not in recorder.envs()[0]
    assert f"could not read {_ROOTS_VAR}" in result.stderr, _diag(result)


def test_wrapper_ignores_a_REPO_variable(fake_recorder):
    result, recorder = _run_wrapper(fake_recorder, extra_env={"REPO": "/somewhere"})

    assert result.returncode == 0, _diag(result)
    (argv,) = recorder.calls()
    assert "--repo" not in argv, f"argv={argv!r}"
    assert "/somewhere" not in argv, f"argv={argv!r}"


def test_wrapper_propagates_nonzero_exit(fake_recorder):
    result, _recorder = _run_wrapper(fake_recorder, exit_code=9)

    assert result.returncode != 0, (
        f"Expected a non-zero wrapper exit when the reclaim command fails; {_diag(result)}"
    )
