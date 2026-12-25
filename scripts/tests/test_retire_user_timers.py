"""Tests for scripts/retire-user-timers.sh -- the idempotent retirement of
user timers whose jobs recurrence chains now run (task 4681).

The fake `systemctl` is scripts/tests/conftest.py::fake_timer_systemctl, first
on PATH; XDG_CONFIG_HOME points the unit dir into tmp_path, so no row touches
the host's ~/.config/systemd/user.
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).resolve().parents[1] / "retire-user-timers.sh"

_RETIRE_ARGS = (
    "--timer", "A.timer",
    "--timer", "B@x.timer",
    "--unit-file", "A.timer",
    "--unit-file", "A.service",
    "--unit-file", "B@.timer",
)


@pytest.fixture
def unit_dir(tmp_path) -> Path:
    path = tmp_path / "systemd" / "user"
    path.mkdir(parents=True)
    for name in ("A.timer", "A.service", "B@.timer", "keep.timer"):
        (path / name).write_text(f"# {name}\n")
    return path


def _run(fake_timer_systemctl, tmp_path, *args: str, extra_env: dict[str, str] | None = None):
    env = {
        **os.environ,
        "PATH": f"{fake_timer_systemctl.bin_dir}{os.pathsep}{os.environ['PATH']}",
        "XDG_CONFIG_HOME": str(tmp_path),
        **(extra_env or {}),
    }
    return subprocess.run(
        [str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=30,
    )


def _diag(result) -> str:
    return f"rc={result.returncode} stdout={result.stdout!r} stderr={result.stderr!r}"


def test_script_is_executable():
    assert os.access(SCRIPT, os.X_OK), f"{SCRIPT} is not executable; run: chmod +x {SCRIPT}"


def test_retires_each_timer_and_unit_file_then_verifies_the_end_state(
    fake_timer_systemctl, tmp_path, unit_dir
):
    fake_timer_systemctl.reset(enabled_timers=("A.timer", "B@x.timer"))

    result = _run(fake_timer_systemctl, tmp_path, *_RETIRE_ARGS)

    assert result.returncode == 0, _diag(result)
    calls = fake_timer_systemctl.calls()
    assert ["disable", "--now", "A.timer"] in calls
    assert ["disable", "--now", "B@x.timer"] in calls
    assert ["daemon-reload"] in calls
    assert calls[-1] == ["list-timers", "--all"]
    assert sorted(p.name for p in unit_dir.iterdir()) == ["keep.timer"]


def test_a_second_run_is_a_no_op_that_still_succeeds(fake_timer_systemctl, tmp_path, unit_dir):
    fake_timer_systemctl.reset(enabled_timers=("A.timer", "B@x.timer"))
    first = _run(fake_timer_systemctl, tmp_path, *_RETIRE_ARGS)
    assert first.returncode == 0, _diag(first)

    second = _run(fake_timer_systemctl, tmp_path, *_RETIRE_ARGS)

    assert second.returncode == 0, _diag(second)
    assert "disable --now A.timer: rc=1" in second.stdout, _diag(second)
    assert "disable --now B@x.timer: rc=1" in second.stdout, _diag(second)
    assert sorted(p.name for p in unit_dir.iterdir()) == ["keep.timer"]


@pytest.mark.parametrize(
    ("fault", "verb"),
    [
        ("FAKE_SYSTEMCTL_FAIL_DAEMON_RELOAD", "daemon-reload"),
        ("FAKE_SYSTEMCTL_FAIL_LIST_TIMERS", "list-timers"),
    ],
    ids=["daemon-reload-fails", "list-timers-fails"],
)
def test_a_failed_reload_or_listing_fails_the_run(
    fake_timer_systemctl, tmp_path, unit_dir, fault, verb
):
    fake_timer_systemctl.reset(enabled_timers=("A.timer",))

    result = _run(
        fake_timer_systemctl, tmp_path, "--timer", "A.timer", "--unit-file", "A.timer",
        extra_env={fault: "1"},
    )

    assert result.returncode == 1, _diag(result)
    assert any(
        line.startswith("retire-user-timers.sh: ERROR") and verb in line
        for line in result.stderr.splitlines()
    ), _diag(result)
    assert "retired" not in result.stdout, _diag(result)


def test_a_timer_that_survives_its_disable_fails_the_run(fake_timer_systemctl, tmp_path, unit_dir):
    fake_timer_systemctl.reset(enabled_timers=("A.timer",))

    result = _run(
        fake_timer_systemctl, tmp_path, "--timer", "A.timer", "--unit-file", "A.timer",
        extra_env={"FAKE_SYSTEMCTL_IGNORE_DISABLE": "1"},
    )

    assert result.returncode == 1, _diag(result)
    assert any(
        "still listed" in line and "A.timer" in line for line in result.stderr.splitlines()
    ), _diag(result)


@pytest.mark.parametrize("bad_name", ["../evil", "a/b"])
def test_a_unit_file_that_is_not_a_basename_is_refused_before_anything_runs(
    fake_timer_systemctl, tmp_path, unit_dir, bad_name
):
    outside = unit_dir.parent / "evil"
    outside.write_text("# outside the unit dir\n")
    fake_timer_systemctl.reset(enabled_timers=("A.timer",))

    result = _run(
        fake_timer_systemctl, tmp_path,
        "--timer", "A.timer", "--unit-file", "A.timer", "--unit-file", bad_name,
    )

    assert result.returncode == 2, _diag(result)
    assert fake_timer_systemctl.calls() == []
    assert outside.exists()
    assert (unit_dir / "A.timer").exists()


@pytest.mark.parametrize(
    "args",
    [(), ("--bogus", "x"), ("--timer",), ("--unit-file",)],
    ids=["no-arguments", "unknown-flag", "timer-without-value", "unit-file-without-value"],
)
def test_malformed_arguments_exit_2_with_a_usage_line(fake_timer_systemctl, tmp_path, args):
    result = _run(fake_timer_systemctl, tmp_path, *args)

    assert result.returncode == 2, _diag(result)
    assert "usage" in result.stderr.lower(), _diag(result)
    assert fake_timer_systemctl.calls() == []
