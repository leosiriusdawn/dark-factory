"""A stand-in for `systemctl --user`, for installer tests in a scratch HOME.

It really runs a service: `start` and `restart` read the unit file the
installer wrote under $HOME/.config/systemd/user, apply its Environment= and
EnvironmentFile= lines, and spawn its one-line ExecStart= in a new session.
Every invocation's argv, a service's pid and output, and a marker for each
enabled unit are kept under $FAKE_SYSTEMD_STATE, laid out by
fake_user_systemctl_state.py.
A service counts as running until every thread of its process has exited, as
systemd's stop waits for the unit's cgroup to empty. A stop waits at most the
unit's TimeoutStopSec=; one that runs out fails, saying what each remaining
thread is doing.
A timer is active exactly when it is enabled.
"""
from __future__ import annotations

import contextlib
import json
import os
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path

from shared.testing_own_time import state_letter

# Sibling import that survives `python -I`, which leaves this directory off sys.path.
sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    from fake_user_systemctl_state import calls_log, enabled_marker, log_file, pid_file, unit_pid
finally:
    del sys.path[0]

STATE = Path(os.environ["FAKE_SYSTEMD_STATE"])
UNIT_DIR = Path(os.environ["HOME"]) / ".config" / "systemd" / "user"
EXITED_STATES = {"Z", "X"}
UNKNOWN = "?"
SYSTEMD_DEFAULT_STOP_TIMEOUT_SECS = 90.0


def task_state(stat: Path) -> str:
    """The state letter in one /proc stat file; X once the task has gone."""
    try:
        return state_letter(stat.read_text())
    except OSError:
        return "X"


def running_threads(pid: int) -> list[Path]:
    """The /proc/<pid>/task entry of each thread that has not exited; none once the process has gone."""
    try:
        tasks = list(Path(f"/proc/{pid}/task").iterdir())
    except OSError:
        return []
    return [task for task in tasks if task_state(task / "stat") not in EXITED_STATES]


def read_or_unknown(proc_file: Path) -> str:
    """The text of one /proc file; ? when its thread has gone or it holds nothing."""
    try:
        return proc_file.read_text().strip() or UNKNOWN
    except OSError:
        return UNKNOWN


def thread_report(task: Path) -> str:
    """What one thread is doing: its state, the kernel function it waits in (0 if none), its CPU time."""
    on_cpu_ns = read_or_unknown(task / "schedstat").split()[0]
    on_cpu_secs = UNKNOWN if on_cpu_ns == UNKNOWN else f"{int(on_cpu_ns) / 1e9:.3f}"
    return (
        f"  tid={task.name} state={task_state(task / 'stat')}"
        f" wchan={read_or_unknown(task / 'wchan')} on_cpu_secs={on_cpu_secs}"
    )


def live_pid(unit: str) -> int:
    """The unit's pid while any thread of its process still runs, else 0."""
    try:
        pid = unit_pid(STATE, unit)
    except (OSError, ValueError):
        return 0
    return pid if running_threads(pid) else 0


def is_enabled(unit: str) -> bool:
    return enabled_marker(STATE, unit).exists()


def unit_settings(unit: str) -> list[tuple[str, str]]:
    """The unit file's key=value lines, in file order."""
    lines = (UNIT_DIR / unit).read_text().splitlines()
    return [(key, value) for key, sep, value in (line.partition("=") for line in lines) if sep]


def stop_timeout_secs(unit: str) -> float:
    """The unit's TimeoutStopSec=, a plain number of seconds; systemd's default if unset or the file is gone."""
    try:
        settings = dict(unit_settings(unit))
    except FileNotFoundError:
        return SYSTEMD_DEFAULT_STOP_TIMEOUT_SECS
    return float(settings.get("TimeoutStopSec", SYSTEMD_DEFAULT_STOP_TIMEOUT_SECS))


def stop(unit: str) -> bool:
    """SIGKILL the unit's process group; True once every thread of it has exited."""
    pid = live_pid(unit)
    if not pid:
        return True
    timeout_secs = stop_timeout_secs(unit)
    with contextlib.suppress(ProcessLookupError):
        os.killpg(pid, signal.SIGKILL)
    deadline = time.monotonic() + timeout_secs
    while running_threads(pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    remaining = running_threads(pid)
    if remaining:
        print(
            f"fake systemctl: {unit} (pid {pid}) still running"
            f" {timeout_secs:g}s after SIGKILL",
            *map(thread_report, remaining),
            sep="\n",
            file=sys.stderr,
        )
    return not remaining


def start(unit: str) -> int:
    if not unit.endswith(".service") or live_pid(unit):
        return 0
    env = dict(os.environ)
    command: list[str] = []
    for key, value in unit_settings(unit):
        if key == "Environment":
            name, _, setting = value.partition("=")
            env[name] = setting
        elif key == "EnvironmentFile":
            for env_line in Path(value.lstrip("-")).read_text().splitlines():
                name, sep, setting = env_line.partition("=")
                if sep:
                    env[name] = setting
        elif key == "ExecStart":
            command = shlex.split(value)
    if not command:
        print(f"{unit} has no ExecStart=", file=sys.stderr)
        return 1
    with log_file(STATE, unit).open("ab") as out:
        proc = subprocess.Popen(
            command,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    pid_file(STATE, unit).write_text(str(proc.pid))
    return 0


def enable(units: list[str], now: bool) -> int:
    for unit in units:
        if not (UNIT_DIR / unit).is_file():
            print(f"Unit file {unit} does not exist.", file=sys.stderr)
            return 1
        enabled_marker(STATE, unit).touch()
        if now and start(unit):
            return 1
    return 0


def report(answer: bool, yes: str, no: str, quiet: bool) -> int:
    if not quiet:
        print(yes if answer else no)
    return 0 if answer else 3


def show(rest: list[str]) -> int:
    prop = rest[rest.index("-p") + 1]
    unit = [arg for arg in rest if not arg.startswith("-") and arg != prop][-1]
    if prop != "MainPID":
        print(f"fake systemctl: unsupported property {prop}", file=sys.stderr)
        return 1
    print(live_pid(unit))
    return 0


def main(argv: list[str]) -> int:
    STATE.mkdir(parents=True, exist_ok=True)
    with calls_log(STATE).open("a") as log:
        log.write(json.dumps(argv) + "\n")
    if argv[:1] != ["--user"]:
        print("fake systemctl: only --user is supported", file=sys.stderr)
        return 1
    command, rest = argv[1], argv[2:]
    units = [arg for arg in rest if not arg.startswith("-")]
    quiet = "--quiet" in rest or "-q" in rest
    if command == "daemon-reload":
        return 0
    if command == "enable":
        return enable(units, now="--now" in rest)
    if command == "start":
        return max((start(unit) for unit in units), default=0)
    if command == "restart":
        if not all([stop(unit) for unit in units]):
            return 1
        return max((start(unit) for unit in units), default=0)
    if command == "stop":
        return 0 if all([stop(unit) for unit in units]) else 1
    if command == "is-active":
        unit = units[-1]
        active = live_pid(unit) > 0 if unit.endswith(".service") else is_enabled(unit)
        return report(active, "active", "inactive", quiet)
    if command == "is-enabled":
        return report(is_enabled(units[-1]), "enabled", "disabled", quiet)
    if command == "show":
        return show(rest)
    print(f"fake systemctl: unsupported command {command}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
