"""Tests for restart-all-orchestrators.sh's `--drain` merge-drain gate
(task 2397, γ of the orchestrator fleet-redeploy PRD).

Drives the script via subprocess against a fake `systemctl` shimmed onto
PATH -- adapted from test_restart_orchestrator.py's single-unit harness,
EXTENDED with `list-units` support and per-unit state so the gate's
per-unit poll loop can be exercised offline. drain_check.py itself is
NOT mocked -- it runs for real against heartbeat JSON files the tests
write directly into a tmp fleet dir (ORCH_FLEET_DIR).
"""
from __future__ import annotations

import contextlib
import dataclasses
import functools
import inspect
import itertools
import json
import math
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

import pytest
from shared.fleet_coordination import Tier
from shared.testing_fleet_lease import hold_sweep_lock, write_lease_body
from shared.testing_own_time import ProcessTreeOwnTimeClock
from shared.testing_script_virtual_clock import VirtualClock, install_virtual_clock

# The repo-wide deploy-clock guard's OWN snapshot/compare (task 3797), reused
# rather than re-implemented here: two copies of the same "(bytes, mtime_ns) or
# absent" comparison would drift the moment the guard tightens what it looks at.
# Importable because conftest.py appends REPO_ROOT to sys.path for this
# directory. Functions only -- importing one of that module's FIXTURES into a
# test module would bind a module-scoped copy that shadows the conftest's.
from df_pytest_isolation import (
    PIPE_CLOSING_LEAKER_SRC,
    WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS,
    assert_synthetic_units,
    deploy_clock_snapshot,
    deploy_clock_violation_reason,
    fleet_dir_redirect_violation_reason,
    load_scaled_grace,
    read_drain_poll_trace,
    read_leaked_pid,
    run_in_new_session,
    run_in_new_session_until,
    run_in_new_session_while_progressing,
    synthetic_unit,
    wait_pid_gone,
    wait_proof_grace_secs,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).parent.parent / "restart-all-orchestrators.sh"
# SYNTHETIC, not the real `orchestrator-reify.service` this used to be (task
# 3799). The fake systemctl shadows the real one only for as long as its tmpdir
# sits on PATH; an orphaned poll loop that outlives it -- 27.8h in the worst
# case measured for task 3798 -- resolves /usr/bin/systemctl and restarts
# whatever name it was handed. `reify` still names what the fixture stands in
# for, so the tests below keep reading as being about the reify orchestrator.
UNIT_R = synthetic_unit("reify")

FAKE_SYSTEMCTL_SRC = '''#!/usr/bin/env python3
"""Fake `systemctl` for testing restart-all-orchestrators.sh.

Extends test_restart_orchestrator.py's single-unit fake with `list-units`
support and PER-UNIT state. State shape:
    {
      "running_units": [<unit>, ...],
      "units": {<unit>: {"MainPID": int, "ActiveState": str,
                          "ActiveEnterTimestamp": str,
                          "ActiveEnterTimestampMonotonic": int,
                          "scenario": "fresh"|"stale"|"delayed-fresh",
                          "fresh_after": int, "restarted": bool,
                          "post_restart_shows": int,
                          "InvocationID": str}},
      "calls": [...],
    }
`list-units` prints one line per entry in running_units (first
whitespace-delimited field is the unit name, matching the real script's
`awk '{print $1}'` parse). `show -p FIELDS UNIT` and `restart UNIT`
operate on state["units"][UNIT]; a unit with no configured scenario
defaults to "stale" (restart is a no-op, mirroring the single-unit fake's
default). Scenario "delayed-fresh" (task 2967) reports stale for the
first `fresh_after` post-restart `show` calls, then flips fresh --
mirroring tests/scripts/test_restart_all_orchestrators.py's bash
"delayed-fresh" fake's semantics, but keyed by per-unit state
(`restarted`, `post_restart_shows`, `fresh_after`) rather than an env var,
since this fake is already per-unit-state-based.

`show -p InvocationID --value UNIT` (task 5371) prints the unit's
"InvocationID" state key (default: 32 zeros) bare, as the real systemctl
does under --value: the sweep reads it to address its drain request.

CONCURRENCY (task 7314): the sweep runs gate and restart jobs at once, so
every load -> mutate -> save holds an exclusive flock on STATE_PATH.lock;
the save stays an atomic os.replace, so lock-free readers see a whole state.
`restart UNIT` records an OVERLAP LEDGER: state["restarts_in_flight"] and
state["restart_events"], a {"event": "begin"|"end", "unit", "in_flight"}
entry as each restart starts and ends (in_flight counted after the change).
Optional per-unit keys make an overlap deterministic:
    "restart_barrier": N   hold the restart until N restarts are in flight,
                           or until "restart_barrier_timeout_secs" (default
                           20) passes;
    "restart_hold_until_line": [PATH, LINE]
                           then hold it until LINE is a whole line of the
                           file PATH, or until that same timeout passes;
    "restart_hold_secs": S then hold it S more seconds.
A unit with none of these keys restarts at once, as before. Both waits are Python's
time.sleep, never the PATH `sleep` a virtual clock shadows.
"""
import contextlib
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import time

STATE_PATH = os.environ["FAKE_SYSTEMCTL_STATE"]
BARRIER_POLL_SECS = 0.05


def _load():
    with open(STATE_PATH) as f:
        return json.load(f)


@contextlib.contextmanager
def _state_lock():
    with open(f"{STATE_PATH}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


@contextlib.contextmanager
def _locked_state():
    """The state, loaded under the lock and saved before it is dropped."""
    with _state_lock():
        state = _load()
        yield state
        _save(state)


def _save(state):
    fd, tmp_name = tempfile.mkstemp(dir=os.path.dirname(STATE_PATH) or ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(state, f)
        os.replace(tmp_name, STATE_PATH)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _sweep_lock_held(lease_path):
    """Whether the orchestrator-fleet sweep lock is held right now.

    `flock -n` opens the lock file afresh, so it conflicts with the sweep's own
    fd 9 even though this fake inherited that descriptor: exit 1 means held.
    """
    if not lease_path:
        return None
    lock = f"{lease_path}.orchestrator-fleet.sweep.lock"
    if not os.path.exists(lock):
        return False
    return subprocess.run(["flock", "-n", lock, "true"]).returncode == 1


def _observe_lease(args):
    """Snapshot the in-flight fleet-redeploy lease as of THIS call (task 4755).

    This fake is the only vantage point a test has on the lease while it is
    actually held: it runs as a descendant of restart-all-orchestrators.sh,
    mid-sweep, whereas the test process only ever sees the before and after.

    `pid_cmdline` is what turns "pid is a plausible integer" into "pid is the
    sweep's own": the lease names a pid, and the process wearing that pid
    right now is read straight out of /proc. Resolved HERE rather than in the
    test because the pid is only guaranteed to still be running while the
    sweep that recorded it is mid-flight.
    """
    lease_path = os.environ.get("ORCH_FLEET_LEASE", "")
    obs = {
        "args": args,
        "observed_at": time.time(),
        "lease": None,
        "lease_body": None,
        "pid_cmdline": None,
        "sweep_lock_held": _sweep_lock_held(lease_path),
    }
    try:
        with open(lease_path) as f:
            obs["lease_body"] = json.load(f)
    except (OSError, ValueError):
        return obs
    body = obs["lease_body"]
    tiers = body.get("tiers") if isinstance(body, dict) else None
    obs["lease"] = tiers.get("orchestrator-fleet") if isinstance(tiers, dict) else None
    pid = obs["lease"].get("pid") if isinstance(obs["lease"], dict) else None
    if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                raw = f.read()
        except OSError:
            return obs
        obs["pid_cmdline"] = raw.replace(b"\\x00", b" ").decode(errors="replace").strip()
    return obs


def _observe_drain_requests():
    """Snapshot every drain request in the fleet dir as of THIS call (task 5371).

    The same vantage point as _observe_lease: this fake runs mid-sweep, so it
    is the only place a test can see which requests the sweep holds at the
    moment each unit is restarted. {filename: parsed body (None if unparseable)}.
    """
    fleet_dir = os.environ.get("ORCH_FLEET_DIR", "")
    seen = {}
    try:
        names = sorted(os.listdir(fleet_dir))
    except OSError:
        return seen
    for name in names:
        if not name.endswith(".drain.json"):
            continue
        try:
            with open(os.path.join(fleet_dir, name)) as f:
                seen[name] = json.load(f)
        except (OSError, ValueError):
            seen[name] = None
    return seen


def _record_call(state, argv, args):
    state.setdefault("calls", []).append(argv[1:])
    state.setdefault("lease_observations", []).append(_observe_lease(args))
    state.setdefault("drain_request_observations", []).append(
        {"args": args, "requests": _observe_drain_requests()}
    )


def _restart_event(state, event, unit, delta):
    state["restarts_in_flight"] = state.get("restarts_in_flight", 0) + delta
    state.setdefault("restart_events", []).append(
        {"event": event, "unit": unit, "in_flight": state["restarts_in_flight"]}
    )


def _await_restart_barrier(barrier, timeout_secs):
    deadline = time.monotonic() + timeout_secs
    while time.monotonic() < deadline:
        with _state_lock():
            if _load().get("restarts_in_flight", 0) >= barrier:
                return
        time.sleep(BARRIER_POLL_SECS)


def _await_line(path, line, timeout_secs):
    deadline = time.monotonic() + timeout_secs
    while time.monotonic() < deadline:
        with contextlib.suppress(OSError), open(path) as f:
            if line in f.read().splitlines():
                return
        time.sleep(BARRIER_POLL_SECS)


def _restart(argv, args, unit):
    with _locked_state() as state:
        _record_call(state, argv, args)
        ustate = state.setdefault("units", {}).setdefault(unit, {})
        barrier = ustate.get("restart_barrier")
        barrier_timeout_secs = ustate.get("restart_barrier_timeout_secs", 20)
        hold_until_line = ustate.get("restart_hold_until_line")
        hold_secs = ustate.get("restart_hold_secs", 0)
        _restart_event(state, "begin", unit, +1)
    if barrier:
        _await_restart_barrier(barrier, barrier_timeout_secs)
    if hold_until_line:
        _await_line(*hold_until_line, barrier_timeout_secs)
    time.sleep(hold_secs)
    with _locked_state() as state:
        ustate = state.setdefault("units", {}).setdefault(unit, {})
        scenario = ustate.get("scenario", "stale")
        if scenario == "fresh":
            ustate["MainPID"] = ustate.get("MainPID", 1000) + 1
            ustate["ActiveState"] = "active"
            ustate["ActiveEnterTimestampMonotonic"] = (
                ustate.get("ActiveEnterTimestampMonotonic", 0) + 5_000_000
            )
            ustate["ActiveEnterTimestamp"] = "restarted"
        elif scenario == "delayed-fresh":
            ustate["restarted"] = True
            ustate["post_restart_shows"] = 0
        _restart_event(state, "end", unit, -1)
    return 0


def main(argv):
    args = [a for a in argv[1:] if a != "--user"]
    if not args:
        return 1
    verb, rest = args[0], args[1:]

    if verb == "restart":
        return _restart(argv, args, rest[0] if rest else "")

    with _locked_state() as state:
        _record_call(state, argv, args)
        return _answer(state, verb, rest)


def _answer(state, verb, rest):
    if verb == "list-units":
        for unit in state.get("running_units", []):
            print(f"{unit} loaded active running Orchestrator")
        return 0

    if verb == "show":
        fields = None
        unit = None
        value_only = False
        i = 0
        while i < len(rest):
            tok = rest[i]
            if tok == "-p":
                fields = rest[i + 1]
                i += 2
            elif tok == "--value":
                value_only = True
                i += 1
            elif tok.startswith("--property="):
                fields = tok.split("=", 1)[1]
                i += 1
            elif tok.startswith("-"):
                i += 1
            else:
                unit = tok
                i += 1
        ustate = state.get("units", {}).get(unit, {})
        if ustate.get("scenario") == "delayed-fresh" and ustate.get("restarted"):
            ustate["post_restart_shows"] = ustate.get("post_restart_shows", 0) + 1
            if ustate["post_restart_shows"] > ustate.get("fresh_after", 0):
                ustate["MainPID"] = ustate.get("MainPID", 1000) + 1
                ustate["ActiveState"] = "active"
                ustate["ActiveEnterTimestampMonotonic"] = (
                    ustate.get("ActiveEnterTimestampMonotonic", 0) + 5_000_000
                )
                ustate["ActiveEnterTimestamp"] = "restarted"
        current = {
            "MainPID": str(ustate.get("MainPID", 0)),
            "ActiveState": ustate.get("ActiveState", "active"),
            "ActiveEnterTimestamp": ustate.get("ActiveEnterTimestamp", "baseline"),
            "ActiveEnterTimestampMonotonic": str(ustate.get("ActiveEnterTimestampMonotonic", 0)),
            "InvocationID": ustate.get("InvocationID", "0" * 32),
        }
        keys = fields.split(",") if fields else list(current.keys())
        for k in keys:
            print(current.get(k, "") if value_only else f"{k}={current.get(k, '')}")
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
'''


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_fake_systemctl(tmp_path, *, running_units, units=None):
    """Write a fake multi-unit `systemctl` into <tmp_path>/bin/.

    Returns (bin_dir, state_path).

    Every unit name handed in must be SYNTHETIC (task 3799). This is the
    PATH-shimming seam -- the point where a name starts being answerable by a
    fake that only shadows `systemctl` while its tmpdir lives -- so checking it
    here covers every caller, including the ones nobody has written yet. See
    test_fake_systemctl_rejects_a_real_unit_name for the hazard.
    """
    assert_synthetic_units(
        [*running_units, *(units or {})],
        where="scripts/tests/test_restart_all_orchestrators.py::_make_fake_systemctl",
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "systemctl"
    fake.write_text(FAKE_SYSTEMCTL_SRC)
    fake.chmod(0o755)

    state_path = tmp_path / "systemctl_state.json"
    state_path.write_text(json.dumps({
        "running_units": list(running_units),
        "units": units or {},
        "calls": [],
    }))
    return bin_dir, state_path


def _install_fixed_epoch(bin_dir, epoch):
    """Shadow `date +%s` with a constant, delegating every other `date` call.

    The sweep stamps each drain request's requested_ts from `date +%s`, and a
    new-producer heartbeat must echo it back to be read as acknowledged. Fixing
    the clock lets a test write that heartbeat BEFORE the sweep starts, with no
    watcher racing the gate's first poll.
    """
    shim = bin_dir / "date"
    shim.write_text(
        '#!/bin/sh\n'
        f'if [ "$#" -eq 1 ] && [ "$1" = "+%s" ]; then echo {int(epoch)}; '
        'else exec /bin/date "$@"; fi\n'
    )
    shim.chmod(0o755)


def _install_spawn_latency(bin_dir, secs, *, until_first_poll_in=None):
    """Shadow `python3` with a shim that sleeps *secs*, logs the start, then
    execs the real one. With *secs* 0 it only logs: the count
    `_own_time_charging_each_start` charges for.

    bin_dir is first on the script's PATH, so this delays every interpreter
    start the sweep makes: the fake systemctl (`#!/usr/bin/env python3`) and
    `python3 drain_check.py` alike. It delegates rather than replaces, so
    drain_check.py still runs for real. The real interpreter and the real
    `sleep` are resolved here, before bin_dir is ever on PATH, so the shim
    cannot find itself, nor a virtual-clock `sleep` installed beside it.

    Given *until_first_poll_in*, a gate's poll ledger, only the starts made
    while that ledger is still empty are delayed and logged: those before the
    first poll.

    The fleet_coordination lease CLI (`python3 -m shared.fleet_coordination`)
    is never delayed nor logged. The sweep makes five such starts before its
    first systemctl call, and none of them is progress the stall probe can see,
    so starving them would report a correct sweep as stalled before it began.

    Each logged start appends one line to `_start_log(bin_dir)`: concurrent
    gates overlap their starts, so wall time alone cannot count them.
    """
    real = shutil.which("python3")
    if real is None:
        pytest.fail("no python3 on PATH to delegate the spawn-latency shim to")
    real_sleep = shutil.which("sleep")
    if real_sleep is None:
        pytest.fail("no sleep on PATH for the spawn-latency shim to delay with")
    start_log = shlex.quote(str(_start_log(bin_dir)))
    delay = f"{shlex.quote(real_sleep)} {secs} && echo >> {start_log}"
    if until_first_poll_in is not None:
        # Grouped: `[ -s t ] || sleep && echo` would still log an undelayed start.
        delay = f"[ -s {shlex.quote(str(until_first_poll_in))} ] || {{ {delay}; }}"
    shim = bin_dir / "python3"
    shim.write_text(
        '#!/bin/sh\n'
        f'[ "$1 $2" = "-m shared.fleet_coordination" ] || {{ {delay}; }}\n'
        f'exec {shlex.quote(real)} "$@"\n'
    )
    shim.chmod(0o755)


def _start_log(bin_dir):
    return bin_dir.parent / "python3-starts"


def _logged_starts(bin_dir) -> int:
    start_log = _start_log(bin_dir)
    return len(start_log.read_text().splitlines()) if start_log.exists() else 0


def _own_time_charging_each_start(
    starts: Callable[[], int], latency_secs: float,
) -> Callable[[int], Callable[[], float]]:
    """A stall_clock on which every interpreter start *starts* counts costs
    *latency_secs* more than the process tree's own time, as if it had slept."""

    def clock_for(pid: int) -> Callable[[], float]:
        own_time = ProcessTreeOwnTimeClock(pid)
        return lambda: own_time() + latency_secs * starts()

    return clock_for


def test_the_first_poll_spawn_latency_shim_logs_only_the_starts_it_delays(tmp_path):
    """Under until_first_poll_in, a start made once the poll ledger is
    non-empty is neither delayed nor logged, so `_logged_starts` counts
    exactly the delayed starts."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    trace = tmp_path / "trace"
    _install_spawn_latency(bin_dir, 0, until_first_poll_in=trace)
    shim = [str(bin_dir / "python3"), "-c", "pass"]

    subprocess.run(shim, check=True, timeout=30)
    assert _logged_starts(bin_dir) == 1
    trace.write_text(f"idle\t{UNIT_R}\n")
    subprocess.run(shim, check=True, timeout=30)
    assert _logged_starts(bin_dir) == 1, "an undelayed start was logged as delayed"


def _run_four_interpreter_starts(tmp_path, *, progress, then=""):
    """Run a child that starts python3 four times through the start log, then
    *then*. Each start is charged far more than the child can really spend, so
    only the charges can spend the stall bound. The child waits for the second
    progress read: the first one arms the bound, and a start made before it
    would be charged to nothing."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _install_spawn_latency(bin_dir, 0)
    armed = tmp_path / "armed"
    reads = itertools.count(1)

    def releasing_progress():
        if next(reads) == 2:
            armed.touch()
        return progress(bin_dir)

    return run_in_new_session_while_progressing(
        [
            "sh", "-c",
            'until [ -e "$1" ]; do sleep 0.01; done; '
            f"for start in 1 2 3 4; do python3 -c pass; done; {then}",
            "sh", str(armed),
        ],
        progress=releasing_progress,
        stall_timeout=10_000,
        stall_clock=_own_time_charging_each_start(lambda: _logged_starts(bin_dir), 3_000),
        env={**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"},
    )


def test_interpreter_starts_alone_spend_the_charged_stall_bound(tmp_path):
    """A child that never progresses is stopped by its starts' charges; were
    they not charged, it would sleep on and exit instead."""
    with pytest.raises(subprocess.TimeoutExpired):
        _run_four_interpreter_starts(tmp_path, progress=lambda _: None, then="sleep 30")


def test_charged_interpreter_starts_never_stall_a_child_that_keeps_progressing(tmp_path):
    result = _run_four_interpreter_starts(tmp_path, progress=_logged_starts)

    assert result.returncode == 0, result.stderr
    assert _logged_starts(tmp_path / "bin") == 4, "fewer charged starts would not outlast the bound"


def _assert_genuinely_starved(*, sweep_secs, starts, latency_secs, latency_name, whole_run_bound_secs):
    """Fail unless a starved sweep proves something: `_install_spawn_latency`
    really delayed each of its *starts* interpreter starts, and their sleeps
    alone outlast *whole_run_bound_secs*, so a whole-run bound of that size
    would have killed the sweep the stall bound let complete."""
    assert sweep_secs >= starts * latency_secs, (
        f"the sweep made {starts} interpreter starts (fake systemctl calls plus drain_check.py "
        f"polls) in {sweep_secs:.2f}s, under {latency_secs}s each: the latency shim did not "
        "delay them, so this test is not starved and proves nothing"
    )
    assert starts * latency_secs > whole_run_bound_secs, (
        f"{starts} starved interpreter starts sleep only {starts * latency_secs}s in all, "
        f"inside {whole_run_bound_secs}s, so a whole-run bound of that size would not have "
        f"killed this sweep either and this guard proves nothing; raise {latency_name}"
    )


def _write_heartbeat(fleet_dir, unit, **overrides):
    """Write <fleet_dir>/<unit>.json, replacing it ATOMICALLY.

    Written to a sibling tempfile in the same directory and moved into place
    with `os.replace`, mirroring the script's own `stamp_fleet_deploy_clock`
    mktemp + `mv -f` idiom -- rather than `Path.write_text`, which truncates
    the target file before writing its new content. That truncate-then-write
    window is a torn read for any concurrent reader: this function is also
    called from the `_rewrites_on_gate_polls` watcher thread (below) WHILE
    the spawned script polls this same file every
    ORCH_DRAIN_POLL_INTERVAL_SECS, and a poll landing inside the window would
    see a zero-length file -- drain_check.py's `_read_heartbeat` turns a
    `ValueError` from the empty/partial JSON into "absent", a verdict no
    rewrite asked for. `os.replace` is a same-filesystem rename, atomic on
    POSIX, so a concurrent reader always observes either the old content or
    the full new content, never a partial write (reviewer_comprehensive #2).
    """
    fleet_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "unit": unit,
        "merge_idle": True,
        "depth": 0,
        "queue_empty": True,
        "ts_epoch": time.time(),
    }
    payload.update(overrides)
    target = fleet_dir / f"{unit}.json"
    fd, tmp_name = tempfile.mkstemp(
        dir=fleet_dir, prefix=f".{unit}.", suffix=".json.tmp",
    )
    try:
        with os.fdopen(fd, "w") as f:
            f.write(json.dumps(payload))
        os.replace(tmp_name, target)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def _run_script(bin_dir, state_path, fleet_dir, *extra_args, env=None, timeout=20):
    """Run restart-all-orchestrators.sh with the fake systemctl on PATH.

    ORCH_FLEET_DEPLOY_CLOCK is NOT set here:
    df_pytest_isolation.py::_df_deploy_clocks_unwritten, autoused by every
    conftest, already points it at a tmp file suite-wide (task 3797). A
    per-test override still wins via `env=`, which is applied after the
    os.environ copy below.

    The spawn is SESSION-ISOLATED via run_in_new_session (task 3798), not a
    plain subprocess.run: subprocess.run's timeout kill()s the direct child
    only, and this script forks poll loops that outlived it by up to 27.8h,
    reparented to systemd --user. `_decode` below still applies -- the re-raised
    TimeoutExpired carries the partial output the timeout tests assert on.
    """
    cmd, full_env = _script_invocation(bin_dir, state_path, fleet_dir, extra_args, env)
    return run_in_new_session(cmd, env=full_env, timeout=timeout)


def _run_script_until(
    bin_dir, state_path, fleet_dir, *extra_args, condition, timeout, env=None
):
    """`_run_script`, stopped as soon as *condition* holds.

    Returns df_pytest_isolation.run_in_new_session_until's RunUntilOutcome.
    ``timeout`` is a must-not-hang deadline, paid only when *condition* never
    holds.
    """
    cmd, full_env = _script_invocation(bin_dir, state_path, fleet_dir, extra_args, env)
    return run_in_new_session_until(cmd, condition=condition, env=full_env, timeout=timeout)


class _SweepProgress(NamedTuple):
    verdicts_seen: frozenset[tuple[str, str]]
    systemctl_calls: int


def _sweep_progress(state_path, trace_path) -> _SweepProgress:
    """How far a sweep has got: every DISTINCT gate verdict it has recorded,
    and how many systemctl commands it has issued. Distinct, not the ledger's
    length: a gate re-polling the verdict it already had is waiting, not
    advancing."""
    return _SweepProgress(
        frozenset(read_drain_poll_trace(trace_path, complete_only=True)),
        len(_load_state(state_path)["calls"]),
    )


# Bounds time WITHOUT progress; a correct sweep's longest such stretch is the awaited unit's polls.
_SWEEP_STALL_TIMEOUT_SECS = 15


def _run_sweep_while_progressing(
    bin_dir, state_path, fleet_dir, trace_path, *extra_args, env,
    stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
    stall_clock: Callable[[int], Callable[[], float]] = ProcessTreeOwnTimeClock,
):
    """`_run_script`, stopped as stalled once `_sweep_progress` has not
    changed for *stall_timeout* seconds counted on *stall_clock*, by default
    the own time of the script and every process it starts, however long the
    whole sweep takes.

    On a stall the TimeoutExpired carries the last progress, the ledger and
    the partial output as notes.
    """
    assert env.get("ORCH_DRAIN_POLL_TRACE_FILE") == str(trace_path), (
        "the progress probe reads the ledger at trace_path, so the script must write it there"
    )
    cmd, full_env = _script_invocation(bin_dir, state_path, fleet_dir, extra_args, env)
    try:
        return run_in_new_session_while_progressing(
            cmd, progress=lambda: _sweep_progress(state_path, trace_path),
            stall_timeout=stall_timeout, stall_clock=stall_clock, env=full_env,
        )
    except subprocess.TimeoutExpired as exc:
        exc.add_note(f"last progress={_sweep_progress(state_path, trace_path)!r}")
        exc.add_note(f"ledger={read_drain_poll_trace(trace_path, complete_only=True)!r}")
        exc.add_note(f"stdout={_decode(exc.stdout)!r}")
        exc.add_note(f"stderr={_decode(exc.stderr)!r}")
        raise


def _run_starved_sweep(
    bin_dir, state_path, fleet_dir, trace_path, *extra_args, env, start_latency_secs,
    stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
):
    """`_run_sweep_while_progressing` as if every python3 start took
    *start_latency_secs* longer: a sweep that keeps making progress must
    complete however slow its interpreter starts are. The latency is charged to
    the stall clock rather than slept, so it costs the test nothing."""
    _install_spawn_latency(bin_dir, 0)
    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, *extra_args, env=env,
        stall_timeout=stall_timeout,
        stall_clock=_own_time_charging_each_start(
            lambda: _logged_starts(bin_dir), start_latency_secs,
        ),
    )
    logged = _logged_starts(bin_dir)
    recorded = len(_load_state(state_path)["calls"]) + len(read_drain_poll_trace(trace_path))
    assert logged >= recorded, (
        f"the sweep recorded {recorded} python3 starts (fake systemctl calls plus "
        f"drain_check.py polls) but only {logged} went through the shim, so some were never "
        f"charged. stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert logged * start_latency_secs > stall_timeout, (
        f"{logged} starts charged {start_latency_secs}s each come to "
        f"{logged * start_latency_secs}s, inside the {stall_timeout}s stall bound: a bound of "
        "that size on the whole run would not have killed this sweep, so it was not starved"
    )
    return result


# Well above a loaded host's pre-poll interpreter starts, well below the module's pytest timeout.
_PRE_POLL_OWN_TIME_BUDGET_SECS = 60


class _OwnTimeSinceFirstPoll:
    """The sweep's own time since its gate's first complete poll, so a stall
    pin measures the re-polling it pins, not the interpreter starts before it.
    Only _PRE_POLL_OWN_TIME_BUDGET_SECS of that stretch is forgiven, so a sweep
    that never polls still stalls out."""

    def __init__(self, pid: int, *, trace_path: Path) -> None:
        self._own_time = ProcessTreeOwnTimeClock(pid)
        self._trace_path = trace_path
        self._first_poll_at: float | None = None

    def __call__(self) -> float:
        now = self._own_time()
        if self._first_poll_at is None and read_drain_poll_trace(
            self._trace_path, complete_only=True,
        ):
            self._first_poll_at = now
        pre_poll = now if self._first_poll_at is None else self._first_poll_at
        return now - min(pre_poll, _PRE_POLL_OWN_TIME_BUDGET_SECS)


def _script_invocation(bin_dir, state_path, fleet_dir, extra_args, env):
    """The argv and env both spawn wrappers run the script with: the fake
    systemctl prepended onto PATH, its state file, the fleet dir and the
    lease (hence both sweep locks) pointed into the test's tmpdir, then *env*
    on top. The lease sits beside the state file, so every test owns its own
    sweep locks.

    SCRIPT is read HERE, at call time, which is what lets the containment
    tests redirect it at a synthetic leaker.
    """
    full_env = dict(os.environ)
    full_env["PATH"] = f"{bin_dir}{os.pathsep}{full_env['PATH']}"
    full_env["FAKE_SYSTEMCTL_STATE"] = str(state_path)
    full_env["ORCH_FLEET_DIR"] = str(fleet_dir)
    full_env["ORCH_FLEET_LEASE"] = str(Path(state_path).parent / "lease.json")
    if env:
        full_env.update(env)
    return ["bash", str(SCRIPT), *extra_args], full_env


def _load_state(state_path):
    return json.loads(state_path.read_text())


def _assert_poll_ledger(polls, *, at_least, verdict, unit, too_few, context):
    """Assert the poll ledger's COUNT and its VOCABULARY, as two assertions.

    Never one fused assertion: a short ledger means the script was killed or
    returned before polling that often, a wrong record means
    drain_check_verdict wrote the wrong thing. Unrelated causes, so a fused
    message describing only the first sends the next reader chasing a timeout
    for a defect that has nothing to do with timing.
    """
    assert len(polls) >= at_least, (
        f"drain poll ledger holds {len(polls)} record(s), expected >= "
        f"{at_least}. {too_few} ledger={polls!r} {context}"
    )
    assert all(p == (verdict, unit) for p in polls), (
        f"the ledger's COUNT is fine ({len(polls)} >= {at_least}); its "
        f"vocabulary or field order is not. Every record must be "
        f"({verdict!r}, {unit!r}) -- look at drain_check_verdict's trace "
        f"write in restart-all-orchestrators.sh, NOT at any timeout. "
        f"ledger={polls!r} {context}"
    )


def _run_drain_until_polled(bin_dir, state_path, fleet_dir, trace_path, *, verdict, env):
    """Run --drain until UNIT_R has polled *verdict* twice; return
    (completed, polls).

    Two polls prove the gate's wait loop read, slept and re-read without
    proceeding. The gate anchors its busy and unknown graces just after poll
    1, so a caller's grace need only outlast one poll, not this deadline,
    which is a must-not-hang bound. Owns ORCH_DRAIN_POLL_TRACE_FILE.
    """
    polls_needed = 2
    deadline = load_scaled_grace(20)

    def polled_enough():
        polls_so_far = read_drain_poll_trace(trace_path, complete_only=True)
        return polls_so_far.count((verdict, UNIT_R)) >= polls_needed

    try:
        outcome = _run_script_until(
            bin_dir, state_path, fleet_dir, "--drain",
            condition=polled_enough,
            env={**env, "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path)},
            timeout=deadline,
        )
    except subprocess.TimeoutExpired as exc:
        pytest.fail(
            f"{UNIT_R} never polled {verdict} {polls_needed} times inside the "
            f"{exc.timeout}s must-not-hang deadline; "
            f"ledger={read_drain_poll_trace(trace_path, complete_only=True)!r} "
            f"stdout={_decode(exc.stdout)!r} stderr={_decode(exc.stderr)!r}"
        )

    polls = read_drain_poll_trace(trace_path)
    completed = outcome.completed
    context = f"stdout={completed.stdout!r} stderr={completed.stderr!r}"
    assert outcome.stopped_on_condition is True, (
        f"the script exited on its own before {UNIT_R} polled {verdict} "
        f"{polls_needed} times, i.e. it stopped waiting (force-fired, proceeded "
        f"or restarted) instead of still polling; ledger={polls!r} {context}"
    )
    _assert_poll_ledger(
        polls, at_least=polls_needed, verdict=verdict, unit=UNIT_R,
        too_few=(
            f"the run was stopped before {UNIT_R} polled {verdict} "
            f"{polls_needed} times."
        ),
        context=context,
    )
    return completed, polls


def test_fleet_dir_is_redirected_away_from_the_live_checkout(
    _df_fleet_dir_redirect, tmp_path_factory,
):
    """ORCH_FLEET_DIR must point somewhere hermetic for the WHOLE session.

    THE CONSEQUENCE of it being unset, which is what this pins: this file's
    _run_script sets ORCH_FLEET_DIR per call, but the defect class is "a spawner
    that forgets" -- and restart-all-orchestrators.sh's FLEET_DIR default and
    drain_check's shared.fleet_coordination.resolve(HEARTBEAT_DIR)
    both resolve their fleet dir from `${ORCH_FLEET_DIR:-...}`, so an unset (or
    EMPTY -- `${VAR:-...}` treats those identically) value falls through to the
    machine-global /home/leo/src/dark-factory/data/fleet. A test-spawned drain
    gate then reads five other projects' LIVE production heartbeats and decides
    the real fleet's drain state from them.

    This directory's OWN proof. tests/scripts/test_fleet_dir_isolation.py has
    the mirror: the two roots are wired separately (this one does not load the
    repo-root conftest at all), so a green test in one says nothing about the
    other. Only the WIRING differs between the two copies, so only the wiring is
    duplicated -- the comparison and its messages live once, in
    df_pytest_isolation.fleet_dir_redirect_violation_reason, for the same reason
    deploy_clock_snapshot is imported above rather than re-implemented here. Two
    copies of the assertion body had already drifted in message text before they
    were a day old.

    Takes the redirect from the fixture BY NAME rather than reading os.environ
    bare, so deleting the fixture fails collection with a message naming
    `_df_fleet_dir_redirect` instead of passing off a leftover env var.
    """
    value = os.environ.get("ORCH_FLEET_DIR")
    reason = fleet_dir_redirect_violation_reason(value, tmp_path_factory.getbasetemp())
    assert reason is None, reason

    # The genuinely per-root half: this proves THIS rootdir's conftest bound a
    # LIVE instance of the fixture -- which then either ESTABLISHED the value
    # checked above or ADOPTED one another root's instance had already
    # established (df_pytest_isolation.fleet_dir_redirect_target, task 4890).
    # The two are indistinguishable from here, deliberately: what this pins is
    # that the yielded path and the env var AGREE, which is exactly what
    # stopped holding in a two-root session before adoption existed.
    assert Path(_df_fleet_dir_redirect).resolve() == Path(value or "").resolve()


# ---------------------------------------------------------------------------
# Fixture-unit-name containment (task 3799).
#
# The mirror of this test lives in tests/scripts/test_orchestrator_watchdog.py
# as test_boundary_fake_systemctl_rejects_a_real_unit_name. Two copies for the
# same reason as the process-group pair below: these directories cannot import
# each other's test modules, so each root must prove its OWN factory validates.
# What they share is the rule itself -- df_pytest_isolation.assert_synthetic_units.
# ---------------------------------------------------------------------------


def test_fake_systemctl_rejects_a_real_unit_name(tmp_path):
    """_make_fake_systemctl must refuse a genuinely installed unit name.

    THE HAZARD, in the terms the incident established: the fake shadows
    `systemctl` only for as long as its tmpdir sits on PATH. A poll loop that
    outlives the test -- task 3798 measured orphans surviving 27.8 HOURS, well
    past pytest's tmpdir GC -- resolves /usr/bin/systemctl instead and issues a
    REAL restart of whatever unit name this factory handed it.
    `orchestrator-reify.service` is INSTALLED on this box, so that worst case is
    a real fleet restart; a synthetic name makes it a no-op against a unit that
    does not exist.

    Checked at the FACTORY, not by grepping test sources: this file's siblings
    hold ~40 real unit-name literals that are CONTRACT PINS against real
    production configuration, which a source-text guard would false-positive on.

    pytest.raises(pytest.fail.Exception) rather than AssertionError -- pytest.fail
    raises Failed, a BaseException, deliberately so a fixture's own
    `except Exception` cannot swallow it.
    """
    with pytest.raises(pytest.fail.Exception) as excinfo:
        _make_fake_systemctl(tmp_path, running_units=["orchestrator-reify.service"])
    message = str(excinfo.value)
    assert "orchestrator-reify.service" in message, message
    assert "_make_fake_systemctl" in message, message


# ---------------------------------------------------------------------------
# Process-group containment (task 3798).
#
# The mirror of this test lives in tests/scripts/test_orchestrator_watchdog.py
# as test_boundary_run_drain_script_timeout_kills_the_whole_process_group. The
# two are deliberately NOT cross-imported: these directories cannot import each
# other's test modules, which is the same constraint that forced
# test_boundary_fake_systemctl_matches_unit_suite_verbatim into existence. What
# they DO share is the one thing that matters -- a single spawn implementation
# in df_pytest_isolation.run_in_new_session, and (since the amendment pass) a
# single set of probes: PIPE_CLOSING_LEAKER_SRC / read_leaked_pid /
# wait_pid_gone. Copies of those here and in the mirror were byte-identical
# under cosmetic renames, which is the same "which of the copies did I fix"
# hazard one function over from the one the shared spawn exists to close.
# ---------------------------------------------------------------------------


def test_run_script_timeout_kills_the_whole_process_group(tmp_path, monkeypatch):
    """_run_script's timeout must reach the poll loops the script forks.

    subprocess.run's timeout path kill()s the DIRECT CHILD only, so a
    backgrounded grandchild survives, is reparented to systemd --user, and
    spends its grace unattended -- 86 concurrent orphans on 2026-08-06 and 82
    more on 2026-08-07 (task 3798).

    WHY THE LEAKER REDIRECTS ITS BACKGROUND CHILD'S STDIO, AND WHY THAT MUST
    NOT BE "SIMPLIFIED" AWAY: a background child that KEPT the inherited
    stdout/stderr pipes would hold their write ends open, so any drain run
    against it after the kill never sees EOF. This test drives the REAL
    spawner; with the stdio redirected to /dev/null nothing holds the pipe, the
    timeout is raised on schedule, and a regression fails CLEANLY on the
    surviving pid below. Dropping the `>/dev/null 2>&1` makes this test's
    behaviour depend on internals of whatever the spawner does after its kill,
    which is not what it is here to pin.

    Points SCRIPT at the synthetic leaker rather than the real script: it is
    read at call time inside _run_script, and the production script must never
    be driven by a test that exists to observe a timeout.
    """
    pidfile = tmp_path / "leaked.pid"
    leaker = tmp_path / "leaker.sh"
    leaker.write_text(PIPE_CLOSING_LEAKER_SRC)
    monkeypatch.setattr(sys.modules[__name__], "SCRIPT", leaker)

    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )

    leaked_pid = None
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            _run_script(
                bin_dir, state_path, fleet_dir, "--drain",
                env={"LEAK_PIDFILE": str(pidfile)},
                timeout=2,
            )

        leaked_pid = read_leaked_pid(pidfile)
        assert wait_pid_gone(leaked_pid), (
            f"pid {leaked_pid} -- a grandchild backgrounded by the spawned "
            "script -- is STILL ALIVE after _run_script timed out. The timeout "
            "killed only the direct child, so every poll loop the script forked "
            "is now an orphan free to spend its grace and then issue a REAL "
            "systemctl restart. Fix: spawn via "
            "df_pytest_isolation.run_in_new_session."
        )
    finally:
        if leaked_pid is not None:
            with contextlib.suppress(OSError):
                os.kill(leaked_pid, signal.SIGKILL)


def test_run_script_until_stops_the_whole_process_group(tmp_path, monkeypatch):
    """Mirrors tests/scripts/test_orchestrator_watchdog.py::test_boundary_run_drain_script_until_stops_the_whole_process_group."""
    pidfile = tmp_path / "leaked.pid"
    leaker = tmp_path / "leaker.sh"
    leaker.write_text(PIPE_CLOSING_LEAKER_SRC)
    monkeypatch.setattr(sys.modules[__name__], "SCRIPT", leaker)

    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )

    def leaked_pid_recorded():
        try:
            return pidfile.read_text().strip().isdigit()
        except OSError:
            return False

    leaked_pid = None
    try:
        outcome = _run_script_until(
            bin_dir, state_path, fleet_dir, "--drain",
            condition=leaked_pid_recorded,
            env={"LEAK_PIDFILE": str(pidfile)},
            timeout=load_scaled_grace(10),
        )

        leaked_pid = read_leaked_pid(pidfile)
        assert outcome.stopped_on_condition is True, outcome
        assert wait_pid_gone(leaked_pid), (
            f"pid {leaked_pid} -- a grandchild backgrounded by the spawned "
            "script -- is STILL ALIVE after _run_script_until stopped on its "
            "condition. The stop reached only the direct child. Fix: spawn via "
            "df_pytest_isolation.run_in_new_session_until."
        )
    finally:
        if leaked_pid is not None:
            with contextlib.suppress(OSError):
                os.kill(leaked_pid, signal.SIGKILL)


def test_run_sweep_while_progressing_stops_the_whole_process_group(tmp_path, monkeypatch):
    """The leaker writes no ledger and calls no systemctl, so its progress never
    changes and the stall bound is what stops it."""
    pidfile = tmp_path / "leaked.pid"
    leaker = tmp_path / "leaker.sh"
    leaker.write_text(PIPE_CLOSING_LEAKER_SRC)
    monkeypatch.setattr(sys.modules[__name__], "SCRIPT", leaker)

    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    trace_path = tmp_path / "drain-poll-trace.tsv"

    leaked_pid = None
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            _run_sweep_while_progressing(
                bin_dir, state_path, fleet_dir, trace_path, "--drain",
                env={"LEAK_PIDFILE": str(pidfile), "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path)},
                stall_timeout=_STALL_PIN_TIMEOUT_SECS,
            )

        leaked_pid = read_leaked_pid(pidfile)
        assert wait_pid_gone(leaked_pid), (
            f"pid {leaked_pid} -- a grandchild backgrounded by the spawned "
            "script -- is STILL ALIVE after _run_sweep_while_progressing stopped "
            "it as stalled. The stall stop reached only the direct child. Fix: "
            "spawn via df_pytest_isolation.run_in_new_session_while_progressing."
        )
    finally:
        if leaked_pid is not None:
            with contextlib.suppress(OSError):
                os.kill(leaked_pid, signal.SIGKILL)


def _decode(maybe_bytes):
    """subprocess.run's TimeoutExpired attaches partial output as bytes
    even when text=True was passed to the original call -- normalize."""
    if maybe_bytes is None:
        return ""
    if isinstance(maybe_bytes, bytes):
        return maybe_bytes.decode(errors="replace")
    return maybe_bytes


# ---------------------------------------------------------------------------
# step-7: RED -- DEFER+FORCE (I3 two-way), plus idle-is-transparent
# ---------------------------------------------------------------------------

def test_force_restarts_busy_unit_when_grace_is_zero(tmp_path):
    """FORCE: a busy unit force-restarts immediately when
    ORCH_RESTART_FORCE_FIRE_AFTER_SECS=0 -- a force line is printed AND the
    restart is actually recorded AND the script exits 0."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=False, ts_epoch=time.time())

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_RESTART_FORCE_FIRE_AFTER_SECS": "0",
        },
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "force-restarting" in result.stdout.lower(), (
        f"expected a force-restart line; got stdout={result.stdout!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )


def test_defer_withholds_restart_while_busy(tmp_path):
    """DEFER: a busy unit is withheld from restart while the gate is still
    provably polling it. The run is stopped on the poll ledger once UNIT_R has
    polled busy twice, not by a wall-clock kill."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=False, ts_epoch=time.time())
    trace_path = tmp_path / "drain-poll-trace.tsv"

    completed, polls = _run_drain_until_polled(
        bin_dir, state_path, fleet_dir, trace_path,
        verdict="busy",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
            "ORCH_RESTART_FORCE_FIRE_AFTER_SECS": str(
                wait_proof_grace_secs(WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS)
            ),
        },
    )

    calls = _load_state(state_path)["calls"]
    context = f"ledger={polls!r} stdout={completed.stdout!r} calls={calls!r}"
    assert f"deferring restart of {UNIT_R}: mid-merge" in completed.stdout, context
    assert "force-restarting" not in completed.stdout.lower(), context
    assert ["--user", "restart", UNIT_R] not in calls, context


def test_idle_unit_restarts_transparently_with_no_defer_line(tmp_path):
    """A fresh, idle unit restarts with no defer/force line at all --
    the gate is a no-op when the unit isn't mid-merge."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True, ts_epoch=time.time())

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={"RESTART_VERIFY_TIMEOUT": "5"},
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "deferring" not in result.stdout.lower(), (
        f"expected no defer line for an idle unit; got stdout={result.stdout!r}"
    )
    assert "force-restarting" not in result.stdout.lower(), (
        f"expected no force line for an idle unit; got stdout={result.stdout!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )


# ---------------------------------------------------------------------------
# Hermeticity: this suite must never stamp the REAL fleet-deploy clock (3797)
# ---------------------------------------------------------------------------

def test_suite_never_stamps_the_repo_fleet_deploy_clock(
    tmp_path, _df_fleet_deploy_clock_redirect,
):
    """Driving the script must not touch the live checkout's deploy clock.

    ``restart-all-orchestrators.sh`` resolves ``CLOCK_FILE`` from
    ``$ORCH_FLEET_DEPLOY_CLOCK``, falling back to
    ``$REPO_DIR/data/orchestrator/last_redeploy_orchestrator.json`` where
    ``REPO_DIR`` is the checkout the SCRIPT lives in -- i.e. this worktree.
    Every exit-0 verified-fresh run in this file reaches
    ``stamp_fleet_deploy_clock``, so without a redirect a fake-systemctl test
    writes a REAL "the fleet just redeployed" stamp that
    ``scripts/orchestrator-watchdog.py`` then believes, suppressing its
    staleness backstop for ``ORCH_RESTART_MIN_INTERVAL_SECS`` (8h default).

    Both halves matter. The first asserts the repo clocks are untouched, reusing
    the repo-wide guard's own comparison (``deploy_clock_snapshot`` /
    ``deploy_clock_violation_reason``) rather than a second hand-rolled copy of
    it that could drift. The second asserts the script DID stamp somewhere
    harmless, so a future "fix" that merely stops stamping cannot pass.

    That second half is deliberately TIME-RELATIVE -- "the redirected clock
    changed across this run" -- not "it exists afterwards". The redirect is a
    session-scoped shared file, so earlier exit-0 tests in this file have
    already stamped it by the time this runs; an existence check would be
    satisfied by THEIR stamp and would stay green if the exit-0 path stopped
    stamping altogether. The redirect is taken from the fixture rather than
    ``os.environ`` so that deleting the fixture is a collection error naming it,
    not a bare KeyError.
    """
    repo_root = SCRIPT.parent.parent
    before = deploy_clock_snapshot(repo_root)

    redirected = Path(_df_fleet_deploy_clock_redirect)
    stamped_before = (
        (redirected.read_bytes(), redirected.stat().st_mtime_ns)
        if redirected.exists() else None
    )

    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True, ts_epoch=time.time())

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={"RESTART_VERIFY_TIMEOUT": "5"},
    )

    # Non-vacuity: the assertions below are only meaningful if the run actually
    # reached the stamp, which happens only on the all-verified-fresh exit 0.
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )

    reason = deploy_clock_violation_reason(
        before, deploy_clock_snapshot(repo_root), root=repo_root,
    )
    assert reason is None, (
        f"{reason}\nThe write came from THIS test spawning "
        "restart-all-orchestrators.sh against a fake systemctl: point "
        "ORCH_FLEET_DEPLOY_CLOCK at a tmp file "
        "(df_pytest_isolation.py::_df_deploy_clocks_unwritten, autoused suite-wide)."
    )

    stamped_after = (
        (redirected.read_bytes(), redirected.stat().st_mtime_ns)
        if redirected.exists() else None
    )
    assert stamped_after is not None and stamped_after != stamped_before, (
        f"the script stamped nothing on this run: {redirected} is unchanged "
        f"({stamped_before!r} -> {stamped_after!r}). The clock must be "
        "REDIRECTED, not disabled -- stamping on a verified fleet restart is "
        "the correct production behaviour (task 2396 I2)."
    )
    stamp = json.loads(redirected.read_text())
    assert isinstance(stamp, dict) and "ts" in stamp and "iso" in stamp, (
        f"redirected clock has the wrong schema: {stamp!r}; expected the "
        "{ts, iso} shape both the coordinator and the watchdog read."
    )


# ---------------------------------------------------------------------------
# step-9: RED -- I4 (fail-toward-convergence), stale/absent branch
# ---------------------------------------------------------------------------

def test_absent_heartbeat_restarts_after_zero_grace(tmp_path):
    """ABSENT (I4 fail-toward-convergence): a unit with no heartbeat file at
    all still restarts once ORCH_DRAIN_UNKNOWN_GRACE_SECS elapses -- here 0,
    so immediately."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    # No heartbeat file written for UNIT_R at all.

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
        },
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )


def test_absent_heartbeat_polls_through_a_nonzero_grace_then_restarts(tmp_path):
    """ABSENT + BOUNDED: the unknown grace TERMINATES, and the restart follows.

    The complement of test_unknown_grace_withholds_restart_while_absent below,
    which proves the wait is REAL by being stopped inside it on its poll
    ledger and so can never observe its end. Nothing else covers that end:
    the only other top-level absent elapse test uses a grace of 0, where
    drain_await_fresh breaks on its FIRST elapsed-check and the loop never
    sleeps. Here the grace is a small NONZERO 3s and the run COMPLETES -- >= 2
    ledger polls catch the loop iterating, the proceed line shows the grace
    elapsed, and the restart shows the gate opened anyway (I4
    fail-toward-convergence).
    """
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    # No heartbeat file written for UNIT_R at all.

    unknown_grace = 3
    # This run must FINISH, so the budget covers the grace, its polls, the
    # python3 spawns and the restart verify. load_scaled_grace with its DEFAULT
    # cap, NOT WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS: that cap exists to bound a
    # grace DERIVED from a spawn timeout via wait_proof_grace_secs, so an
    # escaped poller self-terminates inside LEAK_SELF_TERMINATION_CEILING_SECS.
    # Nothing here derives a grace from this number and nothing is killed, so
    # borrowing that cap would only under-budget a loaded host.
    timeout = load_scaled_grace(20)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": str(unknown_grace),
            "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
        timeout=timeout,
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert (
        f"proceeding with restart of {UNIT_R}: heartbeat absent "
        f"after {unknown_grace}s grace"
    ) in result.stdout, (
        f"the grace must ELAPSE and say so: that line is the only "
        f"operator-visible evidence the bounded wait ended rather than never "
        f"having started. got stdout={result.stdout!r}"
    )
    _assert_poll_ledger(
        read_drain_poll_trace(trace_path),
        at_least=2, verdict="absent", unit=UNIT_R,
        too_few=(
            f"the {unknown_grace}s grace must have been POLLED through rather "
            f"than slept through in one shot: >= 2 polls is what proves "
            f"drain_await_fresh's loop body ran."
        ),
        context=f"timeout={timeout}s stdout={result.stdout!r}",
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"a bounded wait must END in the restart it was holding back; got "
        f"calls={state['calls']!r} stdout={result.stdout!r}"
    )


def test_an_unwritable_poll_trace_never_aborts_the_redeploy(tmp_path):
    """A mis-typed ORCH_DRAIN_POLL_TRACE_FILE must not take down the fleet.

    The ledger is an OBSERVABILITY knob; nothing about a fleet redeploy
    depends on it succeeding. The hazard is that restart-all-orchestrators.sh
    runs under `set -euo pipefail` while drain_check_verdict is only ever
    invoked via command substitution assigned to a plain variable --
    `_DRAIN_VERDICT="$(...)"` in drain_await_fresh, `verdict="$(...)"` in
    drain_gate -- so a failed `>>` that lands as that function's LAST command
    fails the assignment and aborts the ENTIRE run. An operator who
    fat-fingers a path would lose the redeploy, not just the trace.

    What this pins is the OBSERVABLE property -- a mis-typed path costs the
    operator the trace and nothing else -- not one spelling of the guard, so
    it holds however drain_check_verdict is ordered internally.

    Fresh + IDLE heartbeat, so the run completes on drain_gate's shortest path
    -- which still makes drain_await_fresh's ONE opening drain_check_verdict
    call, so the trace write IS exercised. The knob points inside a directory
    that does not exist: the likeliest operator typo, and no permissions games
    needed to reproduce it.
    """
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "no-such-dir" / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
    )

    assert result.returncode == 0, (
        f"an unwritable trace path must never take down a fleet redeploy; "
        f"got rc={result.returncode} stdout={result.stdout!r} "
        f"stderr={result.stderr!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"the redeploy must not merely survive the failed trace write, it "
        f"must still do its JOB; got calls={state['calls']!r} "
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    # LOUD, not silent: the operator set the knob and gets no trace, so the
    # reason must reach stderr (no-silent-fail-soft). Asserted on the PATH
    # rather than on libc's wording, which is locale- and bash-version
    # dependent.
    assert str(trace_path) in result.stderr, (
        f"a swallowed trace-write failure leaves the operator with no trace "
        f"and no reason; expected {str(trace_path)!r} to appear in stderr. "
        f"got stderr={result.stderr!r}"
    )
    assert not trace_path.exists(), (
        f"nothing should have been created at {str(trace_path)!r} -- if it "
        f"exists, this test is no longer exercising the unwritable path"
    )


def test_the_poll_ledger_records_idle_on_the_gate_fast_path(tmp_path):
    """Pins the ledger's field ORDER, and a token other than "absent".

    Every other ledger assertion drives the ABSENT path, where drain_check.py
    prints the very token the gate acts on and the two fields never coincide
    by accident but the vocabulary is never exercised beyond one word. An
    idle unit takes drain_gate's shortest path: drain_await_fresh's one
    opening poll reads idle, its `while` body is never entered, drain_gate
    returns. So exactly one record, and the count pins that shape too.
    """
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    polls = read_drain_poll_trace(trace_path)
    assert polls == [("idle", UNIT_R)], (
        f"the fast path is exactly one poll, recorded <verdict>\\t<unit> in "
        f"that order; got {polls!r} stdout={result.stdout!r}"
    )


_DRAIN_CHECK_STUB_MARKER = "drain_check.py stubbed by the test's python3 shim"


def _install_drain_check_stub(bin_dir, *, stdout, exit_code):
    """Shadow `python3` so `drain_check.py` prints *stdout* and exits *exit_code*.

    Modelled on `_install_spawn_latency`: the real interpreter is resolved
    here, before bin_dir is ever on PATH, and every start that is not
    drain_check.py is exec'd into it unchanged, so the fake systemctl's
    `#!/usr/bin/env python3` shebang and `python3 -m shared.fleet_coordination`
    still run for real. The stub announces itself on stderr with
    _DRAIN_CHECK_STUB_MARKER, which is how a test sees that the script left the
    subprocess's stderr unsuppressed.
    """
    real = shutil.which("python3")
    if real is None:
        pytest.fail("no python3 on PATH to delegate the drain_check stub to")
    shim = bin_dir / "python3"
    shim.write_text(
        '#!/bin/sh\n'
        'case "$1" in\n'
        '    */drain_check.py)\n'
        f'        echo {shlex.quote(_DRAIN_CHECK_STUB_MARKER)} >&2\n'
        f'        printf %s {shlex.quote(stdout)}\n'
        f'        exit {int(exit_code)}\n'
        '        ;;\n'
        'esac\n'
        f'exec {shlex.quote(real)} "$@"\n'
    )
    shim.chmod(0o755)


@pytest.mark.parametrize(
    ("stub_stdout", "stub_exit_code"),
    [
        pytest.param("", 2, id="nonzero-exit-takes-the-or-absent-arm"),
        pytest.param("not-a-verdict", 0, id="unrecognised-token-takes-the-whitelist-arm"),
    ],
)
def test_a_drain_check_that_cannot_run_is_traced_as_the_coerced_absent(
    tmp_path, stub_stdout, stub_exit_code,
):
    """The ledger records what the GATE acted on, not what drain_check.py said.

    A python3 shim stands in for drain_check.py (`_install_drain_check_stub`),
    because the script now refuses a malformed numeric drain knob before any
    poll, so a bad ORCH_DRAIN_FRESH_WINDOW_SECS can no longer make the real one
    fail. The stub drives both arms of drain_check_verdict's coercion: a
    non-zero exit, which the `|| raw="absent"` fail-toward-convergence fallback
    replaces, and an exit 0 with a token outside the seven verdicts, which the
    whitelist replaces. The heartbeat on disk is fresh and IDLE, so an "absent"
    in the ledger can only have come from that coercion -- and the run must
    still complete and restart, since an unreadable verdict is exactly the case
    the gate is built to fail forward through.
    """
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _install_drain_check_stub(bin_dir, stdout=stub_stdout, exit_code=stub_exit_code)
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            # 0, so the grace breaks on its first elapsed-check: one poll.
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
    )

    assert result.returncode == 0, (
        f"a drain_check.py that cannot run must not abort the redeploy; got "
        f"rc={result.returncode} stdout={result.stdout!r} "
        f"stderr={result.stderr!r}"
    )
    polls = read_drain_poll_trace(trace_path)
    assert polls == [("absent", UNIT_R)], (
        f"the heartbeat is fresh and idle, so 'absent' here can only be the "
        f"coerced verdict the gate acted on -- anything else means the "
        f"ledger is recording drain_check.py's raw reading instead. got "
        f"{polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert _DRAIN_CHECK_STUB_MARKER in result.stderr, (
        f"drain_check_verdict leaves the subprocess's stderr unsuppressed so "
        f"an unreadable verdict is not silent; expected the stub's marker in "
        f"stderr. got stderr={result.stderr!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"fail-toward-convergence: an unreadable verdict still restarts; got "
        f"calls={state['calls']!r} stdout={result.stdout!r}"
    )


def _assert_stale_heartbeat_restarts_after_zero_grace(
    tmp_path, *, spawn_latency_secs=None,
) -> int:
    """Returns how many interpreter starts the sweep made."""
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True, ts_epoch=time.time() - 99999)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
            "ORCH_DRAIN_FRESH_WINDOW_SECS": "120",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _load_state(state_path)
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )
    polls = read_drain_poll_trace(trace_path)
    assert polls == [("stale", UNIT_R)], (
        f"at zero grace the gate must poll once, read stale and proceed; ledger={polls!r} "
        f"stdout={result.stdout!r}"
    )
    return len(state["calls"]) + len(polls)


def test_stale_heartbeat_restarts_after_zero_grace(tmp_path):
    """STALE (I4 fail-toward-convergence): a unit whose heartbeat exists but
    is older than the freshness window still restarts once
    ORCH_DRAIN_UNKNOWN_GRACE_SECS elapses -- here 0, so immediately."""
    _assert_stale_heartbeat_restarts_after_zero_grace(tmp_path)


# Delays every interpreter start so their sleeps alone outlast _run_script's whole-run bound. The stall clock counts
# each sleep as own time, so a real start here has only _SWEEP_STALL_TIMEOUT_SECS minus this before it reads as a stall.
_STARVED_STALE_GRACE_SPAWN_LATENCY_SECS = 4


@pytest.mark.timing(
    reason=(
        "interpreter-start latency is under test: a starved but progressing sweep must "
        "complete and must not trip the stall bound"
    ),
)
def test_the_zero_grace_stale_restart_completes_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 12979 (pass 20261206T091859-77417b) made
    deterministic. The sweep is correct and keeps making progress, so it must
    complete however slow its interpreter starts are."""
    started = time.monotonic()
    starts = _assert_stale_heartbeat_restarts_after_zero_grace(
        tmp_path, spawn_latency_secs=_STARVED_STALE_GRACE_SPAWN_LATENCY_SECS,
    )
    _assert_genuinely_starved(
        sweep_secs=time.monotonic() - started,
        starts=starts,
        latency_secs=_STARVED_STALE_GRACE_SPAWN_LATENCY_SECS,
        latency_name="_STARVED_STALE_GRACE_SPAWN_LATENCY_SECS",
        whole_run_bound_secs=inspect.signature(_run_script).parameters["timeout"].default,
    )


def test_unknown_grace_withholds_restart_while_absent(tmp_path):
    """Proves the unknown-grace wait is a REAL bounded wait, not an instant
    fail-open. Two absent polls prove `drain_await_fresh`'s loop slept and
    re-polled; one poll is exactly what a fail-open produces."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    # No heartbeat file written for UNIT_R at all.
    trace_path = tmp_path / "drain-poll-trace.tsv"

    completed, polls = _run_drain_until_polled(
        bin_dir, state_path, fleet_dir, trace_path,
        verdict="absent",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": str(
                wait_proof_grace_secs(WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS)
            ),
        },
    )

    calls = _load_state(state_path)["calls"]
    context = f"ledger={polls!r} stdout={completed.stdout!r} calls={calls!r}"
    assert "proceeding with restart" not in completed.stdout, context
    assert ["--user", "restart", UNIT_R] not in calls, context


# ---------------------------------------------------------------------------
# task 4077: RED -- drain_gate's busy->idle resume path (both the in-loop
# `verdict == "idle"` arm of its busy poll loop and the post-await
# `verdict == "idle"` arm nested inside that loop's stale/absent handoff)
# and its stale-during-defer re-classification (the in-loop stale/absent
# block that hands off to drain_await_fresh), including the deliberate
# non-reset of the force-fire anchor on a busy<->stale/absent oscillation.
# ---------------------------------------------------------------------------

_HB_BUSY = {"merge_idle": False}  # fresh + mid-merge
_HB_IDLE = {"merge_idle": True}  # fresh + drained
# Aged out no matter when it's actually written -- mirrors
# test_stale_heartbeat_restarts_after_zero_grace's ts_epoch spelling above.
# Computed once at import time rather than at write time: it only needs to
# stay further in the past than any fresh_window this file uses (default
# 120s), and a plain module-level dict constant (matching _HB_BUSY/_HB_IDLE)
# can't carry a call-time value.
_HB_STALE = {"merge_idle": True, "ts_epoch": time.time() - 99999}

# Every test below polls at this cadence; named so the poll counts DERIVED
# from it (_polls_outlasting) move together with it instead of each test
# repeating a bare "1" string for ORCH_DRAIN_POLL_INTERVAL_SECS
# (reviewer_comprehensive #1).
_DRAIN_POLL_INTERVAL_SECS = 1
# ONE binding feeding both the grace and the timeout -- see
# df_pytest_isolation.py::wait_proof_grace_secs. Here the grace is a
# MUST-NEVER-BE-REACHED bound rather than a wait-proving one: if the
# in-loop resume regresses, the run stalls out on this bound instead of
# force-firing early and looking like a pass.
_IN_LOOP_RESUME_STALL_TIMEOUT_SECS = 15
# Longer than the worst spawn-to-first-poll latency measured under load (2.80s
# at loadavg ~90 on 32 cores, task 5838) and than the 3s wall-clock offset the
# old timer-driven rewrites fired at.
_SLOW_START_SECS = 4
# Delays every interpreter start (fake systemctl and drain_check.py) so the run's sleep floor alone outlasts the in-loop bound.
_STARVED_IN_LOOP_SPAWN_LATENCY_SECS = 2.5
# Small, so each counted run (see _polls_outlasting) is a handful of polls. At
# least 2 because of the ONE wall-clock race the counted tests keep: the
# watcher's first rewrite reacts to the gate's first busy poll and must land
# before the busy loop's last pre-force poll, and the script's whole-second
# monotonic clock can shrink an F-second deadline to about F-1 seconds, one
# poll interval at F=2. Losing that race force-fires with no stale/absent
# detour, so the test fails rather than passes. If it ever flakes, raise this
# constant, which only adds polls via _polls_outlasting. Never put a
# wall-clock offset back.
_SHORT_FORCE_FIRE_SECS = 2


@dataclasses.dataclass(frozen=True)
class _Rewrite:
    """Rewrite the heartbeat to `to` once the gate has polled `after` `polls`
    times since the previous rewrite."""

    after: str  # a drain verdict: "busy" | "idle" | "stale" | "absent"
    to: dict | None  # `_write_heartbeat` kwargs; None unlinks, driving "absent"
    polls: int = 1


# How often the rewrite watcher re-reads the ledger. Responsiveness only: a
# rewrite that lands late just adds polls of the state it replaces.
_REWRITE_WATCH_INTERVAL_SECS = 0.02


@contextlib.contextmanager
def _watcher_thread(watch, *, label):
    """Run `watch(stop)` on a daemon thread for the duration of the with-body.

    `watch` polls whatever ledger it keys on, waiting between reads with
    `stop.wait(_REWRITE_WATCH_INTERVAL_SECS)`, and returns once it has acted
    or `stop` is set. On exit `stop` is set and the thread joined.

    An exception on the watcher thread is collected and surfaced on exit, so
    a failed watcher can never masquerade as a passing test: as an
    AssertionError naming `label`, or, if the with-body raised too (the stall
    `subprocess.TimeoutExpired` from `_run_sweep_while_progressing`, say), as
    a note on that exception, which is the more diagnostic of the two and
    stays primary.
    """
    stop = threading.Event()
    errors = []

    def _run():
        try:
            watch(stop)
        except Exception as exc:  # collected, not raised -- see docstring
            errors.append(exc)

    watcher = threading.Thread(target=_run, daemon=True)
    watcher.start()
    try:
        yield
    finally:
        stop.set()
        watcher.join(timeout=5)
        if errors:
            in_flight = sys.exc_info()[1]
            if in_flight is not None:
                in_flight.add_note(f"ALSO: {label} raised: {errors!r}")
            else:
                raise AssertionError(f"{label} raised: {errors!r}")


def _act_once_when(predicate, action, *, label):
    """Call `action()` once, the first time `predicate()` holds, while the
    with-body runs. A predicate that never holds is not an error; errors
    surface as in _watcher_thread."""

    def _watch(stop):
        while not stop.is_set():
            if predicate():
                action()
                return
            stop.wait(_REWRITE_WATCH_INTERVAL_SECS)

    return _watcher_thread(_watch, label=label)


@contextlib.contextmanager
def _rewrites_on_gate_polls(fleet_dir, unit, trace_path, rewrites):
    """Apply `rewrites` to <fleet_dir>/<unit>.json in order, each once the
    drain gate has polled the verdict it waits for, while the script runs.

    `drain_check.py` classifies a verdict purely from the on-disk heartbeat
    JSON (scripts/drain_check.py::classify), so a single static file can
    never exercise a mid-poll verdict CHANGE -- busy->idle, busy->stale->idle,
    or a stale<->busy oscillation. One watcher thread drives those
    transitions, triggered by the gate's own poll ledger at `trace_path`
    (the script's ORCH_DRAIN_POLL_TRACE_FILE).

    WHY THE LEDGER AND NOT A CLOCK. restart-all-orchestrators.sh::
    drain_check_verdict appends a record only AFTER python3 has READ the
    heartbeat, and records the verdict the gate then acts on. A record
    therefore proves the gate has acted on the state that produced it, so a
    rewrite it triggers can never land before the read it depends on,
    however loaded the host. An offset from spawn can: nothing bounds when
    the script's first poll lands (see _SLOW_START_SECS).

    THE CALLER INVARIANT. Each rewrite counts the records appended since the
    previous rewrite fired, and a poll already in flight when that rewrite
    landed may still have read the state it replaced. So `after` must be a
    verdict the PREVIOUS heartbeat state cannot produce: then every counted
    record is a read of the state just written.

    A rewrite whose trigger never arrives is not an error: a trap rewrite
    must never fire on correct code, and the callers' ledger assertions
    report everything else. An exception on the watcher thread is surfaced
    on exit, as in _watcher_thread.

    Rewriting real heartbeat JSON, rather than shimming a fake `python3` onto
    PATH to script drain_check.py's own output, is deliberate: this module's
    own docstring records that drain_check.py is NOT mocked here -- it runs
    for real against heartbeat files the tests write -- and a scripted-verdict
    shim would stop exercising classify()'s fresh-window arithmetic. It would
    also collide with `_make_fake_systemctl`'s fake, whose shebang is
    `#!/usr/bin/env python3`: bin_dir is already first on PATH, so a fake
    `python3` placed there would shadow it too.
    """

    def _position_once_triggered(stop, rewrite, since):
        while True:
            records = read_drain_poll_trace(trace_path, complete_only=True)
            if records[since:].count((rewrite.after, unit)) >= rewrite.polls:
                return len(records)
            if stop.wait(_REWRITE_WATCH_INTERVAL_SECS):
                return None

    def _watch(stop):
        position = 0
        for rewrite in rewrites:
            position = _position_once_triggered(stop, rewrite, position)
            if position is None:
                return
            if rewrite.to is None:
                (Path(fleet_dir) / f"{unit}.json").unlink(missing_ok=True)
            else:
                _write_heartbeat(fleet_dir, unit, **rewrite.to)

    with _watcher_thread(_watch, label="heartbeat rewrite(s)"):
        yield


def _run_busy_unit_through(
    tmp_path, rewrites, *, stall_timeout, initial=None, fixed_epoch=None,
    spawn_latency_secs=None, **knobs,
):
    """Run restart-all-orchestrators.sh --drain on a busy UNIT_R, applying
    `rewrites` as the gate polls, and return (result, state, polls).

    `initial` replaces the busy starting heartbeat (`_write_heartbeat`
    overrides), and `fixed_epoch` pins the script's `date +%s` -- so the
    requested_ts a new-producer heartbeat must echo is known in advance.
    `spawn_latency_secs` delays every interpreter start via `_install_spawn_latency`.

    `knobs` are merged into the env the script runs with, over
    {"RESTART_VERIFY_TIMEOUT": "5", "ORCH_DRAIN_POLL_INTERVAL_SECS":
    str(_DRAIN_POLL_INTERVAL_SECS)}. The run is stopped once it has gone
    `stall_timeout` seconds without progress (`_run_sweep_while_progressing`).
    `state` is the fake systemctl's recorded state and `polls` the gate's
    finished poll ledger, as read by `read_drain_poll_trace`.
    """
    assert "ORCH_DRAIN_POLL_TRACE_FILE" not in knobs, (
        "_run_busy_unit_through OWNS ORCH_DRAIN_POLL_TRACE_FILE: its rewrite "
        "watcher must read the very ledger the script writes. Assert on the "
        "returned `polls` instead of passing the knob."
    )
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, **(_HB_BUSY if initial is None else initial))
    if fixed_epoch is not None:
        _install_fixed_epoch(bin_dir, fixed_epoch)
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)

    env = {
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_DRAIN_POLL_INTERVAL_SECS": str(_DRAIN_POLL_INTERVAL_SECS),
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
    }
    env.update(knobs)

    with _rewrites_on_gate_polls(fleet_dir, UNIT_R, trace_path, rewrites):
        result = _run_sweep_while_progressing(
            bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
            stall_timeout=stall_timeout,
        )

    return result, _load_state(state_path), read_drain_poll_trace(trace_path)


def _polls_outlasting(secs: int) -> int:
    """How many polls of a new verdict carry drain_gate past `secs` seconds
    of its force-fire clock.

    drain_gate's busy loop checks the force-fire deadline F at the TOP of
    each iteration and sleeps one poll interval before every poll, so:
      (i) the busy loop alone makes at most ceil(F/interval) polls before it
          force-fires;
      (ii) the k-th poll of a new verdict, counting from the busy loop's
          first poll of it, lands at least k-1 intervals after the defer
          anchor: the next poll, drain_await_fresh's opening read, needs no
          sleep, and each later one has one.
    Both bounds come from the script's own sleeps, so host load can only
    strengthen them. The ceil(secs/interval)+1 polls returned here are
    therefore more than the busy loop alone can make before a `secs`
    deadline, and put the script at least `secs` past its defer anchor.
    """
    return math.ceil(secs / _DRAIN_POLL_INTERVAL_SECS) + 1


def _assert_resumed_from_the_busy_loop(result, state, polls):
    """Assert drain_gate's IN-LOOP resume: defer on a busy read, then resume
    on an idle read taken straight from the busy poll loop.

    `polls` is `read_drain_poll_trace` output. The ledger is what pins the ORDER
    in which the gate observed the unit's states; stdout only implies it.
    """
    context = (
        f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert result.returncode == 0, context
    assert polls[:1] == [("busy", UNIT_R)], (
        f"the gate's FIRST poll must read {UNIT_R} busy. A first poll of "
        f"anything else means the drain landed before the gate ever saw the "
        f"unit busy -- the 2026-09-23 merge-gate red (task 5348 sighting 1): "
        f"no defer line, rc 0, restart recorded. An EMPTY ledger instead "
        f"means the script never wrote ORCH_DRAIN_POLL_TRACE_FILE: the knob "
        f"did not reach it, or the write failed (see stderr). {context}"
    )
    assert len(polls) >= 2, (
        f"an in-loop resume takes at least two polls: the busy read that "
        f"deferred and the idle read that resumed. Fewer means the script "
        f"left the gate without its busy loop ever polling. {context}"
    )
    assert polls == [("busy", UNIT_R)] * (len(polls) - 1) + [("idle", UNIT_R)], (
        f"the ledger's COUNT is fine; its shape is not. Every poll after the "
        f"first busy one must read busy until one final idle: a stale/absent "
        f"record is a detour through drain_await_fresh (the OTHER resume "
        f"site), and a ledger ending on busy is a force-fire. {context}"
    )
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, (
        f"expected a defer line before the resume; {context}"
    )
    assert f"resuming restart of {UNIT_R}: drained" in result.stdout, (
        f"expected the in-loop idle resume line; {context}"
    )
    assert "force-restarting" not in result.stdout.lower(), (
        f"expected a resume, not a force-fire; {context}"
    )
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r} "
        f"{context}"
    )


def _run_in_loop_resume(tmp_path, *, stall_timeout, **extra):
    """`_run_busy_unit_through` for the in-loop resume: UNIT_R drains once the
    gate has polled it busy, and the busy grace is derived from
    `stall_timeout` (the ONE binding, see _IN_LOOP_RESUME_STALL_TIMEOUT_SECS)
    so a regressed resume stalls out instead of force-firing. `extra` goes to
    `_run_busy_unit_through` as is."""
    return _run_busy_unit_through(
        tmp_path, [_Rewrite(after="busy", to=_HB_IDLE)],
        stall_timeout=stall_timeout,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(wait_proof_grace_secs(stall_timeout)),
        **extra,
    )


def test_busy_unit_that_drains_mid_defer_resumes_and_restarts(tmp_path):
    """The ordinary successful outcome of a --drain redeploy: drain_gate's
    IN-LOOP idle verdict (scripts/restart-all-orchestrators.sh::drain_gate,
    the `verdict == "idle"` arm reached straight from its busy poll loop,
    before any stale/absent handoff). A unit that goes busy, then drains
    WHILE deferred, must resume the restart from inside the poll loop rather
    than waiting out the full busy grace. The drain lands only after the
    gate's first busy poll, so the defer-then-resume order does not depend on
    how fast the script starts."""
    result, state, polls = _run_in_loop_resume(
        tmp_path, stall_timeout=_IN_LOOP_RESUME_STALL_TIMEOUT_SECS,
    )

    _assert_resumed_from_the_busy_loop(result, state, polls)


def test_a_slow_start_still_defers_before_the_drain_lands(tmp_path):
    """The test above with the gate's first poll landing AFTER the drain, as
    host load makes it land: the 2026-09-23 merge-gate red.

    BASH_ENV is sourced by bash before the script's first line, so the late
    start is charged to the run's first no-progress stretch, the same stall
    budget real slowness is, and modelling it needs no change to
    FAKE_SYSTEMCTL_SRC, whose verbatim mirror lives in
    tests/scripts/test_orchestrator_watchdog.py. The stall bound is the test
    above's plus the deterministic stall, so the first no-progress stretch
    keeps that test's headroom after paying the stall, and every later
    stretch, which does not pay it, has the stall's worth more.
    """
    slow_start = tmp_path / "slow-start.sh"
    slow_start.write_text(f"sleep {_SLOW_START_SECS}\n")

    result, state, polls = _run_in_loop_resume(
        tmp_path, stall_timeout=_IN_LOOP_RESUME_STALL_TIMEOUT_SECS + _SLOW_START_SECS,
        BASH_ENV=str(slow_start),
    )

    _assert_resumed_from_the_busy_loop(result, state, polls)


def test_the_in_loop_resume_completes_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 12058 (pass 20261128T081954-ad1ad6) made
    deterministic. The run is correct and keeps making progress, so it must
    complete however long its interpreter starts take."""
    result, state, polls = _run_in_loop_resume(
        tmp_path, stall_timeout=_IN_LOOP_RESUME_STALL_TIMEOUT_SECS,
        spawn_latency_secs=_STARVED_IN_LOOP_SPAWN_LATENCY_SECS,
    )

    _assert_resumed_from_the_busy_loop(result, state, polls)
    starved_starts = len(state["calls"]) + len(polls)
    assert starved_starts * _STARVED_IN_LOOP_SPAWN_LATENCY_SECS > _IN_LOOP_RESUME_STALL_TIMEOUT_SECS, (
        f"{starved_starts} starved interpreter starts sleep only "
        f"{starved_starts * _STARVED_IN_LOOP_SPAWN_LATENCY_SECS}s in all, inside the "
        f"{_IN_LOOP_RESUME_STALL_TIMEOUT_SECS}s bound, so a whole-run bound of that size "
        "would not have killed this run either and this guard proves nothing; raise "
        "_STARVED_IN_LOOP_SPAWN_LATENCY_SECS"
    )


@pytest.mark.parametrize(
    "verdict_label, overrides", [("stale", _HB_STALE), ("absent", None)],
    ids=["stale", "absent"],
)
def test_unit_that_stops_heartbeating_mid_defer_drops_into_the_shorter_grace(
    tmp_path, verdict_label, overrides,
):
    """A unit that stops heartbeating WHILE deferred (e.g. it crashed
    mid-merge) must drop into the shorter bounded stale/absent grace instead
    of waiting out the rest of the busy grace -- drain_gate's in-loop
    stale/absent re-classification (scripts/restart-all-orchestrators.sh::
    drain_gate, the `verdict == "stale"/"absent"` block inside its busy poll
    loop that hands off to drain_await_fresh) and that block's trailing
    `else` arm, which proceeds once the shorter grace elapses with the
    heartbeat still unfresh. Parametrized over the two ways a dead unit
    stops reporting: its heartbeat ages out ("stale") or its file
    disappears entirely ("absent") -- drain_gate treats both identically.

    The busy grace (60s, via wait_proof_grace_secs) and the unknown grace (0s)
    are deliberately asymmetric, and that asymmetry IS the assertion: this
    run only completes in a few seconds because ORCH_DRAIN_UNKNOWN_GRACE_SECS
    is 0. A regression that kept waiting out the 60s busy grace instead would
    still eventually restart with the same "proceeding" text, but only after
    consuming the whole busy grace -- which is exactly what the RED proof
    (mutant MB) demonstrates via the run's stall bound.
    """
    # ONE binding feeding both the grace and the timeout -- see
    # df_pytest_isolation.py::wait_proof_grace_secs. Deliberately unreachable here:
    # the point is that the run finishes long before this busy grace would.
    stall_timeout = 15

    result, state, polls = _run_busy_unit_through(
        tmp_path, [_Rewrite(after="busy", to=overrides)],
        stall_timeout=stall_timeout,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(wait_proof_grace_secs(stall_timeout)),
        ORCH_DRAIN_UNKNOWN_GRACE_SECS="0",
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    # THE LOAD-BEARING ASSERTION: drain_gate's TOP-LEVEL stale/absent path
    # -- the early `return 0` it takes on the verdict from its very first
    # drain_await_fresh, above the defer line -- prints a byte-identical
    # "proceeding" line but returns BEFORE any defer line, so this is what
    # proves the IN-LOOP re-classification block ran, not the top-level path
    # with the unit simply starting stale/absent. The rewrite waits for the
    # gate's first busy poll, so correct code cannot reach that top-level path.
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, (
        f"expected a defer line before the re-classification; got "
        f"stdout={result.stdout!r}"
    )
    assert (
        f"proceeding with restart of {UNIT_R}: heartbeat {verdict_label} "
        "after 0s grace"
    ) in result.stdout, (
        f"expected the shorter-grace proceed line; got stdout={result.stdout!r}"
    )
    assert "force-restarting" not in result.stdout.lower(), (
        f"expected the shorter unknown grace, not the busy grace; got "
        f"stdout={result.stdout!r}"
    )
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )
    assert (verdict_label, UNIT_R) in polls, (
        f"the gate never READ the {verdict_label} rewrite: ledger={polls!r} "
        f"stdout={result.stdout!r}"
    )


def test_unit_that_stops_heartbeating_mid_defer_proceeds_after_a_nonzero_grace_elapses(
    tmp_path,
):
    """Sibling of test_unit_that_stops_heartbeating_mid_defer_drops_into_the_
    shorter_grace, covering the arm that test's ORCH_DRAIN_UNKNOWN_GRACE_SECS=0
    cannot reach (reviewer_comprehensive #5): with a grace of 0,
    the stale/absent poll loop in
    scripts/restart-all-orchestrators.sh::drain_await_fresh breaks on its
    FIRST elapsed-check, before ever sleeping or re-reading the heartbeat --
    so the "poll at least once with a nonzero grace, never see a fresh
    reading, then proceed" combination, entered from the MID-DEFER
    drain_await_fresh call nested inside drain_gate's busy poll loop (rather
    than from drain_gate's own opening await), had no test at all (only the
    top-level entry point had a same-shaped zero-grace test; neither entry
    had a nonzero one). A heartbeat that STAYS stale once the gate has seen
    it busy (no further rewrite -- unlike the tests below, which hand the
    gate a fresh reading afterwards, this one deliberately lets the grace
    genuinely elapse) with a small nonzero grace forces at least one real
    sleep-and-recheck cycle before the grace elapses.
    """
    # ONE binding feeding both the grace and the timeout -- see
    # df_pytest_isolation.py::wait_proof_grace_secs. Deliberately unreachable here.
    stall_timeout = 15
    unknown_grace = 3

    result, state, polls = _run_busy_unit_through(
        tmp_path, [_Rewrite(after="busy", to=_HB_STALE)],
        stall_timeout=stall_timeout,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(wait_proof_grace_secs(stall_timeout)),
        ORCH_DRAIN_UNKNOWN_GRACE_SECS=str(unknown_grace),
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, (
        f"expected a defer line before the re-classification; got "
        f"stdout={result.stdout!r}"
    )
    assert (
        f"proceeding with restart of {UNIT_R}: heartbeat stale "
        f"after {unknown_grace}s grace"
    ) in result.stdout, (
        f"expected the nonzero-grace proceed line; got stdout={result.stdout!r}"
    )
    assert "force-restarting" not in result.stdout.lower(), (
        f"expected the shorter unknown grace, not the busy grace; got "
        f"stdout={result.stdout!r}"
    )
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )
    assert ("stale", UNIT_R) in polls, (
        f"the gate never READ the stale rewrite: ledger={polls!r} "
        f"stdout={result.stdout!r}"
    )


@pytest.mark.parametrize(
    "verdict_label, overrides", [("stale", _HB_STALE), ("absent", None)],
    ids=["stale", "absent"],
)
def test_unit_that_drains_during_the_unknown_grace_resumes_after_the_await(
    tmp_path, verdict_label, overrides,
):
    """drain_gate's SECOND resume site: the post-drain_await_fresh idle
    verdict (scripts/restart-all-orchestrators.sh::drain_gate, the
    `verdict == "idle"` arm nested inside its in-loop stale/absent handoff,
    which reads _DRAIN_VERDICT rather than making a fresh
    drain_check_verdict call). A unit that stops
    heartbeating mid-defer -- via either way a dead unit stops reporting,
    "stale" or "absent" (parametrized to match its sibling,
    test_unit_that_stops_heartbeating_mid_defer_drops_into_the_shorter_grace;
    reviewer_comprehensive #5 -- this test previously covered only "stale")
    -- then comes back drained WHILE still inside the bounded unknown grace,
    must resume the restart from there.

    THE DISCRIMINATOR: this site's resume line
    (f"resuming restart of {UNIT_R}: drained") is byte-identical to the
    in-loop resume site's (drain_gate's `verdict == "idle"` arm reached
    straight from the busy poll loop, pinned by
    test_busy_unit_that_drains_mid_defer_resumes_and_restarts), so the two
    can't be told apart by text. They're told apart by a POLL COUNT instead,
    in the script's own clock (see _polls_outlasting): drain_await_fresh
    never consults the force-fire clock, and the idle rewrite waits for one
    more stale/absent poll than the outer busy loop can make before its
    _SHORT_FORCE_FIRE_SECS deadline. Had control stayed in that loop, it
    would have force-fired before the idle was ever written, so a resume
    line with no force line proves the idle was read INSIDE
    drain_await_fresh. Do not "simplify" the idle rewrite's
    `polls=_polls_outlasting(...)` count; it is the assertion.

    That proof reads the script's own clock, but REACHING the scenario is
    not load-proof: the stale/absent rewrite must still win the one race
    documented at _SHORT_FORCE_FIRE_SECS. Losing it force-fires with no
    detour, which fails the force-line assertion here and can never pass it.
    """
    # ORCH_DRAIN_UNKNOWN_GRACE_SECS is the must-never-elapse bound here (the
    # unit drains on its own a few polls into it); ONE binding still feeds it
    # from stall_timeout, per df_pytest_isolation.py::wait_proof_grace_secs.
    stall_timeout = 20
    outlasting = _polls_outlasting(_SHORT_FORCE_FIRE_SECS)

    result, state, polls = _run_busy_unit_through(
        tmp_path,
        [
            _Rewrite(after="busy", to=overrides),
            _Rewrite(after=verdict_label, to=_HB_IDLE, polls=outlasting),
        ],
        stall_timeout=stall_timeout,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(_SHORT_FORCE_FIRE_SECS),
        ORCH_DRAIN_UNKNOWN_GRACE_SECS=str(wait_proof_grace_secs(stall_timeout)),
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, (
        f"expected a defer line before the stale interlude; got "
        f"stdout={result.stdout!r}"
    )
    assert f"resuming restart of {UNIT_R}: drained" in result.stdout, (
        f"expected the post-await idle resume line; got stdout={result.stdout!r}"
    )
    # THE SITE-2 PROOF -- see the docstring's poll-count argument.
    assert "force-restarting" not in result.stdout.lower(), (
        f"expected the resume to come from inside drain_await_fresh, not a "
        f"force-fire; got stdout={result.stdout!r}"
    )
    # Fail-toward-convergence proof: the resume must come from the idle
    # verdict itself, not from the unknown grace merely elapsing.
    assert "proceeding with restart" not in result.stdout, (
        f"expected the idle verdict to resume the restart, not the unknown "
        f"grace elapsing; got stdout={result.stdout!r}"
    )
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )
    busy, unfresh, idle = ("busy", UNIT_R), (verdict_label, UNIT_R), ("idle", UNIT_R)
    assert busy in polls and polls == (
        [busy] * polls.count(busy) + [unfresh] * polls.count(unfresh) + [idle]
    ), (
        f"expected one or more busy polls, then {verdict_label} polls, then "
        f"exactly one idle poll; ledger={polls!r} stdout={result.stdout!r}"
    )
    assert polls.count(unfresh) >= outlasting, (
        f"the ledger's shape is fine; its {verdict_label} run is not. The idle "
        f"rewrite waits for {outlasting} {verdict_label} polls, so a shorter "
        f"run means something other than that count released it, and the "
        f"site-2 proof above no longer holds. ledger={polls!r} "
        f"stdout={result.stdout!r}"
    )


def test_busy_stale_busy_oscillation_does_not_reset_the_force_fire_anchor(tmp_path):
    """The deliberate NON-reset of `start_secs` in drain_gate's
    busy-resumption arm (scripts/restart-all-orchestrators.sh::drain_gate,
    the `elif verdict == "busy"` arm of its in-loop stale/absent handoff --
    the one carrying the "anchored once ... can't defer the forced restart
    indefinitely" comment): a unit that goes busy -> stale -> busy again
    must NOT get a fresh force-fire deadline on the second busy reading --
    the deadline is anchored to when the unit FIRST went busy.

    The unit goes stale once the gate has seen it busy, comes back busy once
    the gate has polled the stale state _polls_outlasting(F) times (F =
    _SHORT_FORCE_FIRE_SECS), and drains -- the idle TRAP -- once the gate
    has polled busy again. By _polls_outlasting's lemma, that counted stale
    run alone carries the script at least F seconds past its first defer, so
    the two counterfactuals differ in what the script does next, measured in
    its own clock:
      - Anchor PRESERVED (correct): elapsed already exceeds F when the unit
        re-defers, so the very next loop-top check force-fires. Exactly one
        busy poll follows the stale run and the trap is never read: a force
        line and no resume line.
      - Anchor RESET (the regression): elapsed restarts at 0, so the loop
        polls again, reads the trap and prints "resuming restart of <unit>:
        drained". Even if the trap lands late, the ledger shows a second busy
        poll after the stale run.
    Every assertion below reads what the script itself did, its stdout and
    its own poll ledger: exactly two defer lines (the initial one plus the
    re-defer after the stale interlude, itself independent corroboration
    that the oscillation happened), a force line PRESENT, a resume line
    ABSENT, and a ledger that ends on the stale run followed by exactly one
    busy poll. Host load cannot turn a reset anchor into a pass. REACHING
    the oscillation is not load-proof, though: the first (busy->stale)
    rewrite must win the one race documented at _SHORT_FORCE_FIRE_SECS.
    Losing it force-fires after a single defer, which fails the defer-count
    assertion.
    """
    # ORCH_DRAIN_UNKNOWN_GRACE_SECS is a must-never-elapse bound here (the
    # unit comes back busy on its own a few polls into it), so this site wants
    # the LARGEST stall bound a wait-proving test may legally take -- which
    # is precisely what WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS is defined to be.
    # The 22 -> wait_proof_grace_secs(22)=88 <= 90 derivation, and why that
    # ceiling is load-bearing, live ONCE at that constant in
    # df_pytest_isolation and are deliberately not re-spelled here (task 4890
    # amendment): a bare literal would survive a move of
    # WAIT_PROOF_GRACE_MULTIPLIER or LEAK_SELF_TERMINATION_CEILING_SECS with a
    # silently-wrong comment, out of reach of
    # test_the_spawn_timeout_cap_is_the_largest_the_ceiling_permits, which
    # pins the constant but cannot see a copy of its arithmetic.
    stall_timeout = WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS
    outlasting = _polls_outlasting(_SHORT_FORCE_FIRE_SECS)

    result, state, polls = _run_busy_unit_through(
        tmp_path,
        [
            _Rewrite(after="busy", to=_HB_STALE),
            _Rewrite(after="stale", to=_HB_BUSY, polls=outlasting),
            _Rewrite(after="busy", to=_HB_IDLE),  # the TRAP -- see the docstring
        ],
        stall_timeout=stall_timeout,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(_SHORT_FORCE_FIRE_SECS),
        ORCH_DRAIN_UNKNOWN_GRACE_SECS=str(wait_proof_grace_secs(stall_timeout)),
    )

    context = f"ledger={polls!r} stdout={result.stdout!r}"
    assert result.returncode == 0, f"{context} stderr={result.stderr!r}"
    defer_count = result.stdout.count(f"deferring restart of {UNIT_R}: mid-merge")
    assert defer_count == 2, (
        f"expected exactly two defer lines (initial + re-defer after the "
        f"stale interlude), which also independently catches a disabled "
        f"stale/absent handoff; got count={defer_count} {context}"
    )
    # THE ANCHOR PROOF -- see the docstring's two counterfactuals.
    assert f"resuming restart of {UNIT_R}: drained" not in result.stdout, (
        f"expected NO resume line -- one here means start_secs was reset "
        f"on the busy-resumption arm; {context}"
    )
    assert f"force-restarting {UNIT_R}" in result.stdout, (
        f"expected the preserved anchor to force-fire on the loop-top check "
        f"right after the re-defer: the counted stale run had already carried "
        f"the script past F={_SHORT_FORCE_FIRE_SECS}s; {context}"
    )
    assert ["--user", "restart", UNIT_R] in state["calls"], (
        f"expected a restart call for {UNIT_R}; got calls={state['calls']!r}"
    )
    stale, busy = ("stale", UNIT_R), ("busy", UNIT_R)
    assert polls.count(stale) >= outlasting, (
        f"the ledger holds {polls.count(stale)} stale poll(s), expected >= "
        f"{outlasting}: the busy rewrite waits for that many, so fewer means "
        f"something other than that count ended the stale run, and the "
        f"script may not have been past F={_SHORT_FORCE_FIRE_SECS}s when it "
        f"re-deferred. {context}"
    )
    assert polls[-2:] == [stale, busy], (
        f"the ledger's stale COUNT is fine; its ending is not. After the "
        f"stale run the gate must poll busy exactly ONCE -- the re-defer read "
        f"-- and then force-fire. A second poll means the loop kept polling "
        f"past F, i.e. start_secs was reset on the busy-resumption arm. "
        f"{context}"
    )


# ---------------------------------------------------------------------------
# The in-flight fleet-redeploy lease (task 4755), producer side, under the
# orchestrator-fleet sweep lock (task 9754, S24 gamma).
#
# INVARIANT: for as long as a sweep is running it holds the kernel flock on
# `<ORCH_FLEET_LEASE>.orchestrator-fleet.sweep.lock`, and the lease's keyed
# `orchestrator-fleet` entry records its own pid, the epoch it started and the
# units it is restarting right now. The entry is gone again on every exit path
# the shell can catch; the lock is gone on every exit path at all, SIGKILL
# included, because the kernel drops it with the last descriptor. A second
# sweep of the same tier waits up to --lease-wait SECS for the lock and is
# refused with exit 75 when it does not get it.
#
# This half of the suite owns MID-SWEEP observation, SIGNAL handling and the
# concurrency rows, matching how the two suites already divide; the exit-path
# lifecycle assertions that pair with the clock stamp live in
# tests/scripts/test_restart_all_orchestrators.py.
# ---------------------------------------------------------------------------

UNIT_S = synthetic_unit("solar")
_FLEET_TIER = "orchestrator-fleet"
_LEASE_ENTRY_KEYS = {"pid", "started_ts", "current_units"}


def _lease_observations(state_path):
    """Every mid-sweep lease snapshot the fake systemctl recorded, in order."""
    return _load_state(state_path).get("lease_observations", [])


def _sweep_lock_path(lease_path):
    return Path(f"{lease_path}.{_FLEET_TIER}.sweep.lock")


def _sweep_lock_is_free(lease_path):
    """`flock -n` on a fresh descriptor: exit 0 means nobody holds the lock."""
    lock = _sweep_lock_path(lease_path)
    return not lock.exists() or subprocess.run(["flock", "-n", str(lock), "true"]).returncode == 0


def _has_child_named(pid, name):
    """Whether *pid* has a direct child whose comm is *name*, read from /proc."""
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            text = stat.read_text()
        except OSError:
            continue
        comm = text[text.index("(") + 1:text.rindex(")")]
        ppid = int(text[text.rindex(")") + 2:].split()[1])
        if ppid == pid and comm == name:
            return True
    return False


def _lease_cli(lease_path, *argv):
    """Run the C2 lease CLI the way an operator would, against *lease_path*."""
    return subprocess.run(
        [sys.executable, "-m", "shared.fleet_coordination", "lease", *argv],
        env={**os.environ, "ORCH_FLEET_LEASE": str(lease_path)},
        capture_output=True,
        text=True,
        timeout=60,
    )


@contextlib.contextmanager
def _sweep_in_background(
    bin_dir, state_path, fleet_dir, lease_path, *extra_args, env=None, ready=None,
):
    """Spawn the sweep, yield (popen, pgid) once *ready* holds, always reap.

    *ready* defaults to "its lease is on disk". A foreground
    `run_in_new_session` cannot serve the signal tests: they need to signal a
    sweep that is still running, and the only way to know one has got as far
    as acquiring its lease is to watch for the file. Session isolation and the
    group kill are kept -- `start_new_session=True` plus a pgid frozen at spawn
    is exactly `run_in_new_session`'s own defence, and for the same task-845
    reason (`os.getpgid` on a reaped-and-recycled pid resolves the NEW owner's
    group). The `finally` is what honours the task-3798 leaked drain-process
    guard: whatever the test did or failed to do, the whole group is SIGKILLed
    before the test returns.
    """
    full_env = dict(os.environ)
    full_env["PATH"] = f"{bin_dir}{os.pathsep}{full_env['PATH']}"
    full_env["FAKE_SYSTEMCTL_STATE"] = str(state_path)
    full_env["ORCH_FLEET_DIR"] = str(fleet_dir)
    full_env["ORCH_FLEET_LEASE"] = str(lease_path)
    if env:
        full_env.update(env)

    def lease_written(_proc):
        return lease_path.exists()

    is_ready = lease_written if ready is None else ready
    proc = subprocess.Popen(
        ["bash", str(SCRIPT), *extra_args],
        env=full_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    pgid = proc.pid
    try:
        deadline = time.monotonic() + load_scaled_grace(
            10, cap_secs=WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS,
        )
        while not is_ready(proc):
            assert proc.poll() is None, (
                f"the sweep exited (rc={proc.returncode}) before it was ready "
                f"(lease {lease_path})"
            )
            assert time.monotonic() < deadline, (
                f"the sweep never became ready while it ran (lease {lease_path})"
            )
            time.sleep(0.05)
        yield proc, pgid
    finally:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.communicate(timeout=10)


def _await_gate_poll(proc, trace_path, poll):
    """Return once the backgrounded sweep's drain-poll ledger holds *poll*.

    *poll* is a (verdict, unit) record. Fails, carrying the sweep's output, if
    the sweep exits first, and fails at a must-not-hang deadline.
    """
    deadline = time.monotonic() + load_scaled_grace(
        10, cap_secs=WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS,
    )
    while poll not in read_drain_poll_trace(trace_path, complete_only=True):
        if proc.poll() is not None:
            stdout, stderr = proc.communicate(timeout=10)
            pytest.fail(
                f"the sweep exited (rc={proc.returncode}) before its gate polled "
                f"{poll!r}; ledger="
                f"{read_drain_poll_trace(trace_path, complete_only=True)!r} "
                f"stdout={stdout!r} stderr={stderr!r}"
            )
        assert time.monotonic() < deadline, (
            f"the sweep's gate never polled {poll!r}; ledger="
            f"{read_drain_poll_trace(trace_path, complete_only=True)!r}"
        )
        time.sleep(0.05)


def _parked_sweep_env(trace_path):
    """Busy heartbeat + a grace far longer than any test: the sweep parks in
    drain_gate's defer loop, which is what gives a test a holder to work on."""
    return {
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_RESTART_FORCE_FIRE_AFTER_SECS": str(
            wait_proof_grace_secs(load_scaled_grace(
                10, cap_secs=WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS,
            ))
        ),
        "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
    }


class _Holder(NamedTuple):
    proc: subprocess.Popen
    pgid: int
    lease_path: Path
    fleet_dir: Path


@contextlib.contextmanager
def _parked_holder(tmp_path):
    """A --drain sweep holding the orchestrator-fleet lock, parked on UNIT_R."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=False, ts_epoch=time.time())
    with _sweep_in_background(
        bin_dir, state_path, fleet_dir, lease_path, "--drain",
        env=_parked_sweep_env(trace_path),
    ) as (proc, pgid):
        _await_gate_poll(proc, trace_path, ("busy", UNIT_R))
        yield _Holder(proc, pgid, lease_path, fleet_dir)


def _second_fake(tmp_path):
    """A second sweep's own fake systemctl, so its calls are counted apart."""
    second = tmp_path / "second"
    second.mkdir()
    return _make_fake_systemctl(
        second, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )


def _drain_requests(fleet_dir):
    return {
        path.name: path.read_bytes() for path in sorted(fleet_dir.glob("*.drain.json"))
    }


def test_lease_is_held_mid_sweep_and_names_the_sweeps_own_pid(tmp_path):
    """(a) While the sweep runs, it holds the sweep lock, and the lease's keyed
    orchestrator-fleet entry records {pid, started_ts, current_units}.

    `pid` is asserted to be the SWEEP's pid, not merely a positive integer:
    the fake reads /proc/<pid>/cmdline at observation time. The lock is
    probed at every systemctl call with `flock -n` on a fresh descriptor.
    """
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )

    result = _run_script(bin_dir, state_path, fleet_dir, env={"RESTART_VERIFY_TIMEOUT": "5"})

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    all_observations = _lease_observations(state_path)
    assert all_observations and all(o["sweep_lock_held"] is True for o in all_observations), (
        f"the sweep lock must read held at every systemctl call; "
        f"observations={all_observations!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    observations = [o for o in all_observations if o["lease"] is not None]
    assert len(observations) == len(all_observations), (
        f"every systemctl call must see the sweep's keyed entry on disk; "
        f"observations={all_observations!r}"
    )
    for obs in observations:
        assert obs["lease_body"]["schema"] == 1, obs["lease_body"]
        assert set(obs["lease_body"]["tiers"]) == {_FLEET_TIER}, obs["lease_body"]
        lease = obs["lease"]
        assert set(lease) == _LEASE_ENTRY_KEYS, (
            f"the entry must carry exactly pid/started_ts/current_units; got {lease!r}"
        )
        assert isinstance(lease["pid"], int) and lease["pid"] > 0, (
            f"pid must be a positive int; got {lease['pid']!r}"
        )
        assert obs["pid_cmdline"] is not None and "restart-all-orchestrators.sh" in obs["pid_cmdline"], (
            f"the lease pid {lease['pid']} must be the sweep's own process; "
            f"/proc said {obs['pid_cmdline']!r}"
        )
        assert isinstance(lease["started_ts"], (int, float)), (
            f"started_ts must be numeric; got {lease['started_ts']!r}"
        )
        assert 0 <= obs["observed_at"] - lease["started_ts"] < 300, (
            f"started_ts {lease['started_ts']!r} is not a plausible epoch for a "
            f"sweep observed at {obs['observed_at']!r}"
        )


def _assert_lease_current_units_walk_ordered_units(tmp_path, *, spawn_latency_secs=None) -> int:
    """Returns how many interpreter starts the sweep made."""
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path,
        running_units=[UNIT_R, UNIT_S],
        units={UNIT_R: {"scenario": "fresh"}, UNIT_S: {"scenario": "fresh"}},
    )
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path,
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "SELF_UNIT": UNIT_R,
        },
    )

    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    observations = [o for o in _lease_observations(state_path) if o["lease"] is not None]
    # Dedup CONSECUTIVE repeats only: each unit is the subject of several
    # systemctl calls, and what is under test is the order of the transitions,
    # not how many calls each unit happened to make.
    walk = []
    for obs in observations:
        value = obs["lease"]["current_units"]
        if not walk or walk[-1] != value:
            walk.append(value)
    assert walk == [[], [UNIT_S], [UNIT_R]], (
        f"current_units must start empty (the lease is acquired before any unit "
        f"is enumerated), then follow ordered_units with SELF_UNIT={UNIT_R} "
        f"last; got {walk!r} from observations={observations!r}"
    )
    # The gate runs BEFORE the restart, so a unit deferred for its whole busy
    # grace is still correctly named as current -- pinned by the fact that the
    # unit's very first observed call already sees its own name.
    first_for_self = next(
        o for o in observations if o["args"][:2] == ["restart", UNIT_R]
    )
    assert first_for_self["lease"]["current_units"] == [UNIT_R], (
        f"the lease must already name {UNIT_R} by the time it is restarted; "
        f"got {first_for_self!r}"
    )
    return len(_load_state(state_path)["calls"])


def test_lease_current_units_advance_in_ordered_units_order(tmp_path):
    """(b) `current_units` names the unit being restarted RIGHT NOW.

    This is the field the liveness probe scopes its suppression on, so a lease
    that named only "some sweep is running" would force a blanket liveness
    disable -- which I5 forbids. Two units, with SELF_UNIT among them, also
    pins the deferred-self ordering: ordered_units puts everything except
    SELF_UNIT first in enumeration order and appends SELF_UNIT last, so
    current_units must walk [UNIT_S] then [UNIT_R] even though list-units
    reported [UNIT_R, UNIT_S].
    """
    _assert_lease_current_units_walk_ordered_units(tmp_path)


# Same rationale as _STARVED_STALE_GRACE_SPAWN_LATENCY_SECS.
_STARVED_LEASE_WALK_SPAWN_LATENCY_SECS = 4


@pytest.mark.timing(
    reason=(
        "interpreter-start latency is under test: a starved but progressing sweep must "
        "still walk current_units in ordered_units order, and must not trip the stall bound"
    ),
)
def test_lease_current_units_advance_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 13548 (pass 20261210T042510-d9c692) made
    deterministic. The sweep is correct and keeps making progress, so its lease
    must walk ordered_units however slow its interpreter starts are."""
    started = time.monotonic()
    starts = _assert_lease_current_units_walk_ordered_units(
        tmp_path, spawn_latency_secs=_STARVED_LEASE_WALK_SPAWN_LATENCY_SECS,
    )
    _assert_genuinely_starved(
        sweep_secs=time.monotonic() - started,
        starts=starts,
        latency_secs=_STARVED_LEASE_WALK_SPAWN_LATENCY_SECS,
        latency_name="_STARVED_LEASE_WALK_SPAWN_LATENCY_SECS",
        whole_run_bound_secs=inspect.signature(_run_script).parameters["timeout"].default,
    )


def test_sigterm_mid_sweep_releases_the_lease(tmp_path):
    """(g) A SIGTERMed sweep releases its entry, and its lock is free after.

    An untrapped SIGTERM kills the shell WITHOUT running an EXIT trap, so this
    fails against a naive `trap ... EXIT` alone. Operators stop a sweep this
    way (`systemctl --user stop`, a killed transient unit).
    """
    with _parked_holder(tmp_path) as holder:
        assert holder.lease_path.exists()
        # The GROUP, so the foreground `sleep` dies too: bash defers a trap
        # until the running foreground command returns, so signalling the
        # shell alone would stall the release for a whole poll interval.
        os.killpg(holder.pgid, signal.SIGTERM)
        stdout, stderr = holder.proc.communicate(timeout=30)

    assert not holder.lease_path.exists(), (
        f"a SIGTERMed sweep must release its entry, and with no other tier the "
        f"file; {holder.lease_path} still holds {holder.lease_path.read_text()!r}. "
        f"stdout={stdout!r} stderr={stderr!r}"
    )
    assert _sweep_lock_is_free(holder.lease_path), (
        f"the SIGTERMed sweep's lock must be free afterwards. stdout={stdout!r} stderr={stderr!r}"
    )


def test_sigkill_mid_sweep_leaves_the_lease_behind_by_design(tmp_path):
    """(h) SIGKILL strands the entry -- BY DESIGN -- and the kernel frees the tier.

    SIGKILL is uncatchable, so no trapping can make the producer clean up its
    entry. What frees the tier is the kernel lock, not the entry's age: the
    lock goes with the last descriptor, so a second sweep with --lease-wait 0
    starts at once, displaces the stranded entry and says so (row 5).
    """
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    # Fault injection, not the remedy: widens the acquire->advance window so a
    # regression to snapshotting on the lease's first appearance fails the
    # current_units precondition below.
    acquire_to_advance_latency_secs = 0.5
    _install_spawn_latency(bin_dir, acquire_to_advance_latency_secs)
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=False, ts_epoch=time.time())
    trace_path = tmp_path / "drain-poll-trace.tsv"

    with _sweep_in_background(
        bin_dir, state_path, fleet_dir, lease_path, "--drain",
        env=_parked_sweep_env(trace_path),
    ) as (proc, pgid):
        # The sweep rewrites its entry once per unit before its gate parks; once
        # parked on UNIT_R it rewrites nothing more until its grace ends.
        _await_gate_poll(proc, trace_path, ("busy", UNIT_R))
        held = lease_path.read_bytes()
        assert json.loads(held)["tiers"][_FLEET_TIER]["current_units"] == [UNIT_R], (
            f"the snapshot must be the entry the sweep holds while parked on "
            f"{UNIT_R}; a snapshot of an earlier write is a moving target the "
            f"sweep may still overwrite before the kill. held={held!r}"
        )
        os.killpg(pgid, signal.SIGKILL)
        proc.communicate(timeout=30)
        assert wait_pid_gone(proc.pid), "the SIGKILLed sweep must actually be gone"

    assert lease_path.exists() and lease_path.read_bytes() == held, (
        "SIGKILL is uncatchable, so the stranded entry must be byte-equal to "
        "what the sweep held -- if it is gone, something other than a sweep is "
        "deleting leases"
    )

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--lease-wait", "0",
        env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_FLEET_LEASE": str(lease_path)},
        timeout=60,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, (
        f"the kernel freed the SIGKILLed sweep's lock, so a second sweep must "
        f"proceed at once. {context}"
    )
    assert f"displacing the {_FLEET_TIER} lease entry" in result.stdout + result.stderr, (
        f"the second sweep must say it displaced the stranded entry. {context}"
    )


def test_a_second_sweep_is_refused_75_naming_the_holder(tmp_path):
    """Row 3: a second same-tier sweep with the default --lease-wait exits 75,
    names the holder's pid, units and age, and restarts and drains nothing."""
    with _parked_holder(tmp_path) as holder:
        bin_dir, state_path = _second_fake(tmp_path)
        result = _run_script(
            bin_dir, state_path, holder.fleet_dir, "--drain",
            env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_FLEET_LEASE": str(holder.lease_path)},
            timeout=60,
        )
        requests = _drain_requests(holder.fleet_dir)

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    assert f"pid {holder.proc.pid}" in result.stderr, context
    assert UNIT_R in result.stderr, context
    assert re.search(r"age \d+s", result.stderr), context
    assert _load_state(state_path)["calls"] == [], (
        f"a refused sweep must make no systemctl call at all. {context}"
    )
    assert all(
        json.loads(body)["sweep_pid"] == holder.proc.pid for body in requests.values()
    ), f"no drain request may carry the refused sweep's pid; got {requests!r}. {context}"


def test_a_waiting_sweep_proceeds_once_the_holder_is_signalled(tmp_path):
    """Row 3b: a sweep given --lease-wait waits for the lock without blocking the
    holder's own lease writes, and proceeds once the holder exits."""
    with _parked_holder(tmp_path) as holder:
        bin_dir, state_path = _second_fake(tmp_path)
        with _sweep_in_background(
            bin_dir, state_path, holder.fleet_dir, holder.lease_path,
            "--lease-wait", "120",
            env={"RESTART_VERIFY_TIMEOUT": "5"},
            ready=lambda proc: _has_child_named(proc.pid, "flock"),
        ) as (waiter, _waiter_pgid):
            holder_pid = str(holder.proc.pid)
            for argv in (
                ("set-units", "--tier", _FLEET_TIER, "--pid", holder_pid, UNIT_S),
                ("release", "--tier", _FLEET_TIER, "--pid", holder_pid),
            ):
                completed = _lease_cli(holder.lease_path, *argv)
                assert completed.returncode == 0, (argv, completed.stdout, completed.stderr)
                assert waiter.poll() is None, (
                    f"the waiter must still be waiting after `lease {argv[0]}` completed"
                )
            os.killpg(holder.pgid, signal.SIGTERM)
            holder.proc.communicate(timeout=30)
            stdout, stderr = waiter.communicate(timeout=120)

    assert waiter.returncode == 0, f"stdout={stdout!r} stderr={stderr!r}"
    assert ["restart", UNIT_R] in [
        [a for a in call if a != "--user"] for call in _load_state(state_path)["calls"]
    ], f"the waiter must have run its sweep. stdout={stdout!r} stderr={stderr!r}"


def test_a_waiting_sweep_is_refused_75_when_the_holder_outlives_the_wait(tmp_path):
    """Row 3b, the other arm: --lease-wait shorter than the holder's run exits 75."""
    with _parked_holder(tmp_path) as holder:
        bin_dir, state_path = _second_fake(tmp_path)
        result = _run_script(
            bin_dir, state_path, holder.fleet_dir, "--lease-wait", "1",
            env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_FLEET_LEASE": str(holder.lease_path)},
            timeout=60,
        )

    assert result.returncode == 75, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert _load_state(state_path)["calls"] == [], result.stderr


def test_a_refused_drain_sweep_leaves_the_holders_entry_and_requests_alone(tmp_path):
    """Row 9: under --drain the refused sweep exits 75 before writing any drain
    request; the holder's entry and request are byte-identical afterwards, and
    the refused run's own EXIT-trap release does not change its 75."""
    with _parked_holder(tmp_path) as holder:
        entry_before = holder.lease_path.read_bytes()
        requests_before = _drain_requests(holder.fleet_dir)
        assert requests_before, "the parked holder must have written its drain request"
        bin_dir, state_path = _second_fake(tmp_path)
        result = _run_script(
            bin_dir, state_path, holder.fleet_dir, "--drain", "--lease-wait", "0",
            env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_FLEET_LEASE": str(holder.lease_path)},
            timeout=60,
        )
        entry_after = holder.lease_path.read_bytes()
        requests_after = _drain_requests(holder.fleet_dir)

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    assert entry_after == entry_before, context
    assert requests_after == requests_before, context


def test_a_broken_lease_cli_exits_70_having_written_nothing(tmp_path):
    """Row 9b: a fleet_coordination leaf that fails at import aborts the sweep
    with 70 and its ImportError, before any lock, lease or drain request.

    A broken leaf earlier on PYTHONPATH shadows the installed editable
    `shared`; an empty directory would not.
    """
    tree = tmp_path / "tree"
    (tree / "scripts").mkdir(parents=True)
    copy = tree / "scripts" / SCRIPT.name
    shutil.copy2(SCRIPT, copy)
    leaf = tree / "shared" / "src" / "shared"
    leaf.mkdir(parents=True)
    (leaf / "__init__.py").write_text("")
    (leaf / "fleet_coordination.py").write_text(
        'raise ImportError("planted broken fleet_coordination leaf")\n'
    )
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R)
    cmd, full_env = _script_invocation(
        bin_dir, state_path, fleet_dir, ("--drain",), {"ORCH_FLEET_LEASE": str(lease_path)},
    )
    cmd[1] = str(copy)

    result = run_in_new_session(cmd, env=full_env, timeout=60)

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 70, context
    assert "planted broken fleet_coordination leaf" in result.stderr, context
    assert _drain_requests(fleet_dir) == {}, context
    assert not lease_path.exists(), context
    assert not _sweep_lock_path(lease_path).exists(), context
    assert _load_state(state_path)["calls"] == [], context


def test_a_pre_gamma_lease_body_does_not_refuse_the_sweep(tmp_path):
    """A single-tier body left from before S24 gamma, naming a live pid, is no
    lease: the sweep restarts its unit and releases the entry it recorded."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    write_lease_body(
        {"ORCH_FLEET_LEASE": str(lease_path)},
        {"pid": os.getpid(), "started_ts": time.time(), "current_unit": UNIT_S},
    )
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )

    result = _run_script(bin_dir, state_path, fleet_dir, env={"RESTART_VERIFY_TIMEOUT": "5"})

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _restart_calls(state_path) == [["--user", "restart", UNIT_R]], context
    assert not lease_path.exists(), context


def test_lease_wait_above_the_max_age_is_capped(tmp_path):
    """--lease-wait is capped at the tier's lease max-age, with one line naming
    the cap: a 999 s wait against a 3 s max-age ends inside the must-not-hang
    bound, refused."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, {"ORCH_FLEET_LEASE": str(lease_path)}):
        result = _run_script(
            bin_dir, state_path, fleet_dir, "--lease-wait", "999",
            env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_FLEET_LEASE_MAX_AGE_SECS": "3"},
            timeout=60,
        )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    cap_lines = [
        line for line in (result.stdout + result.stderr).splitlines()
        if "999" in line and re.search(r"\b3s\b", line)
    ]
    assert len(cap_lines) == 1, f"expected one line naming the 3s cap. {context}"


@pytest.mark.parametrize(
    ("knob", "value"),
    [
        ("ORCH_RESTART_FORCE_FIRE_AFTER_SECS", "10m"),
        ("ORCH_DRAIN_FRESH_WINDOW_SECS", "2m"),
        # A leading zero: bash arithmetic reads it as octal, and 08 as an error.
        ("ORCH_DRAIN_POLL_INTERVAL_SECS", "08"),
        ("ORCH_DRAIN_UNKNOWN_GRACE_SECS", "-1"),
        ("ORCH_DRAIN_VERIFY_MAX_WAIT_SECS", "3h"),
        ("ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS", "1.5"),
    ],
)
def test_a_malformed_drain_knob_refuses_the_sweep_before_anything_is_written(
    tmp_path, knob, value,
):
    """A numeric drain knob that is not a whole number of seconds would break
    the gate's arithmetic tests silently -- an `if` reads bash's arithmetic
    error as false, so a deadline never trips -- or, for the freshness window,
    make every drain_check.py poll fail into "absent". The --drain sweep
    therefore refuses it at startup with exit 2, naming the knob and its value,
    before it locks, leases, enumerates or writes a drain request."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            # 0, so a sweep that wrongly proceeds does not wait out a 120 s grace.
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
            knob: value,
        },
        timeout=60,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 2, context
    assert any(knob in line and value in line for line in result.stderr.splitlines()), (
        f"expected a stderr line naming {knob} and its value {value!r}. {context}"
    )
    assert _drain_requests(fleet_dir) == {}, context
    assert not lease_path.exists(), f"the lease was written. {context}"
    assert not _sweep_lock_path(lease_path).exists(), f"the sweep lock was taken. {context}"
    assert _load_state(state_path)["calls"] == [], (
        f"the sweep enumerated or restarted units before refusing. {context}"
    )


def test_every_malformed_drain_knob_is_reported_before_the_refusal(tmp_path):
    """All malformed knobs are named before the sweep exits 2, so one run tells
    the operator everything to fix rather than one knob per attempt."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)
    bad = {"ORCH_DRAIN_POLL_INTERVAL_SECS": "3h", "ORCH_DRAIN_FRESH_WINDOW_SECS": "2m"}

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0", **bad},
        timeout=60,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 2, context
    for knob, value in bad.items():
        assert [
            line for line in result.stderr.splitlines()
            if "ERROR" in line and knob in line and value in line
        ], f"expected an ERROR line naming {knob}={value!r}. {context}"
    assert _load_state(state_path)["calls"] == [], context


def test_a_plain_sweep_ignores_a_malformed_drain_knob(tmp_path):
    """Knob validation runs only under --drain: a plain sweep reads none of the
    drain knobs, so a stray malformed one in its environment changes nothing."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )

    result = _run_script(
        bin_dir, state_path, fleet_dir,
        env={"RESTART_VERIFY_TIMEOUT": "5", "ORCH_DRAIN_POLL_INTERVAL_SECS": "3h"},
        timeout=60,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _restart_calls(state_path) == [["--user", "restart", UNIT_R]], context


@pytest.mark.parametrize("drain", [False, True], ids=["plain", "drain"])
# A leading zero would be read as octal, and " 2" is not a count either. Past
# 999 is refused too: 2**63 passes a bare digits pattern, yet bash arithmetic
# wraps it negative, and the dispatcher would never start a restart.
@pytest.mark.parametrize(
    "value", ["two", "0", "-1", "1.5", "02", " 2", "1000", "9223372036854775808"],
)
def test_a_malformed_restart_concurrency_refuses_the_sweep_before_anything_is_written(
    tmp_path, value, drain,
):
    """ORCH_RESTART_CONCURRENCY caps how many restarts are in flight on EVERY
    sweep, so a value that is not a whole number from 1 to 999 is refused by name
    with exit 2, before the sweep locks, leases, enumerates or writes a drain
    request: a cap of 0 would restart nothing, and a non-count would break the
    dispatcher's arithmetic silently."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, merge_idle=True)

    result = _run_script(
        bin_dir, state_path, fleet_dir, *(["--drain"] if drain else []),
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
            "ORCH_RESTART_CONCURRENCY": value,
        },
        timeout=60,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 2, context
    assert [
        line for line in result.stderr.splitlines()
        if "ERROR" in line and "ORCH_RESTART_CONCURRENCY" in line and f"'{value}'" in line
    ], f"expected an ERROR line naming ORCH_RESTART_CONCURRENCY and {value!r}. {context}"
    assert not lease_path.exists(), f"the lease was written. {context}"
    assert not _sweep_lock_path(lease_path).exists(), f"the sweep lock was taken. {context}"
    assert _drain_requests(fleet_dir) == {}, context
    assert _load_state(state_path)["calls"] == [], (
        f"the sweep enumerated or restarted units before refusing. {context}"
    )


def test_every_numeric_drain_knob_is_validated():
    """Referential integrity, not wording: every ORCH_DRAIN_*_SECS knob and
    ORCH_RESTART_FORCE_FIRE_AFTER_SECS the script assigns from the environment
    is listed in DRAIN_WHOLE_SECONDS_KNOBS, so a new numeric drain knob cannot
    skip validation by a missed second edit."""
    text = SCRIPT.read_text()
    assigned = set(re.findall(
        r"\$\{(ORCH_DRAIN_[A-Z_]+_SECS|ORCH_RESTART_FORCE_FIRE_AFTER_SECS):-", text,
    ))
    array = re.search(r"^readonly DRAIN_WHOLE_SECONDS_KNOBS=\((.*?)^\)$", text, re.M | re.S)
    assert array, "DRAIN_WHOLE_SECONDS_KNOBS array not found"
    listed = set(array.group(1).split())
    assert assigned, "no numeric drain knob assignment found: the pattern is stale"
    assert assigned <= listed, (
        f"knobs assigned but not validated: {sorted(assigned - listed)!r}"
    )


def test_every_exit_after_acquisition_is_covered_by_the_release_trap():
    """(f)+(j) Trap COVERAGE, asserted structurally -- the only way it can be.

    MEASURED, not assumed (2026-09-21): drain_gate's `_drain_validate_verdict`
    defensive `exit 1` is unreachable from outside the script, so it cannot be
    driven by a behavioural test at all. drain_check_verdict whitelists its own
    subprocess's output and coerces anything else to "absent", so no
    heartbeat, no drain_check.py behaviour and no PATH shim can produce an
    unrecognised verdict. The branch is a backstop against a future IN-script
    refactor, which is precisely the change this test protects the lease
    against.

    So the checkable invariant is coverage and order:

    * the trap is installed before `flock -w`, which comes before
      `lease acquire --tier orchestrator-fleet`, and all three before
      `mapfile -t running_units`, the first top-level statement after the
      definitions -- so no function body that can `exit` has yet run; and
    * the only exits textually before the trap are the argument-parse
      rejections and the `exit 70` aborts of the up-front CLI path
      resolution, both of which have written and locked nothing (j).
    """
    lines = SCRIPT.read_text().splitlines()

    def _sole_index(pattern, what):
        hits = [i for i, line in enumerate(lines) if re.search(pattern, line)]
        assert len(hits) == 1, (
            f"expected exactly one {what} line matching {pattern!r}; got "
            f"{[(i + 1, lines[i]) for i in hits]!r}"
        )
        return hits[0]

    trap_at = _sole_index(r"^trap release_sweep_state EXIT$", "EXIT-trap install")
    flock_at = _sole_index(r'flock -w "\$LEASE_WAIT_SECS" 9', "sweep-lock wait")
    acquire_at = _sole_index(r"lease acquire --tier orchestrator-fleet", "lease acquire call")
    enumerate_at = _sole_index(r"^mapfile -t running_units", "unit-enumeration")

    assert trap_at < flock_at < acquire_at < enumerate_at, (
        f"the order must be trap (line {trap_at + 1}) < flock -w (line {flock_at + 1}) "
        f"< lease acquire (line {acquire_at + 1}) < enumeration (line {enumerate_at + 1}): "
        f"the trap first so every exit releases, the lock before the entry so two "
        f"sweeps never both record one, and both before any unit is touched"
    )

    parse_at = _sole_index(r"^DRAIN_ENABLED=0$", "argument-parser first statement")
    parse_end = next(
        i for i in range(parse_at, len(lines)) if lines[i] == "done"
    )
    pre_trap_exits = [
        i for i, line in enumerate(lines[:trap_at])
        if re.match(r"^\s*exit \d+\s*$", line)
    ]
    assert any(parse_at <= i <= parse_end for i in pre_trap_exits), (
        "the argument-parse rejections must exit ahead of the trap, so they write no lease"
    )
    assert any(re.match(r"^\s*exit 70\s*$", lines[i]) for i in pre_trap_exits), (
        "the up-front CLI path resolution must abort with exit 70 ahead of the trap"
    )
    stray = [
        (i + 1, lines[i]) for i in pre_trap_exits
        if not parse_at <= i <= parse_end and not re.match(r"^\s*exit 70\s*$", lines[i])
    ]
    assert not stray, (
        f"every exit ahead of the trap must be an argument-parse rejection (lines "
        f"{parse_at + 1}-{parse_end + 1}) or a CLI-resolution `exit 70`; got {stray!r}"
    )
    reject_at = _sole_index(
        r'^\s*echo "ERROR: unexpected argument', "argument-rejection"
    )
    assert reject_at < trap_at < acquire_at, (
        f"the argument rejection (line {reject_at + 1}) must stay ahead of the "
        f"trap and the acquisition, so an unknown argument never writes a lease"
    )


# ---------------------------------------------------------------------------
# task 5371: the two-stage fleet drain, per unit since task 7297 and concurrent
# since task 7314. Each unit's gate job writes that unit's drain request
# (Stage A), then drain_gate awaits its in-flight merge verifies (Stage B)
# rather than burning the busy grace and killing them; every non-SELF gate runs
# from sweep start, and SELF's only after every other unit has completed.
# ---------------------------------------------------------------------------

# The spec's own example epoch; `_install_fixed_epoch` makes the sweep stamp it.
_REQUESTED_TS = 1_791_240_000
_INVOCATION_R = "caaef715c93445dbb0c1cc608a9f4ef8"
_INVOCATION_S = "0123456789abcdef0123456789abcdef"


def _verifying_entry(*, deadline_in):
    now = time.time()
    return {
        "task_id": "5371", "host": "local", "kind": "verify",
        "started_ts": now - 60, "deadline_ts": now + deadline_in,
    }


def _hb_drain(verifies, *, halted=True, refused=None):
    """`_write_heartbeat` overrides for a task-5371 producer that has seen this
    sweep's request (its requested_ts is the `_install_fixed_epoch` one).
    merge_idle stays False: the queue is never empty on the units this is for."""
    return {
        "merge_idle": False,
        "drain": {
            "requested_ts": _REQUESTED_TS,
            "admission_halted": halted,
            "refused": refused,
        },
        "verifies_in_flight": verifies,
    }


def _drain_observations(state):
    """The drain requests held at each `restart` call, in restart order."""
    return [
        (o["args"][1], o["requests"])
        for o in state["drain_request_observations"]
        if o["args"][:1] == ["restart"]
    ]


# drain_check.py judges heartbeat freshness and an in-flight verify's deadline on the
# wall clock, so both sit where no sweep's wall-clock length can change a verdict.
_WALL_CLOCK_HORIZON_SECS = 3600


def _assert_each_units_request_lives_from_its_gate_entry_to_its_own_restart(
    tmp_path, *, spawn_latency_secs=None,
) -> int:
    """Returns how many interpreter starts the sweep made."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path,
        running_units=[UNIT_R, UNIT_S],
        units={
            UNIT_R: {"scenario": "fresh", "InvocationID": _INVOCATION_R},
            UNIT_S: {"scenario": "fresh", "InvocationID": _INVOCATION_S},
        },
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)
    for unit in (UNIT_R, UNIT_S):
        _write_heartbeat(fleet_dir, unit, **_HB_IDLE)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_FLEET_LEASE": str(lease_path),
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "ORCH_DRAIN_FRESH_WINDOW_SECS": str(_WALL_CLOCK_HORIZON_SECS),
            # One restart at a time, so "released right after its own restart"
            # is exact: main releases a unit's request when it reaps that
            # unit's restart job, before it dispatches the next. With two in
            # flight, the earlier unit legitimately still holds its request
            # at the later one's restart. The gates still run concurrently.
            "ORCH_RESTART_CONCURRENCY": "1",
        },
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    state = _load_state(state_path)
    polls = read_drain_poll_trace(trace_path)
    sweep_pid = next(
        o["lease"]["pid"] for o in state["lease_observations"] if o["lease"] is not None
    )
    invocation = {UNIT_R: _INVOCATION_R, UNIT_S: _INVOCATION_S}
    observations = _drain_observations(state)
    restart_order = [unit for unit, _ in observations]
    assert sorted(restart_order) == sorted([UNIT_R, UNIT_S]), context
    for position, (unit, held) in enumerate(observations):
        assert held.get(f"{unit}.drain.json") == {
            "unit": unit,
            "invocation_id": invocation[unit],
            "sweep_pid": sweep_pid,
            "requested_ts": _REQUESTED_TS,
        }, f"{unit} must hold its own request at its own restart; held={held!r}. {context}"
        for body in held.values():
            assert [type(body[k]) for k in ("unit", "invocation_id", "sweep_pid", "requested_ts")] == [
                str, str, int, int,
            ], body
        for name in held:
            owner = name.removesuffix(".drain.json")
            assert owner == unit or owner in restart_order[position + 1:], (
                f"at {unit}'s restart the sweep held {name}, a request of a unit already "
                f"restarted: a request must be released right after its own restart. {context}"
            )
    assert not list(fleet_dir.glob("*.drain.json")), "the sweep must leave no request behind"
    assert sorted(polls) == sorted([("idle", UNIT_R), ("idle", UNIT_S)]), (
        f"each unit's gate must poll once and take the idle fast path; ledger={polls!r}"
    )
    return len(state["calls"]) + len(polls)


def test_each_units_request_lives_from_its_gate_entry_to_its_own_restart(tmp_path):
    """The request is the contract orchestrator.fleet_drain reads: exactly the
    keys unit/invocation_id/sweep_pid/requested_ts, as str/str/int/int, at
    <fleet_dir>/<unit>.drain.json. It is written at that unit's gate entry and
    released right after its own restart, so at each restart the sweep holds
    that unit's request and, of the others, only requests of units whose own
    restart is still to come (task 7314: every gate runs from sweep start).

    The units hold legacy (pre-5371) heartbeats, so the gate ignores the
    requests and only their presence is under test.
    """
    _assert_each_units_request_lives_from_its_gate_entry_to_its_own_restart(tmp_path)


# Delays every interpreter start so their sleeps alone outlast a whole-run bound the size of _SWEEP_STALL_TIMEOUT_SECS.
_STARVED_REQUEST_SWEEP_SPAWN_LATENCY_SECS = 2.5


@pytest.mark.timing(
    reason="the stall bound is under test: a progressing sweep with starved interpreter starts must not trip it",
)
def test_the_request_sweep_completes_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 12612 (pass 20261203T122250-d41eba) made
    deterministic. The sweep is correct and keeps making progress, so it must
    complete however slow its interpreter starts are."""
    starts = _assert_each_units_request_lives_from_its_gate_entry_to_its_own_restart(
        tmp_path, spawn_latency_secs=_STARVED_REQUEST_SWEEP_SPAWN_LATENCY_SECS,
    )
    assert starts * _STARVED_REQUEST_SWEEP_SPAWN_LATENCY_SECS > _SWEEP_STALL_TIMEOUT_SECS, (
        f"{starts} starved interpreter starts sleep only "
        f"{starts * _STARVED_REQUEST_SWEEP_SPAWN_LATENCY_SECS}s in all, inside the "
        f"{_SWEEP_STALL_TIMEOUT_SECS}s stall bound, so a whole-run bound of that size "
        "would not have killed this sweep either and this guard proves nothing; raise "
        "_STARVED_REQUEST_SWEEP_SPAWN_LATENCY_SECS"
    )


UNIT_SELF = synthetic_unit("dark-factory")
# A fourth unit, for scenes where two units besides the awaited one must overlap.
UNIT_C = synthetic_unit("chorus")


@contextlib.contextmanager
def _drain_requests_seen_at_gate_poll(fleet_dir, trace_path, poll):
    """Yield a list that receives the names of the drain requests on disk at
    the moment the gate's ledger first records `poll`, a (verdict, unit) pair.

    The ledger is appended after the poll read the heartbeat and before the
    gate acts on it, so the snapshot is taken while the sweep is still in that
    unit's gate -- see _rewrites_on_gate_polls for why the ledger, not a clock.
    """
    seen = []
    with _act_once_when(
        lambda: poll in read_drain_poll_trace(trace_path, complete_only=True),
        lambda: seen.append(sorted(p.name for p in Path(fleet_dir).glob("*.drain.json"))),
        label=f"the drain-request snapshot at {poll!r}",
    ):
        yield seen


def _drain_sweep_scene(tmp_path, heartbeats):
    """Fake systemctl over `list(heartbeats)`, in that order, with
    SELF_UNIT=UNIT_SELF, which callers put last: [UNIT_R, UNIT_S, UNIT_SELF] is
    the sweep order of the 2026-10-20 incident (reify, a later project,
    dark-factory last). `heartbeats` maps each unit to `_write_heartbeat`
    overrides. Returns (bin_dir, state_path, fleet_dir, trace_path, env)."""
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    units = list(heartbeats)
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=units,
        units={unit: {"scenario": "fresh"} for unit in units},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    for unit in units:
        _write_heartbeat(fleet_dir, unit, **heartbeats[unit])
    env = {
        "SELF_UNIT": UNIT_SELF,
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_DRAIN_POLL_INTERVAL_SECS": str(_DRAIN_POLL_INTERVAL_SECS),
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
    }
    return bin_dir, state_path, fleet_dir, trace_path, env


@contextlib.contextmanager
def _release_awaited_unit_once_others_are_restarted(fleet_dir, state_path, awaited, others):
    """Yield a list that receives the names of the drain requests on disk at
    the moment the fake's ledger records a `restart` of every unit in *others*
    and none of their requests is left; at that moment the watcher rewrites
    *awaited*'s heartbeat to drained.

    Keyed on ledgers (the fake's calls and the request files), never a clock:
    the rewrite can only land once the later units really were restarted while
    *awaited* was still being awaited. An exception on the watcher thread is
    surfaced on exit, as in _watcher_thread.
    """
    seen = []

    def _others_restarted():
        restarted = {call[-1] for call in _restart_calls(state_path)}
        return set(others) <= restarted and not any(
            (Path(fleet_dir) / f"{unit}.drain.json").exists() for unit in others
        )

    def _release():
        seen.append(sorted(p.name for p in Path(fleet_dir).glob("*.drain.json")))
        _write_heartbeat(fleet_dir, awaited, **_hb_drain([]))

    with _act_once_when(_others_restarted, _release, label="the awaited unit's release"):
        yield seen


@contextlib.contextmanager
def _release_unit_once_restarts_have_begun(fleet_dir, state_path, unit, begun):
    """Rewrite *unit*'s heartbeat to drained once the fake's overlap ledger
    records a `begin` for every unit in *begun*.

    Keyed on the fake's overlap ledger, never a clock: *unit*'s gate cannot
    clear until each unit in *begun* really holds a restart slot. An exception
    on the watcher thread is surfaced on exit, as in _watcher_thread.
    """

    def _all_begun():
        events = _restart_events(_load_state(state_path))
        return set(begun) <= {u for event, u, _ in events if event == "begin"}

    with _act_once_when(
        _all_begun,
        lambda: _write_heartbeat(fleet_dir, unit, **_hb_drain([])),
        label=f"{unit}'s release",
    ):
        yield


class _AwaitedUnitSweep(NamedTuple):
    result: subprocess.CompletedProcess
    state: dict
    polls: list
    seen_at_release: list
    sweep_secs: float


def _sweep_awaiting_one_unit_among_four(tmp_path, *, spawn_latency_secs=None) -> _AwaitedUnitSweep:
    """[UNIT_R, UNIT_S, UNIT_C, UNIT_SELF]: UNIT_R has a verify in flight that
    ends only once UNIT_S and UNIT_C have been restarted and released; the
    others are drained."""
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([_verifying_entry(deadline_in=3600)]),
            UNIT_S: _hb_drain([]),
            UNIT_C: _hb_drain([]),
            UNIT_SELF: _hb_drain([]),
        },
    )
    env["ORCH_FLEET_LEASE"] = str(tmp_path / "lease.json")
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)

    with _release_awaited_unit_once_others_are_restarted(
        fleet_dir, state_path, UNIT_R, [UNIT_S, UNIT_C],
    ) as seen_at_release:
        started = time.monotonic()
        result = _run_sweep_while_progressing(
            bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
        )
        sweep_secs = time.monotonic() - started
    assert not list(fleet_dir.glob("*.drain.json")), (
        f"the sweep must release every request it wrote. stdout={result.stdout!r}"
    )
    return _AwaitedUnitSweep(
        result, _load_state(state_path), read_drain_poll_trace(trace_path),
        seen_at_release, sweep_secs,
    )


def _assert_later_units_restart_while_an_earlier_units_verify_is_awaited(run: _AwaitedUnitSweep):
    context = f"ledger={run.polls!r} stdout={run.result.stdout!r} stderr={run.result.stderr!r}"
    assert run.result.returncode == 0, context
    assert run.seen_at_release == [[f"{UNIT_R}.drain.json"]], (
        f"once {UNIT_S} and {UNIT_C} are restarted and released, only {UNIT_R}'s request "
        f"may exist: {UNIT_SELF}'s is written only after every other unit completed. "
        f"got {run.seen_at_release!r}. {context}"
    )
    restart_order = [call[-1] for call in run.state["calls"] if call[1:2] == ["restart"]]
    assert sorted(restart_order[:2]) == sorted([UNIT_S, UNIT_C]), context
    assert restart_order[2:] == [UNIT_R, UNIT_SELF], (
        f"{UNIT_S} and {UNIT_C} must restart while {UNIT_R}'s verify is awaited, and "
        f"{UNIT_SELF} last. {context}"
    )
    for unit, held in _drain_observations(run.state):
        assert f"{unit}.drain.json" in held, (
            f"{unit} must hold its own request at its restart; held={sorted(held)!r}. {context}"
        )
        if unit != UNIT_SELF:
            assert f"{UNIT_SELF}.drain.json" not in held, (
                f"{UNIT_SELF}'s lane must not be halted while {unit} is restarted. {context}"
            )
    awaited = [verdict for verdict, unit in run.polls if unit == UNIT_R]
    assert len(awaited) >= 2 and awaited == ["verifying"] * (len(awaited) - 1) + ["idle"], context
    for unit in (UNIT_S, UNIT_C, UNIT_SELF):
        assert [p for p in run.polls if p[1] == unit] == [("idle", unit)], context


def test_later_units_restart_while_an_earlier_units_verify_is_awaited(tmp_path):
    """Task 7314, the headline: the sweep no longer waits on one unit's verify
    before it can restart the next. Every gate but dark-factory's runs from
    sweep start, so units that drain are restarted while UNIT_R's verify is
    still awaited, and UNIT_SELF is gated and restarted only after all of them
    (task 7297's 2026-10-20 incident: dark-factory's lane halted for 2 h 13 m)."""
    _assert_later_units_restart_while_an_earlier_units_verify_is_awaited(
        _sweep_awaiting_one_unit_among_four(tmp_path),
    )


def test_the_lease_names_every_unit_in_flight(tmp_path):
    """The lease's current_units is the set the watchdog's liveness probe
    stands down for: every unit from its gate entry to the end of its restart,
    in ordered_units order, shrinking as units complete, and dark-factory alone
    in its own batch."""
    run = _sweep_awaiting_one_unit_among_four(tmp_path)
    context = f"stdout={run.result.stdout!r} stderr={run.result.stderr!r}"
    assert run.result.returncode == 0, context
    observations = [o for o in run.state["lease_observations"] if o["lease"] is not None]
    values = [o["lease"]["current_units"] for o in observations]
    nonempty = [v for v in values if v]
    assert nonempty and nonempty[0] == [UNIT_R, UNIT_S, UNIT_C], (
        f"the first batch's units must all be in flight from its start; walk={values!r}"
    )
    batch_one = [v for v in nonempty if UNIT_SELF not in v]
    assert nonempty[:len(batch_one)] == batch_one, f"{UNIT_SELF} came before batch one ended; walk={values!r}"
    for earlier, later in itertools.pairwise(batch_one):
        assert set(later) <= set(earlier), f"batch one's set may only shrink; walk={values!r}"
    assert values[-1] == [UNIT_SELF], f"walk={values!r}"
    for obs in observations:
        if obs["args"][:1] == ["restart"]:
            assert obs["args"][1] in obs["lease"]["current_units"], (
                f"{obs['args'][1]} must be named in flight at its restart; got {obs['lease']!r}"
            )


@pytest.mark.parametrize("drain", [False, True], ids=["plain", "drain"])
def test_restarts_overlap_up_to_the_cap_and_never_past_it(tmp_path, drain):
    """ORCH_RESTART_CONCURRENCY (default 2) restarts run at once, never more:
    UNIT_R's and UNIT_S's restarts each hold until two are in flight, so a
    sweep that restarts one at a time cannot reach two. They take the two
    slots: a plain sweep dispatches them first, and on --drain UNIT_C's gate
    is held verifying until their restarts have begun. They then hold until
    UNIT_C is ready (at once on a plain sweep; on --drain, once its idle poll
    is in the trace) and then for a hold that scales with host load, so a
    third restart started past the cap would be in flight beside them.
    dark-factory's restart begins only after every other unit's has ended."""
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([]),
            UNIT_S: _hb_drain([]),
            UNIT_C: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
            UNIT_SELF: _hb_drain([]),
        },
    )
    # The hold is time without progress, so it is capped well under the stall bound.
    hold_secs = load_scaled_grace(1, cap_secs=_SWEEP_STALL_TIMEOUT_SECS // 3)
    state = _load_state(state_path)
    for unit in (UNIT_R, UNIT_S):
        state["units"][unit].update(restart_barrier=2, restart_hold_secs=hold_secs)
        if drain:
            state["units"][unit]["restart_hold_until_line"] = [str(trace_path), f"idle\t{UNIT_C}"]
    state_path.write_text(json.dumps(state))

    with _release_unit_once_restarts_have_begun(fleet_dir, state_path, UNIT_C, [UNIT_R, UNIT_S]):
        result = _run_sweep_while_progressing(
            bin_dir, state_path, fleet_dir, trace_path, *(["--drain"] if drain else []), env=env,
        )

    state = _load_state(state_path)
    events = _restart_events(state)
    context = (
        f"hold_secs={hold_secs} events={events!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert result.returncode == 0, context
    assert sorted([unit for event, unit, _ in events if event == "begin"][:2]) == sorted(
        [UNIT_R, UNIT_S]
    ), f"R and S must take the first two slots, or the cap is never tested. {context}"
    assert _max_restarts_in_flight(state) == 2, context
    self_begin = events.index(("begin", UNIT_SELF, 1))
    assert all(
        events.index(event) < self_begin
        for event in events if event[0] == "end" and event[1] != UNIT_SELF
    ), context


def _serial_calls(units):
    calls = [["--user", "list-units", "orchestrator-*.service", "--state=running", "--no-legend", "--plain"]]
    for unit in units:
        calls += [
            ["--user", "show", "-p", _FIELDS, unit],
            ["--user", "restart", unit],
            ["--user", "show", "-p", _FIELDS, unit],
        ]
    return calls


_FIELDS = "MainPID,ActiveState,ActiveEnterTimestamp,ActiveEnterTimestampMonotonic"


@pytest.mark.parametrize("drain", [False, True], ids=["plain", "drain"])
def test_a_cap_of_one_reproduces_the_serial_ledger_byte_for_byte(tmp_path, drain):
    """ORCH_RESTART_CONCURRENCY=1 is today's serial sweep. On a plain sweep the
    dispatcher alone decides the order, so the fake's whole ledger must be the
    serial one; under --drain the gates' InvocationID reads interleave at sweep
    start whatever the cap, so only one-at-a-time and dark-factory last are
    pinned."""
    units = [UNIT_R, UNIT_S, UNIT_C, UNIT_SELF]
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path, {unit: _hb_drain([]) for unit in units},
    )
    env["ORCH_RESTART_CONCURRENCY"] = "1"

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, *(["--drain"] if drain else []), env=env,
    )

    state = _load_state(state_path)
    context = f"calls={state['calls']!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _max_restarts_in_flight(state) == 1, context
    if drain:
        assert [call[-1] for call in _restart_calls(state_path)][-1] == UNIT_SELF, context
    else:
        assert state["calls"] == _serial_calls(units), context


_STARVED_SPAWN_LATENCY_SECS = 0.75
# The gates' starts overlap, so the sweep's wall time is well under its starts times the latency;
# this must still carry it past _SWEEP_STALL_TIMEOUT_SECS.
_STARVED_AWAITED_SPAWN_LATENCY_SECS = 1.5


def test_the_awaited_verify_sweep_completes_when_every_interpreter_start_is_starved(tmp_path):
    run = _sweep_awaiting_one_unit_among_four(
        tmp_path, spawn_latency_secs=_STARVED_AWAITED_SPAWN_LATENCY_SECS,
    )
    _assert_later_units_restart_while_an_earlier_units_verify_is_awaited(run)
    sweep_secs = run.sweep_secs
    assert sweep_secs > _SWEEP_STALL_TIMEOUT_SECS, (
        f"the starved sweep finished in {sweep_secs:.2f}s, inside the "
        f"{_SWEEP_STALL_TIMEOUT_SECS}s stall bound, so a whole-run bound of that size "
        "would not have killed it either and this guard proves nothing; raise "
        "_STARVED_AWAITED_SPAWN_LATENCY_SECS"
    )


_STALL_PIN_TIMEOUT_SECS = 3


def _assert_a_repolling_sweep_is_reported_as_stalled(tmp_path, *, first_poll_latency_secs=None):
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([_verifying_entry(deadline_in=3600)]),
            UNIT_S: _hb_drain([]),
            UNIT_SELF: _hb_drain([]),
        },
    )
    env["ORCH_DRAIN_VERIFY_MAX_WAIT_SECS"] = "60"
    if first_poll_latency_secs is not None:
        _install_spawn_latency(bin_dir, first_poll_latency_secs, until_first_poll_in=trace_path)

    with pytest.raises(subprocess.TimeoutExpired) as exc_info:
        _run_sweep_while_progressing(
            bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
            stall_timeout=_STALL_PIN_TIMEOUT_SECS,
            stall_clock=functools.partial(_OwnTimeSinceFirstPoll, trace_path=trace_path),
        )

    polls = read_drain_poll_trace(trace_path)
    calls = [
        [arg for arg in call if arg != "--user"] for call in _load_state(state_path)["calls"]
    ]
    assert exc_info.value.timeout == _STALL_PIN_TIMEOUT_SECS
    assert polls, (
        "the stall fired before the gate's first poll: the sweep spent over "
        f"{_PRE_POLL_OWN_TIME_BUDGET_SECS}s of its own time without reaching it, so this "
        "run never reached the repolling it pins"
    )
    assert [p for p in polls if p != ("verifying", UNIT_R)] == [("idle", UNIT_S)], (
        f"{UNIT_S}'s gate runs beside {UNIT_R}'s and clears at its one poll; every other "
        f"poll is {UNIT_R} re-polling verifying. ledger={polls!r}"
    )
    assert [call for call in calls if call[:1] == ["restart"]] == [["restart", UNIT_S]], (
        f"only {UNIT_S} may be restarted while {UNIT_R}'s verify is awaited. calls={calls!r}"
    )


def test_a_sweep_that_only_repolls_the_same_verdict_is_reported_as_stalled(tmp_path):
    _assert_a_repolling_sweep_is_reported_as_stalled(tmp_path)


def test_a_repolling_sweep_is_reported_as_stalled_however_long_its_first_poll_takes(tmp_path):
    _assert_a_repolling_sweep_is_reported_as_stalled(
        tmp_path, first_poll_latency_secs=_STALL_PIN_TIMEOUT_SECS + 1,
    )


def _assert_each_units_cap_counts_from_its_own_request(
    tmp_path, *, spawn_latency_secs=None,
) -> tuple[float, int, int]:
    """Returns how long the sweep itself ran, in seconds, and how many PATH-resolved
    python3 starts it made (fake systemctl calls plus drain_check.py polls), the
    starts _install_spawn_latency should delay, and how many it did delay."""
    cap_secs = 3
    polls_per_cap = math.ceil(cap_secs / _DRAIN_POLL_INTERVAL_SECS) + 1
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
            UNIT_S: _hb_drain([]),
            UNIT_SELF: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
        },
    )
    _put_sweep_on_virtual_clock(bin_dir, tmp_path, env)
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)
    env["ORCH_DRAIN_VERIFY_MAX_WAIT_SECS"] = str(cap_secs)

    started = time.monotonic()
    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
    )
    sweep_secs = time.monotonic() - started

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    for unit in (UNIT_R, UNIT_SELF):
        assert (
            f"force-restarting {unit}: drain verify-wait cap of {cap_secs}s exceeded"
            in result.stdout
        ), context
    assert polls.count(("verifying", UNIT_R)) == polls_per_cap, context
    assert polls.count(("verifying", UNIT_SELF)) == polls_per_cap, (
        f"each unit must be polled once per {_DRAIN_POLL_INTERVAL_SECS}s virtual poll interval "
        f"of its own {cap_secs}s cap and once more when that cap is spent: fewer polls for "
        f"{UNIT_SELF}, whose request is written only after {UNIT_R} finished, mean its cap's "
        f"clock was already running before its request. {context}"
    )
    assert polls.count(("idle", UNIT_S)) == 1 and len(polls) == 2 * polls_per_cap + 1, context
    assert _ceiling_trips(result.stdout) == [], (
        f"the per-unit cap, not the sweep-wide ceiling, must restart the units. {context}"
    )
    assert "sweep-wide drain verify-wait ceiling spent" not in result.stdout, (
        f"the per-unit cap, not the sweep-wide ceiling, must restart the units. {context}"
    )
    return sweep_secs, len(_load_state(state_path)["calls"]) + len(polls), _logged_starts(bin_dir)


def test_each_units_verify_wait_cap_counts_from_its_own_request(tmp_path):
    """Two units whose verifies never end: each is force-restarted by the cap,
    and UNIT_SELF, whose request is written only once UNIT_R and UNIT_S are
    done, gets the cap's full wait from ITS request rather than whatever is
    left of a sweep-wide clock UNIT_R already used up.
    Runs on the script's virtual clock (shared.testing_script_virtual_clock), so each poll is one
    second of the cap."""
    _assert_each_units_cap_counts_from_its_own_request(tmp_path)


# Delays every interpreter start so their sleeps alone outlast a whole-run bound the size of
# _SWEEP_STALL_TIMEOUT_SECS, while one unit's polls across its cap, the longest stretch without progress, stay inside it.
_STARVED_CAP_SPAWN_LATENCY_SECS = 2


@pytest.mark.timing(
    reason=(
        "interpreter-start latency is under test: a starved but progressing sweep must "
        "reach the same ledger and must not trip the stall bound"
    ),
)
def test_the_per_unit_verify_wait_cap_holds_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 12613 (pass 20261203T122250-d41eba) made
    deterministic: each unit's cap must not depend on how long interpreter starts take."""
    sweep_secs, starts, delayed = _assert_each_units_cap_counts_from_its_own_request(
        tmp_path, spawn_latency_secs=_STARVED_CAP_SPAWN_LATENCY_SECS,
    )
    assert delayed >= starts, (
        f"the sweep made {starts} interpreter starts (fake systemctl calls plus drain_check.py "
        f"polls) but the latency shim delayed only {delayed}, so this test is not starved "
        "and proves nothing"
    )
    assert sweep_secs > _SWEEP_STALL_TIMEOUT_SECS, (
        f"the starved sweep finished in {sweep_secs:.2f}s, inside the "
        f"{_SWEEP_STALL_TIMEOUT_SECS}s stall bound, so a whole-run bound of that size "
        "would not have killed this sweep either and this guard proves nothing; raise "
        "_STARVED_CAP_SPAWN_LATENCY_SECS"
    )


def _assert_the_orchestrator_honours_the_written_request(
    tmp_path, *, spawn_latency_secs=None,
) -> int:
    """Returns how many interpreter starts the sweep made."""
    from orchestrator.fleet_drain import (
        DrainIdentity,
        DrainRequest,
        drain_request_path,
        evaluate_drain_request,
        read_drain_request,
    )

    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R],
        units={UNIT_R: {"scenario": "fresh", "InvocationID": _INVOCATION_R}},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)
    _write_heartbeat(fleet_dir, UNIT_R, **_HB_IDLE)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain",
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "ORCH_DRAIN_FRESH_WINDOW_SECS": str(_WALL_CLOCK_HORIZON_SECS),
        },
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    state = _load_state(state_path)
    [(_, held)] = _drain_observations(state)
    [(name, body)] = held.items()
    assert name == drain_request_path(fleet_dir, UNIT_R).name
    copy = tmp_path / name
    copy.write_text(json.dumps(body), encoding="utf-8")
    read = read_drain_request(copy)
    assert isinstance(read, DrainRequest), read
    verdict = evaluate_drain_request(
        read,
        DrainIdentity(unit=UNIT_R, invocation_id=_INVOCATION_R, max_age_secs=14400.0),
        now=_REQUESTED_TS + 1,
        pid_alive=lambda pid: True,
    )
    assert verdict is not None and verdict.honoured, verdict
    polls = read_drain_poll_trace(trace_path)
    assert polls == [("idle", UNIT_R)], (
        f"the gate must poll once and take the idle fast path; ledger={polls!r} "
        f"stdout={result.stdout!r}"
    )
    return len(state["calls"]) + len(polls)


def test_the_orchestrator_honours_the_request_this_script_writes(tmp_path):
    """Cross-tier pin: the writer here and orchestrator.fleet_drain's reader
    cannot import each other, so this is where a drift between them goes red.
    The request the sweep wrote must read as well-formed, at the path the
    reader derives, and be honoured by the incarnation it names."""
    _assert_the_orchestrator_honours_the_written_request(tmp_path)


# Same 6-start sweep shape, so same value and rationale as _STARVED_STALE_GRACE_SPAWN_LATENCY_SECS.
_STARVED_HONOURED_REQUEST_SPAWN_LATENCY_SECS = 4


@pytest.mark.timing(
    reason=(
        "interpreter-start latency is under test: a starved but progressing sweep must "
        "still write a request the orchestrator honours, and must not trip the stall bound"
    ),
)
def test_the_written_request_is_honoured_when_every_interpreter_start_is_starved(tmp_path):
    """The offline-lane red of task 12980 (pass 20261206T091859-77417b) made
    deterministic. The sweep is correct and keeps making progress, so the
    request it writes must be honoured however slow its interpreter starts are."""
    started = time.monotonic()
    starts = _assert_the_orchestrator_honours_the_written_request(
        tmp_path, spawn_latency_secs=_STARVED_HONOURED_REQUEST_SPAWN_LATENCY_SECS,
    )
    _assert_genuinely_starved(
        sweep_secs=time.monotonic() - started,
        starts=starts,
        latency_secs=_STARVED_HONOURED_REQUEST_SPAWN_LATENCY_SECS,
        latency_name="_STARVED_HONOURED_REQUEST_SPAWN_LATENCY_SECS",
        whole_run_bound_secs=inspect.signature(_run_script).parameters["timeout"].default,
    )


def test_an_empty_invocation_id_still_writes_a_request(tmp_path):
    """The unit then refuses it (invocation_mismatch) and falls back to the
    merge-idle gate, visibly -- rather than the sweep silently skipping it."""
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R],
        units={UNIT_R: {"scenario": "fresh", "InvocationID": ""}},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    _write_heartbeat(fleet_dir, UNIT_R, **_HB_IDLE)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain", env={"RESTART_VERIFY_TIMEOUT": "5"},
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    [(_, held)] = _drain_observations(_load_state(state_path))
    assert held[f"{UNIT_R}.drain.json"]["invocation_id"] == ""


def test_a_verifying_unit_is_awaited_without_the_busy_grace_until_it_drains(tmp_path):
    """verifying withholds the restart until the heartbeat flips to idle.

    ORCH_RESTART_FORCE_FIRE_AFTER_SECS=0 is the proof the busy grace does not
    apply here: on a `busy` verdict that knob force-fires at once.
    """
    result, state, polls = _run_busy_unit_through(
        tmp_path,
        [_Rewrite(after="verifying", to=_hb_drain([]), polls=2)],
        stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
        initial=_hb_drain([_verifying_entry(deadline_in=3600)]),
        fixed_epoch=_REQUESTED_TS,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS="0",
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert polls[:2] == [("verifying", UNIT_R)] * 2, context
    assert polls == [("verifying", UNIT_R)] * (len(polls) - 1) + [("idle", UNIT_R)], context
    assert result.stdout.count(f"awaiting in-flight merge verify on {UNIT_R}") == 1, context
    assert f"resuming restart of {UNIT_R}: drained" in result.stdout, context
    assert "deferring" not in result.stdout and "force-restarting" not in result.stdout, context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


def test_an_overdue_unit_is_force_restarted_at_once(tmp_path):
    result, state, polls = _run_busy_unit_through(
        tmp_path, [], stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
        initial=_hb_drain([_verifying_entry(deadline_in=-10)]),
        fixed_epoch=_REQUESTED_TS,
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert polls == [("overdue", UNIT_R)], context
    assert (
        f"force-restarting {UNIT_R}: in-flight merge verify past its own timeout"
        in result.stdout
    ), context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


def test_a_refused_request_falls_back_to_the_merge_idle_gate_and_force_fires(tmp_path):
    result, state, polls = _run_busy_unit_through(
        tmp_path, [], stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
        initial=_hb_drain([], halted=False, refused="invocation_mismatch"),
        fixed_epoch=_REQUESTED_TS,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS="0",
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert polls == [("refused", UNIT_R), ("busy", UNIT_R)], (
        f"after a refusal the unit is read by merge_idle alone. {context}"
    )
    assert (
        f"drain request not honoured by {UNIT_R}; falling back to the merge-idle gate"
        in result.stdout
    ), context
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, context
    assert f"force-restarting {UNIT_R}: mid-merge grace of 0s exceeded" in result.stdout, context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


def test_a_refused_but_merge_idle_unit_restarts_without_a_defer(tmp_path):
    """The fallback is to the merge-idle gate itself, not to `busy`: a unit
    that refused the request and is idle by the old measure restarts at once."""
    result, state, polls = _run_busy_unit_through(
        tmp_path, [], stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
        initial={**_hb_drain([], halted=False, refused="sweep_dead"), "merge_idle": True},
        fixed_epoch=_REQUESTED_TS,
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert polls == [("refused", UNIT_R), ("idle", UNIT_R)], context
    assert "deferring" not in result.stdout, context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


def test_the_verify_wait_cap_force_restarts_a_unit_still_verifying(tmp_path):
    result, state, polls = _run_busy_unit_through(
        tmp_path, [], stall_timeout=30,
        initial=_hb_drain([_verifying_entry(deadline_in=3600)]),
        fixed_epoch=_REQUESTED_TS,
        ORCH_DRAIN_VERIFY_MAX_WAIT_SECS="2",
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert len(polls) >= 1 and all(p == ("verifying", UNIT_R) for p in polls), context
    assert (
        f"force-restarting {UNIT_R}: drain verify-wait cap of 2s exceeded" in result.stdout
    ), context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


def test_a_legacy_heartbeat_under_drain_behaves_exactly_as_before(tmp_path):
    """A unit still on pre-5371 code cannot see the request: the busy gate and
    its force-fire are unchanged, and none of the new lines or verdicts appear."""
    result, state, polls = _run_busy_unit_through(
        tmp_path, [], stall_timeout=_SWEEP_STALL_TIMEOUT_SECS,
        fixed_epoch=_REQUESTED_TS,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS="0",
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert polls == [("busy", UNIT_R)], context
    assert f"deferring restart of {UNIT_R}: mid-merge" in result.stdout, context
    assert f"force-restarting {UNIT_R}: mid-merge grace of 0s exceeded" in result.stdout, context
    assert "awaiting" not in result.stdout and "not honoured" not in result.stdout, context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


_CEILING_TRIP_LINE = re.compile(
    r"^sweep-wide drain verify-wait ceiling of (?P<ceiling>\d+)s spent after "
    r"(?P<elapsed>\d+)s, at (?P<unit>\S+); (?P=unit) is restarted at its first "
    r"acknowledged poll$",
    re.MULTILINE,
)


def _ceiling_trips(stdout):
    return [m.groupdict() for m in _CEILING_TRIP_LINE.finditer(stdout)]


def _put_sweep_on_virtual_clock(bin_dir, tmp_path, env) -> VirtualClock:
    """Puts every deadline the script reads through monotonic_secs on a virtual
    clock, and drain_check.py's wall-clock freshness window an hour out. A caller
    seeding a verifying entry passes deadline_in=_WALL_CLOCK_HORIZON_SECS."""
    clock = install_virtual_clock(bin_dir, tmp_path / "virtual-clock")
    env.update(clock.env)
    env["ORCH_DRAIN_FRESH_WINDOW_SECS"] = str(_WALL_CLOCK_HORIZON_SECS)
    return clock


def _held_own_request_at_each_restart(state):
    return all(f"{unit}.drain.json" in held for unit, held in _drain_observations(state))


def test_the_sweep_wide_ceiling_counts_from_sweep_start_and_force_restarts_the_rest(tmp_path):
    """Task 7297: one ceiling, counted from sweep start, bounds verify-awaiting
    across the whole sweep so it ends inside the fleet lease. UNIT_R's verify
    never ends, so the ceiling trips while UNIT_R is awaited, long before its
    own cap; UNIT_SELF, gated only after every other unit, still gets its
    request, announces the spent ceiling for itself and is restarted at its
    first acknowledged poll instead of awaited.

    Runs on the script's virtual clock (shared.testing_script_virtual_clock):
    the gates' deadlines advance only through their poll sleeps, and only
    UNIT_R's gate sleeps (UNIT_S is drained), so each of its polls is exactly
    one second of the ceiling. drain_check.py still classifies on the wall
    clock, so the heartbeats' freshness window and their verifies' own
    deadlines are put an hour out."""
    ceiling_secs = 8
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
            UNIT_S: _hb_drain([]),
            UNIT_SELF: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
        },
    )
    _put_sweep_on_virtual_clock(bin_dir, tmp_path, env)
    env["ORCH_DRAIN_VERIFY_MAX_WAIT_SECS"] = "600"
    env["ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS"] = str(ceiling_secs)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
    )

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    out = result.stdout
    assert polls.count(("verifying", UNIT_R)) == ceiling_secs + 1, (
        f"{UNIT_R} must be polled once per second of the {ceiling_secs}s ceiling and once "
        f"more when it is spent. {context}"
    )
    assert polls.count(("idle", UNIT_S)) == 1, context
    assert polls[-1] == ("verifying", UNIT_SELF) and polls.count(("verifying", UNIT_SELF)) == 1, context
    assert len(polls) == ceiling_secs + 3, context
    assert _ceiling_trips(out) == [
        {"ceiling": str(ceiling_secs), "elapsed": str(ceiling_secs), "unit": UNIT_R},
        {"ceiling": str(ceiling_secs), "elapsed": str(ceiling_secs), "unit": UNIT_SELF},
    ], f"each unit that finds the ceiling spent announces it for itself. {context}"
    assert f"force-restarting {UNIT_R}: sweep-wide drain verify-wait ceiling spent" in out, context
    assert f"force-restarting {UNIT_SELF}: sweep-wide drain verify-wait ceiling spent" in out, context
    assert "drain verify-wait cap of" not in out, (
        f"no unit may reach its own per-unit cap. {context}"
    )
    assert f"awaiting in-flight merge verify on {UNIT_SELF}" not in out, context
    assert _held_own_request_at_each_restart(_load_state(state_path)), (
        f"every unit, after the ceiling too, must hold its own request at its restart. {context}"
    )


def _assert_a_ceiling_spent_between_units_is_announced_at_the_next_units_entry(
    tmp_path, *, spawn_latency_secs=None,
) -> tuple[float, int, int]:
    """Returns how long the sweep itself ran, in seconds, and how many PATH-resolved
    python3 starts it made (fake systemctl calls plus drain_check.py polls), the
    starts _install_spawn_latency should delay, and how many it did delay."""
    ceiling_secs = 2
    busy_grace_secs = ceiling_secs + 2
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: {"merge_idle": False, "drain": None, "verifies_in_flight": []},
            UNIT_S: _hb_drain([]),
            UNIT_SELF: _hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
        },
    )
    _put_sweep_on_virtual_clock(bin_dir, tmp_path, env)
    if spawn_latency_secs is not None:
        _install_spawn_latency(bin_dir, spawn_latency_secs)
    env["ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS"] = str(ceiling_secs)
    env["ORCH_RESTART_FORCE_FIRE_AFTER_SECS"] = str(busy_grace_secs)

    started = time.monotonic()
    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
    )
    sweep_secs = time.monotonic() - started

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    out = result.stdout
    assert sorted(polls[:-1]) == sorted(
        [("busy", UNIT_R)] * (busy_grace_secs + 1) + [("idle", UNIT_S)]
    ) and polls[-1] == ("verifying", UNIT_SELF), (
        f"{UNIT_R} must be polled once per second of its {busy_grace_secs}s busy grace and "
        f"once more when it is spent: the {ceiling_secs}s ceiling expires inside that grace "
        f"without cutting it short. {UNIT_S} clears at its one poll, and {UNIT_SELF} is "
        f"polled once, last. {context}"
    )
    assert f"force-restarting {UNIT_R}: mid-merge grace of {busy_grace_secs}s exceeded" in out, context
    assert _ceiling_trips(out) == [
        {"ceiling": str(ceiling_secs), "elapsed": str(busy_grace_secs), "unit": UNIT_SELF},
    ], (
        f"the ceiling must be announced once, on {UNIT_SELF}'s entry, when {UNIT_R}'s "
        f"{busy_grace_secs}s busy grace has run out. {context}"
    )
    trip_at = out.index("sweep-wide drain verify-wait ceiling of")
    assert out.index(f"Restarting {UNIT_R}") < trip_at < out.index(
        f"requested a merge-admission drain on {UNIT_SELF}"
    ), context
    assert f"force-restarting {UNIT_SELF}: sweep-wide drain verify-wait ceiling spent" in out, context
    assert f"awaiting in-flight merge verify on {UNIT_SELF}" not in out, context
    state = _load_state(state_path)
    assert _held_own_request_at_each_restart(state), context
    return sweep_secs, len(state["calls"]) + len(polls), _logged_starts(bin_dir)


def test_a_ceiling_spent_between_units_is_announced_at_the_next_units_entry(tmp_path):
    """The ceiling can expire while no verify is awaited: here during UNIT_R's
    busy defer (an unacknowledged request, whose busy grace the ceiling
    does not cut). UNIT_SELF, gated only after every other unit, then
    announces it on entry, still gets its request, and is force-restarted at
    its first acknowledged poll.

    Runs on the script's virtual clock (shared.testing_script_virtual_clock): the gate's
    deadlines advance only through its own poll sleeps, so each poll is exactly
    one second of the busy grace and of the ceiling. drain_check.py's wall-clock
    inputs, heartbeat freshness and UNIT_SELF's verify deadline, are put an hour out."""
    _assert_a_ceiling_spent_between_units_is_announced_at_the_next_units_entry(tmp_path)


@pytest.mark.timing(
    reason=(
        "interpreter-start latency is under test: a starved but progressing sweep must "
        "reach the same ledger and must not trip the stall bound"
    ),
)
def test_a_ceiling_spent_between_units_is_announced_when_every_interpreter_start_is_starved(
    tmp_path,
):
    """The offline-lane red of task 12611 (pass 20261203T122250-d41eba) made
    deterministic: the ledger must not depend on how long interpreter starts take."""
    _, starts, delayed = _assert_a_ceiling_spent_between_units_is_announced_at_the_next_units_entry(
        tmp_path, spawn_latency_secs=_STARVED_SPAWN_LATENCY_SECS,
    )
    assert delayed >= starts, (
        f"the sweep made {starts} interpreter starts (fake systemctl calls plus drain_check.py "
        f"polls) but the latency shim delayed only {delayed}, so this test is not starved "
        "and proves nothing"
    )


def _restart_calls(state_path):
    return [
        call for call in _load_state(state_path)["calls"]
        if [arg for arg in call if arg != "--user"][:1] == ["restart"]
    ]


def _restart_events(state):
    """The fake's overlap ledger: (event, unit, in_flight) per restart begin and end."""
    return [(e["event"], e["unit"], e["in_flight"]) for e in state.get("restart_events", [])]


def _max_restarts_in_flight(state):
    return max((n for event, _, n in _restart_events(state) if event == "begin"), default=0)


_DERIVED_CEILING_LINE = re.compile(
    r"^sweep-wide drain verify-wait ceiling: (?P<ceiling>\d+)s, derived for "
    r"(?P<units>\d+) unit\(s\) restarted at most (?P<cap>\d+) at a time under the "
    r"(?P<lease>\d+)s orchestrator-fleet lease$",
    re.MULTILINE,
)


def _derived_ceilings(stdout):
    return [m.groupdict() for m in _DERIVED_CEILING_LINE.finditer(stdout)]


def _idle_fleet_sweep(tmp_path, units, env):
    """Fake systemctl over *units*, each restarting fresh behind an idle
    heartbeat whose freshness window outlasts any slow run. Returns
    (bin_dir, state_path, fleet_dir, trace_path, env) with *env* on top of the
    trace file and a short verify timeout."""
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=units, units={unit: {"scenario": "fresh"} for unit in units},
    )
    for unit in units:
        _write_heartbeat(fleet_dir, unit, merge_idle=True)
    full_env = {
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_DRAIN_FRESH_WINDOW_SECS": str(_WALL_CLOCK_HORIZON_SECS),
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        **env,
    }
    return bin_dir, state_path, fleet_dir, trace_path, full_env


@pytest.mark.parametrize(
    ("running", "only", "lease_max_age", "cap", "ceiling", "units"),
    [
        # 14400 - 1080 - ceil(7/2) x 420
        pytest.param(8, False, 14400, None, 11640, 8, id="eight-units"),
        pytest.param(
            9, False, 14400, None, 11640, 9,
            id="a-ninth-unit-inside-the-last-restart-wave-keeps-it",
        ),
        pytest.param(
            10, False, 14400, None, 11220, 10,
            id="a-unit-opening-a-new-restart-wave-lowers-it-by-one-later-unit-term",
        ),
        pytest.param(8, False, 14400, 1, 10380, 8, id="a-cap-of-one-keeps-the-serial-arithmetic"),
        pytest.param(8, False, 14400, 3, 12060, 8, id="a-cap-of-three"),
        pytest.param(1, False, 7200, None, 6120, 1, id="the-lease-is-read-through-the-cli"),
        pytest.param(3, True, 14400, None, 13320, 1, id="only-counts-the-units-it-restarts"),
        pytest.param(1, False, 1000, None, 0, 1, id="clamped-never-negative"),
    ],
)
def test_an_unset_sweep_ceiling_is_derived_from_the_unit_count_and_the_lease(
    tmp_path, running, only, lease_max_age, cap, ceiling, units,
):
    """With ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS unset, the ceiling is derived
    at sweep start from the units this sweep restarts, how many it restarts at
    once and the orchestrator-fleet lease max-age, and printed once, so a fleet
    that grows a unit gets a lower ceiling instead of a sweep that outlasts its
    lease."""
    fleet = [synthetic_unit(f"fleet-{i}") for i in range(running)]
    bin_dir, state_path, fleet_dir, trace_path, env = _idle_fleet_sweep(
        tmp_path, fleet,
        {
            "ORCH_FLEET_LEASE_MAX_AGE_SECS": str(lease_max_age),
            **({"ORCH_RESTART_CONCURRENCY": str(cap)} if cap else {}),
        },
    )
    extra_args = ["--drain", *(["--only", fleet[0]] if only else [])]

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, *extra_args, env=env,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _derived_ceilings(result.stdout) == [
        {
            "ceiling": str(ceiling), "units": str(units), "cap": str(cap or 2),
            "lease": str(lease_max_age),
        },
    ], f"expected one derived-ceiling line. {context}"


@pytest.mark.parametrize(
    ("knob_value", "warns"),
    [
        pytest.param("13321", True, id="one-second-above-the-safe-value-warns"),
        pytest.param("13320", False, id="at-the-safe-value-stays-quiet"),
    ],
)
def test_a_set_sweep_ceiling_above_the_derived_safe_value_warns(tmp_path, knob_value, warns):
    """A set ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS still governs, but a value
    above what the lease leaves for this sweep's units draws one WARNING naming
    the knob, its value and the safe value: 14400 - 1080 = 13320 for one unit."""
    bin_dir, state_path, fleet_dir, trace_path, env = _idle_fleet_sweep(
        tmp_path, [UNIT_R],
        {
            "ORCH_FLEET_LEASE_MAX_AGE_SECS": "14400",
            "ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS": knob_value,
        },
    )

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _restart_calls(state_path) == [["--user", "restart", UNIT_R]], context
    assert _derived_ceilings(result.stdout) == [], (
        f"a set knob is not replaced by the derived value. {context}"
    )
    stderr_lines = result.stderr.splitlines()
    if warns:
        warnings = [
            line for line in stderr_lines
            if "WARNING" in line
            and f"ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS={knob_value}" in line
            and "13320s" in line
            and "restarted at most 2 at a time" in line
        ]
        assert len(warnings) == 1, f"expected one WARNING naming the safe 13320s. {context}"
    else:
        assert not [
            line for line in stderr_lines
            if "WARNING: ORCH_DRAIN_SWEEP_VERIFY_MAX_WAIT_SECS" in line
        ], f"a knob at the safe value must not warn. {context}"


def test_the_derived_ceiling_is_the_one_the_gate_enforces(tmp_path):
    """The derived value is the ceiling the gate trips on, not only a printed
    figure: a 1180 s lease leaves 100 s for one unit, so a unit verifying
    forever is force-restarted at the third 50 s poll, long before its own
    300 s cap. Runs on the virtual clock, so each poll is exactly 50 s."""
    fleet_dir = tmp_path / "fleet"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    _write_heartbeat(
        fleet_dir, UNIT_R, **_hb_drain([_verifying_entry(deadline_in=_WALL_CLOCK_HORIZON_SECS)]),
    )
    env = {
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        "ORCH_FLEET_LEASE_MAX_AGE_SECS": "1180",
        "ORCH_DRAIN_POLL_INTERVAL_SECS": "50",
        "ORCH_DRAIN_VERIFY_MAX_WAIT_SECS": "300",
    }
    _put_sweep_on_virtual_clock(bin_dir, tmp_path, env)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain", env=env,
    )

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    out = result.stdout
    assert polls == [("verifying", UNIT_R)] * 3, context
    assert _ceiling_trips(out) == [{"ceiling": "100", "elapsed": "100", "unit": UNIT_R}], context
    assert f"force-restarting {UNIT_R}: sweep-wide drain verify-wait ceiling spent" in out, context
    assert "drain verify-wait cap of" not in out, context


def _assert_the_script_named_the_clock(stderr, clock_path, context):
    """A line of the script's own naming the clock, not bash's diagnostic for
    a redirection from a missing file, which names it too."""
    own_lines = [
        line for line in stderr.splitlines()
        if str(clock_path) in line and "No such file" not in line
    ]
    assert own_lines, f"the script must itself name the clock it refused. {context}"


def _install_clock_that_breaks_at_the_first_sleep(bin_dir, clock_path):
    """A clock reading 100, and a `sleep` that returns at once having made the
    clock unreadable, so the sweep's first wait finds its clock gone."""
    clock_path.write_text("100\n")
    shim = bin_dir / "sleep"
    shim.write_text(f"#!/bin/sh\nprintf 'garbage\\n' > {shlex.quote(str(clock_path))}\n")
    shim.chmod(0o755)


@pytest.mark.parametrize(
    "reading",
    [None, "", "abc\n", ".5 1\n", "08 1\n"],
    ids=["missing", "empty", "non-numeric", "fractional-only", "leading-zero"],
)
def test_an_unreadable_monotonic_clock_aborts_the_sweep_before_any_restart(tmp_path, reading):
    """Every deadline is measured on the clock ORCH_RESTART_MONOTONIC_CLOCK
    names, so one whose first field is not a decimal count of whole seconds
    stops the sweep loudly before it restarts anything, and the EXIT trap
    still releases the lease. A leading zero counts as unreadable: bash
    arithmetic would read it as octal."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    clock_path = tmp_path / "monotonic-clock"
    if reading is not None:
        clock_path.write_text(reading)
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, **_HB_IDLE)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path,
        env={
            "ORCH_RESTART_MONOTONIC_CLOCK": str(clock_path),
            "ORCH_FLEET_LEASE": str(lease_path),
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "RESTART_VERIFY_TIMEOUT": "5",
        },
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode != 0, context
    _assert_the_script_named_the_clock(result.stderr, clock_path, context)
    assert _restart_calls(state_path) == [], context
    assert not lease_path.exists(), context


def test_a_clock_that_goes_unreadable_while_a_restart_is_verified_ends_the_sweep(tmp_path):
    """A unit that never comes up fresh is re-probed until its verify deadline,
    so a clock that stops reading mid-verify must end that wait, not leave it
    with no deadline at all."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    clock_path = tmp_path / "monotonic-clock"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "stale"}},
    )
    _install_clock_that_breaks_at_the_first_sleep(bin_dir, clock_path)

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path,
        env={
            "ORCH_RESTART_MONOTONIC_CLOCK": str(clock_path),
            "ORCH_FLEET_LEASE": str(lease_path),
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "RESTART_VERIFY_TIMEOUT": "5",
        },
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode != 0, context
    _assert_the_script_named_the_clock(result.stderr, clock_path, context)
    assert [call[-1] for call in _restart_calls(state_path)] == [UNIT_R], context
    assert not lease_path.exists(), context


def _heartbeat_awaited_as(verdict):
    """Built when the test runs: a verify entry's deadline is absolute, so one
    built at collection reads overdue in a session longer than its window."""
    if verdict == "busy":
        return _HB_BUSY
    return _hb_drain([_verifying_entry(deadline_in=3600)])


@pytest.mark.parametrize("verdict", ["busy", "verifying"], ids=["busy", "verifying"])
def test_a_clock_that_goes_unreadable_mid_drain_wait_ends_the_sweep_before_the_restart(
    tmp_path, verdict,
):
    """The busy grace, the per-unit verify cap and the sweep-wide ceiling are
    all measured on the clock, so a clock that stops reading while a unit is
    awaited must end the sweep at the next poll, before that unit is
    restarted, rather than leave the wait with no deadline."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    clock_path = tmp_path / "monotonic-clock"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "fresh"}},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    _install_clock_that_breaks_at_the_first_sleep(bin_dir, clock_path)
    _write_heartbeat(fleet_dir, UNIT_R, **_heartbeat_awaited_as(verdict))

    result = _run_sweep_while_progressing(
        bin_dir, state_path, fleet_dir, trace_path, "--drain",
        env={
            "ORCH_RESTART_MONOTONIC_CLOCK": str(clock_path),
            "ORCH_FLEET_LEASE": str(lease_path),
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
            "RESTART_VERIFY_TIMEOUT": "5",
        },
    )

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode != 0, context
    assert polls == [(verdict, UNIT_R)] * 2, (
        f"the sweep must end at the first poll after the clock broke. {context}"
    )
    _assert_the_script_named_the_clock(result.stderr, clock_path, context)
    assert _restart_calls(state_path) == [], context
    assert not lease_path.exists(), context
    assert not list(fleet_dir.glob("*.drain.json")), context


def test_a_failed_restart_still_removes_that_units_request(tmp_path):
    fleet_dir = tmp_path / "fleet"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R], units={UNIT_R: {"scenario": "stale"}},
    )
    _write_heartbeat(fleet_dir, UNIT_R, **_HB_IDLE)

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain",
        env={"RESTART_VERIFY_TIMEOUT": "1", "RESTART_VERIFY_GRACE_SECS": "1"},
    )

    assert result.returncode == 1, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert not list(fleet_dir.glob("*.drain.json")), (
        f"removal follows restart_and_verify whether or not it verified; "
        f"stdout={result.stdout!r}"
    )


def test_sigterm_mid_sweep_removes_its_own_requests_and_leaves_another_sweeps(tmp_path):
    """The EXIT trap removes every request carrying this sweep's pid, and none
    carrying another's -- the same guard lease_release applies to the lease.

    The foreign request names UNIT_S, a unit this sweep has not reached yet
    when it is signalled: it never wrote a request of its own there (task
    7297), so the other sweep's must survive untouched."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=[UNIT_R, UNIT_S],
        units={UNIT_R: {"scenario": "fresh"}, UNIT_S: {"scenario": "fresh"}},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    # Parked on a verify that never ends, so there is a sweep to signal.
    _write_heartbeat(fleet_dir, UNIT_R, **_hb_drain([_verifying_entry(deadline_in=3600)]))
    foreign = fleet_dir / f"{UNIT_S}.drain.json"
    foreign_body = {
        "unit": UNIT_S, "invocation_id": _INVOCATION_S,
        "sweep_pid": 1, "requested_ts": _REQUESTED_TS,
    }
    foreign.write_text(json.dumps(foreign_body))
    own = fleet_dir / f"{UNIT_R}.drain.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"

    with _sweep_in_background(
        bin_dir, state_path, fleet_dir, lease_path, "--drain",
        env={
            "SELF_UNIT": UNIT_S,
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
            "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        },
    ) as (proc, pgid):
        _await_gate_poll(proc, trace_path, ("verifying", UNIT_R))
        os.killpg(pgid, signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=30)

    assert not own.exists(), (
        f"a SIGTERMed sweep must remove its own request. stdout={stdout!r} stderr={stderr!r}"
    )
    assert json.loads(foreign.read_text()) == foreign_body, (
        "another sweep's request (a different sweep_pid) must be left alone"
    )
    assert f"{foreign.name} in place" in stderr, stderr


def _live_group_members(pgid):
    """Pids of every non-zombie process whose process group is *pgid*, from /proc."""
    members = []
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            text = stat.read_text()
        except OSError:
            continue
        state, _ppid, pgrp = text[text.rindex(")") + 2:].split()[:3]
        if int(pgrp) == pgid and state != "Z":
            members.append(int(stat.parent.name))
    return members


def _await_group_gone(pgid, *, within_secs):
    """Poll until no live process is left in *pgid*; return whatever is left at
    *within_secs* (empty when the group emptied in time)."""
    deadline = time.monotonic() + within_secs
    while (members := _live_group_members(pgid)) and time.monotonic() < deadline:
        time.sleep(0.05)
    return members


def _two_units_awaited_forever(tmp_path, *, self_unit=None):
    """UNIT_R and UNIT_S each have a verify in flight that never ends (plus a
    drained *self_unit*, SELF_UNIT, if given), polled every second. Returns
    (bin_dir, state_path, fleet_dir, lease_path, trace_path, env)."""
    units = [UNIT_R, UNIT_S, *([self_unit] if self_unit else [])]
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=units, units={unit: {"scenario": "fresh"} for unit in units},
    )
    _install_fixed_epoch(bin_dir, _REQUESTED_TS)
    for unit in (UNIT_R, UNIT_S):
        _write_heartbeat(fleet_dir, unit, **_hb_drain([_verifying_entry(deadline_in=3600)]))
    if self_unit:
        _write_heartbeat(fleet_dir, self_unit, **_hb_drain([]))
    env = {
        "RESTART_VERIFY_TIMEOUT": "5",
        "ORCH_DRAIN_POLL_INTERVAL_SECS": str(_DRAIN_POLL_INTERVAL_SECS),
        "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
        **({"SELF_UNIT": self_unit} if self_unit else {}),
    }
    return bin_dir, state_path, fleet_dir, lease_path, trace_path, env


@pytest.mark.timing(
    reason="an orphaned or trapped sweep's gate jobs end within one poll interval",
)
def test_sigterm_to_the_sweep_alone_kills_its_gate_jobs_and_releases_exactly_its_requests(
    tmp_path,
):
    """`kill <sweep pid>` from an operator signals the sweep's shell only, not
    its gate jobs. The EXIT trap must end every job before it releases
    anything, so no gate can poll on (or re-write a request) after the sweep
    is gone, and it removes exactly this sweep's requests."""
    bin_dir, state_path, fleet_dir, lease_path, trace_path, env = _two_units_awaited_forever(
        tmp_path, self_unit=UNIT_SELF,
    )
    foreign = fleet_dir / f"{UNIT_SELF}.drain.json"
    foreign.write_text(json.dumps({
        "unit": UNIT_SELF, "invocation_id": "0" * 32,
        "sweep_pid": 1, "requested_ts": _REQUESTED_TS,
    }))
    foreign_bytes = foreign.read_bytes()

    with _sweep_in_background(
        bin_dir, state_path, fleet_dir, lease_path, "--drain", env=env,
    ) as (proc, pgid):
        _await_gate_poll(proc, trace_path, ("verifying", UNIT_R))
        _await_gate_poll(proc, trace_path, ("verifying", UNIT_S))
        os.kill(proc.pid, signal.SIGTERM)
        returncode = proc.wait(timeout=load_scaled_grace(30))
        left = _await_group_gone(
            pgid, within_secs=load_scaled_grace(5 * _DRAIN_POLL_INTERVAL_SECS),
        )
        polls_once_gone = read_drain_poll_trace(trace_path)
        if left:
            os.killpg(pgid, signal.SIGKILL)
        stdout, stderr = proc.communicate(timeout=10)

    context = f"stdout={stdout!r} stderr={stderr!r}"
    assert returncode == 143, context
    assert left == [], f"the sweep's gate jobs outlived it: pids {left!r} still run. {context}"
    assert read_drain_poll_trace(trace_path) == polls_once_gone, context
    assert _restart_calls(state_path) == [], context
    assert not (fleet_dir / f"{UNIT_R}.drain.json").exists(), context
    assert not (fleet_dir / f"{UNIT_S}.drain.json").exists(), context
    assert foreign.read_bytes() == foreign_bytes, "another sweep's request must be left alone"
    assert f"{foreign.name} in place" in stderr, context


@pytest.mark.timing(
    reason="an orphaned or trapped sweep's gate jobs end within one poll interval",
)
def test_a_sigkilled_sweeps_gate_jobs_abandon_at_their_next_poll_without_restarting(tmp_path):
    """Task 3852's invariant for the background gate jobs: SIGKILL reaches the
    sweep's shell alone and no trap runs, so each orphaned gate job must notice
    at its next poll that its sweep is gone, remove its own request and stop,
    rather than poll for up to the 11400 s verify cap. It never restarts
    anything: only the sweep restarts units. The lease is not asserted on:
    SIGKILL strands it by design
    (test_sigkill_mid_sweep_leaves_the_lease_behind_by_design)."""
    bin_dir, state_path, fleet_dir, lease_path, trace_path, env = _two_units_awaited_forever(
        tmp_path,
    )

    with _sweep_in_background(
        bin_dir, state_path, fleet_dir, lease_path, "--drain", env=env,
    ) as (proc, pgid):
        _await_gate_poll(proc, trace_path, ("verifying", UNIT_R))
        _await_gate_poll(proc, trace_path, ("verifying", UNIT_S))
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=load_scaled_grace(30))
        left = _await_group_gone(
            pgid, within_secs=load_scaled_grace(5 * _DRAIN_POLL_INTERVAL_SECS),
        )

    assert left == [], f"the SIGKILLed sweep's gate jobs keep polling: pids {left!r}"
    assert _restart_calls(state_path) == [], "an orphaned gate job must never restart a unit"
    assert not list(fleet_dir.glob("*.drain.json")), (
        "each orphaned gate job must remove its own request as it abandons"
    )


def test_a_unit_that_acknowledges_the_request_mid_defer_moves_from_busy_to_verifying_to_idle(
    tmp_path,
):
    """An unacknowledged request reads busy (the unit has not yet halted
    admission), which defers; the later verdicts are announced once each, as
    the verdict changes, and the busy grace stops applying once verifying."""
    stall_timeout = _SWEEP_STALL_TIMEOUT_SECS
    result, state, polls = _run_busy_unit_through(
        tmp_path,
        [
            _Rewrite(after="busy", to=_hb_drain([_verifying_entry(deadline_in=3600)])),
            _Rewrite(after="verifying", to=_hb_drain([])),
        ],
        stall_timeout=stall_timeout,
        initial={"merge_idle": False, "drain": None, "verifies_in_flight": []},
        fixed_epoch=_REQUESTED_TS,
        ORCH_RESTART_FORCE_FIRE_AFTER_SECS=str(wait_proof_grace_secs(stall_timeout)),
    )

    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    verdicts = [verdict for verdict, _ in polls]
    assert verdicts[0] == "busy" and verdicts[-1] == "idle" and "verifying" in verdicts, context
    assert verdicts == sorted(verdicts, key=["busy", "verifying", "idle"].index), (
        f"verdicts must only advance busy -> verifying -> idle. {context}"
    )
    out = result.stdout
    assert out.count("deferring restart of") == 1, context
    assert out.count("awaiting in-flight merge verify on") == 1, context
    assert out.count("resuming restart of") == 1, context
    assert out.index("deferring") < out.index("awaiting") < out.index("resuming"), context
    assert ["--user", "restart", UNIT_R] in state["calls"], context


# ---------------------------------------------------------------------------
# task 13015: --only UNIT. Restricts the sweep to one running unit; how that
# unit is drained, restarted and verified is exactly the full sweep's.
# ---------------------------------------------------------------------------

_UNIT_NOSUCH = synthetic_unit("nosuch")


def _calls_naming_any_of(state, units):
    return [
        call for call in state["calls"]
        if [arg for arg in call if arg != "--user"][:1] != ["list-units"]
        and any(unit in call for unit in units)
    ]


@pytest.mark.parametrize("target", [UNIT_S, UNIT_SELF], ids=["other-unit", "self-unit"])
def test_only_restarts_the_named_unit_and_leaves_the_other_two_untouched(tmp_path, target):
    units = [UNIT_R, UNIT_S, UNIT_SELF]
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=units,
        units={unit: {"scenario": "fresh"} for unit in units},
    )

    result = _run_script(
        bin_dir, state_path, tmp_path / "fleet", "--only", target,
        env={
            "SELF_UNIT": UNIT_SELF,
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_FLEET_LEASE": str(tmp_path / "lease.json"),
        },
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    assert _restart_calls(state_path) == [["--user", "restart", target]], context
    others = [unit for unit in units if unit != target]
    assert _calls_naming_any_of(_load_state(state_path), others) == [], (
        f"no unit but {target} may be shown or restarted. {context}"
    )
    assert f"Restarting 1 orchestrator unit(s): {target}\n" in result.stdout, context


def test_drain_only_awaits_that_units_in_flight_verify_and_drains_no_other_unit(tmp_path):
    awaited_polls = 2
    bin_dir, state_path, fleet_dir, trace_path, env = _drain_sweep_scene(
        tmp_path,
        {
            UNIT_R: _hb_drain([_verifying_entry(deadline_in=3600)]),
            UNIT_S: _hb_drain([]),
            UNIT_SELF: _hb_drain([_verifying_entry(deadline_in=3600)]),
        },
    )
    env = {**env, "ORCH_FLEET_LEASE": str(tmp_path / "lease.json")}

    with (
        _drain_requests_seen_at_gate_poll(
            fleet_dir, trace_path, ("verifying", UNIT_SELF),
        ) as seen_while_awaiting,
        _rewrites_on_gate_polls(
            fleet_dir, UNIT_SELF, trace_path,
            [_Rewrite(after="verifying", to=_hb_drain([]), polls=awaited_polls)],
        ),
    ):
        result = _run_sweep_while_progressing(
            bin_dir, state_path, fleet_dir, trace_path, "--drain", "--only", UNIT_SELF,
            env=env,
        )

    polls = read_drain_poll_trace(trace_path)
    context = f"ledger={polls!r} stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    awaited = len(polls) - 1
    assert polls == [("verifying", UNIT_SELF)] * awaited + [("idle", UNIT_SELF)], (
        f"only {UNIT_SELF}'s gate may be polled: awaited, then drained. {context}"
    )
    assert awaited >= awaited_polls, context
    assert f"awaiting in-flight merge verify on {UNIT_SELF}" in result.stdout, context
    assert f"resuming restart of {UNIT_SELF}: drained" in result.stdout, context
    assert seen_while_awaiting == [[f"{UNIT_SELF}.drain.json"]], (
        f"while {UNIT_SELF} is awaited only its own request may exist; "
        f"got {seen_while_awaiting!r}. {context}"
    )
    held_at_each_restart = [
        (unit, sorted(held)) for unit, held in _drain_observations(_load_state(state_path))
    ]
    assert held_at_each_restart == [(UNIT_SELF, [f"{UNIT_SELF}.drain.json"])], (
        f"the one restart is {UNIT_SELF}'s, holding only its own request. {context}"
    )
    assert not list(fleet_dir.glob("*.drain.json")), (
        f"the sweep must release the request it wrote. {context}"
    )


@pytest.mark.parametrize(
    ("running_units", "configured_units", "only"),
    [
        ([UNIT_R, UNIT_S, UNIT_SELF], [UNIT_R, UNIT_S, UNIT_SELF], _UNIT_NOSUCH),
        ([UNIT_R, UNIT_S], [UNIT_R, UNIT_S, UNIT_SELF], UNIT_SELF),
        ([], [UNIT_R, UNIT_S, UNIT_SELF], UNIT_SELF),
    ],
    ids=["unknown-unit", "stopped-unit", "empty-fleet"],
)
def test_only_naming_a_unit_that_is_not_running_exits_2_and_restarts_nothing(
    tmp_path, running_units, configured_units, only,
):
    """An empty fleet is no exception: the "nothing to restart" exit 0 means a
    full sweep had nothing to do, whereas here the named unit is not running."""
    fleet_dir = tmp_path / "fleet"
    lease_path = tmp_path / "lease.json"
    bin_dir, state_path = _make_fake_systemctl(
        tmp_path, running_units=running_units,
        units={unit: {"scenario": "fresh"} for unit in configured_units},
    )

    result = _run_script(
        bin_dir, state_path, fleet_dir, "--drain", "--only", only,
        env={
            "SELF_UNIT": UNIT_SELF,
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_FLEET_LEASE": str(lease_path),
        },
    )

    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 2, context
    assert only in result.stderr, context
    assert _restart_calls(state_path) == [], context
    state = _load_state(state_path)
    assert all(o["requests"] == {} for o in state["drain_request_observations"]), (
        f"no drain request may be written for a unit that is not running. {context}"
    )
    assert not list(fleet_dir.glob("*.drain.json")), context
    at_enumeration = [
        o for o in state["lease_observations"] if o["args"][:1] == ["list-units"]
    ]
    assert len(at_enumeration) == 1, f"observations={at_enumeration!r}. {context}"
    held = at_enumeration[0]
    assert held["lease"] is not None and "restart-all-orchestrators.sh" in (
        held["pid_cmdline"] or ""
    ), (
        f"the exit 2 must follow acquisition, so enumeration sees the sweep's own "
        f"lease; got {held!r}. {context}"
    )
    assert not lease_path.exists(), (
        f"the EXIT trap must release the lease; it still holds {lease_path.read_text()!r}"
    )
