"""Tests for scripts/restart-fused-memory.sh — the cycle-aware restart
(task 2703 δ). Drives the script via subprocess against fake
`systemctl`/`curl`/`journalctl` shimmed onto PATH, recording every
invocation into a shared JSON state file so tests can assert the recon-busy
defer gate, the --drain SIGUSR1 signal + drained-marker wait, and the
post-start /health verification — never touching a live systemd or
fused-memory. One test runs the committed scripts/check_network_exposure.py
with systemctl, ip and docker faked; it makes loopback-only TCP connects to the
host's factory ports. Template: test_deploy_w5_recon_reliability.py.

The test owns BOTH sides of the /health-body contract (the fake curl serves
a busy/idle body it controls) and the journalctl drained-marker contract
(the fake journalctl emits 'Harness fully drained' after K polls), so the
suite drives the REAL recon_busy_check.py gate logic with no HTTP server.
Short RECON_GATE_TIMEOUT/RECON_GATE_POLL_INTERVAL/DRAIN_TIMEOUT/HEALTH_TIMEOUT
are env-injected so the cap/timeout paths exercise in seconds, not 35 min.

Every run points ORCH_FLEET_LEASE at a per-test file, so each test owns its
own sweep locks; the fakes record the fused-memory lease entry's
current_units at every call.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import time
from pathlib import Path

import pytest
from escalation.filing import SentinelSubject, subject_for
from escalation.models import Sentinel
from escalation.queue import EscalationQueue
from escalation.submit import main as escalation_submit
from shared.fleet_coordination import FM_DRAIN_MAX_WAIT_SECS, Tier, sweep_held, sweep_lock
from shared.project_layout import escalation_queue_dir
from shared.testing_fleet_lease import hold_sweep_lock, write_lease_body

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

SCRIPT = Path(__file__).parent.parent / "restart-fused-memory.sh"
SOCKET_TEMPLATE = SCRIPT.parent / "fused-memory.socket.template"
REPO_ROOT = SCRIPT.parent.parent
UNIT = "fused-memory"
STALENESS_REDEPLOY_UNIT = "fm-staleness-redeploy.service"
STALENESS_PROBE = ["is-active", STALENESS_REDEPLOY_UNIT]
PUBLISHED_UNITS = ["fused-memory.service"]
STOP_THEN_START = [["stop", UNIT], ["start", "fused-memory.socket", UNIT]]
DRAIN_SIGNAL = ["kill", "--kill-who=main", "--signal=SIGUSR1", UNIT]
_FAKE_CHECK_NAME = "fake_check_network_exposure.py"

# The drained marker the script greps journalctl for (task 2702's converging
# drain). The fake journalctl emits this exact literal, so the test pins the
# contract with the harness's real marker.
DRAIN_MARKER = "Harness fully drained"


_FAKE_SYSTEMCTL_SRC = '''#!/usr/bin/env python3
"""Fake systemctl: record every call (minus --user); snapshot the curl-call
count at the first `restart` or `start` so a test can prove the recon gate
polled before the service came back.

`is-active UNIT` answers from the `unit_states` map (absent -> "inactive"):
it prints the state and exits 0 for "active", 3 otherwise; a null state
prints nothing and exits 1 (no answer). A list answers its states in order,
repeating the last. `daemon-reload` snapshots the installed socket unit's
text (null if absent) as `socket_unit_at_daemon_reload`, and the curl-call
count as `curl_calls_at_daemon_reload`. `kill` exits `kill_rc`. Every other call
succeeds. Each
call also records the fused-memory lease entry's current_units beside it in
`lease_units_at_systemctl`."""
import json
import os
import sys

SOCKET_UNIT = os.path.join(
    os.environ.get("XDG_CONFIG_HOME") or os.path.expanduser("~/.config"),
    "systemd", "user", "fused-memory.socket",
)

STATE_PATH = os.environ["FAKE_STATE_PATH"]


def _load():
    with open(STATE_PATH) as f:
        return json.load(f)


def _save(state):
    with open(STATE_PATH, "w") as f:
        json.dump(state, f)


def _read_socket_unit():
    try:
        with open(SOCKET_UNIT) as f:
            return f.read()
    except FileNotFoundError:
        return None


def _fm_lease_units():
    """The fused-memory lease entry's current_units, or "absent"."""
    try:
        with open(os.environ["ORCH_FLEET_LEASE"]) as f:
            body = json.load(f)
        entry = body["tiers"]["fused-memory"]
        return entry["current_units"]
    except (OSError, ValueError, KeyError, TypeError):
        return "absent"


def _next_unit_state(state, unit):
    answer = state.get("unit_states", {}).get(unit, "inactive")
    if not isinstance(answer, list):
        return answer
    return answer.pop(0) if len(answer) > 1 else answer[0]


def main(argv):
    state = _load()
    call = [a for a in argv[1:] if a != "--user"]
    state.setdefault("systemctl_calls", []).append(call)
    state.setdefault("lease_units_at_systemctl", []).append([call, _fm_lease_units()])
    verb = call[0] if call else None
    if verb in ("restart", "start") and "curl_calls_at_restart" not in state:
        state["curl_calls_at_restart"] = len(state.get("curl_calls", []))
    if verb == "daemon-reload":
        state["socket_unit_at_daemon_reload"] = _read_socket_unit()
        state["curl_calls_at_daemon_reload"] = len(state.get("curl_calls", []))
    if verb != "is-active":
        _save(state)
        return state.get("kill_rc", 0) if verb == "kill" else 0
    unit_state = _next_unit_state(state, call[1])
    _save(state)
    if unit_state is None:
        return 1
    sys.stdout.write(unit_state + "\\n")
    return 0 if unit_state == "active" else 3


if __name__ == "__main__":
    sys.exit(main(sys.argv))
'''

_FAKE_CURL_SRC = '''#!/usr/bin/env python3
"""Fake curl. Two phases, discriminated by whether a systemctl `restart` or
`start` has happened:

BEFORE restart -> recon-gate body fetch (`curl -s --max-time N URL`):
  - curl_unreachable True  -> emit nothing, exit 1 (endpoint unreachable)
  - recon_busy_remaining>0 -> emit a BUSY /health body with
    `recon_busy_entry_count` in-flight cycles (decrement remaining). Entry 0
    always has run_id "run-xyz" so existing assertions keep working; a large
    entry_count drives recon_busy_check.py's output past 64KiB, the pipe
    buffer size that made `... | head -n1` race against SIGPIPE (task 3838).
  - else                   -> emit an IDLE /health body

AFTER restart  -> post-start health verify (`curl -sf URL`):
  - health_fail_remaining>0 -> exit 1 (not healthy yet; decrement)
  - else                    -> exit 0 (healthy), count the success
"""
import json
import os
import sys

STATE_PATH = os.environ["FAKE_STATE_PATH"]

IDLE_BODY = '{"status":"ok","graphiti":true,"mem0":true,"recon_busy":[]}'


def _load():
    with open(STATE_PATH) as f:
        return json.load(f)


def _save(state):
    with open(STATE_PATH, "w") as f:
        json.dump(state, f)


def _busy_body(entry_count):
    entries = [
        {
            "project_id": "dark_factory",
            "run_id": "run-xyz" if i == 0 else f"run-{i}",
            "stage": "stage1_memory_consolidation",
            "started_at": "2026-07-18T06:00:00+00:00",
        }
        for i in range(entry_count)
    ]
    return json.dumps(
        {"status": "ok", "graphiti": True, "mem0": True, "recon_busy": entries}
    )


def main(argv):
    state = _load()
    state.setdefault("curl_calls", []).append(argv[1:])
    restart_done = any(
        c and c[0] in ("restart", "start") for c in state.get("systemctl_calls", [])
    )
    if not restart_done:
        if state.get("curl_unreachable"):
            _save(state)
            return 1
        remaining = state.get("recon_busy_remaining", 0)
        if remaining > 0:
            state["recon_busy_remaining"] = remaining - 1
            entry_count = state.get("recon_busy_entry_count", 1)
            _save(state)
            sys.stdout.write(_busy_body(entry_count))
            return 0
        _save(state)
        sys.stdout.write(IDLE_BODY)
        return 0
    hfr = state.get("health_fail_remaining", 0)
    if hfr > 0:
        state["health_fail_remaining"] = hfr - 1
        _save(state)
        return 1
    state["health_success_count"] = state.get("health_success_count", 0) + 1
    _save(state)
    sys.stdout.write(IDLE_BODY)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
'''

_FAKE_JOURNALCTL_SRC = '''#!/usr/bin/env python3
"""Fake journalctl for the --drain drained-marker wait. Records every call;
emits the shared `journalctl_marker` string once the call count exceeds
`journalctl_marker_after` (so the wait must poll a few times first). An
empty marker means "never emits" (drain-timeout path). When
`journalctl_marker_padding_bytes` is set, a large block of filler is
written AFTER the marker line so a still-reading real `grep -q` consumer
(which exits the instant it matches) would race SIGPIPE against this
process for the trailing bytes it never reads — task 3838 companion
regression for the drain-wait's journalctl|grep pipeline."""
import json
import os
import sys

STATE_PATH = os.environ["FAKE_STATE_PATH"]


def _load():
    with open(STATE_PATH) as f:
        return json.load(f)


def _save(state):
    with open(STATE_PATH, "w") as f:
        json.dump(state, f)


def _fm_lease_units():
    """The fused-memory lease entry's current_units, or "absent"."""
    try:
        with open(os.environ["ORCH_FLEET_LEASE"]) as f:
            body = json.load(f)
        entry = body["tiers"]["fused-memory"]
        return entry["current_units"]
    except (OSError, ValueError, KeyError, TypeError):
        return "absent"


def main(argv):
    state = _load()
    state.setdefault("journalctl_calls", []).append(argv[1:])
    state.setdefault("lease_units_at_journalctl", []).append(_fm_lease_units())
    marker = state.get("journalctl_marker", "")
    after = state.get("journalctl_marker_after", 0)
    padding_bytes = state.get("journalctl_marker_padding_bytes", 0)
    call_count = len(state["journalctl_calls"])
    _save(state)
    if marker and call_count > after:
        out = marker + "\\n"
        if padding_bytes:
            line = "x" * 200 + "\\n"
            out += line * (padding_bytes // len(line) + 1)
        sys.stdout.write(out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
'''


_FAKE_CHECK_NETWORK_EXPOSURE_SRC = '''#!/usr/bin/env python3
"""Fake scripts/check_network_exposure.py: record when it ran (the systemctl
call count and the post-start health successes so far), print one tagged
line, exit `check_rc`."""
import json
import os
import sys

STATE_PATH = os.environ["FAKE_STATE_PATH"]

with open(STATE_PATH) as f:
    state = json.load(f)
state.setdefault("check_calls", []).append({
    "systemctl_calls": len(state["systemctl_calls"]),
    "health_success_count": state.get("health_success_count", 0),
})
with open(STATE_PATH, "w") as f:
    json.dump(state, f)
print("[network_exposure] [fake] check ran")
sys.exit(state["check_rc"])
'''


_FAKE_UV_SRC = '''#!/usr/bin/env python3
"""Fake uv for the drain-timeout escalation filing: record the argv and the
systemctl call count at the submit, then act on `uv_mode`: 'ok' prints one
line and exits 0, 'fail' refuses with 1, 'hang' sleeps past any test's
submit bound."""
import json
import os
import sys
import time

STATE_PATH = os.environ["FAKE_STATE_PATH"]

with open(STATE_PATH) as f:
    state = json.load(f)
state.setdefault("uv_calls", []).append(sys.argv[1:])
state["systemctl_calls_at_submit"] = len(state.get("systemctl_calls", []))
with open(STATE_PATH, "w") as f:
    json.dump(state, f)
mode = state.get("uv_mode", "ok")
if mode == "fail":
    sys.stderr.write("fake submit refused\\n")
    sys.exit(1)
if mode == "hang":
    time.sleep(30)
print("INFO: Submitted born-at-L2 escalation: esc-fake [urgent]")
sys.exit(0)
'''


def _state_path(tmp_path):
    return tmp_path / "fake_state.json"


def _write_fakes(
    tmp_path,
    *,
    recon_busy_remaining=0,
    recon_busy_entry_count=1,
    curl_unreachable=False,
    health_fail_remaining=0,
    journalctl_marker="",
    journalctl_marker_after=0,
    journalctl_marker_padding_bytes=0,
    unit_states=None,
    check_rc=0,
    uv_mode="ok",
    kill_rc=0,
):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for name, src in (
        ("systemctl", _FAKE_SYSTEMCTL_SRC),
        ("curl", _FAKE_CURL_SRC),
        ("journalctl", _FAKE_JOURNALCTL_SRC),
        (_FAKE_CHECK_NAME, _FAKE_CHECK_NETWORK_EXPOSURE_SRC),
        ("uv", _FAKE_UV_SRC),
    ):
        fake = bin_dir / name
        fake.write_text(src)
        fake.chmod(0o755)

    state_path = _state_path(tmp_path)
    state_path.write_text(json.dumps({
        "systemctl_calls": [],
        "curl_calls": [],
        "journalctl_calls": [],
        "recon_busy_remaining": recon_busy_remaining,
        "recon_busy_entry_count": recon_busy_entry_count,
        "curl_unreachable": curl_unreachable,
        "health_fail_remaining": health_fail_remaining,
        "journalctl_marker": journalctl_marker,
        "journalctl_marker_after": journalctl_marker_after,
        "journalctl_marker_padding_bytes": journalctl_marker_padding_bytes,
        "unit_states": unit_states or {},
        "check_rc": check_rc,
        "check_calls": [],
        "uv_mode": uv_mode,
        "uv_calls": [],
        "kill_rc": kill_rc,
    }))
    return bin_dir, state_path


def _state(tmp_path):
    return json.loads(_state_path(tmp_path).read_text())


def _socket_unit_path(tmp_path):
    return tmp_path / "config" / "systemd" / "user" / "fused-memory.socket"


def _lease_path(tmp_path):
    return tmp_path / "lease.json"


def _lease_env(tmp_path):
    return {"ORCH_FLEET_LEASE": str(_lease_path(tmp_path))}


def _script_env(
    tmp_path,
    *,
    env=None,
    recon_busy_remaining=0,
    recon_busy_entry_count=1,
    curl_unreachable=False,
    health_fail_remaining=0,
    journalctl_marker="",
    journalctl_marker_after=0,
    journalctl_marker_padding_bytes=0,
    unit_states=None,
    check_rc=0,
    uv_mode="ok",
    kill_rc=0,
    drain_timeout_unset=False,
):
    """Write the fakes and return the environment a script run gets.
    *drain_timeout_unset* leaves DRAIN_TIMEOUT out, so --drain reads the
    shared bound."""
    bin_dir, state_path = _write_fakes(
        tmp_path,
        recon_busy_remaining=recon_busy_remaining,
        recon_busy_entry_count=recon_busy_entry_count,
        curl_unreachable=curl_unreachable,
        health_fail_remaining=health_fail_remaining,
        journalctl_marker=journalctl_marker,
        journalctl_marker_after=journalctl_marker_after,
        journalctl_marker_padding_bytes=journalctl_marker_padding_bytes,
        unit_states=unit_states,
        check_rc=check_rc,
        uv_mode=uv_mode,
        kill_rc=kill_rc,
    )
    _socket_unit_path(tmp_path).parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / "home").mkdir(exist_ok=True)
    full_env = dict(os.environ)
    full_env["PATH"] = f"{bin_dir}{os.pathsep}{full_env['PATH']}"
    full_env["FAKE_STATE_PATH"] = str(state_path)
    # Short, bounded defaults; individual tests override as needed.
    full_env.setdefault("RECON_GATE_TIMEOUT", "100")
    full_env.setdefault("RECON_GATE_POLL_INTERVAL", "0")
    full_env.setdefault("DRAIN_TIMEOUT", "10")
    full_env.setdefault("DRAIN_POLL_INTERVAL", "0")
    full_env.setdefault("HEALTH_TIMEOUT", "3")
    full_env.setdefault("CURL_MAX_TIME", "2")
    full_env["NETWORK_EXPOSURE_CHECK"] = str(bin_dir / _FAKE_CHECK_NAME)
    # Before `env`, so a test can pin a non-executable UV_BIN: that stops
    # resolve_uv.sh's ladder, so no run can reach a real uv and a live queue.
    full_env["UV_BIN"] = str(bin_dir / "uv")
    if env:
        full_env.update(env)
    # Unconditional, after `env`: no run may install into the live
    # ~/.config/systemd/user/fused-memory.socket.
    full_env["XDG_CONFIG_HOME"] = str(tmp_path / "config")
    full_env["HOME"] = str(tmp_path / "home")
    if drain_timeout_unset:
        full_env.pop("DRAIN_TIMEOUT", None)
    # Unconditional too: no run may take the live sweep locks or lease.
    full_env.update(_lease_env(tmp_path))
    return full_env


def _run_script(tmp_path, *args, script=SCRIPT, timeout=30, **fakes):
    return subprocess.run(
        ["bash", str(script), *args],
        env=_script_env(tmp_path, **fakes),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


# ---------------------------------------------------------------------------
# (a) --now bypasses the recon gate
# ---------------------------------------------------------------------------

def test_now_bypasses_gate_and_restarts(tmp_path):
    result = _run_script(tmp_path, "--now", recon_busy_remaining=5)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"
    # Gate skipped entirely: no gate polling before the restart, no defer output.
    assert state.get("curl_calls_at_restart", 0) == 0, f"state={state!r}"
    assert "recon_gate:" not in result.stdout, (
        f"--now must not run the recon gate; stdout={result.stdout!r}"
    )


# ---------------------------------------------------------------------------
# (b) DEFAULT defers while busy, then proceeds once idle
# ---------------------------------------------------------------------------

def test_default_defers_while_busy_then_proceeds(tmp_path):
    result = _run_script(
        tmp_path,
        recon_busy_remaining=2,  # busy for 2 polls, idle on the 3rd
        env={"RECON_GATE_TIMEOUT": "100", "RECON_GATE_POLL_INTERVAL": "0"},
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    # The restart happened only AFTER the gate cleared (>=3 gate polls first).
    assert state.get("curl_calls_at_restart", 0) >= 3, f"state={state!r}"
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"
    # Structured defer output: recon_gate: lines with elapsed/cap + per-cycle detail.
    assert "recon_gate:" in result.stdout, f"stdout={result.stdout!r}"
    assert "deferring" in result.stdout, f"stdout={result.stdout!r}"
    assert "recon_busy_cycle" in result.stdout, (
        f"expected per-cycle detail from recon_busy_check; stdout={result.stdout!r}"
    )
    assert "run_id=run-xyz" in result.stdout, f"stdout={result.stdout!r}"


# ---------------------------------------------------------------------------
# (c) DEFAULT proceeds once the cap elapses (busy forever)
# ---------------------------------------------------------------------------

def test_default_proceeds_after_cap(tmp_path):
    result = _run_script(
        tmp_path,
        recon_busy_remaining=100_000,  # never goes idle
        env={"RECON_GATE_TIMEOUT": "1", "RECON_GATE_POLL_INTERVAL": "0.3"},
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "cap reached" in result.stdout.lower(), (
        f"expected a structured cap-reached line; stdout={result.stdout!r}"
    )
    state = _state(tmp_path)
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"


# ---------------------------------------------------------------------------
# (c2) DEFAULT survives a large multi-line busy verdict without SIGPIPE
# (regression, task 3838)
# ---------------------------------------------------------------------------

def test_default_survives_large_busy_output_without_sigpipe(tmp_path):
    """With the old `verdict="$(printf '%s\\n' "$gate_output" | head -n1)"`
    pipeline, `head -n1` can close the pipe before `printf` finishes writing
    a large gate_output, taking SIGPIPE; under `set -euo pipefail` that
    would abort the whole script mid-gate, before the restart, with no
    diagnostic — a pipeline that can SIGPIPE at all has no business in a
    `set -euo pipefail` gate. A single busy poll with 2000
    `recon_busy_cycle` lines (~260KB, well past the 64KiB pipe buffer) makes
    the race deterministic instead of load-sensitive; this is a worst-case
    hardening drill, not a reproduction of the real gate_output size behind
    the observed task 3838 exit-141 incident, which remains unconfirmed
    (recon_busy_snapshot() emits one entry per concurrently in-flight full
    cycle — realistically 1-5, ~650 bytes — see task 3838 follow-up). The
    fix (`verdict="${gate_output%%$'\\n'*}"`) is pure bash and cannot
    SIGPIPE regardless of size."""
    result = _run_script(
        tmp_path,
        recon_busy_remaining=1,  # one large-busy poll, then idle
        recon_busy_entry_count=2000,
        env={"RECON_GATE_TIMEOUT": "100", "RECON_GATE_POLL_INTERVAL": "0"},
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"
    assert "recon_busy_cycle" in result.stdout, f"stdout={result.stdout!r}"
    assert "run_id=run-xyz" in result.stdout, f"stdout={result.stdout!r}"


# ---------------------------------------------------------------------------
# (d) DEFAULT proceeds fail-safe when /health is unreachable
# ---------------------------------------------------------------------------

def test_default_proceeds_when_unreachable(tmp_path):
    result = _run_script(tmp_path, curl_unreachable=True)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "unreachable" in result.stdout.lower(), (
        f"expected the gate to report unreachable and proceed; "
        f"stdout={result.stdout!r}"
    )
    state = _state(tmp_path)
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"


# ---------------------------------------------------------------------------
# (e) --drain signals SIGUSR1 via systemctl kill + waits for the drained marker
# ---------------------------------------------------------------------------

def test_drain_signals_sigusr1_and_waits_for_marker(tmp_path):
    result = _run_script(
        tmp_path,
        "--drain",
        journalctl_marker=DRAIN_MARKER,
        journalctl_marker_after=2,  # marker appears on the 3rd poll
        env={"DRAIN_TIMEOUT": "10", "DRAIN_POLL_INTERVAL": "0"},
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert ["kill", "--kill-who=main", "--signal=SIGUSR1", UNIT] in state["systemctl_calls"], (
        f"expected a `systemctl --user kill --kill-who=main --signal=SIGUSR1 "
        f"{UNIT}` call; state={state!r}"
    )
    assert len(state["journalctl_calls"]) >= 3, (
        f"expected the drained-marker wait to poll journalctl until the marker "
        f"appears; state={state!r}"
    )
    assert DRAIN_MARKER.lower() in result.stdout.lower(), f"stdout={result.stdout!r}"
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"
    assert state["uv_calls"] == [], f"state={state!r}"
    assert "Drain timed out" not in result.stderr, f"stderr={result.stderr!r}"


# ---------------------------------------------------------------------------
# (e2) --drain survives a large post-marker journal burst without SIGPIPE
# (regression, task 3838 amendment)
# ---------------------------------------------------------------------------

def test_drain_survives_large_journal_output_without_sigpipe(tmp_path):
    """With the old
    `journalctl ... | grep -q "$DRAIN_MARKER"` pipeline, `grep -q` exits
    the instant it matches, so a burst larger than the 64KiB pipe buffer
    queued behind the matching line (plausible during an active recon
    cycle — exactly when --drain is used) can take journalctl SIGPIPE
    after grep has already found the marker and exited 0. Under
    `pipefail`, bash's own rule ("the last, i.e. rightmost, command to
    exit non-zero") still surfaces journalctl's non-zero status even
    though the rightmost command (grep) succeeded, so the pipeline as a
    whole reads as failed. Because this pipeline is an `if` condition,
    `set -e` does not abort — the condition just silently evaluates
    false, so the old code would treat a marker it actually saw as
    not-seen and spin polling until DRAIN_TIMEOUT. A marker on the very
    first poll followed by 200KB of padding (well past the 64KiB pipe
    buffer) makes the race deterministic instead of load-sensitive. The
    fix (`journal="$(journalctl ... || true)"` then a pure-bash
    `[[ "$journal" == *"$DRAIN_MARKER"* ]]`) captures the whole journal
    via command substitution — bash reads to EOF rather than exiting
    early — so it cannot SIGPIPE."""
    result = _run_script(
        tmp_path,
        "--drain",
        journalctl_marker=DRAIN_MARKER,
        journalctl_marker_after=0,  # marker appears on the very first poll
        journalctl_marker_padding_bytes=200_000,  # >> 64KiB pipe buffer
        env={"DRAIN_TIMEOUT": "10", "DRAIN_POLL_INTERVAL": "0"},
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    # The marker was present on the FIRST poll: the drain wait must detect
    # it right away rather than (falsely, under the old SIGPIPE-prone
    # pipeline) missing it and spinning toward DRAIN_TIMEOUT.
    assert len(state["journalctl_calls"]) == 1, (
        f"expected the drain wait to stop as soon as the marker was seen "
        f"on the first poll, not spin looking for it again; state={state!r}"
    )
    assert DRAIN_MARKER.lower() in result.stdout.lower(), f"stdout={result.stdout!r}"
    assert ["restart", UNIT] in state["systemctl_calls"], f"state={state!r}"


def test_drain_restarts_without_waiting_when_the_signal_cannot_be_sent(tmp_path):
    """No marker can follow an undelivered SIGUSR1, so the run must not sit
    out the 600 s bound (the 30 s subprocess timeout would cut it), nor file
    a drain-timeout escalation that blames a reconciliation run."""
    result = _run_script(tmp_path, "--drain", kill_rc=1, env={"DRAIN_TIMEOUT": "600"})
    state = _state(tmp_path)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r} state={state!r}"
    assert result.returncode == 0, context
    assert state["systemctl_calls"].count(DRAIN_SIGNAL) == 1, context
    assert state["journalctl_calls"] == [], context
    assert state["uv_calls"] == [], context
    assert "failed to signal" in result.stderr, context
    assert ["restart", UNIT] in state["systemctl_calls"], context


# ---------------------------------------------------------------------------
# (f) post-start /health never healthy -> exit 1 (retained verify behaviour)
# ---------------------------------------------------------------------------

def test_exits_nonzero_when_health_never_ready(tmp_path):
    result = _run_script(
        tmp_path,
        recon_busy_remaining=0,        # gate clears immediately
        health_fail_remaining=100_000,  # health verify never passes
        env={"HEALTH_TIMEOUT": "1"},
    )
    assert result.returncode != 0, (
        f"expected non-zero exit when /health never becomes healthy; "
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert result.stderr.strip(), f"expected a diagnostic on stderr; got {result.stderr!r}"
    state = _state(tmp_path)
    assert ["restart", UNIT] in state["systemctl_calls"], (
        f"the restart must still have occurred; the failure is the verify gate; "
        f"state={state!r}"
    )


# ---------------------------------------------------------------------------
# (g) argument parsing: two orthogonal axes, gate (--now|--drain) and
# --rebind-socket; an unknown flag or two gates is a usage error (exit 2)
# ---------------------------------------------------------------------------

def test_unknown_argument_prints_usage_naming_rebind_socket_and_exits_2(tmp_path):
    result = _run_script(tmp_path, "--bogus")
    assert result.returncode == 2, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "--bogus" in result.stderr, f"stderr={result.stderr!r}"
    usage = [line for line in result.stderr.splitlines() if line.startswith("Usage:")]
    assert usage and "--rebind-socket" in usage[0], f"stderr={result.stderr!r}"
    assert "--lease-wait" in usage[0], f"stderr={result.stderr!r}"
    assert _state(tmp_path)["systemctl_calls"] == []


@pytest.mark.parametrize(
    "args", [["--lease-wait"], ["--lease-wait", "soon"], ["--lease-wait", "-1"], ["--now", "--lease-wait"]],
    ids=["missing", "word", "negative", "missing-after-gate"],
)
def test_lease_wait_without_a_non_negative_integer_exits_2(tmp_path, args):
    result = _run_script(tmp_path, *args)
    assert result.returncode == 2, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert any(line.startswith("Usage:") for line in result.stderr.splitlines()), result.stderr
    assert _state(tmp_path)["systemctl_calls"] == []
    assert not _lease_path(tmp_path).exists()


def test_now_and_drain_are_mutually_exclusive(tmp_path):
    result = _run_script(tmp_path, "--now", "--drain")
    assert result.returncode == 2, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert "--now" in result.stderr and "--drain" in result.stderr, (
        f"stderr={result.stderr!r}"
    )
    assert _state(tmp_path)["systemctl_calls"] == []


# ---------------------------------------------------------------------------
# (h) --rebind-socket, before the service comes back: keep the chosen gate;
# then install the committed socket template, reload, and stop and start
# instead of restarting. No staleness-redeploy probe: the sweep lock (j)
# is the exclusion
# ---------------------------------------------------------------------------

def _stops_then_starts(calls):
    return any(calls[i:i + 2] == STOP_THEN_START for i in range(len(calls)))


def test_rebind_installs_the_template_verbatim_then_reloads(tmp_path):
    installed = _socket_unit_path(tmp_path)
    installed.parent.mkdir(parents=True)
    installed.write_text("[Socket]\nListenStream=0.0.0.0:8002\n")
    installed.chmod(0o600)
    result = _run_script(tmp_path, "--rebind-socket", "--now")
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert installed.read_bytes() == SOCKET_TEMPLATE.read_bytes()
    assert stat.S_IMODE(installed.stat().st_mode) == 0o644
    assert _state(tmp_path)["socket_unit_at_daemon_reload"] == SOCKET_TEMPLATE.read_text()


def test_rebind_stops_then_starts_instead_of_restarting(tmp_path):
    result = _run_script(tmp_path, "--rebind-socket", "--now")
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert _state(tmp_path)["systemctl_calls"] == [["daemon-reload"], *STOP_THEN_START]


def test_rebind_reloads_the_socket_unit_only_after_the_recon_gate(tmp_path):
    result = _run_script(tmp_path, "--rebind-socket", recon_busy_remaining=2)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert state["curl_calls_at_daemon_reload"] >= 3, f"state={state!r}"
    assert state["curl_calls_at_daemon_reload"] == state["curl_calls_at_restart"], (
        f"state={state!r}"
    )


def test_rebind_keeps_the_recon_gate(tmp_path):
    result = _run_script(tmp_path, "--rebind-socket", recon_busy_remaining=2)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert state.get("curl_calls_at_restart", 0) >= 3, f"state={state!r}"
    assert "deferring" in result.stdout, f"stdout={result.stdout!r}"
    assert _stops_then_starts(state["systemctl_calls"]), f"state={state!r}"


@pytest.mark.parametrize(
    "args",
    [["--rebind-socket", "--now"], ["--now", "--rebind-socket"]],
    ids=["rebind-first", "now-first"],
)
def test_rebind_composes_with_now_in_either_order(tmp_path, args):
    result = _run_script(tmp_path, *args, recon_busy_remaining=5)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert state.get("curl_calls_at_restart") == 0, f"state={state!r}"
    assert "recon_gate:" not in result.stdout, f"stdout={result.stdout!r}"
    assert _stops_then_starts(state["systemctl_calls"]), f"state={state!r}"


@pytest.mark.parametrize(
    "args",
    [["--rebind-socket", "--drain"], ["--drain", "--rebind-socket"]],
    ids=["rebind-first", "drain-first"],
)
def test_rebind_composes_with_drain_in_either_order(tmp_path, args):
    result = _run_script(
        tmp_path, *args,
        journalctl_marker=DRAIN_MARKER,
        journalctl_marker_after=1,
    )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert state["systemctl_calls"] == [
        DRAIN_SIGNAL, ["daemon-reload"], *STOP_THEN_START,
    ], f"state={state!r}"
    assert len(state["journalctl_calls"]) == 2, f"state={state!r}"
    assert DRAIN_MARKER.lower() in result.stdout.lower(), f"stdout={result.stdout!r}"


@pytest.mark.parametrize("args", [[], ["--now"]], ids=["default", "now"])
def test_plain_modes_leave_the_socket_unit_alone(tmp_path, args):
    result = _run_script(tmp_path, *args)
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    calls = _state(tmp_path)["systemctl_calls"]
    socket_verbs = {"is-active", "daemon-reload", "stop", "start"}
    assert not [c for c in calls if c[0] in socket_verbs], f"calls={calls!r}"
    assert not _socket_unit_path(tmp_path).exists()
    assert ["restart", UNIT] in calls, f"calls={calls!r}"


# ---------------------------------------------------------------------------
# (i) --rebind-socket's post-condition: once /health answers, the exposure
# check runs last and its status is the script's
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("check_rc", [0, 1])
def test_rebind_exits_with_the_exposure_check_status(tmp_path, check_rc):
    result = _run_script(tmp_path, "--rebind-socket", "--now", check_rc=check_rc)
    assert result.returncode == check_rc, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert len(state["check_calls"]) == 1, f"state={state!r}"
    check_call = state["check_calls"][0]
    assert check_call["health_success_count"] >= 1, f"state={state!r}"
    assert check_call["systemctl_calls"] == len(state["systemctl_calls"]), f"state={state!r}"
    assert "[network_exposure]" in result.stdout, f"stdout={result.stdout!r}"


def test_rebind_does_not_run_the_check_when_health_never_comes_up(tmp_path):
    result = _run_script(
        tmp_path, "--rebind-socket", "--now",
        health_fail_remaining=100_000,
        env={"HEALTH_TIMEOUT": "1"},
    )
    assert result.returncode == 1, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert result.stderr.strip(), f"expected a diagnostic on stderr; got {result.stderr!r}"
    state = _state(tmp_path)
    assert _stops_then_starts(state["systemctl_calls"]), f"state={state!r}"
    assert state["check_calls"] == [], f"state={state!r}"


def test_rebind_runs_the_committed_exposure_check_by_default(tmp_path):
    """The fake systemctl prints nothing for `list-sockets -o json`, so the
    REAL scripts/check_network_exposure.py reports that source and exits 1 on
    any host; the fake `ip` lists no address, so it connects only to
    127.0.0.1."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake_ip = bin_dir / "ip"
    fake_ip.write_text("#!/bin/sh\necho '[]'\n")
    fake_ip.chmod(0o755)
    fake_docker = bin_dir / "docker"
    fake_docker.write_text("#!/bin/sh\nexit 0\n")
    fake_docker.chmod(0o755)
    result = _run_script(
        tmp_path, "--rebind-socket", "--now",
        env={"NETWORK_EXPOSURE_CHECK": ""},
    )
    assert result.returncode == 1, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert (
        "[network_exposure] [source-error] systemctl --user list-sockets -o json"
        in result.stdout
    ), f"stdout={result.stdout!r}"


def test_plain_modes_never_run_the_exposure_check(tmp_path):
    result = _run_script(tmp_path, "--now")
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    assert _state(tmp_path)["check_calls"] == []


# ---------------------------------------------------------------------------
# (j) the fused-memory sweep lock (S24 C2): held for the script's whole life,
# so a second fused-memory restart -- by hand or the staleness redeploy -- is
# refused with 75 before any gate, signal, install or restart. The entry names
# fused-memory.service only for the restart step.
# ---------------------------------------------------------------------------

def _units_at(state, verb):
    """The fused-memory entry's current_units at each systemctl *verb* call."""
    return [units for call, units in state["lease_units_at_systemctl"] if call[0] == verb]


def _fm_held(tmp_path):
    return sweep_held(Tier.FUSED_MEMORY, _lease_env(tmp_path), log=print)


def _seed_fm_holder_entry(tmp_path, pid):
    write_lease_body(_lease_env(tmp_path), {
        "schema": 1,
        "tiers": {"fused-memory": {
            "pid": pid, "started_ts": time.time(), "current_units": [],
        }},
    })


def test_drain_proceeds_while_the_orchestrator_fleet_lock_is_held(tmp_path):
    """Row 10: the tiers are independent. The entry publishes no unit through
    the drain, and fused-memory.service at the restart; it is gone at exit."""
    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, _lease_env(tmp_path)):
        result = _run_script(
            tmp_path, "--drain",
            journalctl_marker=DRAIN_MARKER, journalctl_marker_after=2,
        )
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert _units_at(state, "kill") == [[]], f"state={state!r}"
    assert state["lease_units_at_journalctl"] == [[], [], []], f"state={state!r}"
    assert _units_at(state, "restart") == [PUBLISHED_UNITS], f"state={state!r}"
    assert not _lease_path(tmp_path).exists(), _lease_path(tmp_path).read_text()
    assert not _fm_held(tmp_path)


def test_rebind_publishes_the_unit_only_for_the_stop_and_start(tmp_path):
    result = _run_script(tmp_path, "--rebind-socket", "--now")
    assert result.returncode == 0, (
        f"stdout={result.stdout!r} stderr={result.stderr!r}"
    )
    state = _state(tmp_path)
    assert _units_at(state, "daemon-reload") == [[]], f"state={state!r}"
    assert _units_at(state, "stop") == [PUBLISHED_UNITS], f"state={state!r}"
    assert _units_at(state, "start") == [PUBLISHED_UNITS], f"state={state!r}"
    assert not _lease_path(tmp_path).exists()


def test_rebind_is_refused_75_while_another_fm_restart_holds_the_lock(tmp_path):
    """Row 10b (replaces the staleness-redeploy is-active refusal): nothing is
    signalled, installed, reloaded or restarted, and no probe is made."""
    holder_pid = os.getpid()
    _seed_fm_holder_entry(tmp_path, holder_pid)
    before = _lease_path(tmp_path).read_bytes()
    with hold_sweep_lock(Tier.FUSED_MEMORY, _lease_env(tmp_path)):
        result = _run_script(
            tmp_path, "--rebind-socket", "--drain", "--lease-wait", "0",
            journalctl_marker=DRAIN_MARKER,
        )
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    state = _state(tmp_path)
    assert state["systemctl_calls"] == [], f"{context} state={state!r}"
    assert STALENESS_PROBE not in state["systemctl_calls"]
    assert state["journalctl_calls"] == [], f"{context} state={state!r}"
    assert not _socket_unit_path(tmp_path).exists()
    assert "FLEET-LEASE: fused-memory" in result.stderr, context
    assert f"pid {holder_pid}" in result.stderr, context
    assert _lease_path(tmp_path).read_bytes() == before, context


def test_a_second_fm_restart_is_refused_75_after_the_default_wait(tmp_path):
    with hold_sweep_lock(Tier.FUSED_MEMORY, _lease_env(tmp_path)):
        result = _run_script(tmp_path, "--now")
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    assert _state(tmp_path)["systemctl_calls"] == [], context
    assert "FLEET-LEASE: fused-memory" in result.stderr, context


def _child_named(pid, name):
    """Whether *pid* has a direct child whose comm is *name*, read from /proc."""
    for stat_file in Path("/proc").glob("[0-9]*/stat"):
        try:
            text = stat_file.read_text()
        except OSError:
            continue
        comm = text[text.index("(") + 1:text.rindex(")")]
        ppid = int(text[text.rindex(")") + 2:].split()[1])
        if ppid == pid and comm == name:
            return True
    return False


def _await(condition, what, *, proc=None, secs=20):
    deadline = time.monotonic() + secs
    while not condition():
        if proc is not None and proc.poll() is not None:
            stdout, stderr = proc.communicate(timeout=10)
            pytest.fail(f"exited rc={proc.returncode} before {what}; stdout={stdout!r} stderr={stderr!r}")
        assert time.monotonic() < deadline, f"never {what}"
        time.sleep(0.05)


@contextlib.contextmanager
def _in_background(argv, env):
    """Spawn *argv* in its own session; always SIGKILL the whole group on exit."""
    proc = subprocess.Popen(
        argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, start_new_session=True,
    )
    pgid = proc.pid
    try:
        yield proc, pgid
    finally:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pgid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.communicate(timeout=10)


def test_lease_wait_proceeds_once_the_holder_releases_the_lock(tmp_path):
    lock = sweep_lock(Tier.FUSED_MEMORY, _lease_env(tmp_path))
    lock.parent.mkdir(parents=True, exist_ok=True)
    env = _script_env(tmp_path)
    with _in_background(["flock", str(lock), "sleep", "600"], env) as (holder, holder_pgid):
        _await(lambda: _fm_held(tmp_path), "held the lock", proc=holder)
        with _in_background(["bash", str(SCRIPT), "--now", "--lease-wait", "120"], env) as (waiter, _):
            _await(lambda: _child_named(waiter.pid, "flock"), "waited on the lock", proc=waiter)
            assert _state(tmp_path)["systemctl_calls"] == []
            os.killpg(holder_pgid, signal.SIGKILL)
            stdout, stderr = waiter.communicate(timeout=60)
    assert waiter.returncode == 0, f"stdout={stdout!r} stderr={stderr!r}"
    assert ["restart", UNIT] in _state(tmp_path)["systemctl_calls"]


_REAL_SHARED_PACKAGE = SCRIPT.parent.parent / "shared" / "src" / "shared"


def _planted_tree(tmp_path, init_src, leaf_src):
    """Copy the script and the helpers it runs from SCRIPT_DIR into a tree
    whose shared/src/shared package is planted, and return the copied script.
    The script puts $REPO_DIR/shared/src first on PYTHONPATH, so the planted
    package shadows the editable install."""
    scripts = tmp_path / "tree" / "scripts"
    (scripts / "lib").mkdir(parents=True)
    copy = scripts / SCRIPT.name
    shutil.copy2(SCRIPT, copy)
    shutil.copy2(SCRIPT.parent / "recon_busy_check.py", scripts / "recon_busy_check.py")
    shutil.copy2(SCRIPT.parent / "lib" / "resolve_uv.sh", scripts / "lib" / "resolve_uv.sh")
    leaf = tmp_path / "tree" / "shared" / "src" / "shared"
    leaf.mkdir(parents=True)
    (leaf / "__init__.py").write_text(init_src)
    (leaf / "fleet_coordination.py").write_text(leaf_src)
    return copy


def _delegating_leaf(answer_src):
    """(init_src, leaf_src) for a planted package whose leaf runs
    *answer_src* for `drain max-wait` and hands every other verb to the real
    fleet_coordination, so the sweep lock and lease verbs stay real."""
    init_src = f"__path__.append({str(_REAL_SHARED_PACKAGE)!r})\n"
    leaf_src = (
        "import importlib.util\n"
        "import sys\n"
        "if sys.argv[1:] == ['drain', 'max-wait']:\n"
        + "".join(f"    {line}\n" for line in answer_src.splitlines())
        + "else:\n"
        "    spec = importlib.util.spec_from_file_location(\n"
        f"        '_real_fleet_coordination', {str(_REAL_SHARED_PACKAGE / 'fleet_coordination.py')!r}\n"
        "    )\n"
        "    real = importlib.util.module_from_spec(spec)\n"
        "    sys.modules['_real_fleet_coordination'] = real\n"
        "    spec.loader.exec_module(real)\n"
        "    sys.exit(real.main())\n"
    )
    return init_src, leaf_src


def test_a_broken_lease_cli_exits_70_before_any_restart(tmp_path):
    """Row 9b (fm): a fleet_coordination leaf that fails at import ends the
    run with 70 and its ImportError, having signalled, restarted and written
    nothing. A broken leaf earlier on PYTHONPATH shadows the editable install."""
    copy = _planted_tree(
        tmp_path, "", 'raise ImportError("planted broken fleet_coordination leaf")\n'
    )
    result = _run_script(tmp_path, "--drain", script=copy, journalctl_marker=DRAIN_MARKER)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 70, context
    assert "planted broken fleet_coordination leaf" in result.stderr, context
    assert _state(tmp_path)["systemctl_calls"] == [], context
    assert not _lease_path(tmp_path).exists(), context
    assert not sweep_lock(Tier.FUSED_MEMORY, _lease_env(tmp_path)).exists(), context


# ---------------------------------------------------------------------------
# (k) the --drain bound (row 27): read through `drain max-wait` after the
# sweep lock, unless DRAIN_TIMEOUT overrides it; a broken read exits 70
# before SIGUSR1.
# ---------------------------------------------------------------------------

def test_drain_waits_the_cli_bound_when_drain_timeout_is_unset(tmp_path):
    copy = _planted_tree(tmp_path, *_delegating_leaf("print(2)"))
    result = _run_script(
        tmp_path, "--drain", script=copy, drain_timeout_unset=True, env={"DRAIN_POLL_INTERVAL": "0.2"},
    )
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    (warning,) = [line for line in result.stderr.splitlines() if "Drain timed out" in line]
    assert re.search(r"\b2s\b", warning), context
    assert ["restart", UNIT] in _state(tmp_path)["systemctl_calls"], context


def test_drain_announces_the_shared_bound_when_drain_timeout_is_unset(tmp_path):
    result = _run_script(tmp_path, "--drain", drain_timeout_unset=True, journalctl_marker=DRAIN_MARKER)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 0, context
    (announce,) = [line for line in result.stdout.splitlines() if line.startswith("Draining")]
    assert f"{FM_DRAIN_MAX_WAIT_SECS}s" in announce, context


def test_a_broken_drain_max_wait_exits_70_before_the_signal(tmp_path):
    copy = _planted_tree(
        tmp_path,
        *_delegating_leaf("sys.stderr.write('planted drain max-wait failure\\n')\nsys.exit(1)"),
    )
    result = _run_script(
        tmp_path, "--drain", script=copy, drain_timeout_unset=True, journalctl_marker=DRAIN_MARKER,
    )
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 70, context
    assert "drain max-wait" in result.stderr, context
    assert _state(tmp_path)["systemctl_calls"] == [], context
    assert not _lease_path(tmp_path).exists(), context
    assert not _fm_held(tmp_path)


# ---------------------------------------------------------------------------
# (l) a drain that times out (row 26): one /health read, one
# fused-memory-drain-timeout escalation, then the restart; the filing never
# blocks it.
# ---------------------------------------------------------------------------

DRAIN_TIMEOUT_TASK = "fused-memory-drain-timeout"
_DRAIN_TIMES_OUT = {"DRAIN_TIMEOUT": "2", "DRAIN_POLL_INTERVAL": "0.2"}


def _flag(argv, name):
    return argv[argv.index(name) + 1]


def _timed_out_drain(tmp_path, *, env=None, **fakes):
    result = _run_script(
        tmp_path, "--drain", recon_busy_remaining=1, env={**_DRAIN_TIMES_OUT, **(env or {})}, **fakes,
    )
    return result, _state(tmp_path)


def test_drain_timeout_files_one_escalation_then_restarts(tmp_path):
    result, state = _timed_out_drain(tmp_path)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r} state={state!r}"
    assert result.returncode == 0, context
    (argv,) = state["uv_calls"]
    assert argv[:6] == ["run", "--no-sync", "--project", str(REPO_ROOT / "escalation"), "escalation", "submit"]
    assert _flag(argv, "--queue-dir") == str(escalation_queue_dir(REPO_ROOT))
    assert _flag(argv, "--task") == DRAIN_TIMEOUT_TASK
    assert _flag(argv, "--severity") == "urgent"
    assert _flag(argv, "--category") == "infra_issue"
    assert _flag(argv, "--agent-role") == "harness-fused-memory-restart"
    detail = _flag(argv, "--detail")
    assert re.search(r"\b2s\b", detail), detail
    assert re.search(r"after \d+s", detail), detail
    assert "run_id=run-xyz" in detail, detail
    assert state["systemctl_calls_at_submit"] == 1, context
    assert ["restart", UNIT] in state["systemctl_calls"], context
    assert state["curl_calls_at_restart"] == 1, context
    assert "Drain timed out" in result.stderr, context


def test_the_drain_timeout_argv_files_through_escalation_submit(tmp_path):
    _, state = _timed_out_drain(tmp_path)
    (argv,) = state["uv_calls"]
    replay = argv[argv.index("submit"):]
    queue_dir = tmp_path / "queue"
    replay[replay.index("--queue-dir") + 1] = str(queue_dir)
    assert escalation_submit(replay) == 0
    (record,) = EscalationQueue(queue_dir).get_by_task(DRAIN_TIMEOUT_TASK)
    assert (record.severity, record.category, record.agent_role) == (
        "urgent", "infra_issue", "harness-fused-memory-restart",
    )
    assert subject_for(_flag(argv, "--task")) == SentinelSubject(Sentinel.FUSED_MEMORY_DRAIN_TIMEOUT)


@pytest.mark.parametrize(
    ("uv_mode", "env", "status"),
    [
        ("fail", {}, 1),
        ("hang", {"DRAIN_ESCALATION_SUBMIT_TIMEOUT": "1"}, 124),
        ("ok", {"UV_BIN": None}, 127),
    ],
    ids=["refused", "hung", "no-uv"],
)
def test_a_failed_drain_timeout_filing_still_restarts(tmp_path, uv_mode, env, status):
    if "UV_BIN" in env:
        not_executable = tmp_path / "uv-without-exec-bit"
        not_executable.write_text("")
        env = {**env, "UV_BIN": str(not_executable)}
    result, state = _timed_out_drain(tmp_path, env=env, uv_mode=uv_mode)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r} state={state!r}"
    assert result.returncode == 0, context
    assert ["restart", UNIT] in state["systemctl_calls"], context
    (not_filed,) = [
        line for line in result.stderr.splitlines() if DRAIN_TIMEOUT_TASK in line and "not filed" in line
    ]
    assert re.search(rf"(exited|status) {status}\b", not_filed), context
    assert ("cut at the" in not_filed) == (status == 124), context


# ---------------------------------------------------------------------------
# (m) a drain is never abandoned (row 26b): once SIGUSR1 is sent, every exit
# before the restart step still restarts fused-memory with --no-block, with
# its status unchanged; a run refused before the signal restarts nothing.
# ---------------------------------------------------------------------------

def _journal_polled(tmp_path):
    try:
        return bool(_state(tmp_path)["journalctl_calls"])
    except (ValueError, KeyError):
        return False


_ABANDONED_DRAIN_ENV = {"DRAIN_TIMEOUT": "600", "DRAIN_POLL_INTERVAL": "0.2"}


def _abandon_by_signal(tmp_path, sig):
    env = _script_env(tmp_path, env=_ABANDONED_DRAIN_ENV)
    with _in_background(["bash", str(SCRIPT), "--drain"], env) as (proc, pgid):
        _await(lambda: _journal_polled(tmp_path), "polled the journal", proc=proc)
        assert _fm_held(tmp_path)
        os.killpg(pgid, sig)
        stdout, stderr = proc.communicate(timeout=30)
    return proc.returncode, stdout, stderr


def _abandon_by_error(tmp_path):
    result = _run_script(
        tmp_path, "--drain", env={**_ABANDONED_DRAIN_ENV, "DRAIN_POLL_INTERVAL": "not-a-number"},
    )
    return result.returncode, result.stdout, result.stderr


@pytest.mark.parametrize(
    ("abandon", "rc"),
    [
        (lambda tmp_path: _abandon_by_signal(tmp_path, signal.SIGTERM), 143),
        (lambda tmp_path: _abandon_by_signal(tmp_path, signal.SIGINT), 130),
        (_abandon_by_error, 1),
    ],
    ids=["TERM", "INT", "set-e-error"],
)
def test_drain_is_never_abandoned_after_the_signal(tmp_path, abandon, rc):
    returncode, stdout, stderr = abandon(tmp_path)
    context = f"stdout={stdout!r} stderr={stderr!r} state={_state(tmp_path)!r}"
    assert returncode == rc, context
    (abandoned,) = [line for line in stderr.splitlines() if "drain abandoned" in line]
    assert re.search(rf"\b{rc}\b", abandoned), context
    _assert_abandoned_drain_restarted(tmp_path, context)


def _assert_abandoned_drain_restarted(tmp_path, context):
    calls = _state(tmp_path)["systemctl_calls"]
    assert calls.count(["restart", "--no-block", UNIT]) == 1, context
    assert ["restart", UNIT] not in calls, context
    assert not _lease_path(tmp_path).exists(), _lease_path(tmp_path).read_text()
    assert not _fm_held(tmp_path)


def _run_with_unwritable_stderr(tmp_path, stderr_kind):
    """Abandon a drain by a set -e error after SIGUSR1 while stderr cannot be
    written: closed, full (every write fails ENOSPC), or a pipe whose reader
    is gone (the deterministic form of a dead `| tee`)."""
    env = _script_env(tmp_path, env={**_ABANDONED_DRAIN_ENV, "DRAIN_POLL_INTERVAL": "not-a-number"})
    spawn = {"env": env, "stdout": subprocess.PIPE, "text": True, "timeout": 30}
    if stderr_kind == "closed":
        return subprocess.run(
            ["bash", "-c", 'exec 2>&-; exec bash "$0" --drain', str(SCRIPT)], **spawn,
        )
    argv = ["bash", str(SCRIPT), "--drain"]
    if stderr_kind == "full":
        with open("/dev/full", "w") as full:
            return subprocess.run(argv, stderr=full, **spawn)
    read_end, write_end = os.pipe()
    os.close(read_end)
    try:
        return subprocess.run(argv, stderr=write_end, **spawn)
    finally:
        os.close(write_end)


@pytest.mark.defect("review:9795:0ff9914145ac")
@pytest.mark.parametrize(
    ("stderr_kind", "rc"),
    [("closed", 1), ("full", 1), ("reader-gone", 141)],
    ids=["closed", "full", "reader-gone"],
)
def test_an_abandoned_drain_restarts_even_when_stderr_cannot_be_written(tmp_path, stderr_kind, rc):
    result = _run_with_unwritable_stderr(tmp_path, stderr_kind)
    context = f"stdout={result.stdout!r} state={_state(tmp_path)!r}"
    assert result.returncode == rc, context
    _assert_abandoned_drain_restarted(tmp_path, context)


def test_a_drain_refused_before_the_signal_restarts_nothing(tmp_path):
    with hold_sweep_lock(Tier.FUSED_MEMORY, _lease_env(tmp_path)):
        result = _run_script(tmp_path, "--drain", "--lease-wait", "0", journalctl_marker=DRAIN_MARKER)
    context = f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert result.returncode == 75, context
    assert _state(tmp_path)["systemctl_calls"] == [], context
