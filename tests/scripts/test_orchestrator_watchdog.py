"""Unit tests for scripts/orchestrator-watchdog.py.

The watchdog module has a hyphenated filename so it cannot be imported via
``import orchestrator_watchdog``.  We use importlib to load it by file path.

No live systemd runtime is needed. Most tests monkeypatch subprocess.run; the
few that run a real process (the watchdog executed directly, or
restart-all-orchestrators.sh against a fake systemctl) point it at tmp state
and never reach systemd.
"""

import ast
import contextlib
import importlib.util
import json
import os
import pathlib
import re
import shlex
import signal
import subprocess
import sys
import time
import types
import urllib.request
from collections.abc import Callable, Sequence

import _supervision as supervision
import _watchdog_crash_loop as crash_loop
import pytest
import shared.fleet_coordination as fleet_coordination
from _systemd import Phase, ReviveOutcome, RunResult, Systemd
from _watchdog_state import read_clock_epoch
from fake_uv import argv_flag, recorded_argvs, write_fake_uv
from fake_watchdog_host import FakeHost, offline_urlopen
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    FM_DRAIN_MAX_WAIT_SECS,
    REDEPLOY_LEASE,
    SUPERVISION_STATE,
    WATCH_CLOSURE,
    FleetFile,
    Tier,
    resolve,
)
from shared.project_layout import CheckoutRootError
from shared.testing_fleet_lease import hold_sweep_lock, write_lease_body
from shared.testing_script_virtual_clock import install_virtual_clock

# Importable by name only because tests/scripts/conftest.py puts this
# directory on sys.path, which pytest's --import-mode=importlib deliberately
# does not.  This module's private `_unit_sections` copy was the third
# hand-copy of the section parse; task 3913 retired it.
from systemd_doubles import recording_journal, recording_revive, revive_outcome
from systemd_unit_invariants import parse_sections

from df_pytest_isolation import (
    CLOCK_PROVENANCE_SESSION_KEY,
    CLOCK_PROVENANCE_SOURCE_KEY,
    PIPE_CLOSING_LEAKER_SRC,
    PYTEST_SESSION_TOKEN_ENV,
    WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS,
    assert_synthetic_units,
    load_scaled_grace,
    read_drain_poll_trace,
    read_leaked_pid,
    run_in_new_session,
    run_in_new_session_until,
    synthetic_unit,
    wait_pid_gone,
    wait_proof_grace_secs,
)

REPO_ROOT = pathlib.Path(__file__).parents[2]
WATCHDOG_PATH = REPO_ROOT / "scripts" / "orchestrator-watchdog.py"

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


def _load_watchdog() -> types.ModuleType:
    """Load scripts/orchestrator-watchdog.py as a module (hyphenated name)."""
    spec = importlib.util.spec_from_file_location("orchestrator_watchdog", WATCHDOG_PATH)
    assert spec is not None, f"Could not build spec from {WATCHDOG_PATH}"
    assert spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


@pytest.fixture(autouse=True)
def _isolate_crash_loop_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Point the crash-loop detector and the per-unit revive clocks at tmp_path.

    REPO_DIR is the live checkout, so without this every main() test would
    write the live restart-rate state and stamp live revive clocks, and a test
    that left main() on its real status reader could page through real uv.
    test_boundary7_liveness_during_window_does_not_stamp_clock patches
    time.time to 2e9: a revive clock it stamped in the live tree would be
    future-dated and suppress real revives for years. The satellite reads
    these per call, and the watchdog reads its clock dir at module exec, which
    _load_watchdog re-runs per test, so both follow this setenv.
    """
    root = tmp_path / "crash-loop"
    monkeypatch.setenv("ORCH_RESTART_RATE_STATE", str(root / "watchdog-restart-rate.json"))
    monkeypatch.setenv("ORCH_CRASH_LOOP_QUEUE_DIR", str(root / "escalations"))
    monkeypatch.setenv("ORCH_LIVENESS_RESTART_CLOCK_DIR", str(root / "liveness-restart"))
    monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(root / "no-such-uv"))


def _stale_fm_host(now: float = 2_000_000_000.0) -> FakeHost:
    """fused-memory enabled, up an hour and healthy, and behind a watched commit past its grace."""
    host = FakeHost(now=now)
    host.start_unit("fused-memory.service", ago_secs=3600)
    host.commit_epoch = int(now) - 3000
    return host


def _healthy_restart_status(_unit: str) -> crash_loop.UnitRestartStatus:
    """main()'s NRestarts/Result reader for tests about something else: no systemd, healthy."""
    return crash_loop.UnitRestartStatus(n_restarts=0, result="success")


def _neutralize_fleet_clock_gates(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stub staleness_pass's fleet clock gates and module-removal waiver to "not blocking".

    For the many staleness_pass tests that are about something else entirely
    (enumeration, per-unit probes, delegation, exception isolation) and just
    need the clock gates out of the way.

    WHY A HELPER RATHER THAN TWO setattr LINES PER TEST: this is the read-side
    isolation boundary, and it is easy to under-apply. REPO_DIR is a hardcoded
    "/home/leo/src/dark-factory" literal in the watchdog, NOT derived from
    __file__, so FLEET_DEPLOY_CLOCK_PATH resolves to the LIVE deploy clock even
    when the suite runs from a worktree — a test that forgets one of these
    stubs silently reads real machine state, and (because the resulting failure
    is a hollow pass or a machine-state-dependent flake rather than a hard
    error) nothing flags it. Each gate added to the pass has so far meant
    another sweep across every such test — task 2396 added the min-interval
    stub, task 4754 the head-start stub, task 7198 the module-removal waiver
    stub — so the list lives in ONE place and the next gate is a one-line edit
    here. The in-flight lease gate is not stubbed: it reads
    shared.fleet_coordination at call time through ORCH_FLEET_LEASE, which the
    session points at a tmp file that no test locks, and the lease tests point
    it at their own.

    Scoped to staleness_pass's OWN gate prefix: _count_head_start_skip_lines and _head_start_skip_line_emitted_at
    hold the head-start gate OPEN, so the pass returns before ever reaching the
    lease read and neither needs this helper's third line (they stub the
    waiver themselves, since a held gate is exactly when it is probed).

    Deliberately NOT used by the acceptance tests that must exercise the real
    file reads — test_staleness_head_start_anchored_on_fleet_min_interval_
    expiry_real_clock_file, test_staleness_pass_head_start_fails_open_on_
    unreadable_fleet_clock, test_staleness_head_start_gates_read_separate_
    clocks, and the boundary-scenario clock-file tests — which point
    FLEET_DEPLOY_CLOCK_PATH at a tmp file instead and monkeypatch neither
    gate. Nor by tests that hold a gate OPEN (lambda: True) on purpose.

    """
    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: False)
    monkeypatch.setattr(wdog, "_within_fleet_staleness_head_start", lambda: False)
    # task 7198: the module-removal waiver probes live systemd unit start times
    # and runs git against the hardcoded REPO_DIR, on any tick where a clock
    # gate holds.
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())


# ---------------------------------------------------------------------------
# probe_port tests
# ---------------------------------------------------------------------------

# Verbatim `ss -ltn "sport = :<port>"` output from systemd 255 / iproute2-6.1.0.
# Note: NO leading Netid column in this version — fields are:
#   State  Recv-Q  Send-Q  Local Address:Port  Peer Address:Port
# (5 fields per data row, index 0-4)
_SS_HEADER = "State  Recv-Q Send-Q Local Address:Port Peer Address:Port\n"

_SS_LISTEN_8102 = (
    _SS_HEADER
    + "LISTEN 0      2048       127.0.0.1:8102      0.0.0.0:*\n"
)

_SS_LISTEN_8100 = (
    _SS_HEADER
    + "LISTEN 0      2048       127.0.0.1:8100      0.0.0.0:*\n"
)

# Decoy rows that must NOT trigger a false positive for port 8102
_SS_DECOYS = (
    _SS_HEADER
    + "LISTEN 0      2048       127.0.0.1:81020     0.0.0.0:*\n"
    + "LISTEN 0      2048       127.0.0.1:48102     0.0.0.0:*\n"
)


def test_probe_port_true_when_listening(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port returns True when ss reports a LISTEN row for the exact port."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=_SS_LISTEN_8102, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog.probe_port(8102) is True


def test_probe_port_false_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port returns False when ss output has no LISTEN row for the port."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=_SS_HEADER, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog.probe_port(8102) is False


def test_probe_port_not_fooled_by_substring(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port must not match :81020 or :48102 when probing for :8102."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=_SS_DECOYS, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog.probe_port(8102) is False


def test_probe_port_returns_true_on_ss_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port must return True (not False) when ss exits non-zero.

    A tooling failure (missing binary, permission error, syntax difference across
    iproute2 versions) must not be misinterpreted as 'port down', which would
    trigger a spurious stop→start cycle on a healthy orchestrator every 60s.
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_run(cmd, **kwargs):
        if cmd[0] == "ss":
            # Simulate ss exiting non-zero (e.g. binary missing / permission denied)
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="Operation not permitted")
        # systemd-cat call from log() — succeed silently
        log_messages.append(str(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = wdog.probe_port(8102)

    assert result is True, (
        "probe_port must return True (not False) when ss exits non-zero "
        "so a tooling failure does not trigger a spurious restart"
    )
    assert len(log_messages) >= 1, "probe_port must log a diagnostic when ss fails"


def test_probe_port_returns_true_on_missing_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port must return True when ss binary is not found (FileNotFoundError).

    If ss is absent (e.g. minimal container image), a FileNotFoundError must not
    propagate — the safe default is True so the unit is not spuriously restarted.
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_run(cmd, **kwargs):
        if cmd[0] == "ss":
            raise FileNotFoundError(2, "No such file or directory", "ss")
        # systemd-cat call from log()
        log_messages.append(str(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = wdog.probe_port(8102)

    assert result is True, (
        "probe_port must return True when ss binary is missing "
        "so a missing tool does not trigger a spurious restart"
    )
    assert len(log_messages) >= 1, "probe_port must log a diagnostic when ss is not found"


def test_probe_port_returns_true_on_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """probe_port must return True when the ss call exceeds its timeout.

    A slow probe (subprocess.TimeoutExpired) must be treated as a tooling failure
    and must not be misinterpreted as 'port down'.
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_run(cmd, **kwargs):
        if cmd[0] == "ss":
            raise subprocess.TimeoutExpired(cmd, 5)
        # systemd-cat call from log()
        log_messages.append(str(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = wdog.probe_port(8102)

    assert result is True, (
        "probe_port must return True when ss times out "
        "so a slow probe does not trigger a spurious restart"
    )
    assert len(log_messages) >= 1, "probe_port must log a diagnostic when ss times out"


# ---------------------------------------------------------------------------
# restart closing lines (task 5700): what main() and the fm liveness pass journal
# after a revive
# ---------------------------------------------------------------------------


def _both_phases_timed_out(unit: str) -> ReviveOutcome:
    return revive_outcome(unit, timed_out=(Phase.RESET_FAILED, Phase.RESTART))


def _restart_closing_lines(logged: list[str], unit: str) -> list[str]:
    return [m for m in logged if m.startswith(f"{unit} restart issued")]


def _assert_restart_closed_unconfirmed(logged: list[str], unit: str) -> None:
    """A timed-out restart closes with its outcome's qualified line, never a bare 'issued'."""
    closing = _restart_closing_lines(logged, unit)
    assert closing == [_both_phases_timed_out(unit).describe()], logged
    assert "reset-failed, restart timed out" in closing[0]
    assert "unconfirmed" in closing[0]


def _drive_main_restart_of_df(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> list[str]:
    _wire_liveness_probe(wdog, monkeypatch, down_port=_DF_PORT)
    monkeypatch.setenv("ORCH_FLEET_LEASE", str(tmp_path / "absent-lease.json"))
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))
    return logged


def test_main_closes_a_clean_restart_as_issued(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    logged = _drive_main_restart_of_df(wdog, monkeypatch, tmp_path)

    wdog.main(read_status=_healthy_restart_status)

    assert _restart_closing_lines(logged, _DF_UNIT) == [f"{_DF_UNIT} restart issued"]


def test_main_closes_a_timed_out_restart_as_unconfirmed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    logged = _drive_main_restart_of_df(wdog, monkeypatch, tmp_path)
    monkeypatch.setattr(wdog, "restart_unit", _both_phases_timed_out)

    wdog.main(read_status=_healthy_restart_status)

    _assert_restart_closed_unconfirmed(logged, _DF_UNIT)


# ---------------------------------------------------------------------------
# Host-reader wiring (S24 β): the helpers read systemd through
# scripts/_systemd.py::Systemd, whose parsing and failure rules are pinned in
# tests/scripts/test_systemd_host.py. These drive the watchdog's real code path
# through a patched subprocess.run.
# ---------------------------------------------------------------------------


def _systemctl_run(
    *, reset_failed: int | None = 0, restart: int | None = 0
) -> Callable[..., subprocess.CompletedProcess[str]]:
    """A subprocess.run answering the two revive phases; None raises TimeoutExpired.

    Every ``show`` reports a loaded unit, so the revive's socket probe keeps the
    socket in its ``reset-failed``.
    """

    def fake_run(cmd, **kwargs):
        rc = {"reset-failed": reset_failed, "restart": restart}.get(cmd[2], 0)
        if rc is None:
            raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout", 0))
        stdout = "LoadState=loaded\n" if cmd[2] == "show" else ""
        return subprocess.CompletedProcess(cmd, rc, stdout=stdout, stderr="")

    return fake_run


def test_a_timed_out_start_probe_is_journalled_not_swallowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """INV-11: the probe's None is no longer silent (its allowlist entry is retired)."""
    wdog = _load_watchdog()
    lines: list[str] = []
    unit = "orchestrator-dark-factory.service"

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, kwargs.get("timeout", 0))

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "log", recording_journal(lines))

    assert wdog._unit_start_elapsed_secs(unit) is None
    assert len(lines) == 1, lines
    assert lines[0].startswith("WARNING: ")
    assert f"systemctl --user show {unit}" in lines[0]
    assert "ExecMainStartTimestampMonotonic" in lines[0]
    assert "timeout" in lines[0]


def test_restart_unit_returns_the_revive_outcome(monkeypatch: pytest.MonkeyPatch) -> None:
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    fake_run = _systemctl_run(restart=None)

    def recording_run(cmd, **kwargs):
        calls.append(list(cmd))
        return fake_run(cmd, **kwargs)

    monkeypatch.setattr(subprocess, "run", recording_run)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    outcome = wdog.restart_unit(_DF_UNIT)

    assert isinstance(outcome, ReviveOutcome)
    assert outcome.timed_out == (Phase.RESTART,)
    df_socket = _DF_UNIT.replace(".service", ".socket")
    assert calls == [
        ["systemctl", "--user", "show", df_socket, "--timestamp=unix", "-p", "LoadState"],
        ["systemctl", "--user", "reset-failed", _DF_UNIT, df_socket],
        ["systemctl", "--user", "restart", "--no-block", _DF_UNIT],
    ]


_REAL_REVIVE_CASES = pytest.mark.parametrize(
    ("phases", "expected_phases"),
    [
        ({"restart": None}, ((Phase.RESTART,), ())),
        ({"reset_failed": 1}, ((), (Phase.RESET_FAILED,))),
    ],
    ids=["restart-timed-out", "reset-failed-non-zero"],
)


@_REAL_REVIVE_CASES
def test_main_closes_a_real_revive_with_its_outcome(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    phases: dict[str, int | None],
    expected_phases: tuple[tuple[Phase, ...], tuple[Phase, ...]],
) -> None:
    wdog = _load_watchdog()
    real_restart_unit = wdog.restart_unit
    logged = _drive_main_restart_of_df(wdog, monkeypatch, tmp_path)
    monkeypatch.setattr(wdog, "restart_unit", real_restart_unit)
    monkeypatch.setattr(subprocess, "run", _systemctl_run(**phases))

    wdog.main(read_status=_healthy_restart_status)

    expected = ReviveOutcome(_DF_UNIT, *expected_phases)
    assert _restart_closing_lines(logged, _DF_UNIT) == [expected.describe()]


def _registered_argv(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch, delegate: str
) -> list[str]:
    calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "log", recording_journal([]))
    getattr(wdog, delegate)()
    assert len(calls) == 1, calls
    return calls[0]


def test_the_fm_tier_is_one_supervision_row() -> None:
    wdog = _load_watchdog()
    restart_script = os.path.join(
        os.path.dirname(os.path.abspath(WATCHDOG_PATH)), "restart-fused-memory.sh"
    )
    stamp = (
        f"{shlex.quote(sys.executable)} {shlex.quote(os.path.abspath(WATCHDOG_PATH))}"
        " --stamp-fm-deploy-clock"
    )

    assert supervision.TierSpec(
        name="fused-memory",
        units=supervision.StaticUnits(("fused-memory.service",)),
        startup_grace_secs=wdog.STARTUP_GRACE_SECS,
        state_file=SUPERVISION_STATE["fused-memory"],
        lease_tier=Tier.FUSED_MEMORY,
        liveness=supervision.LivenessPolicy(
            probe=supervision.PortAndHttp(wdog.FUSED_MEMORY_ALIVE_URL, 15),
            streak=supervision.Streak(3, 300),
            revive=supervision.Revive(no_block=True, reset_socket=True),
            revive_cap=supervision.ReviveCap(3600),
            storm_escape=None,
            crash_loop=None,
        ),
        staleness=supervision.StalenessPolicy(
            start_property=supervision.StartProperty.ACTIVE_ENTER,
            watched_paths=WATCH_CLOSURE[Tier.FUSED_MEMORY],
            clock=FM_DEPLOY_CLOCK,
            min_interval_secs=28800,
            head_start_secs=wdog.STALENESS_GRACE_SECS,
            redeploy=supervision.Redeploy(
                "fm-staleness-redeploy.service",
                ("/bin/bash", "-c", f"{shlex.quote(restart_script)} --drain && {stamp}"),
                {"FM_DEPLOY_CLOCK": str(resolve(FM_DEPLOY_CLOCK))},
            ),
            removal_waiver=None,
        ),
    ) == wdog.FM_TIER


def test_the_fm_redeploy_registers_a_byte_identical_systemd_run_argv() -> None:
    wdog = _load_watchdog()
    redeploy = wdog.FM_TIER.staleness.redeploy
    recorded: list[list[str]] = []

    def run(argv: Sequence[str], timeout: float, *, stdin: str | None = None) -> RunResult:
        recorded.append(list(argv))
        return RunResult(rc=0, stdout="", stderr="", failure=None)

    Systemd(run=run, warn=print).register_transient(
        redeploy.transient_unit, redeploy.argv, setenv=redeploy.setenv
    )

    restart_script = os.path.join(
        os.path.dirname(os.path.abspath(WATCHDOG_PATH)), "restart-fused-memory.sh"
    )
    stamp = (
        f"{shlex.quote(sys.executable)} {shlex.quote(os.path.abspath(WATCHDOG_PATH))}"
        " --stamp-fm-deploy-clock"
    )
    assert recorded == [
        [
            "systemd-run",
            "--user",
            "--collect",
            "--no-block",
            f"--setenv=FM_DEPLOY_CLOCK={wdog.FM_DEPLOY_CLOCK_PATH}",
            "--unit=fm-staleness-redeploy.service",
            "/bin/bash",
            "-c",
            f"{shlex.quote(restart_script)} --drain && {stamp}",
        ]
    ]


FM_ROW_KNOBS = {
    "FM_LIVENESS_STREAK_THRESHOLD": 3,
    "FM_LIVENESS_STREAK_MAX_AGE_SECS": 300,
    "FM_LIVENESS_RESTART_MIN_INTERVAL_SECS": 3600,
    "FM_RESTART_MIN_INTERVAL_SECS": 28800,
    "STALENESS_GRACE_SECS": 1800,
}


def _fm_row_knobs(tier: supervision.TierSpec) -> dict[str, int]:
    liveness, staleness = tier.liveness, tier.staleness
    assert liveness is not None and liveness.revive_cap is not None and staleness is not None
    return {
        "FM_LIVENESS_STREAK_THRESHOLD": liveness.streak.threshold,
        "FM_LIVENESS_STREAK_MAX_AGE_SECS": liveness.streak.max_age_secs,
        "FM_LIVENESS_RESTART_MIN_INTERVAL_SECS": liveness.revive_cap.min_interval_secs,
        "FM_RESTART_MIN_INTERVAL_SECS": staleness.min_interval_secs,
        "STALENESS_GRACE_SECS": staleness.head_start_secs,
    }


@pytest.mark.parametrize(
    ("knob", "raw", "value"),
    [
        ("FM_LIVENESS_STREAK_THRESHOLD", "5", 5),
        ("FM_LIVENESS_STREAK_THRESHOLD", "0", 1),
        ("FM_LIVENESS_STREAK_THRESHOLD", "-2", 1),
        ("FM_LIVENESS_STREAK_THRESHOLD", "three", 3),
        ("FM_LIVENESS_STREAK_MAX_AGE_SECS", "42", 42),
        ("FM_LIVENESS_STREAK_MAX_AGE_SECS", "5m", 300),
        ("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", "60", 60),
        ("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", "1h", 3600),
        ("FM_RESTART_MIN_INTERVAL_SECS", "100", 100),
        ("FM_RESTART_MIN_INTERVAL_SECS", "8h", 28800),
        ("STALENESS_GRACE_SECS", "900", 900),
    ],
)
def test_the_env_knobs_feed_the_fm_row(
    monkeypatch: pytest.MonkeyPatch, knob: str, raw: str, value: int
) -> None:
    for name in FM_ROW_KNOBS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(knob, raw)

    assert _fm_row_knobs(_load_watchdog().FM_TIER) == {**FM_ROW_KNOBS, knob: value}


def test_the_fm_deploy_clock_override_reaches_the_clock_and_the_redeploy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    clock = tmp_path / "fm-deploy.json"
    monkeypatch.setenv("FM_DEPLOY_CLOCK", str(clock))
    staleness = _load_watchdog().FM_TIER.staleness

    assert resolve(staleness.clock) == clock
    assert staleness.redeploy.setenv == {"FM_DEPLOY_CLOCK": str(clock)}


def test_the_fleet_delegate_registers_a_byte_identical_systemd_run_argv(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    assert _registered_argv(wdog, monkeypatch, "_delegate_fleet_restart") == [
        "systemd-run",
        "--user",
        "--collect",
        "--no-block",
        "--unit=orch-fleet-staleness-redeploy.service",
        os.path.join(wdog.REPO_DIR, "scripts", "restart-all-orchestrators.sh"),
        "--drain",
    ]


# ---------------------------------------------------------------------------
# _unit_start_elapsed_secs direct tests
# ---------------------------------------------------------------------------


def _make_systemctl_show_result(value: str, rc: int = 0) -> subprocess.CompletedProcess:
    """Build a fake systemctl show CompletedProcess with the given property value."""
    stdout = f"ExecMainStartTimestampMonotonic={value}\n"
    return subprocess.CompletedProcess(["systemctl"], rc, stdout=stdout, stderr="")


def test_elapsed_happy_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """_unit_start_elapsed_secs returns correct elapsed seconds on the happy path.

    start=5_000_000 us (= 5.0 s), clock_gettime→305.0 s → elapsed = 300.0 s.
    """
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return _make_systemctl_show_result("5000000", rc=0)

    def fake_clock_gettime(clk_id):
        assert clk_id == wdog.time.CLOCK_MONOTONIC
        return 305.0

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "clock_gettime", fake_clock_gettime)

    result = wdog._unit_start_elapsed_secs("some.service")
    assert result == pytest.approx(300.0)


def test_elapsed_clamp_future_start_returns_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    """_unit_start_elapsed_secs clamps to 0.0 when start_us/1e6 > now (max(0,…))."""
    wdog = _load_watchdog()

    # start is in the future relative to now (clock drift or negative elapsed)
    start_us = int(310.0 * 1_000_000)  # 310 s

    def fake_run(cmd, **kwargs):
        return _make_systemctl_show_result(str(start_us), rc=0)

    def fake_clock_gettime(clk_id):
        return 305.0  # now is BEFORE start → elapsed would be negative

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "clock_gettime", fake_clock_gettime)

    result = wdog._unit_start_elapsed_secs("some.service")
    assert result == pytest.approx(0.0)


# ---------------------------------------------------------------------------
# Config-drift guard test
# ---------------------------------------------------------------------------


def _extract_escalation_port(cfg: object, config_path: pathlib.Path) -> int:
    """Extract escalation.port from a parsed YAML config with an informative diagnostic.

    Uses .get() chaining (no raw [] indexing) so a schema rename surfaces as an
    AssertionError naming the offending config file path, not a bare KeyError.
    """
    escalation = cfg.get("escalation") if isinstance(cfg, dict) else None
    port = escalation.get("port") if isinstance(escalation, dict) else None
    assert port is not None, (
        f"{config_path}: missing 'escalation.port' (schema may have changed)"
    )
    return port


def test_extract_escalation_port_error_paths() -> None:
    """_extract_escalation_port raises AssertionError naming the config file on bad schema.

    The key behavioral contract: the error message includes the config_path so a schema
    rename (e.g. 'escalation' -> 'escalation_mcp') surfaces as a named-file diagnostic
    instead of a bare KeyError. Verified by matching only on re.escape(str(config_path)).
    """
    config_path = pathlib.Path("/fake/orchestrator/config.yaml")
    path_pattern = re.escape(str(config_path))

    # Missing 'escalation' key at top level
    with pytest.raises(AssertionError, match=path_pattern):
        _extract_escalation_port({"other_key": 5}, config_path)

    # 'escalation' present but missing 'port'
    with pytest.raises(AssertionError, match=path_pattern):
        _extract_escalation_port({"escalation": {"queue_dir": "data/escalations"}}, config_path)

    # Non-dict cfg (e.g. YAML parsed to None or a list)
    with pytest.raises(AssertionError, match=path_pattern):
        _extract_escalation_port(None, config_path)


def test_watched_ports_match_configured_escalation_ports() -> None:
    """WATCHED ports must equal the escalation.port values in each orchestrator's config.

    This is a behavioral drift guard: it passes when the ports are aligned and
    fails if WATCHED or either config file drifts to a different port number.
    The reify config is skipped gracefully if it is not reachable (e.g. CI).
    """
    yaml = pytest.importorskip("yaml")
    wdog = _load_watchdog()

    # Build a unit→port map from WATCHED for convenient lookup
    unit_to_port = {unit: port for port, unit in wdog.WATCHED}

    # --- dark-factory orchestrator ---
    df_config_path = REPO_ROOT / "dark-factory-orchestrator.yaml"
    df_cfg = yaml.safe_load(df_config_path.read_text())
    df_port = _extract_escalation_port(df_cfg, df_config_path)
    assert unit_to_port["orchestrator-dark-factory.service"] == df_port, (
        f"WATCHED port for orchestrator-dark-factory.service "
        f"({unit_to_port['orchestrator-dark-factory.service']}) != "
        f"dark-factory-orchestrator.yaml escalation.port ({df_port})"
    )

    # --- my-solar-challenge orchestrator (check if present) ---
    my_solar_config_path = pathlib.Path("/home/leo/src/my-solar-challenge/orchestrator.yaml")
    if my_solar_config_path.exists():
        my_solar_cfg = yaml.safe_load(my_solar_config_path.read_text())
        my_solar_port = _extract_escalation_port(my_solar_cfg, my_solar_config_path)
        assert unit_to_port["orchestrator-my-solar-challenge.service"] == my_solar_port, (
            f"WATCHED port for orchestrator-my-solar-challenge.service "
            f"({unit_to_port['orchestrator-my-solar-challenge.service']}) != "
            f"my-solar-challenge/orchestrator.yaml escalation.port ({my_solar_port})"
        )

    # --- know-live orchestrator (check if present) ---
    know_live_config_path = pathlib.Path("/home/leo/src/know-live/orchestrator.yaml")
    if know_live_config_path.exists():
        know_live_cfg = yaml.safe_load(know_live_config_path.read_text())
        know_live_port = _extract_escalation_port(know_live_cfg, know_live_config_path)
        assert unit_to_port["orchestrator-know-live.service"] == know_live_port, (
            f"WATCHED port for orchestrator-know-live.service "
            f"({unit_to_port['orchestrator-know-live.service']}) != "
            f"know-live/orchestrator.yaml escalation.port ({know_live_port})"
        )

    # --- autopilot-video orchestrator (check if present) ---
    autopilot_video_config_path = pathlib.Path(
        "/home/leo/src/autopilot-video/orchestrator-config.yaml"
    )
    if autopilot_video_config_path.exists():
        autopilot_video_cfg = yaml.safe_load(autopilot_video_config_path.read_text())
        autopilot_video_port = _extract_escalation_port(
            autopilot_video_cfg, autopilot_video_config_path
        )
        assert unit_to_port["orchestrator-autopilot-video.service"] == autopilot_video_port, (
            f"WATCHED port for orchestrator-autopilot-video.service "
            f"({unit_to_port['orchestrator-autopilot-video.service']}) != "
            f"autopilot-video/orchestrator-config.yaml escalation.port ({autopilot_video_port})"
        )

    # --- solar-challenge-platform orchestrator (check if present) ---
    solar_challenge_platform_config_path = pathlib.Path(
        "/home/leo/src/solar-challenge-platform/orchestrator.yaml"
    )
    if solar_challenge_platform_config_path.exists():
        solar_challenge_platform_cfg = yaml.safe_load(
            solar_challenge_platform_config_path.read_text()
        )
        solar_challenge_platform_port = _extract_escalation_port(
            solar_challenge_platform_cfg, solar_challenge_platform_config_path
        )
        assert (
            unit_to_port["orchestrator-solar-challenge-platform.service"]
            == solar_challenge_platform_port
        ), (
            f"WATCHED port for orchestrator-solar-challenge-platform.service "
            f"({unit_to_port['orchestrator-solar-challenge-platform.service']}) != "
            f"solar-challenge-platform/orchestrator.yaml escalation.port "
            f"({solar_challenge_platform_port})"
        )

    # --- pump-web-ui orchestrator (check if present) ---
    pump_web_ui_config_path = pathlib.Path("/home/leo/src/pump-web-ui/orchestrator.yaml")
    if pump_web_ui_config_path.exists():
        pump_web_ui_cfg = yaml.safe_load(pump_web_ui_config_path.read_text())
        pump_web_ui_port = _extract_escalation_port(pump_web_ui_cfg, pump_web_ui_config_path)
        assert unit_to_port["orchestrator-pump-web-ui.service"] == pump_web_ui_port, (
            f"WATCHED port for orchestrator-pump-web-ui.service "
            f"({unit_to_port['orchestrator-pump-web-ui.service']}) != "
            f"pump-web-ui/orchestrator.yaml escalation.port ({pump_web_ui_port})"
        )

    # --- reify orchestrator (skip if absent in this environment) ---
    reify_config_path = pathlib.Path("/home/leo/src/reify/orchestrator.yaml")
    if not reify_config_path.exists():
        pytest.skip("reify orchestrator.yaml not reachable in this environment")
    reify_cfg = yaml.safe_load(reify_config_path.read_text())
    reify_port = _extract_escalation_port(reify_cfg, reify_config_path)
    assert unit_to_port["orchestrator-reify.service"] == reify_port, (
        f"WATCHED port for orchestrator-reify.service "
        f"({unit_to_port['orchestrator-reify.service']}) != "
        f"reify/orchestrator.yaml escalation.port ({reify_port})"
    )


# ---------------------------------------------------------------------------
# main() tests
# ---------------------------------------------------------------------------


def test_main_targets_expected_pairs() -> None:
    """WATCHED must list the orchestrator (port, unit) pairs in order."""
    wdog = _load_watchdog()
    assert hasattr(wdog, "WATCHED"), "Module must expose a WATCHED constant"
    assert wdog.WATCHED == [
        (8102, "orchestrator-dark-factory.service"),
        (8100, "orchestrator-reify.service"),
        (8106, "orchestrator-my-solar-challenge.service"),
        (8105, "orchestrator-know-live.service"),
        (8101, "orchestrator-autopilot-video.service"),
        (8107, "orchestrator-solar-challenge-platform.service"),
        (8108, "orchestrator-pump-web-ui.service"),
    ]


def test_main_restarts_only_failed_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() restarts only the unit whose probe returned False."""
    wdog = _load_watchdog()
    restarted: list[str] = []

    def fake_elapsed(unit: str) -> None:
        return None  # no grace window — proceed to probe

    def fake_probe(port: int) -> bool:
        # 8102 (df) fails, 8100 (reify) is fine
        return port != 8102

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    # reify's port is up, so main() also consults ActiveState for it (module
    # docstring) — stub it 'active' so this test never touches real systemd.
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == ["orchestrator-dark-factory.service"], (
        f"Expected only df unit restarted, got: {restarted}"
    )


def test_main_logs_each_action(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() must call log() when restarting a unit."""
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_elapsed(unit: str) -> None:
        return None

    def fake_probe(port: int) -> bool:
        return port != 8102  # df probe fails

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive([]))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    wdog.main(read_status=_healthy_restart_status)

    assert len(log_messages) >= 1, "Expected at least one log() call for the restarted unit"
    # At least one message must mention the unit being restarted
    assert any("orchestrator-dark-factory.service" in m for m in log_messages), (
        f"No log message mentions orchestrator-dark-factory.service: {log_messages}"
    )


def test_main_isolates_per_unit_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() must not propagate an exception from one unit to the next.

    If probe_port raises for the first unit (8102), the second unit (8100)
    must still be processed.
    """
    wdog = _load_watchdog()
    restarted: list[str] = []

    def fake_elapsed(unit: str) -> None:
        return None

    def fake_probe(port: int) -> bool:
        if port == 8102:
            raise RuntimeError("ss exploded")
        return False  # reify probe also fails → should trigger restart

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    # Must not raise
    wdog.main(read_status=_healthy_restart_status)

    assert "orchestrator-reify.service" in restarted, (
        "reify unit must still be processed even if df probe raised"
    )


def test_main_skips_probe_in_grace_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() must not call probe_port for a unit within STARTUP_GRACE_SECS.

    If an orchestrator started only 30s ago (less than the 120s grace window),
    probe_port must not be called: the port may not yet be bound and a false
    negative would cause a stop→start before the process finishes initializing.
    """
    wdog = _load_watchdog()
    probed: list[int] = []

    def fake_elapsed(unit: str) -> float:
        return 30.0  # started 30s ago, inside grace window

    def fake_probe(port: int) -> bool:
        probed.append(port)
        return True

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert probed == [], (
        f"probe_port must not be called inside the grace window; was called for ports: {probed}"
    )


def test_main_probes_after_grace_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() must call probe_port when a unit started beyond STARTUP_GRACE_SECS."""
    wdog = _load_watchdog()
    probed: list[int] = []
    restarted: list[str] = []

    def fake_elapsed(unit: str) -> float:
        return 300.0  # started 300s ago, well past grace window

    def fake_probe(port: int) -> bool:
        probed.append(port)
        return True  # listening — no restart needed

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    # Every port reads up, so main() also consults ActiveState per unit
    # (module docstring) — stub it 'active' so "no restart expected" holds
    # regardless of real systemd state.
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert len(probed) == len(wdog.WATCHED), (
        f"All watched ports must be probed when outside grace window; probed: {probed}"
    )
    assert restarted == [], "No restart expected when ports are listening"


def test_main_grace_window_skipped_when_elapsed_is_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When _unit_start_elapsed_secs returns None, main() must still probe.

    None indicates the elapsed time could not be determined (e.g. unit never
    started, systemctl unavailable).  The safe default is to probe normally.
    """
    wdog = _load_watchdog()
    probed: list[int] = []

    def fake_elapsed(unit: str) -> None:
        return None  # unknown — treat as no grace window

    def fake_probe(port: int) -> bool:
        probed.append(port)
        return True

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    # Every port reads up, so main() also consults ActiveState per unit
    # (module docstring); stub both it and restart_unit so a real systemctl
    # call is never reachable from this test.
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "restart_unit", lambda _u: pytest.fail("must not restart"))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert len(probed) == len(wdog.WATCHED), (
        f"When elapsed is None, all watched ports must be probed; probed: {probed}"
    )


# ---------------------------------------------------------------------------
# main() must skip disabled units entirely (no probe, no restart)
# ---------------------------------------------------------------------------


def test_main_skips_disabled_unit_entirely(monkeypatch: pytest.MonkeyPatch) -> None:
    """main() must NOT probe or restart a unit that is_unit_enabled reports False.

    Disabling is explicit operator intent (e.g. a staged-but-not-yet-active
    deployment). The watchdog must respect it — no probe, no restart, no logs.
    """
    wdog = _load_watchdog()
    probed: list[int] = []
    restarted: list[str] = []

    def fake_enabled(unit: str) -> bool:
        # Only orchestrator-reify is enabled; df is disabled and must be skipped.
        return unit == "orchestrator-reify.service"

    def fake_elapsed(unit: str) -> None:
        return None

    def fake_probe(port: int) -> bool:
        probed.append(port)
        return False  # would normally trigger a restart

    monkeypatch.setattr(wdog, "is_unit_enabled", fake_enabled)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", fake_elapsed)
    monkeypatch.setattr(wdog, "probe_port", fake_probe)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    # df is disabled → skipped (port 8102 never probed)
    assert 8102 not in probed, (
        f"Disabled unit's port (8102) must not be probed; probed: {probed}"
    )
    assert "orchestrator-dark-factory.service" not in restarted, (
        "Disabled unit must not be restarted"
    )
    # reify is enabled → probed, and the failed probe triggers a restart
    assert probed == [8100]
    assert restarted == ["orchestrator-reify.service"]


# ---------------------------------------------------------------------------
# main() dead-but-socket-held detection (task fm-socket-activation)
#
# Under systemd socket activation an escalation port is held by its own
# `.socket` unit, so it can keep reading LISTEN across a dead service —
# probe_port() alone is no longer a complete liveness signal. main() must
# also consult _unit_active_state() whenever the port IS up, and revive on
# 'inactive'/'failed' (UNIT_DEAD_ACTIVE_STATES) exactly as it would a down
# port, while leaving every transitional ActiveState alone.
# ---------------------------------------------------------------------------


def _wire_main_all_ports_up(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch, *, active_state
) -> list[str]:
    """Wire main() so every unit's port reads up; *active_state* answers ActiveState."""
    restarted: list[str] = []
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda _port: True)
    monkeypatch.setattr(wdog, "_unit_active_state", active_state)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))
    return restarted


@pytest.mark.parametrize("dead_state", ["inactive", "failed"])
def test_main_revives_dead_enabled_unit_whose_port_still_listens(
    monkeypatch: pytest.MonkeyPatch, dead_state: str
) -> None:
    """A dead-but-socket-held unit (port up, ActiveState inactive/failed) is revived.

    This is the case socket activation newly introduces: probe_port() alone
    would see LISTEN and conclude the unit is fine.
    """
    wdog = _load_watchdog()
    restarted = _wire_main_all_ports_up(wdog, monkeypatch, active_state=lambda _u: dead_state)

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [u for _p, u in wdog.WATCHED], (
        f"every enabled unit reporting ActiveState={dead_state!r} while its port "
        f"still listens must be revived; got {restarted}"
    )


@pytest.mark.parametrize(
    "transitional_state", ["active", "activating", "deactivating", "reloading"]
)
def test_main_does_not_revive_a_unit_in_a_transitional_active_state(
    monkeypatch: pytest.MonkeyPatch, transitional_state: str
) -> None:
    """A unit mid-restart (activating/deactivating/reloading) or simply active,
    with its port still listening, must NOT be revived.

    'deactivating' is the case this guards specifically: an orchestrator stop
    can take up to 90s, and a unit mid-stop is not dead, it is working. This
    test fails if UNIT_DEAD_ACTIVE_STATES is ever widened to include any of
    these — verified by hand: with 'deactivating' added to that set, this
    parametrization for 'deactivating' fails (restarted == [unit] instead of
    []).
    """
    wdog = _load_watchdog()
    restarted = _wire_main_all_ports_up(
        wdog, monkeypatch, active_state=lambda _u: transitional_state
    )

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [], (
        f"ActiveState={transitional_state!r} while the port listens must not "
        f"trigger a revive; got {restarted}"
    )


def test_main_does_not_query_active_state_when_the_port_is_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The port-down path must not change: _unit_active_state is never consulted."""
    wdog = _load_watchdog()
    queried: list[str] = []
    restarted: list[str] = []

    def spy_active_state(unit: str) -> str | None:
        queried.append(unit)
        return "active"  # would be "not dead" if consulted — the test is that it never is

    # Scoped to the single df pair so only ITS port-down path is exercised —
    # the other 6 WATCHED units' ports would read up and correctly trigger
    # their OWN ActiveState query, which is not what this test pins.
    monkeypatch.setattr(wdog, "WATCHED", [(_DF_PORT, _DF_UNIT)])
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port != _DF_PORT)
    monkeypatch.setattr(wdog, "_unit_active_state", spy_active_state)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT], f"the down-port unit must still be revived; got {restarted}"
    assert queried == [], (
        f"_unit_active_state must not be consulted for a unit whose port is "
        f"already down; queried: {queried}"
    )


def test_main_log_line_names_the_active_state_signal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The log line for an ActiveState-triggered revive must name ActiveState,
    distinguishing it from a port-down revive (the brief: 'the log line
    should say which signal fired').
    """
    wdog = _load_watchdog()
    logged: list[str] = []
    _wire_main_all_ports_up(wdog, monkeypatch, active_state=lambda _u: "failed")
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    wdog.main(read_status=_healthy_restart_status)

    restart_lines = [m for m in logged if "restarting" in m]
    assert restart_lines, f"expected at least one 'restarting' log line: {logged}"
    assert all("ActiveState" in m for m in restart_lines), (
        f"an ActiveState-triggered revive must name the signal: {restart_lines}"
    )


def test_main_port_down_log_line_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """REGRESSION: the port-down revive's log wording is byte-identical to
    before this feature — _unit_active_state must not be consulted or
    threaded into that message.
    """
    wdog = _load_watchdog()
    logged: list[str] = []
    monkeypatch.setattr(wdog, "WATCHED", [(_DF_PORT, _DF_UNIT)])
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port != _DF_PORT)
    monkeypatch.setattr(
        wdog, "_unit_active_state", lambda _u: pytest.fail("must not be queried")
    )
    monkeypatch.setattr(wdog, "restart_unit", recording_revive([]))
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    wdog.main(read_status=_healthy_restart_status)

    assert (
        f"{_DF_UNIT} escalation port {_DF_PORT} not listening; restarting" in logged
    ), logged


# ---------------------------------------------------------------------------
# main() crash-loop detector (task 8270)
#
# main() samples every WATCHED unit's NRestarts/Result before any liveness
# gate, so the startup grace window that blinded the watchdog to the
# 2026-10-26 loop cannot hide a crash loop, and a disabled unit is still
# sampled. The detector itself is tested in
# tests/scripts/test_watchdog_crash_loop.py; these pin its wiring into main().
# ---------------------------------------------------------------------------

# The property a restart-status show requests; fakes dispatch on it.
_RESTARTS_PROP = "NRestarts"


def _restart_rate_state() -> dict:
    return json.loads(pathlib.Path(os.environ["ORCH_RESTART_RATE_STATE"]).read_text())


def _fake_show(stdout: str = "", returncode: int = 0, raises: BaseException | None = None):
    calls: list[list[str]] = []

    def fake_run(argv, **_kwargs):
        calls.append(list(argv))
        if raises is not None:
            raise raises
        return subprocess.CompletedProcess(argv, returncode, stdout=stdout, stderr="")

    return fake_run, calls


@pytest.mark.parametrize(
    "stdout",
    ["Result=start-limit-hit\nNRestarts=7\n", "NRestarts=7\nResult=start-limit-hit\n"],
)
def test_unit_restart_status_parses_by_key_in_either_order(
    monkeypatch: pytest.MonkeyPatch, stdout: str
) -> None:
    """systemd prints Result before NRestarts whatever the --property order."""
    wdog = _load_watchdog()
    fake_run, calls = _fake_show(stdout)
    monkeypatch.setattr(wdog.subprocess, "run", fake_run)

    status = wdog._unit_restart_status(_DF_UNIT)

    assert status == wdog.UnitRestartStatus(n_restarts=7, result="start-limit-hit")
    assert calls == [
        [
            "systemctl", "--user", "show", _DF_UNIT, "--timestamp=unix",
            "-p", "NRestarts", "-p", "Result",
        ]
    ]


def _recording_restart_status_reader():
    """A healthy main() reader that records each unit it is asked about; return (reads, reader)."""
    reads: list[str] = []

    def reader(unit: str) -> crash_loop.UnitRestartStatus:
        reads.append(unit)
        return _healthy_restart_status(unit)

    return reads, reader


def test_main_samples_every_unit_inside_the_grace_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    reads, reader = _recording_restart_status_reader()
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 30.0)
    monkeypatch.setattr(wdog, "probe_port", lambda _p: pytest.fail("inside grace"))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=reader)

    units = [u for _p, u in wdog.WATCHED]
    assert reads == units
    state = _restart_rate_state()
    assert {u: len(state[u]["samples"]) for u in units} == dict.fromkeys(units, 1)


def test_main_samples_a_disabled_unit(monkeypatch: pytest.MonkeyPatch) -> None:
    wdog = _load_watchdog()
    reads, reader = _recording_restart_status_reader()
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: False)
    monkeypatch.setattr(wdog, "probe_port", lambda _p: pytest.fail("disabled"))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=reader)

    assert reads == [u for _p, u in wdog.WATCHED]


def test_main_pages_a_restart_burst_once_per_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    uv, record = write_fake_uv(tmp_path)
    monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(uv))
    state_path = pathlib.Path(os.environ["ORCH_RESTART_RATE_STATE"])
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps({_DF_UNIT: {"samples": [[int(time.time()) - 600, 0]]}})
    )
    _wire_main_all_ports_up(wdog, monkeypatch, active_state=lambda _u: "active")
    burst = wdog.UnitRestartStatus(n_restarts=5, result="success")
    healthy = wdog.UnitRestartStatus(n_restarts=0, result="success")
    def read_status(unit: str) -> crash_loop.UnitRestartStatus:
        return burst if unit == _DF_UNIT else healthy

    wdog.main(read_status=read_status)

    calls = recorded_argvs(record)
    assert len(calls) == 1
    assert argv_flag(calls[0], "--task") == f"orchestrator-crash-loop-{_DF_UNIT}"
    assert argv_flag(calls[0], "--severity") == "critical"

    wdog.main(read_status=read_status)

    assert len(recorded_argvs(record)) == 1


# ---------------------------------------------------------------------------
# start-limit-hit is honoured (task 8270)
#
# A unit systemd gave up on (Result=start-limit-hit) is left down for a human
# with its crash-loop page open: main() runs neither reset-failed nor restart
# on it, whichever dead signal fired. Every other Result still revives.
# ---------------------------------------------------------------------------

_MUTATING_SYSTEMCTL_VERBS = frozenset({"reset-failed", "restart", "start", "stop"})


def _wire_start_limit(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    *,
    result: str,
    port_up: bool,
    active_state: str = "active",
    now: float | None = None,
) -> tuple[list[list[str]], list[str], str]:
    """Drive main() for the df unit alone through a recording subprocess.run.

    Returns (every argv run, every log line, the uv path the page runs).
    restart_unit is left REAL, so a revive shows up as systemctl argv. *now*
    defaults to the start of a SKIP_LOG_INTERVAL_SECS emit slot.
    """
    tick = wdog.SKIP_LOG_INTERVAL_SECS * 1000.0 if now is None else now
    monkeypatch.setattr(wdog.time, "time", lambda: tick)
    uv = str(tmp_path / "fake-uv")
    monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", uv)
    calls: list[list[str]] = []

    def fake_run(argv, **_kwargs):
        calls.append(list(argv))
        stdout = ""
        if _RESTARTS_PROP in argv:
            stdout = f"Result={result}\nNRestarts=10\n"
        elif "ActiveState" in argv:
            stdout = f"ActiveState={active_state}\n"
        return subprocess.CompletedProcess(argv, 0, stdout=stdout, stderr="")

    logged: list[str] = []
    monkeypatch.setattr(wdog, "WATCHED", [(_DF_PORT, _DF_UNIT)])
    monkeypatch.setattr(wdog.subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "probe_port", lambda _p: port_up)
    monkeypatch.setattr(wdog, "log", recording_journal(logged))
    return calls, logged, uv


def _systemctl_mutations(calls: list[list[str]]) -> list[list[str]]:
    return [
        argv
        for argv in calls
        if argv[:1] == ["systemctl"] and _MUTATING_SYSTEMCTL_VERBS & set(argv)
    ]


def _pages(calls: list[list[str]], uv: str) -> list[list[str]]:
    return [argv for argv in calls if argv[:1] == [uv]]


def test_main_leaves_a_start_limit_hit_unit_down_and_pages_once(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    calls, logged, uv = _wire_start_limit(
        wdog, monkeypatch, tmp_path, result="start-limit-hit", port_up=False
    )

    wdog.main()

    assert _systemctl_mutations(calls) == []
    pages = _pages(calls, uv)
    assert len(pages) == 1
    assert argv_flag(pages[0], "--task") == f"orchestrator-crash-loop-{_DF_UNIT}"
    assert any(_DF_UNIT in m and "leaving it down" in m for m in logged), logged

    wdog.main()

    assert _systemctl_mutations(calls) == []
    assert len(_pages(calls, uv)) == 1


def test_the_start_limit_hit_hold_line_is_journalled_only_in_the_skip_log_slot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A unit can sit in start-limit-hit for days; one line per 60s tick would flood the journal."""
    wdog = _load_watchdog()
    calls, logged, _uv = _wire_start_limit(
        wdog,
        monkeypatch,
        tmp_path,
        result="start-limit-hit",
        port_up=False,
        now=wdog.SKIP_LOG_INTERVAL_SECS * 1000.0 + wdog.SKIP_LOG_INTERVAL_SECS / 2,
    )

    wdog.main()

    assert _systemctl_mutations(calls) == []
    assert not any("leaving it down" in m for m in logged), logged


def test_main_does_not_revive_a_start_limit_hit_unit_whose_socket_still_listens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    _wire_start_limit(
        wdog,
        monkeypatch,
        tmp_path,
        result="start-limit-hit",
        port_up=True,
        active_state="failed",
    )
    monkeypatch.setattr(
        wdog, "restart_unit", lambda _u: pytest.fail("start-limit-hit must hold the revive")
    )

    wdog.main()


def test_main_still_revives_a_unit_that_failed_with_any_other_result(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    _wire_start_limit(wdog, monkeypatch, tmp_path, result="exit-code", port_up=False)
    restarted: list[str] = []
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))

    wdog.main()

    assert restarted == [_DF_UNIT]


# ---------------------------------------------------------------------------
# per-unit liveness revive min-interval (task 8270)
#
# A liveness revive is capped to one per ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS
# per unit, on a per-unit clock that is its own family: no deploy clock gates
# it and it stamps none. Both dead signals share the one cap. The autouse
# _isolate_crash_loop_state fixture puts the clock dir under tmp_path.
# ---------------------------------------------------------------------------

_CAP_T = 1_900_000_000.0
_REIFY_PORT, _REIFY_UNIT = 8100, "orchestrator-reify.service"


def _wire_revive_cap(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    *,
    down_ports: set[int],
    active_state: str = "active",
    watched: list[tuple[int, str]] | None = None,
) -> tuple[list[str], list[str], dict[str, float]]:
    """Drive main() on a settable clock; return (restarted, logged, clock).

    *down_ports* and clock["now"] may be changed between ticks.
    """
    restarted: list[str] = []
    logged: list[str] = []
    clock = {"now": _CAP_T}
    monkeypatch.setattr(wdog, "WATCHED", watched or [(_DF_PORT, _DF_UNIT)])
    monkeypatch.setattr(wdog.time, "time", lambda: clock["now"])
    monkeypatch.setenv("ORCH_FLEET_LEASE", str(tmp_path / "no-lease.json"))
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port not in down_ports)
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: active_state)
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal(logged))
    return restarted, logged, clock


def _revive_clock_file(unit: str) -> pathlib.Path:
    return pathlib.Path(os.environ["ORCH_LIVENESS_RESTART_CLOCK_DIR"]) / f"{unit}.json"


def test_liveness_revive_is_capped_to_one_per_interval_per_unit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    fleet_clock = tmp_path / "fleet-clock.json"
    fleet_body = json.dumps({"ts": _CAP_T - 3600, "iso": "sentinel"})
    fleet_clock.write_text(fleet_body)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(fleet_clock))
    restarted, logged, clock = _wire_revive_cap(
        wdog, monkeypatch, tmp_path, down_ports={_DF_PORT}
    )

    wdog.main(read_status=_healthy_restart_status)
    clock["now"] = _CAP_T + 600
    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT]
    capped = [m for m in logged if _DF_UNIT in m and "capped" in m]
    assert capped, logged
    assert "900s" in capped[-1]
    assert "300s remain" in capped[-1]

    clock["now"] = _CAP_T + 901
    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT, _DF_UNIT]
    assert fleet_clock.read_text() == fleet_body


def test_liveness_revive_cap_is_per_unit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    down: set[int] = {_DF_PORT}
    restarted, _logged, clock = _wire_revive_cap(
        wdog,
        monkeypatch,
        tmp_path,
        down_ports=down,
        watched=[(_DF_PORT, _DF_UNIT), (_REIFY_PORT, _REIFY_UNIT)],
    )

    wdog.main(read_status=_healthy_restart_status)
    down.add(_REIFY_PORT)
    clock["now"] = _CAP_T + 60
    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT, _REIFY_UNIT]


def test_liveness_revive_cap_is_shared_by_both_dead_signals(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    down: set[int] = set()
    restarted, _logged, clock = _wire_revive_cap(
        wdog, monkeypatch, tmp_path, down_ports=down, active_state="failed"
    )

    wdog.main(read_status=_healthy_restart_status)
    assert restarted == [_DF_UNIT]
    assert _revive_clock_file(_DF_UNIT).exists()

    clock["now"] = _CAP_T + 60
    wdog.main(read_status=_healthy_restart_status)
    down.add(_DF_PORT)
    clock["now"] = _CAP_T + 120
    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT]


def test_liveness_revive_cap_is_armed_even_when_the_restart_raises(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    _restarted, logged, clock = _wire_revive_cap(
        wdog, monkeypatch, tmp_path, down_ports={_DF_PORT}
    )
    attempts: list[str] = []

    def raising_restart(unit: str) -> None:
        attempts.append(unit)
        raise OSError("systemctl exploded")

    monkeypatch.setattr(wdog, "restart_unit", raising_restart)

    wdog.main(read_status=_healthy_restart_status)
    clock["now"] = _CAP_T + 60
    wdog.main(read_status=_healthy_restart_status)

    assert attempts == [_DF_UNIT]
    assert any("watchdog error" in m and "systemctl exploded" in m for m in logged), logged


def test_an_unarmable_revive_cap_is_logged_loudly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    blocker = tmp_path / "a-file"
    blocker.write_text("")
    monkeypatch.setenv("ORCH_LIVENESS_RESTART_CLOCK_DIR", str(blocker / "liveness-restart"))
    wdog = _load_watchdog()
    restarted, logged, _clock = _wire_revive_cap(
        wdog, monkeypatch, tmp_path, down_ports={_DF_PORT}
    )

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT]
    assert any(_DF_UNIT in m and "could NOT be armed" in m for m in logged), logged


def test_liveness_revive_clock_is_a_per_unit_stamp_clock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    wdog = _load_watchdog()
    _wire_revive_cap(wdog, monkeypatch, tmp_path, down_ports={_DF_PORT})

    wdog.main(read_status=_healthy_restart_status)

    body = json.loads(_revive_clock_file(_DF_UNIT).read_text())
    assert body["ts"] == int(_CAP_T)
    assert isinstance(body["iso"], str)
    assert body[CLOCK_PROVENANCE_SOURCE_KEY] == "orchestrator-watchdog.py"


@pytest.mark.parametrize(
    ("raw", "expected"), [(None, 900), ("60", 60), ("15m", 900), ("0", 0)]
)
def test_liveness_revive_min_interval_knob(
    monkeypatch: pytest.MonkeyPatch, raw: str | None, expected: int
) -> None:
    if raw is None:
        monkeypatch.delenv("ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS", raising=False)
    else:
        monkeypatch.setenv("ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS", raw)
    interval = _load_watchdog().ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS
    assert interval == expected


def test_a_zero_revive_min_interval_disables_the_cap_without_reading_a_clock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    monkeypatch.setenv("ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS", "0")
    wdog = _load_watchdog()
    restarted, _logged, clock = _wire_revive_cap(
        wdog, monkeypatch, tmp_path, down_ports={_DF_PORT}
    )
    monkeypatch.setattr(
        wdog, "read_clock_epoch", lambda *_a: pytest.fail("a disabled cap reads no clock")
    )

    wdog.main(read_status=_healthy_restart_status)
    clock["now"] = _CAP_T + 1
    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT, _DF_UNIT]


def test_liveness_revive_clock_dir_is_its_own_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No other watchdog state file sits where a unit's revive clock is written (I5).

    Compared at their defaults: the session redirects the deploy clocks to tmp
    paths, which would make the comparison vacuous.
    """
    for var in (
        "ORCH_LIVENESS_RESTART_CLOCK_DIR",
        "ORCH_RESTART_RATE_STATE",
        "ORCH_FLEET_DEPLOY_CLOCK",
        "ORCH_FLEET_LEASE",
        "FM_DEPLOY_CLOCK",
        "FM_WATCHDOG_STATE",
    ):
        monkeypatch.delenv(var, raising=False)
    wdog = _load_watchdog()

    clock_dir = wdog.ORCH_LIVENESS_RESTART_CLOCK_DIR
    assert clock_dir == os.path.join(wdog.REPO_DIR, "data", "orchestrator", "liveness-restart")
    revive_clocks = {
        wdog._orch_liveness_restart_clock_path(unit) for _port, unit in wdog.WATCHED
    }
    assert len(revive_clocks) == len(wdog.WATCHED)
    assert revive_clocks.isdisjoint(
        {
            wdog.FLEET_DEPLOY_CLOCK_PATH,
            str(resolve(REDEPLOY_LEASE)),
            wdog.FM_DEPLOY_CLOCK_PATH,
            str(resolve(SUPERVISION_STATE["fused-memory"])),
            crash_loop.restart_rate_state_path(wdog.REPO_DIR),
        }
    )


# ---------------------------------------------------------------------------
# _enumerate_running_units tests
# ---------------------------------------------------------------------------

_LIST_UNITS_SIX = (
    "orchestrator-dark-factory.service             loaded active running Dark Factory Orchestrator\n"
    "orchestrator-reify.service                    loaded active running Reify Orchestrator\n"
    "orchestrator-my-solar-challenge.service        loaded active running My Solar Challenge Orchestrator\n"
    "orchestrator-know-live.service                 loaded active running Know Live Orchestrator\n"
    "orchestrator-autopilot-video.service           loaded active running Autopilot Video Orchestrator\n"
    "orchestrator-solar-challenge-platform.service  loaded active running Solar Challenge Platform Orchestrator\n"
)


def test_enumerate_running_units_excludes_self(monkeypatch: pytest.MonkeyPatch) -> None:
    """_enumerate_running_units must never return the watchdog's own unit.

    orchestrator-watchdog.service matches the `orchestrator-*.service` glob
    just like every other unit. Today it happens to be absent from
    --state=running output because it is a Type=oneshot unit whose SUB state
    while executing is 'start', not 'running' — a fragile invariant this
    test does not rely on: it injects a `list-units` line for the watchdog's
    own unit directly (as if that invariant no longer held, e.g. after a
    Type or RemainAfterExit change) and asserts the explicit exclusion still
    filters it out.
    """
    wdog = _load_watchdog()
    stdout = (
        _LIST_UNITS_SIX
        + "orchestrator-watchdog.service                  loaded active running Watchdog\n"
    )

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = wdog._enumerate_running_units()

    assert wdog.WATCHDOG_UNIT_NAME not in result, (
        f"_enumerate_running_units must exclude its own unit even if enumerated; got {result}"
    )
    assert result == [
        "orchestrator-dark-factory.service",
        "orchestrator-reify.service",
        "orchestrator-my-solar-challenge.service",
        "orchestrator-know-live.service",
        "orchestrator-autopilot-video.service",
        "orchestrator-solar-challenge-platform.service",
    ], f"Non-self units must be preserved in order; got {result}"


# ---------------------------------------------------------------------------
# _newest_watched_commit_epoch tests
# ---------------------------------------------------------------------------

_EXPECTED_REPO_DIR = "/home/leo/src/dark-factory"


def test_newest_watched_commit_epoch_happy_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """_newest_watched_commit_epoch parses git's %ct output to an int.

    Also pins that the pathspec is exactly the orchestrator tier's
    WATCH_CLOSURE row, which carries shared/src/ and the root uv.lock, so
    --report's newest-watched-commit column moves on a shared/src/-only commit.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="1783013906\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = wdog._newest_watched_commit_epoch()

    assert result == 1783013906
    assert isinstance(result, int)
    assert len(calls) == 1, f"Expected exactly one git call, got {calls}"
    argv = calls[0]
    assert argv[0] == "git"
    assert argv[1] == "-C"
    assert argv[2] == _EXPECTED_REPO_DIR
    assert argv[3:7] == ["log", "-1", "--format=%ct", "HEAD"]
    assert "--" in argv, f"argv must separate revision from pathspec with '--': {argv}"
    watched_args = argv[argv.index("--") + 1 :]
    assert watched_args == list(WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET]), argv


def test_newest_watched_commit_epoch_empty_stdout_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_newest_watched_commit_epoch returns None on empty stdout (rc 0).

    Confirmed real behavior: `git log -1 --format=%ct HEAD -- <paths>` exits 0
    with empty stdout when no commit touches the given paths. This must be
    treated as undeterminable, not epoch 0 (which would make everything look
    infinitely stale).
    """
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog._newest_watched_commit_epoch() is None


def test_newest_watched_commit_epoch_nonzero_rc_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_newest_watched_commit_epoch returns None when git exits non-zero."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(
            cmd, 128, stdout="", stderr="fatal: not a git repository"
        )

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog._newest_watched_commit_epoch() is None


def test_newest_watched_commit_epoch_unparseable_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_newest_watched_commit_epoch returns None when stdout is not an int."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout="not-an-epoch\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog._newest_watched_commit_epoch() is None


def test_newest_watched_commit_epoch_missing_binary_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_newest_watched_commit_epoch returns None when git binary is not found."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", "git")

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog._newest_watched_commit_epoch() is None


def test_newest_watched_commit_epoch_timeout_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_newest_watched_commit_epoch returns None when the git call times out."""
    wdog = _load_watchdog()

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, 5)

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert wdog._newest_watched_commit_epoch() is None


# ---------------------------------------------------------------------------
# STALENESS_GRACE_SECS tests
# ---------------------------------------------------------------------------


def test_staleness_grace_secs_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """STALENESS_GRACE_SECS defaults to 1800 (30 min) with no env override."""
    monkeypatch.delenv("STALENESS_GRACE_SECS", raising=False)
    wdog = _load_watchdog()
    assert wdog.STALENESS_GRACE_SECS == 1800


def test_staleness_grace_secs_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """STALENESS_GRACE_SECS honors a valid STALENESS_GRACE_SECS env override.

    _load_watchdog() re-execs the module, so an env var set before the call
    is picked up at (re)import time — mirrors restart-all-orchestrators.sh's
    RESTART_VERIFY_TIMEOUT env-with-default pattern.
    """
    monkeypatch.setenv("STALENESS_GRACE_SECS", "60")
    wdog = _load_watchdog()
    assert wdog.STALENESS_GRACE_SECS == 60


def test_staleness_grace_secs_malformed_env_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """A malformed STALENESS_GRACE_SECS env value falls back to 1800, not a crash.

    A typo'd env var must not crash the oneshot watchdog — fall-safe ethos.
    """
    monkeypatch.setenv("STALENESS_GRACE_SECS", "not-an-int")
    wdog = _load_watchdog()
    assert wdog.STALENESS_GRACE_SECS == 1800


# ---------------------------------------------------------------------------
# ORCH_RESTART_MIN_INTERVAL_SECS + shared fleet-deploy clock tests
# (task 2396, fleet-redeploy β)
#
# These cover the watchdog's clock-awareness primitives in isolation:
# ORCH_RESTART_MIN_INTERVAL_SECS (the env-mirror of
# OrchestratorConfig.orchestrator_restart_min_interval_secs),
# _read_last_fleet_deploy_epoch() (fail-open JSON read of the shared clock
# file), and _within_fleet_deploy_min_interval() (the gate predicate). None of
# these are wired into staleness_pass() yet — that wiring is covered by the
# staleness_pass fleet-deploy clock gate tests further below.
# ---------------------------------------------------------------------------


def test_orch_restart_min_interval_secs_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """ORCH_RESTART_MIN_INTERVAL_SECS defaults to 259200 (72h) with no env override."""
    monkeypatch.delenv("ORCH_RESTART_MIN_INTERVAL_SECS", raising=False)
    wdog = _load_watchdog()
    assert wdog.ORCH_RESTART_MIN_INTERVAL_SECS == 259200


def test_orch_restart_min_interval_secs_matches_config_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watchdog's env-mirror default must not drift from OrchestratorConfig's.

    The watchdog is a stdlib-only systemd oneshot that cannot import the
    orchestrator package at runtime, so ORCH_RESTART_MIN_INTERVAL_SECS's
    default is a hardcoded mirror of
    OrchestratorConfig.orchestrator_restart_min_interval_secs (259200.0 since
    Leo's 2026-10-19 72h ruling; task 2371 introduced it). This drift test —
    mirroring tests/scripts/test_orchestrator_restart_config_drift.py — pins
    the two together so a future config.py change doesn't silently diverge
    from the watchdog's copy (Open-Q1).

    Two readings, both pinned: the field's CODE default, which the mirror
    claims to copy, and the value this repo's committed
    dark-factory-orchestrator.yaml resolves to, which is what the
    merge-landed coordinator sharing the watchdog's fleet clock actually runs
    with. The yaml sets the key explicitly, so the second reading alone no
    longer sees the code default.
    """
    from orchestrator.config import OrchestratorConfig

    field_default = OrchestratorConfig.model_fields["orchestrator_restart_min_interval_secs"].default
    monkeypatch.delenv("ORCH_RESTART_MIN_INTERVAL_SECS", raising=False)
    # Anchor ORCH_CONFIG_PATH to this worktree's own committed config so the
    # comparison is deterministic regardless of the ambient shell env (which
    # may point ORCH_CONFIG_PATH at a different checkout).
    monkeypatch.setenv("ORCH_CONFIG_PATH", str(REPO_ROOT / "dark-factory-orchestrator.yaml"))
    wdog = _load_watchdog()
    assert pytest.approx(field_default) == wdog.ORCH_RESTART_MIN_INTERVAL_SECS
    assert pytest.approx(
        OrchestratorConfig().orchestrator_restart_min_interval_secs
    ) == wdog.ORCH_RESTART_MIN_INTERVAL_SECS


def test_orch_restart_min_interval_secs_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """ORCH_RESTART_MIN_INTERVAL_SECS honors a valid env override.

    _load_watchdog() re-execs the module, so an env var set before the call
    is picked up at (re)import time — mirrors STALENESS_GRACE_SECS's own
    env-override test above.
    """
    monkeypatch.setenv("ORCH_RESTART_MIN_INTERVAL_SECS", "60")
    wdog = _load_watchdog()
    assert wdog.ORCH_RESTART_MIN_INTERVAL_SECS == 60


_FLEET_PATH_ENV_VARS = ("ORCH_FLEET_DEPLOY_CLOCK", "FM_DEPLOY_CLOCK")


def test_watchdog_fleet_clock_paths_come_from_fleet_coordination(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path,
) -> None:
    """The watchdog's deploy-clock paths are C1's, resolved with no override.

    Contract: plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md C1.
    C1's home is moved to a value no other source could produce: on this host
    the live fleet_home() equals the watchdog's REPO_DIR, so comparing against
    the live C1 answer would pass a watchdog that never adopted C1. The lease
    is read through C2 at call time and has no watchdog global.
    """
    for var in _FLEET_PATH_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    home = tmp_path / "fleet-home"
    monkeypatch.setattr(fleet_coordination, "fleet_home", lambda: home)
    wdog = _load_watchdog()
    assert str(home / FLEET_DEPLOY_CLOCK.relpath) == wdog.FLEET_DEPLOY_CLOCK_PATH
    assert str(home / FM_DEPLOY_CLOCK.relpath) == wdog.FM_DEPLOY_CLOCK_PATH


@pytest.mark.parametrize(
    ("attribute", "fleet_file"),
    [
        ("FLEET_DEPLOY_CLOCK_PATH", FLEET_DEPLOY_CLOCK),
        ("FM_DEPLOY_CLOCK_PATH", FM_DEPLOY_CLOCK),
    ],
)
def test_an_empty_fleet_path_override_falls_through_to_the_default(
    monkeypatch: pytest.MonkeyPatch, attribute: str, fleet_file: FleetFile
) -> None:
    """An empty override is no override, as bash's `${VAR:-...}` already reads it."""
    monkeypatch.setenv(fleet_file.env_var, "")
    wdog = _load_watchdog()
    assert str(resolve(fleet_file, {})) == getattr(wdog, attribute)


def test_restart_orchestrator_unit_default_matches_across_tiers() -> None:
    """restart-orchestrator.sh's target-unit default must not diverge.

    Three mirrors of one unit name that cannot import each other: the
    watchdog's WATCHED table (Python, and the deployed watchdog's own idea of
    which unit is the dark-factory orchestrator — already port-pinned against
    the real escalation configs by test_watched_ports_match_escalation_configs
    above), restart-orchestrator.sh's SERVICE default (bash, stdlib-free) and
    restart-all-orchestrators.sh's SELF_UNIT default (bash — the same unit, for
    the same fleet, never previously pinned against the table).

    WHY THIS EXISTS, and why it is not optional: task 3950 made the restart
    script's target env-overridable (`ORCH_RESTART_UNIT`) so its two
    fake-systemctl harnesses could stop putting a REAL unit name in front of
    whatever `systemctl` resolves to. That retired the only two assertions in
    the repo that pinned the production default —
    scripts/tests/test_restart_orchestrator.py::UNIT and
    scripts/tests/test_deploy_w11_lane_lifecycle.py::UNIT — which now hold
    synthetic names the fixtures themselves supply. Without this pin the
    default would be wholly UNPINNED: a future edit could retarget the script
    at any unit and every test would stay green.

    THE DECISION THIS ENCODES, not merely the mismatch: restart-orchestrator.sh
    is invoked by operators and by `task_kind='deterministic'` before_done
    scripts to restart THE dark-factory orchestrator. A drifted default does not
    fail loudly — it silently restarts the WRONG unit, or none at all, while
    reporting success against whatever it did restart.

    A CHARACTERIZATION PIN, not a RED test: the production values are already
    correct and must not change. Isolate a test by SETTING ORCH_RESTART_UNIT to
    a synthetic `orchestrator-fake*` unit (df_pytest_isolation.synthetic_unit),
    never by changing this default.
    """
    wdog = _load_watchdog()

    # The canonical in-repo source: what the deployed watchdog actually
    # restarts for the dark-factory escalation port.
    port_to_unit = {port: unit for port, unit in wdog.WATCHED}
    assert 8102 in port_to_unit, (
        "No WATCHED entry for the dark-factory escalation port 8102 -- did the "
        "table's port change? This pin derives the expected unit name from it."
    )
    expected = port_to_unit[8102]

    drift_note = (
        "\nrestart-orchestrator.sh is invoked by operators and by "
        "task_kind='deterministic' before_done scripts to restart THE "
        "dark-factory orchestrator, so a drifted default silently restarts the "
        "WRONG unit (or none) while reporting success. This pin is the ONLY "
        "remaining coverage of that default: task 3950 made it overridable and "
        "thereby retired the two harness literals "
        "(scripts/tests/test_restart_orchestrator.py::UNIT, "
        "scripts/tests/test_deploy_w11_lane_lifecycle.py::UNIT) that were "
        "previously its only pins. Isolate a test by SETTING ORCH_RESTART_UNIT "
        "to a synthetic orchestrator-fake* unit instead of changing this value."
    )

    # --- bash mirror 1: restart-orchestrator.sh SERVICE default (task 3950) ---
    restart_src = (REPO_ROOT / "scripts" / "restart-orchestrator.sh").read_text()
    match = re.search(r'SERVICE="\$\{ORCH_RESTART_UNIT:-([^}]+)\}"', restart_src)
    assert match is not None, (
        "restart-orchestrator.sh SERVICE default pattern not found -- did its "
        "literal shape change? Update this regex to match. (A pin that silently "
        "stops finding its target is worse than no pin.)"
    )
    assert match.group(1) == expected, (
        f"restart-orchestrator.sh SERVICE default {match.group(1)!r} has drifted "
        f"from the watchdog WATCHED table's unit for port 8102 ({expected!r})."
        + drift_note
    )

    # --- bash mirror 2: restart-all-orchestrators.sh SELF_UNIT default ---
    fleet_src = (REPO_ROOT / "scripts" / "restart-all-orchestrators.sh").read_text()
    self_match = re.search(r'SELF_UNIT="\$\{SELF_UNIT:-([^}]+)\}"', fleet_src)
    assert self_match is not None, (
        "restart-all-orchestrators.sh SELF_UNIT default pattern not found -- did "
        "its literal shape change? Update this regex to match."
    )
    assert self_match.group(1) == expected, (
        f"restart-all-orchestrators.sh SELF_UNIT default {self_match.group(1)!r} "
        f"has drifted from the watchdog WATCHED table's unit for port 8102 "
        f"({expected!r}); it names the same unit for the same fleet -- the unit "
        "the fleet script restarts LAST, as its own." + drift_note
    )


def test_orch_restart_min_interval_secs_malformed_env_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed ORCH_RESTART_MIN_INTERVAL_SECS env value falls back to 259200.

    A typo'd env var must not crash the oneshot watchdog — fall-safe ethos,
    mirroring STALENESS_GRACE_SECS's malformed-env test above.
    """
    monkeypatch.setenv("ORCH_RESTART_MIN_INTERVAL_SECS", "not-an-int")
    wdog = _load_watchdog()
    assert wdog.ORCH_RESTART_MIN_INTERVAL_SECS == 259200


def test_read_last_fleet_deploy_epoch_happy_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """_read_last_fleet_deploy_epoch reads the float `ts` from the clock file.

    Mirrors StaleServiceRestartCoordinator._load_last_fire_wall's {ts, iso}
    schema and fail-open semantics (orchestrator/src/orchestrator/service_restart.py).
    """
    wdog = _load_watchdog()
    clock_file = tmp_path / "last_redeploy_orchestrator.json"
    clock_file.write_text('{"ts": 1783000000.0, "iso": "2026-07-16T00:00:00+00:00"}')
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))

    result = wdog._read_last_fleet_deploy_epoch()
    assert result == pytest.approx(1783000000.0)
    assert isinstance(result, float)


def test_read_last_fleet_deploy_epoch_missing_file_returns_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """_read_last_fleet_deploy_epoch returns None when the clock file does not exist.

    A fleet that has never had a verified redeploy (or a fresh checkout) must
    not be treated as perpetually inside the min-interval window.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "absent.json"))
    assert wdog._read_last_fleet_deploy_epoch() is None


def test_read_last_fleet_deploy_epoch_corrupt_json_returns_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """_read_last_fleet_deploy_epoch returns None (fail-open) on unparseable JSON."""
    wdog = _load_watchdog()
    clock_file = tmp_path / "corrupt.json"
    clock_file.write_text("{not-json")
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
    assert wdog._read_last_fleet_deploy_epoch() is None


def test_read_last_fleet_deploy_epoch_missing_ts_key_returns_none(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """_read_last_fleet_deploy_epoch returns None when the `ts` key is absent."""
    wdog = _load_watchdog()
    clock_file = tmp_path / "no_ts.json"
    clock_file.write_text('{"iso": "2026-07-16T00:00:00+00:00"}')
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
    assert wdog._read_last_fleet_deploy_epoch() is None


def test_within_fleet_deploy_min_interval_true_when_recent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_within_fleet_deploy_min_interval is True when now - last < min_interval."""
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: 1_000_000.0)
    monkeypatch.setattr(wdog.time, "time", lambda: 1_000_000.0 + 100.0)  # 100s ago

    assert wdog._within_fleet_deploy_min_interval() is True


def test_within_fleet_deploy_min_interval_false_when_elapsed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_within_fleet_deploy_min_interval is False once min_interval has elapsed."""
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: 1_000_000.0)
    monkeypatch.setattr(wdog.time, "time", lambda: 1_000_000.0 + 28800.0 + 1.0)

    assert wdog._within_fleet_deploy_min_interval() is False


def test_within_fleet_deploy_min_interval_false_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_within_fleet_deploy_min_interval is False when ORCH_RESTART_MIN_INTERVAL_SECS==0.

    0 disables the cap entirely — the read of the clock file must not even
    be attempted.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 0)
    monkeypatch.setattr(
        wdog,
        "_read_last_fleet_deploy_epoch",
        lambda: pytest.fail("must not be consulted when the cap is disabled"),
    )

    assert wdog._within_fleet_deploy_min_interval() is False


def test_within_fleet_deploy_min_interval_false_when_clock_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_within_fleet_deploy_min_interval is False when the clock is unreadable/absent.

    A never-deployed fleet (or an unreadable clock file) must not block the
    backstop indefinitely — fail toward restarting, not toward silence.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: None)

    assert wdog._within_fleet_deploy_min_interval() is False


def test_within_fleet_staleness_head_start_true_shortly_after_window_opens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """True when the FLEET deploy min-interval window opened <STALENESS_GRACE_SECS ago.

    The corrected anchor (task 4754): the coordinator's head start is measured
    from the moment this tier's own min-interval window OPENED
    (last_fleet_deploy + ORCH_RESTART_MIN_INTERVAL_SECS), not from the age of
    the newest watched commit. Here the window opened 300s ago, well inside
    the 1800s head start, so the fleet backstop must still hold off.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "STALENESS_GRACE_SECS", 1800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: 1_000_000.0)
    monkeypatch.setattr(wdog.time, "time", lambda: 1_000_000.0 + 28800.0 + 300.0)

    assert wdog._within_fleet_staleness_head_start() is True


def test_within_fleet_staleness_head_start_false_once_head_start_elapsed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """False once the fleet window has been open for STALENESS_GRACE_SECS or more.

    The window opened 1801s ago — the polite event-driven coordinator has had
    its full head start at this boundary, so the backstop is released.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "STALENESS_GRACE_SECS", 1800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: 1_000_000.0)
    monkeypatch.setattr(
        wdog.time, "time", lambda: 1_000_000.0 + 28800.0 + 1800.0 + 1.0
    )

    assert wdog._within_fleet_staleness_head_start() is False


def test_within_fleet_staleness_head_start_false_when_clock_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """False when the fleet clock is missing/corrupt/unreadable.

    The fail-OPEN direction inherited from within_min_interval: with no
    readable clock there is no window-open instant to measure a head start
    from, so the head start must not apply. Failing the other way would let
    one unreadable file silence the fleet staleness backstop forever.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 28800)
    monkeypatch.setattr(wdog, "STALENESS_GRACE_SECS", 1800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: None)

    assert wdog._within_fleet_staleness_head_start() is False


def test_within_fleet_staleness_head_start_false_when_both_caps_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """False WITHOUT reading the clock when the summed cap is <=0.

    Both ORCH_RESTART_MIN_INTERVAL_SECS and STALENESS_GRACE_SECS at 0 sum to
    0, which within_min_interval short-circuits before touching the reader —
    a disabled head start must not depend on a readable file.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 0)
    monkeypatch.setattr(wdog, "STALENESS_GRACE_SECS", 0)
    monkeypatch.setattr(
        wdog,
        "_read_last_fleet_deploy_epoch",
        lambda: pytest.fail("must not be consulted when the head start is disabled"),
    )

    assert wdog._within_fleet_staleness_head_start() is False


@pytest.mark.parametrize(
    ("clock_age", "expected"),
    [(300.0, True), (1900.0, False)],
)
def test_within_fleet_staleness_head_start_holds_grace_when_only_the_cap_is_disabled(
    monkeypatch: pytest.MonkeyPatch, clock_age: float, expected: bool
) -> None:
    """ORCH_RESTART_MIN_INTERVAL_SECS=0 still leaves a STALENESS_GRACE_SECS head start.

    The REALISTIC disabled-cap configuration an operator produces, as distinct
    from test_within_fleet_staleness_head_start_false_when_both_caps_disabled
    above (which zeroes BOTH knobs and so only exercises within_min_interval's
    <=0 short-circuit).

    With the cap at 0 the summed cap is STALENESS_GRACE_SECS (1800 > 0), so
    the clock IS read and the head start degenerates to "1800s since the last
    verified fleet deploy" — measured from the same instant, against a
    zero-length min-interval window. That is a genuine behaviour CHANGE from
    before task 4754: ORCH_RESTART_MIN_INTERVAL_SECS=0 used to remove every
    deploy-clock gate from the staleness backstop, and now removes only the
    min-interval one. Both the constant's comment and
    _within_fleet_staleness_head_start's docstring say so; this pins it.
    """
    wdog = _load_watchdog()
    monkeypatch.setattr(wdog, "ORCH_RESTART_MIN_INTERVAL_SECS", 0)
    monkeypatch.setattr(wdog, "STALENESS_GRACE_SECS", 1800)
    monkeypatch.setattr(wdog, "_read_last_fleet_deploy_epoch", lambda: 1_000_000.0)
    monkeypatch.setattr(wdog.time, "time", lambda: 1_000_000.0 + clock_age)

    assert wdog._within_fleet_staleness_head_start() is expected


def test_staleness_head_start_gates_read_separate_clocks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """ACCEPTANCE (task 4754): the two tiers' head starts consume SEPARATE clocks.

    A fresh orchestrator fleet redeploy must not open fm's head-start window,
    and a fresh fm redeploy must not open the fleet's.
    """
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    monkeypatch.setattr(wdog.time, "time", lambda: now)

    fleet_ts = now - wdog.ORCH_RESTART_MIN_INTERVAL_SECS - 300
    fleet_clock = tmp_path / "fleet_only.json"
    fleet_clock.write_text(json.dumps({"ts": fleet_ts, "iso": "2026-08-26T00:00:00+00:00"}))
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(fleet_clock))
    fleet_only = _stale_fm_host(now)
    fleet_only.clocks[FLEET_DEPLOY_CLOCK] = fleet_ts

    assert wdog._within_fleet_staleness_head_start() is True
    assert (
        supervision.staleness_pass(wdog.FM_TIER, fleet_only).kind
        is supervision.StalenessOutcome.DELEGATED
    ), "a fresh orchestrator fleet redeploy must not open fm's head-start window"

    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "no_fleet.json"))
    fm_only = _stale_fm_host(now)
    fm_only.clocks[FM_DEPLOY_CLOCK] = now - wdog.FM_RESTART_MIN_INTERVAL_SECS - 300

    assert (
        supervision.staleness_pass(wdog.FM_TIER, fm_only).kind
        is supervision.StalenessOutcome.HEAD_START
    )
    assert wdog._within_fleet_staleness_head_start() is False, (
        "a fresh fm redeploy must not open the fleet's head-start window"
    )


# ---------------------------------------------------------------------------
# staleness_pass core tests
#
# These tests set every restraint gate permissive (enabled, past startup
# grace, commit older than STALENESS_GRACE_SECS) so they exercise the core
# per-unit staleness comparison. Later steps add tests for each gate itself.
# ---------------------------------------------------------------------------


def test_staleness_pass_core(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass delegates a fleet-wide restart exactly once when a unit
    is stale w.r.t. the newest watched commit (not a per-unit restart_unit call).

    Also exercises I6 convergence: once a restart refreshes a unit's start
    epoch to newer-than-commit, a second pass delegates zero further times.
    """
    wdog = _load_watchdog()
    delegated: list[None] = []
    log_messages: list[str] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace

    stale_unit = "orchestrator-stale.service"
    fresh_unit = "orchestrator-fresh.service"
    unknown_unit = "orchestrator-unknown.service"

    start_epochs = {
        stale_unit: commit_epoch - 100,  # started before the commit -> stale
        fresh_unit: commit_epoch + 100,  # started after the commit -> fresh
        unknown_unit: None,  # undeterminable -> must not count as stale
    }

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(
        wdog, "_enumerate_running_units", lambda: [stale_unit, fresh_unit, unknown_unit]
    )
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda u: start_epochs[u])
    monkeypatch.setattr(
        wdog,
        "restart_unit",
        lambda u: pytest.fail(f"staleness_pass must delegate, not call restart_unit for {u}"),
    )
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"Expected exactly one delegated fleet restart, got {len(delegated)}"
    )
    assert any(("WARNING" in m and stale_unit in m) for m in log_messages), (
        f"Expected a WARNING log line naming {stale_unit}: {log_messages}"
    )

    # --- Convergence (I6): a real restart refreshes the unit's start epoch,
    # so a second pass must delegate zero further times.
    delegated.clear()
    start_epochs[stale_unit] = commit_epoch + 50  # as if just restarted
    wdog.staleness_pass()
    assert delegated == [], (
        f"staleness_pass must self-clear once the unit's start epoch is fresh; "
        f"got {len(delegated)} delegation(s)"
    )


def test_staleness_pass_isolates_per_unit_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass must not let one unit's exception stop later units from
    processing, and must still delegate exactly once for a stale unit found
    after the exception.
    """
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    boom_unit = "orchestrator-boom.service"
    stale_unit = "orchestrator-stale2.service"

    def fake_start_epoch(unit: str):
        if unit == boom_unit:
            raise RuntimeError("systemctl exploded")
        return commit_epoch - 100  # stale

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [boom_unit, stale_unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", fake_start_epoch)
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    # Must not raise
    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"{stale_unit} must still be processed after {boom_unit} raised, triggering "
        f"exactly one delegated fleet restart; got {len(delegated)}"
    )


def test_staleness_pass_noop_when_commit_epoch_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass takes no action at all when the commit epoch is undeterminable."""
    wdog = _load_watchdog()
    enumerated: list[str] = []

    def fake_enumerate():
        enumerated.append("called")
        return ["orchestrator-x.service"]

    # Both clock gates are checked BEFORE commit_epoch, and this test must
    # exercise the commit_epoch-None path specifically, not an incidental gate
    # skip. It pins no fake time.time(), so — see _neutralize_fleet_clock_gates
    # — the LIVE clock's real age would otherwise decide the outcome.
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: None)
    monkeypatch.setattr(wdog, "_enumerate_running_units", fake_enumerate)
    monkeypatch.setattr(wdog, "restart_unit", lambda _u: pytest.fail("must not restart"))

    wdog.staleness_pass()

    assert enumerated == [], (
        "staleness_pass must return before enumerating units when commit_epoch is None"
    )


def test_staleness_pass_skips_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass must not delegate a fleet restart for a stale unit that
    is_unit_enabled reports False.

    Disabling is explicit operator intent — the backstop must respect it,
    identically to main()'s existing enabled gate (I5).
    """
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    disabled_unit = "orchestrator-disabled.service"

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [disabled_unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: False)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)  # stale
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert delegated == [], f"Disabled unit must not trigger a delegated restart; got {delegated}"


def test_staleness_pass_skips_startup_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass must not delegate a fleet restart for a stale, enabled
    unit within STARTUP_GRACE_SECS.

    Mirrors main()'s existing grace-window gate: a unit that just (re)started
    may not have converged on the new commit's effects yet, and restarting it
    again would risk an indefinite restart loop (I5).
    """
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    grace_unit = "orchestrator-grace.service"

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [grace_unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 30.0)  # < 120s grace
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)  # stale
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert delegated == [], (
        f"Unit within startup grace must not trigger a delegated restart; got {delegated}"
    )


def test_staleness_pass_none_elapsed_does_not_block_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """staleness_pass must still delegate a restart for a stale unit when
    elapsed is None (undeterminable).

    None means "grace window does not apply" — fall-through, consistent with
    main()'s existing treatment of an undeterminable elapsed time.
    """
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    unit = "orchestrator-unknown-elapsed.service"

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)  # stale
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"A None elapsed must not block the delegated staleness restart; got {delegated}"
    )


def test_staleness_pass_commit_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """staleness_pass restarts nothing when the newest watched commit is too young.

    A commit younger than STALENESS_GRACE_SECS gives the polite event-driven
    restart coordinator its head start — the backstop must not race it (I5).
    This is a fleet-wide gate: it must suppress every unit's restart, not
    just the one under test.

    The commit_epoch-None fall-safe (a complete no-op, no enumeration) is
    covered separately by test_staleness_pass_noop_when_commit_epoch_none.
    """
    wdog = _load_watchdog()
    restarted: list[str] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - 300  # younger than STALENESS_GRACE_SECS=1800

    stale_unit = "orchestrator-young-commit.service"

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [stale_unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)  # stale
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert restarted == [], (
        f"A commit younger than STALENESS_GRACE_SECS must suppress all restarts; got {restarted}"
    )


def test_staleness_pass_delegates_exactly_once_for_multiple_stale_units(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """staleness_pass delegates the fleet restart EXACTLY ONCE even when
    multiple units are stale — delegation is fleet-wide, not per-unit.
    """
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    stale_units = ["orchestrator-stale-a.service", "orchestrator-stale-b.service"]

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: list(stale_units))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)  # both stale
    monkeypatch.setattr(
        wdog,
        "restart_unit",
        lambda u: pytest.fail(f"staleness_pass must never call restart_unit directly for {u}"),
    )
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"Expected exactly one delegation for {len(stale_units)} stale units; "
        f"got {len(delegated)}"
    )


def test_staleness_pass_delegates_zero_times_when_all_fresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """staleness_pass delegates zero times when every enumerated unit is fresh (I6)."""
    wdog = _load_watchdog()
    delegated: list[None] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100

    fresh_units = ["orchestrator-fresh-a.service", "orchestrator-fresh-b.service"]

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: list(fresh_units))
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch + 100)  # fresh
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert delegated == [], (
        f"Expected zero delegations when all units are fresh; got {delegated}"
    )


# ---------------------------------------------------------------------------
# _delegate_fleet_restart tests (task 2396, fleet-redeploy β, step 11)
# ---------------------------------------------------------------------------


def test_delegate_fleet_restart_argv_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    """_delegate_fleet_restart fires a detached, named, drain-enabled systemd-run.

    - starts with ["systemd-run", "--user"]
    - includes --collect (transient unit auto-removed on exit) and --no-block
      (detached — the oneshot never blocks on the restart)
    - fires the fixed --unit=orch-fleet-staleness-redeploy.service name (the
      natural overlap guard: a concurrent tick fails to re-register it)
    - invokes restart-all-orchestrators.sh with --drain (so a watchdog-
      initiated fleet restart drains+stamps identically to an operator- or
      coordinator-driven one)
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    wdog._delegate_fleet_restart()

    assert len(calls) == 1, f"Expected exactly one subprocess.run call, got {calls}"
    argv = calls[0]
    assert argv[:2] == ["systemd-run", "--user"], f"argv must start with systemd-run --user: {argv}"
    assert "--collect" in argv, f"argv must include --collect: {argv}"
    assert "--no-block" in argv, f"argv must include --no-block (detached): {argv}"
    assert "--unit=orch-fleet-staleness-redeploy.service" in argv, (
        f"argv must fire the fixed transient unit name (the overlap guard): {argv}"
    )
    assert any(a.endswith("scripts/restart-all-orchestrators.sh") for a in argv), (
        f"argv must invoke restart-all-orchestrators.sh: {argv}"
    )
    assert "--drain" in argv, (
        f"argv must pass --drain so watchdog-initiated restarts drain identically: {argv}"
    )


def test_delegate_fleet_restart_swallows_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """_delegate_fleet_restart must not raise if the systemd-run call times out."""
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_run(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, 10)

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    # Must not raise
    wdog._delegate_fleet_restart()

    assert len(log_messages) >= 1, "a systemd-run timeout must be logged"


def test_delegate_fleet_restart_swallows_missing_binary(monkeypatch: pytest.MonkeyPatch) -> None:
    """_delegate_fleet_restart must not raise if systemd-run is not on PATH."""
    wdog = _load_watchdog()
    log_messages: list[str] = []

    def fake_run(cmd, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", "systemd-run")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    # Must not raise
    wdog._delegate_fleet_restart()

    assert len(log_messages) >= 1, "a missing systemd-run binary must be logged"


# _delegate_fleet_restart's REGISTRATION-OUTCOME tests (task 4131, item 5) are
# not here: they are parametrized over both delegates in "Part C: transient-unit
# registration outcomes", which is where the measurement that decides them is
# recorded. Written once rather than twice on purpose — the two delegates share
# one registration helper precisely so they cannot drift, and two copies of the
# pins would be free to drift even when the code could not.


# ---------------------------------------------------------------------------
# staleness_pass fleet-deploy clock gate tests (task 2396, fleet-redeploy β,
# step 9)
#
# These wire _within_fleet_deploy_min_interval() into staleness_pass() as a
# top-priority, fleet-wide restraint gate — ahead of the existing
# commit-grace/per-unit gates — so the once-per-8h fleet-deploy bound is
# honored by the backstop, not just the event-driven coordinator. main()
# (liveness) is untouched (I5): brokenness is not a scheduled deploy.
# ---------------------------------------------------------------------------


def test_staleness_pass_skips_when_within_fleet_deploy_min_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """staleness_pass returns immediately when the shared fleet-deploy clock
    reports we are still inside the min-interval window: no enumeration, no
    delegation, no restart_unit call — even with a would-be-stale unit
    present — and it logs a line naming the skip (the PRD journal signal) at
    a SKIP_LOG_INTERVAL_SECS bucket boundary.

    _newest_watched_commit_epoch, _enumerate_running_units, and restart_unit
    are all monkeypatched to fail the test outright if consulted, so this
    also pins that the fleet-deploy gate is checked BEFORE the existing
    commit-grace gate (top priority) rather than merely somewhere in the
    pass. time.time() is pinned to an exact SKIP_LOG_INTERVAL_SECS multiple
    (a bucket boundary) so the per-tick log rate-limit exercised by
    test_staleness_pass_suppresses_skip_log_outside_log_bucket below cannot
    make this assertion flaky.
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: True)
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())
    monkeypatch.setattr(wdog.time, "time", lambda: wdog.SKIP_LOG_INTERVAL_SECS * 1000.0)
    monkeypatch.setattr(
        wdog,
        "_newest_watched_commit_epoch",
        lambda: pytest.fail("must not be consulted when the fleet-deploy gate is closed"),
    )
    monkeypatch.setattr(
        wdog,
        "_enumerate_running_units",
        lambda: pytest.fail("must not enumerate units when the fleet-deploy gate is closed"),
    )
    monkeypatch.setattr(
        wdog,
        "restart_unit",
        lambda u: pytest.fail("must not restart_unit when the fleet-deploy gate is closed"),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    wdog.staleness_pass()

    assert any(
        "skip" in m and str(wdog.ORCH_RESTART_MIN_INTERVAL_SECS) in m for m in log_messages
    ), f"Expected a skip log line naming the fleet-deploy min-interval: {log_messages}"


def test_staleness_pass_suppresses_skip_log_outside_log_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The skip line is rate-limited to at most once per SKIP_LOG_INTERVAL_SECS.

    staleness_pass still returns immediately (no enumeration/delegation/
    restart_unit — same top-priority gate as the test above) but does NOT
    log when time.time() falls outside the bucket's logging slot. Without
    this throttle, a single 8h fleet-deploy min-interval window would write
    ~480 near-identical skip lines to the journal (one per ~60s tick),
    burying genuinely actionable watchdog output (reviewer_comprehensive
    amendment, task 2396).
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: True)
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())
    # Halfway into the bucket — well outside the logging slot near its start.
    monkeypatch.setattr(
        wdog.time,
        "time",
        lambda: wdog.SKIP_LOG_INTERVAL_SECS * 1000.0 + wdog.SKIP_LOG_INTERVAL_SECS / 2,
    )
    monkeypatch.setattr(
        wdog,
        "_newest_watched_commit_epoch",
        lambda: pytest.fail("must not be consulted when the fleet-deploy gate is closed"),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    wdog.staleness_pass()

    assert log_messages == [], (
        f"Expected no skip log line outside the log-rate-limit bucket: {log_messages}"
    )


def test_staleness_pass_suppresses_head_start_skip_log_outside_log_bucket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The HEAD-START skip line obeys SKIP_LOG_INTERVAL_SECS too (task 4754).

    Sibling of test_staleness_pass_suppresses_skip_log_outside_log_bucket
    above, for the second clock gate. The cost being avoided is the same one
    SKIP_LOG_INTERVAL_SECS exists for: this pass runs every ~60s from a FRESH
    oneshot process with no cross-tick memory (see the module docstring), so
    an unthrottled line would write ~30 near-identical entries per 30-minute
    head start, per tier, burying actionable watchdog output.

    Also pins that the head-start gate returns BEFORE the git subprocess AND
    before enumeration — both are monkeypatched to pytest.fail.

    The paired positive case (at a bucket boundary the line IS emitted) is
    already covered by
    test_staleness_head_start_anchored_on_fleet_min_interval_expiry_real_clock_file,
    which pins now to a bucket boundary and asserts the skip line is present;
    it is deliberately not duplicated here.
    """
    wdog = _load_watchdog()
    log_messages: list[str] = []

    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: False)
    monkeypatch.setattr(wdog, "_within_fleet_staleness_head_start", lambda: True)
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())
    # Halfway into the bucket — well outside the logging slot near its start.
    monkeypatch.setattr(
        wdog.time,
        "time",
        lambda: wdog.SKIP_LOG_INTERVAL_SECS * 1000.0 + wdog.SKIP_LOG_INTERVAL_SECS / 2,
    )
    monkeypatch.setattr(
        wdog,
        "_newest_watched_commit_epoch",
        lambda: pytest.fail("must not be consulted while the head start is running"),
    )
    monkeypatch.setattr(
        wdog,
        "_enumerate_running_units",
        lambda: pytest.fail("must not enumerate while the head start is running"),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    wdog.staleness_pass()

    assert log_messages == [], (
        f"Expected no head-start skip line outside the log-rate-limit bucket: "
        f"{log_messages}"
    )


#: orchestrator-watchdog.timer's OnUnitActiveSec — the staleness passes' tick
#: cadence, and the resolution at which a throttled skip line can be emitted.
_WATCHDOG_TICK_SECS = 60


def _count_head_start_skip_lines(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    *,
    pass_fn_name: str,
    window_start: float,
    tick_phase: float = 0.0,
) -> int:
    """Tick a staleness pass across one WHOLE head start; count skip lines emitted.

    Drives *pass_fn_name* once per _WATCHDOG_TICK_SECS from the first tick at
    or after *window_start* until the window closes STALENESS_GRACE_SECS later
    — the full length of a head start — with that tier's head-start gate held
    True and its min-interval gate held False, i.e. the state the pass is in
    for every tick of that window. *tick_phase* offsets the tick grid relative
    to the window (systemd's timer phase is unrelated to when a min-interval
    window happens to open, so it must not be assumed to be 0). Returns how
    many journal lines the throttle let through.

    Both gates are stubbed because this exercises the LOG-THROTTLE arithmetic,
    not the gates: what is under test is whether a window of exactly
    STALENESS_GRACE_SECS is guaranteed to contain a logging slot at all.
    """
    log_messages: list[str] = []
    tier = "fm" if pass_fn_name.startswith("fused_memory") else "fleet"
    monkeypatch.setattr(wdog, f"_within_{tier}_deploy_min_interval", lambda: False)
    monkeypatch.setattr(wdog, f"_within_{tier}_staleness_head_start", lambda: True)
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    now = {"t": window_start + tick_phase}
    monkeypatch.setattr(wdog.time, "time", lambda: now["t"])
    pass_fn = getattr(wdog, pass_fn_name)
    while now["t"] < window_start + wdog.STALENESS_GRACE_SECS:
        pass_fn()
        now["t"] += _WATCHDOG_TICK_SECS
    return len(log_messages)


def _head_start_skip_line_emitted_at(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch, when: float
) -> bool:
    """Run staleness_pass for exactly ONE tick at *when*; True iff it logged.

    Single-tick sibling of _count_head_start_skip_lines, used to MEASURE the
    real width of the logging slot against the code rather than assuming it.
    """
    log_messages: list[str] = []
    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: False)
    monkeypatch.setattr(wdog, "_within_fleet_staleness_head_start", lambda: True)
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))
    monkeypatch.setattr(wdog.time, "time", lambda: when)
    wdog.staleness_pass()
    return bool(log_messages)


def _boundary_late_head_start_window_start(wdog: types.ModuleType) -> float:
    """A head-start window whose bucket boundary lands 1s before the window closes.

    Returns W with ``(W + STALENESS_GRACE_SECS - 1) % SKIP_LOG_INTERVAL_SECS ==
    0``: the sole bucket boundary strictly inside the window opens its 120s
    logging slot 1 second before the window closes, so only ~1s of THAT slot
    overlaps the head start and no tick on a 60s grid anchored at W can land
    in it. The naive reading is that the line is then never emitted; see
    test_staleness_pass_emits_head_start_skip_line_at_least_once_per_head_start
    for why the complementary 119s at the START of the window makes that false.
    """
    base = wdog.SKIP_LOG_INTERVAL_SECS * 1000.0
    return base - wdog.STALENESS_GRACE_SECS + 1.0


def test_staleness_pass_emits_head_start_skip_line_at_least_once_per_head_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The FLEET head-start skip line is emitted at least once per head start.

    REGRESSION PIN (review of task 4754). A head start is exactly
    STALENESS_GRACE_SECS (1800s) long and SKIP_LOG_INTERVAL_SECS is also
    1800s, which invites the reading that a window containing exactly ONE
    bucket boundary can be journal-silent: put that boundary 1s before the
    window closes (_boundary_late_head_start_window_start) and only ~1s of its
    120s logging slot lies inside the head start.

    That reading is wrong, and this test is the pin for WHY: when the window
    length EQUALS the bucket period, a boundary landing d seconds before the
    close leaves the PREVIOUS bucket's slot covering the first (120-d) seconds
    of the same window. Measured at this phase: 1s of trailing slot plus 119s
    of leading slot — the coverage inside the window is always exactly 120s,
    merely split across its two ends. So the line is emitted exactly twice per
    head start at the 60s tick cadence, for every combination of window phase
    and timer phase (test_head_start_skip_log_bucket_covers_every_window_phase
    below scans them).

    Operationally this is the one ~30-minute period per min-interval window in
    which the backstop is deliberately silent, so an operator asking "why
    didn't the backstop fire?" is asking about exactly this window: it must
    leave evidence in the journal. The paired suppression case — the line must
    stay THROTTLED, not unthrottled — is
    test_staleness_pass_suppresses_head_start_skip_log_outside_log_bucket
    above.
    """
    wdog = _load_watchdog()
    window_start = _boundary_late_head_start_window_start(wdog)

    # tick_phase 30 puts the timer grid deliberately out of step with both the
    # window and the bucket, so a pass here cannot come from a lucky alignment.
    emitted = _count_head_start_skip_lines(
        wdog,
        monkeypatch,
        pass_fn_name="staleness_pass",
        window_start=window_start,
        tick_phase=30.0,
    )

    assert emitted >= 1, (
        "the fleet head-start skip line must be emitted at least once during a "
        f"{wdog.STALENESS_GRACE_SECS}s head start, even when the bucket boundary "
        "lands 1s before the window closes; got zero — the whole window would be "
        "silent in the journal"
    )
    # ...and still throttled: the window is 30 ticks long at the 60s cadence.
    assert emitted <= 4, (
        f"the fleet head-start skip line must stay throttled; {emitted} lines "
        f"per {wdog.STALENESS_GRACE_SECS}s head start is approaching unthrottled"
    )


def test_head_start_skip_log_bucket_covers_every_window_phase(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ARITHMETIC pin: NO (window phase, timer phase) pair yields a silent head start.

    Generalizes the two behavioural tests (fleet above, fm below) from one
    adversarial phase to the whole phase space, so a later edit to
    SKIP_LOG_INTERVAL_SECS, STALENESS_GRACE_SECS or the 120s slot that would
    make some head start journal-silent fails here naming the exact phase,
    rather than being discovered by an operator finding no evidence of a
    window in which the backstop deliberately did nothing.

    The guarantee currently rests on THREE relations, any of which a future
    edit could break: the slot (120s) is at least twice the tick cadence; the
    bucket period is a whole multiple of that cadence; and the window length
    is a whole multiple of the bucket period (here exactly one), so the
    coverage lost off the window's end wraps back onto its start. Both tiers
    share all three constants, so one pin covers both.
    """
    wdog = _load_watchdog()
    period = wdog.SKIP_LOG_INTERVAL_SECS
    grace = wdog.STALENESS_GRACE_SECS
    tick = _WATCHDOG_TICK_SECS

    # MEASURE the slot width off the real pass instead of restating the source
    # literal, so this scan cannot keep passing against a stale assumption if
    # that literal is ever changed.
    slot = 120
    boundary = period * 1000.0
    assert _head_start_skip_line_emitted_at(wdog, monkeypatch, boundary + slot - 1), (
        f"expected the skip line {slot - 1}s into a bucket; the logging slot is "
        f"narrower than the {slot}s this scan assumes"
    )
    assert not _head_start_skip_line_emitted_at(wdog, monkeypatch, boundary + slot), (
        f"expected no skip line {slot}s into a bucket; the logging slot is wider "
        f"than the {slot}s this scan assumes"
    )

    for window_phase in range(period):  # window start, mod the bucket period
        for tick_phase in range(tick):  # systemd timer grid, mod the cadence
            first = window_phase + tick_phase
            logging_ticks = [
                t
                for t in range(first, window_phase + grace, tick)
                if t % period < slot
            ]
            assert logging_ticks, (
                f"a head start opening at phase {window_phase} (mod {period}) with "
                f"timer phase {tick_phase} would emit the skip line ZERO times "
                f"across its {grace}s: no tick lands in a logging slot"
            )


def test_staleness_pass_proceeds_when_fleet_deploy_gate_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """staleness_pass proceeds to its existing detection path when the
    fleet-deploy gate is open (disabled, or the clock is absent/elapsed):
    _enumerate_running_units must still be consulted.
    """
    wdog = _load_watchdog()
    enumerated: list[str] = []

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace

    def fake_enumerate():
        enumerated.append("called")
        return []

    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "_enumerate_running_units", fake_enumerate)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert enumerated == ["called"], (
        "staleness_pass must still reach enumeration when the fleet-deploy gate is open"
    )


def test_staleness_head_start_anchored_on_fleet_min_interval_expiry_real_clock_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """ACCEPTANCE (task 4754, FLEET tier): the head start is measured from
    min-interval EXPIRY, not from the newest watched commit — driven through a
    REAL on-disk fleet-deploy clock file.

    Neither _within_fleet_deploy_min_interval nor
    _within_fleet_staleness_head_start is monkeypatched here: both gates must
    evaluate the real _read_last_fleet_deploy_epoch() file read, which is what
    makes this an anchor test rather than a restatement of a stub. Uses the
    _fleet_fake_run harness defined below (resolved at call time) exactly as
    test_boundary1_staleness_inside_window_real_clock_file does.

    The newest watched commit is pinned SIX HOURS old, so the RETAINED
    commit-age grace is wide open in both halves and only the new anchor can
    decide the outcome. "now" is pinned to a SKIP_LOG_INTERVAL_SECS bucket
    boundary so the skip line is guaranteed and cannot flake on the throttle
    (the same trick test_boundary1_staleness_inside_window_real_clock_file
    uses); the mid-bucket suppression half lives in
    test_staleness_pass_suppresses_head_start_skip_log_outside_log_bucket.

    Half (a) is the KNOWN-RED half before this task lands: today the
    min-interval has expired and the commit is hours old, so every gate is
    open and the pass delegates a fleet redeploy the instant the 8h window
    opens — beating the polite event-driven coordinator by poll cadence. Half
    (b) passes today and is the non-regression half: once the head start has
    genuinely elapsed the backstop must still act.
    """
    wdog = _load_watchdog()

    now = wdog.SKIP_LOG_INTERVAL_SECS * 1000.0
    commit_epoch = int(now) - 6 * 3600  # HOURS old: the commit-age grace is wide open
    unit = "orchestrator-know-live.service"

    def run_pass_with_clock_age(age_secs: float) -> tuple[list[list[str]], list[str]]:
        """Drive staleness_pass with the fleet clock stamped *age_secs* ago."""
        clock_file = tmp_path / f"clock_{int(age_secs)}.json"
        clock_file.write_text(
            json.dumps({"ts": now - age_secs, "iso": "2026-08-26T00:00:00+00:00"})
        )
        monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
        monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())

        recorded_calls: list[list[str]] = []
        log_messages: list[str] = []
        fake_run = _fleet_fake_run(
            units=[unit],
            commit_epoch=commit_epoch,
            start_epochs={unit: commit_epoch - 100},  # genuinely stale
            recorded_calls=recorded_calls,
            log_messages=log_messages,
        )
        monkeypatch.setattr(subprocess, "run", fake_run)
        monkeypatch.setattr(wdog.time, "time", lambda: now)
        monkeypatch.setattr(
            wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW
        )

        wdog.staleness_pass()
        return recorded_calls, log_messages

    # --- (a) 300s past min-interval expiry: inside the head start, hold off.
    inside_calls, inside_logs = run_pass_with_clock_age(
        wdog.ORCH_RESTART_MIN_INTERVAL_SECS + 300
    )

    assert not any(c[0] == "systemd-run" for c in inside_calls), (
        f"must not delegate a fleet redeploy 300s after the min-interval window "
        f"opened — the coordinator's {wdog.STALENESS_GRACE_SECS}s head start is "
        f"still running; got {inside_calls}"
    )
    assert not any(
        c[:3] == ["systemctl", "--user", "list-units"] for c in inside_calls
    ), f"the head-start gate must return before enumeration; got {inside_calls}"
    _assert_zero_mutating_calls(inside_calls)
    assert any(
        "skip" in m and str(wdog.STALENESS_GRACE_SECS) in m for m in inside_logs
    ), f"Expected a skip log line naming the head start: {inside_logs}"

    # --- (b) head start elapsed: the backstop is released and must act.
    past_calls, _past_logs = run_pass_with_clock_age(
        wdog.ORCH_RESTART_MIN_INTERVAL_SECS + wdog.STALENESS_GRACE_SECS + 60
    )

    delegate_calls = [c for c in past_calls if c[0] == "systemd-run"]
    assert len(delegate_calls) == 1, (
        f"once the head start has elapsed the backstop must delegate exactly one "
        f"fleet redeploy for the stale {unit}; got {delegate_calls}"
    )


@pytest.mark.parametrize("clock_state", ["absent", "corrupt"])
def test_staleness_pass_head_start_fails_open_on_unreadable_fleet_clock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, clock_state: str
) -> None:
    """ACCEPTANCE (task 4754): a missing/corrupt fleet clock still lets the
    backstop act — the head start must fail OPEN.

    This is the regression pin for the direction the task names as its main
    risk. A fail-CLOSED head start plus an unreadable clock would silence the
    fleet staleness backstop PERMANENTLY and INVISIBLY: with no readable
    stamp there is no window-open instant, so a gate that answered "still
    inside the head start" would answer that on every tick forever. That is
    the exact direction scripts/_watchdog_state.py::within_min_interval
    documents itself as failing away from, and routing the new gate through it
    is what makes this true by construction rather than by re-derivation.

    Drives the WHOLE pass with neither clock gate monkeypatched, so both the
    min-interval gate and the head-start gate evaluate the real (failing) file
    read. A later "tighten the gate" edit that inverts either fail direction
    breaks this test.
    """
    wdog = _load_watchdog()

    clock_file = tmp_path / "unreadable.json"
    if clock_state == "corrupt":
        clock_file.write_text("{not-json")
    # "absent": deliberately never created.
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))

    now = wdog.SKIP_LOG_INTERVAL_SECS * 1000.0
    commit_epoch = int(now) - 6 * 3600  # hours old: the commit-age grace is wide open
    unit = "orchestrator-know-live.service"

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs={unit: commit_epoch - 100},  # genuinely stale
        recorded_calls=recorded_calls,
        log_messages=log_messages,
    )
    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    delegate_calls = [c for c in recorded_calls if c[0] == "systemd-run"]
    assert len(delegate_calls) == 1, (
        f"an {clock_state} fleet clock must not silence the staleness backstop — "
        f"expected exactly one delegation, got {delegate_calls}"
    )


def test_main_liveness_unaffected_by_fleet_deploy_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """I5: the fleet-deploy clock gate must never affect main()'s liveness restarts.

    main() still restarts a port-down unit via restart_unit even when
    _within_fleet_deploy_min_interval() would report True (inside the 8h
    fleet-deploy window) — liveness is not deploy-clock-gated and
    non-stamping; brokenness is not a scheduled deploy.
    """
    wdog = _load_watchdog()
    restarted: list[str] = []

    monkeypatch.setattr(wdog, "_within_fleet_deploy_min_interval", lambda: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port != 8102)  # df probe fails
    # The other 6 units' ports read up, so main() also consults ActiveState
    # for them (module docstring) — stub 'active' so this test never touches
    # real systemd.
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == ["orchestrator-dark-factory.service"], (
        f"main() must still restart a port-down unit even when the fleet-deploy "
        f"clock gate is engaged; got {restarted}"
    )


# ---------------------------------------------------------------------------
# staleness_pass END-TO-END tests (δ task 2027, scenarios 1-4)
#
# α's staleness_pass tests above stub every helper function directly
# (_enumerate_running_units, is_unit_enabled, _unit_start_elapsed_secs,
# _newest_watched_commit_epoch, _unit_start_epoch, restart_unit). These tests
# drive staleness_pass() through the REAL helpers against a single injected
# fake subprocess.run — extending the report()-tests' argv-shape-dispatch
# pattern (below) with is-enabled, the monotonic elapsed-secs show call,
# restart_unit's stop/reset-failed/start sequence, and systemd-cat (log()) —
# with wdog.time.time and wdog.time.clock_gettime controlled. This is the
# strictly-higher integration level the δ gate calls for: it validates that
# the real helpers' parsing composes correctly with staleness_pass's decision
# logic, not just that the decision logic is correct given pre-decided inputs.
# ---------------------------------------------------------------------------

# Fixed CLOCK_MONOTONIC "now" used by _fleet_fake_run below to realize a
# desired per-unit elapsed-secs via the paired ExecMainStartTimestampMonotonic
# value — callers must monkeypatch wdog.time.clock_gettime to this constant.
_E2E_CLOCK_MONOTONIC_NOW = 1_000_000.0


def _fleet_fake_run(
    *,
    units: list[str],
    commit_epoch: int,
    start_epochs: dict[str, int],
    recorded_calls: list[list[str]],
    log_messages: list[str],
    enabled: dict[str, bool] | None = None,
    elapsed_secs: dict[str, float] | None = None,
):
    """Build a fake subprocess.run for staleness_pass() end-to-end tests.

    Dispatches on argv shape (extends the report()-tests' dispatcher below
    with the mutating/log calls staleness_pass can also issue): list-units /
    is-enabled / the two distinct ``systemctl show`` calls (monotonic
    elapsed-secs, realtime start epoch) / git log / restart_unit's
    stop-reset-failed-start sequence (used only by main(), retained here for
    any test that also exercises liveness) / the systemd-run fleet-restart
    delegation (task 2396) / systemd-cat (log()). Unhandled argv shapes fail
    the test outright rather than returning a default result, so a change to
    the real helpers' argv is caught here instead of silently driving
    staleness_pass() off a wrong assumption.

    ``enabled`` defaults every unit to enabled (True); ``elapsed_secs``
    defaults every unit to 300.0s (past STARTUP_GRACE_SECS=120).
    """
    enabled = {} if enabled is None else enabled
    elapsed_secs = {} if elapsed_secs is None else elapsed_secs

    def fake_run(cmd, **kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in units)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "is-enabled"]:
            unit = cmd[-1]
            rc = 0 if enabled.get(unit, True) else 1
            return subprocess.CompletedProcess(cmd, rc, stdout="", stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"] and (
            "ExecMainStartTimestampMonotonic" in cmd
        ):
            unit = cmd[3]
            secs = elapsed_secs.get(unit, 300.0)
            start_mono_us = int((_E2E_CLOCK_MONOTONIC_NOW - secs) * 1_000_000)
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=f"ExecMainStartTimestampMonotonic={start_mono_us}\n",
                stderr="",
            )
        if cmd[:3] == ["systemctl", "--user", "show"] and "--timestamp=unix" in cmd:
            unit = cmd[3]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epochs[unit]}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        if cmd[:3] in (
            ["systemctl", "--user", "stop"],
            ["systemctl", "--user", "reset-failed"],
            ["systemctl", "--user", "start"],
        ):
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[0] == "systemd-run":
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        if cmd[0] == "systemd-cat":
            log_messages.append(str(kwargs.get("input", "")))
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside staleness_pass() e2e: {cmd}")

    return fake_run


def test_staleness_pass_e2e_restarts_stale_unit_then_converges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 1 (I6): end-to-end, staleness_pass() delegates a fleet restart
    for a unit whose real start epoch predates the newest watched commit,
    logs a WARNING naming it, and self-clears on the very next pass once the
    unit reads fresh again.

    Unlike test_staleness_pass_core (which stubs every helper), this drives
    _enumerate_running_units, is_unit_enabled, _unit_start_elapsed_secs,
    _newest_watched_commit_epoch, and _unit_start_epoch all through ONE
    injected fake subprocess.run — the integration level above α's
    helper-stubbed unit test. The delegated systemd-run call itself is also
    driven through the same fake (task 2396 step-11), rather than stubbing
    _delegate_fleet_restart, so this test additionally pins the real argv
    _delegate_fleet_restart builds.
    """
    wdog = _load_watchdog()

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace

    unit = "orchestrator-know-live.service"
    start_epochs = {unit: commit_epoch - 100}  # started before the commit -> stale

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs=start_epochs,
        recorded_calls=recorded_calls,
        log_messages=log_messages,
    )

    monkeypatch.setattr(subprocess, "run", fake_run)
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    delegate_calls = [c for c in recorded_calls if c[0] == "systemd-run"]
    assert len(delegate_calls) == 1, (
        f"Expected exactly one systemd-run delegation for {unit}; got {delegate_calls}"
    )
    argv = delegate_calls[0]
    assert any(a.endswith("scripts/restart-all-orchestrators.sh") for a in argv), (
        f"Delegated systemd-run argv must invoke restart-all-orchestrators.sh: {argv}"
    )
    assert "--drain" in argv, f"Delegated systemd-run argv must pass --drain: {argv}"
    assert any(("WARNING" in m and unit in m) for m in log_messages), (
        f"Expected a WARNING log line naming {unit}: {log_messages}"
    )

    # --- I6 convergence: a real restart would refresh the unit's start
    # epoch, so flip it to newer-than-commit and run staleness_pass() again —
    # no further delegation must be issued (stateless self-clear).
    recorded_calls.clear()
    start_epochs[unit] = commit_epoch + 50

    wdog.staleness_pass()

    delegate_calls_2 = [c for c in recorded_calls if c[0] == "systemd-run"]
    assert delegate_calls_2 == [], (
        f"staleness_pass must self-clear once {unit} reads fresh; got {delegate_calls_2}"
    )


def test_staleness_pass_e2e_commit_grace_suppresses_all_restarts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Scenario 2 (I5, end-to-end): a commit younger than STALENESS_GRACE_SECS
    performs zero mutating systemctl calls and never even enumerates units,
    even though the running unit's real start epoch predates the commit.
    """
    wdog = _load_watchdog()

    now = 2_000_000_000.0
    commit_epoch = int(now) - 300  # younger than STALENESS_GRACE_SECS=1800

    unit = "orchestrator-know-live.service"
    start_epochs = {unit: commit_epoch - 100}  # would be stale but for the grace gate

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs=start_epochs,
        recorded_calls=recorded_calls,
        log_messages=log_messages,
    )

    monkeypatch.setattr(subprocess, "run", fake_run)
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    assert not any(c[:3] == ["systemctl", "--user", "list-units"] for c in recorded_calls), (
        f"commit-grace gate must return before enumerating units; got {recorded_calls}"
    )
    _assert_zero_mutating_calls(recorded_calls)


def test_staleness_pass_e2e_fresh_unit_not_restarted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scenario 3 (I5, end-to-end): a unit whose real start epoch is newer than
    the newest watched commit performs zero mutating systemctl calls and zero
    fleet-restart delegations.
    """
    wdog = _load_watchdog()

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace

    unit = "orchestrator-know-live.service"
    start_epochs = {unit: commit_epoch + 100}  # fresh: started after the commit

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs=start_epochs,
        recorded_calls=recorded_calls,
        log_messages=log_messages,
    )

    monkeypatch.setattr(subprocess, "run", fake_run)
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    assert recorded_calls, "fresh-unit scenario must still drive real subprocess calls"
    _assert_zero_mutating_calls(recorded_calls)
    assert not any(c[0] == "systemd-run" for c in recorded_calls), (
        f"A fresh unit must not trigger a fleet-restart delegation; got {recorded_calls}"
    )


def test_staleness_pass_e2e_disabled_unit_not_restarted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scenario 4 (I5, end-to-end): a disabled unit that is otherwise
    stale-beyond-grace performs zero mutating systemctl calls and zero
    fleet-restart delegations — operator intent (is-enabled) is respected
    before the staleness comparison ever runs against that unit.
    """
    wdog = _load_watchdog()

    now = 2_000_000_000.0
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace

    unit = "orchestrator-know-live.service"
    start_epochs = {unit: commit_epoch - 100}  # stale-beyond-grace, but for is-enabled

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs=start_epochs,
        recorded_calls=recorded_calls,
        log_messages=log_messages,
        enabled={unit: False},
    )

    monkeypatch.setattr(subprocess, "run", fake_run)
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    _assert_zero_mutating_calls(recorded_calls)
    assert not any(c[0] == "systemd-run" for c in recorded_calls), (
        f"A disabled unit must not trigger a fleet-restart delegation; got {recorded_calls}"
    )

    # Positive confirmation that the DISABLED gate — not empty enumeration or
    # an early commit-grace return — is what suppressed the restart: an
    # is-enabled call must have been recorded for the unit, ...
    is_enabled_calls = [
        c
        for c in recorded_calls
        if c[:3] == ["systemctl", "--user", "is-enabled"] and c[-1] == unit
    ]
    assert is_enabled_calls, (
        f"Expected an is-enabled call recorded for {unit}, proving the disabled "
        f"gate actually evaluated this unit; recorded calls: {recorded_calls}"
    )
    # ...and no staleness-comparison show call (monotonic elapsed or realtime
    # start epoch) may have been made against it, proving is-enabled=False
    # short-circuited BEFORE the staleness comparison ever ran.
    staleness_show_calls = [
        c
        for c in recorded_calls
        if c[:3] == ["systemctl", "--user", "show"]
        and c[3] == unit
        and {"ExecMainStartTimestampMonotonic", "ExecMainStartTimestamp"} & set(c)
    ]
    assert staleness_show_calls == [], (
        f"is-enabled=False must short-circuit before any staleness-comparison "
        f"show call for {unit}; got {staleness_show_calls}"
    )


def _assert_zero_mutating_calls(recorded_calls: list[list[str]]) -> None:
    """Assert no recorded argv contains a mutating systemctl verb.

    Mirrors test_report_mixed_fleet_returns_1_and_lists_all_units's
    mutating-verbs check (report()'s I7 read-only guarantee) — reused here
    for staleness_pass()'s restraint gates (I5).
    """
    mutating_verbs = {"stop", "start", "restart", "reset-failed"}
    for call in recorded_calls:
        for token in call:
            assert token not in mutating_verbs, (
                f"staleness_pass() must perform zero mutating systemctl calls in this "
                f"restraint scenario; saw {call}"
            )


# ---------------------------------------------------------------------------
# report() tests
# ---------------------------------------------------------------------------


def test_report_mixed_fleet_returns_1_and_lists_all_units(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """report() lists every unit with a verdict, returns 1 if any is stale, mutates nothing (I7).

    Drives report() through its REAL helpers (_enumerate_running_units,
    _newest_watched_commit_epoch, _unit_start_epoch) against a single faked
    subprocess.run, dispatching on argv shape the same way the probe_port
    tests do. This way recorded_calls captures the actual systemctl/git argv
    report() drives, so the "zero mutating calls" assertion below is
    meaningful — a prior version of this test monkeypatched all three
    helpers directly, so subprocess.run was never invoked inside report()
    and that assertion passed vacuously (recorded_calls was always empty).
    restart_unit is also monkeypatched to fail the test outright if called,
    as a direct belt-and-suspenders check.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    units = [f"orchestrator-unit{i}.service" for i in range(6)]
    # unit0 is stale; the rest are fresh.
    start_epochs = {units[0]: commit_epoch - 100}
    for u in units[1:]:
        start_epochs[u] = commit_epoch + 100

    recorded_calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in units)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            unit = cmd[3]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epochs[unit]}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(
        wdog, "restart_unit", lambda u: pytest.fail(f"report() must never restart {u}")
    )

    exit_code = wdog.report()

    assert exit_code == 1, "report() must return 1 when any unit is stale"

    captured = capsys.readouterr()
    for u in units:
        assert u in captured.out, f"report() output must list {u}: {captured.out}"
    assert "stale" in captured.out
    assert "fresh" in captured.out

    assert recorded_calls, (
        "report() must have driven subprocess.run through its real helpers "
        "for this assertion to mean anything"
    )
    mutating_verbs = {"stop", "start", "restart", "reset-failed"}
    for call in recorded_calls:
        for token in call:
            assert token not in mutating_verbs, (
                f"report() must perform zero mutating systemctl calls; saw {call}"
            )


def test_report_all_fresh_returns_0(monkeypatch: pytest.MonkeyPatch) -> None:
    """report() returns 0 when every unit is fresh."""
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    units = [f"orchestrator-unit{i}.service" for i in range(6)]
    start_epochs = {u: commit_epoch + 100 for u in units}

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
    )
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: list(units))
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda u: start_epochs[u])

    assert wdog.report() == 0


def test_report_unknown_verdict_does_not_force_exit_1(monkeypatch: pytest.MonkeyPatch) -> None:
    """report() returns 0 when verdicts are 'unknown' (undeterminable), not forced to 1.

    An 'unknown' verdict (either epoch undeterminable) must not be treated as
    a failure signal — only a confirmed-stale unit should force exit 1.
    """
    wdog = _load_watchdog()
    units = ["orchestrator-x.service"]

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
    )
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: list(units))
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: None)  # undeterminable
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda u: 12345)

    assert wdog.report() == 0


def test_report_includes_deploy_age_column(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """report() gains a DEPLOY-AGE column: the fleet-wide age since the
    shared fleet-deploy clock (task 2396 β), rendered in hours to one
    decimal and repeated on every row — like the existing NEWEST WATCHED
    COMMIT column. Pre-existing UNIT/START/NEWEST WATCHED COMMIT/VERDICT
    columns must still be present. Fails today: report() has no DEPLOY-AGE
    column yet.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    unit = "orchestrator-unit0.service"
    start_epoch = commit_epoch + 100  # fresh

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"{unit} loaded active running desc\n", stderr=""
            )
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epoch}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)

    now = 2_000_000_000.0
    clock_file = tmp_path / "clock.json"
    clock_file.write_text(
        f'{{"ts": {now - 3 * 3600}, "iso": "2026-07-15T21:00:00+00:00"}}'
    )
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
    monkeypatch.setattr(wdog.time, "time", lambda: now)

    wdog.report()

    captured = capsys.readouterr()
    header_line = next(line for line in captured.out.splitlines() if line.startswith("UNIT"))
    for col in ("UNIT", "START", "NEWEST WATCHED COMMIT", "VERDICT", "DEPLOY-AGE"):
        assert col in header_line, f"expected column {col!r} in header: {header_line!r}"

    unit_line = next(line for line in captured.out.splitlines() if line.startswith(unit))
    assert "3.0h" in unit_line, f"expected DEPLOY-AGE ~3.0h in row: {unit_line!r}"


def test_report_deploy_age_unknown_when_clock_absent(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """DEPLOY-AGE renders 'unknown' when the shared fleet-deploy clock file
    is absent (no fleet deploy has ever verified fresh, or a fresh checkout
    with no data/ yet) — mirrors _read_last_fleet_deploy_epoch's fail-open
    contract. Fails today: report() has no DEPLOY-AGE column yet.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    unit = "orchestrator-unit0.service"
    start_epoch = commit_epoch + 100  # fresh

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"{unit} loaded active running desc\n", stderr=""
            )
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epoch}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "absent.json"))
    monkeypatch.setattr(wdog.time, "time", lambda: 2_000_000_000.0)

    wdog.report()

    captured = capsys.readouterr()
    unit_line = next(line for line in captured.out.splitlines() if line.startswith(unit))
    assert "unknown" in unit_line, f"expected DEPLOY-AGE 'unknown' in row: {unit_line!r}"


def test_report_includes_merge_idle_and_would_defer_columns(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """report() gains MERGE-IDLE (idle/busy/stale/absent, matching
    drain_check.classify exactly) and WOULD-DEFER (yes iff MERGE-IDLE is
    'busy') columns, populated from real per-unit heartbeat files under a
    tmp ORCH_FLEET_DIR. Fails today: report() has neither column yet.

    All four units share the same start/commit relationship (fresh) so the
    pre-existing VERDICT column can't be confused with the new MERGE-IDLE
    values in this assertion; row values are extracted positionally
    (the last four whitespace-separated tokens are VERDICT, DEPLOY-AGE,
    MERGE-IDLE, WOULD-DEFER, in that order) so the START/NEWEST WATCHED
    COMMIT timestamp columns' embedded spaces can't misalign a naive split.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    now = 2_000_000_000.0
    # unit->(merge_idle, ts_epoch) heartbeat fixture, or None for "no file".
    # SYNTHETIC names (task 4890): these four feed a local _write_heartbeat
    # closure, so they name FILES. synthetic_unit(...) still matches the real
    # `orchestrator-*.service` glob the script enumerates with, so the fake
    # list-units stdout below stays faithful.
    units = [
        synthetic_unit("alpha"),  # idle: fresh + merge_idle=True
        synthetic_unit("bravo"),  # busy: fresh + merge_idle=False
        synthetic_unit("charlie"),  # stale: ts_epoch far outside the fresh window
        synthetic_unit("delta"),  # absent: no heartbeat file at all
    ]
    start_epochs = {u: commit_epoch + 100 for u in units}  # all fresh vs. commit

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in units)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            unit = cmd[3]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epochs[unit]}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    # Keep DEPLOY-AGE deterministically 'unknown' — irrelevant to this test.
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "absent_clock.json"))

    fleet_dir = tmp_path / "fleet"
    fleet_dir.mkdir()
    monkeypatch.setenv("ORCH_FLEET_DIR", str(fleet_dir))

    def _write_heartbeat(unit: str, *, merge_idle: bool, ts_epoch: float) -> None:
        (fleet_dir / f"{unit}.json").write_text(
            json.dumps(
                {
                    "unit": unit,
                    "merge_idle": merge_idle,
                    "depth": 0,
                    "queue_empty": merge_idle,
                    "ts_epoch": ts_epoch,
                }
            )
        )

    _write_heartbeat(units[0], merge_idle=True, ts_epoch=now - 10)
    _write_heartbeat(units[1], merge_idle=False, ts_epoch=now - 10)
    _write_heartbeat(units[2], merge_idle=True, ts_epoch=now - 100_000)
    # units[3] ("delta"/absent): deliberately no heartbeat file written.

    wdog.report()

    captured = capsys.readouterr()
    header_line = next(line for line in captured.out.splitlines() if line.startswith("UNIT"))
    assert "MERGE-IDLE" in header_line, f"expected MERGE-IDLE in header: {header_line!r}"
    assert "WOULD-DEFER" in header_line, f"expected WOULD-DEFER in header: {header_line!r}"

    expected_merge = {
        units[0]: "idle",
        units[1]: "busy",
        units[2]: "stale",
        units[3]: "absent",
    }
    expected_defer = {
        units[0]: "no",
        units[1]: "yes",
        units[2]: "no",
        units[3]: "no",
    }
    for unit in units:
        line = next(entry for entry in captured.out.splitlines() if entry.startswith(unit))
        tokens = line.split()
        _verdict_tok, _deploy_age_tok, merge_tok, defer_tok = tokens[-4:]
        assert merge_tok == expected_merge[unit], (
            f"{unit}: expected MERGE-IDLE={expected_merge[unit]!r}, got {merge_tok!r} "
            f"in line {line!r}"
        )
        assert defer_tok == expected_defer[unit], (
            f"{unit}: expected WOULD-DEFER={expected_defer[unit]!r}, got {defer_tok!r} "
            f"in line {line!r}"
        )


def _fleet_dir_unresolvable(monkeypatch: pytest.MonkeyPatch) -> None:
    def _no_checkout() -> pathlib.Path:
        raise CheckoutRootError("simulated: no main checkout to resolve the fleet dir under")

    monkeypatch.delenv(fleet_coordination.HEARTBEAT_DIR.env_var, raising=False)
    monkeypatch.setattr(fleet_coordination, "fleet_home", _no_checkout)


def _drain_check_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    import drain_check

    def _boom(*_args, **_kwargs):
        raise RuntimeError("simulated: drain_check.heartbeat_path failed")

    monkeypatch.setattr(drain_check, "heartbeat_path", _boom)


@pytest.mark.parametrize(
    "arm_failure",
    [_fleet_dir_unresolvable, _drain_check_raises],
    ids=["fleet-dir-unresolvable", "drain-check-raises"],
)
def test_report_merge_idle_degrades_to_unknown_when_the_heartbeat_lookup_raises(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
    arm_failure: Callable[[pytest.MonkeyPatch], None],
) -> None:
    """_classify_unit_heartbeat's fail-soft branch (scripts/orchestrator-
    watchdog.py): when locating or reading the unit's heartbeat raises for any
    reason, report() must still complete rather than crash, render
    MERGE-IDLE='unknown' with WOULD-DEFER='no' for the affected row (never
    silently drop the row, never guess a verdict), and log a WARNING naming
    the swallowed exception -- honoring the loud-over-silent-degradation norm.

    Two failure points, one per case. fleet-dir-unresolvable is the real way
    resolving C1's HEARTBEAT_DIR fails: no ORCH_FLEET_DIR and no main checkout
    for shared.fleet_coordination.fleet_home to find. It would go red if a
    refactor moved that resolution out of the try, e.g. to resolve once per
    report() run. drain-check-raises fails inside the lazily imported
    drain_check instead.

    Regression lock for the except-block in _classify_unit_heartbeat, which
    the four real-heartbeat-file cases above (idle/busy/stale/absent) never
    exercise -- a future refactor that turned the swallow into a crash, or
    that dropped the WARNING, would otherwise pass CI.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    now = 2_000_000_000.0
    unit = "orchestrator-foxtrot.service"
    start_epoch = commit_epoch + 100  # fresh vs. commit -- irrelevant to this test

    def fake_run(cmd, **kwargs):
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"{unit} loaded active running desc\n", stderr=""
            )
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epoch}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "absent_clock.json"))
    arm_failure(monkeypatch)

    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    exit_code = wdog.report()

    assert exit_code == 0
    captured = capsys.readouterr()
    line = next(entry for entry in captured.out.splitlines() if entry.startswith(unit))
    tokens = line.split()
    _verdict_tok, _deploy_age_tok, merge_tok, defer_tok = tokens[-4:]
    assert merge_tok == "unknown", (
        f"expected MERGE-IDLE='unknown' when the heartbeat lookup raises, got {merge_tok!r} "
        f"in line {line!r}"
    )
    assert defer_tok == "no", (
        f"expected WOULD-DEFER='no' when MERGE-IDLE is unknown, got {defer_tok!r} "
        f"in line {line!r}"
    )
    assert any(
        "WARNING" in msg and "_classify_unit_heartbeat" in msg for msg in logged
    ), f"expected a WARNING naming _classify_unit_heartbeat's swallowed exception, got {logged!r}"


def test_report_extended_columns_stay_read_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """I8 guard: report(), now populating DEPLOY-AGE/MERGE-IDLE/WOULD-DEFER,
    still performs zero mutating systemctl calls and never writes the shared
    fleet-deploy clock file.

    Pre-seeds BOTH the clock file (with a sentinel payload, captured
    byte-for-byte) and a per-unit heartbeat under a tmp ORCH_FLEET_DIR — so
    the new columns are actually populated from real reads, not the
    trivially-true empty/absent path — before driving report() through its
    real helpers with a recording fake subprocess.run. Regression lock for
    the read-only contract, independent of the mixed-fleet acceptance test
    (scenario 9) added later.
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    now = 2_000_000_000.0
    unit = synthetic_unit("echo")  # SYNTHETIC: a heartbeat FILE is written for it
    start_epoch = commit_epoch + 100  # fresh

    recorded_calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"{unit} loaded active running desc\n", stderr=""
            )
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epoch}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(
        wdog, "restart_unit", lambda u: pytest.fail(f"report() must never restart {u}")
    )

    clock_file = tmp_path / "clock.json"
    clock_payload = '{"ts": 1783000000.0, "iso": "2026-07-16T00:00:00+00:00"}'
    clock_file.write_text(clock_payload)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))

    fleet_dir = tmp_path / "fleet"
    fleet_dir.mkdir()
    monkeypatch.setenv("ORCH_FLEET_DIR", str(fleet_dir))
    (fleet_dir / f"{unit}.json").write_text(
        json.dumps(
            {
                "unit": unit,
                "merge_idle": True,
                "depth": 0,
                "queue_empty": True,
                "ts_epoch": now - 10,
            }
        )
    )

    exit_code = wdog.report()

    assert exit_code == 0
    assert recorded_calls, "report() must have driven subprocess.run for this test to mean anything"
    _assert_zero_mutating_calls(recorded_calls)
    assert clock_file.read_text() == clock_payload, (
        "report() must never write the shared fleet-deploy clock file"
    )


# ---------------------------------------------------------------------------
# RESTARTS column (task 8270)
#
# NRestarts/Result per running unit, one whitespace-free token immediately
# left of VERDICT, so the whitespace-positional readers above keep their
# indices (tokens[-4:] is still VERDICT/DEPLOY-AGE/MERGE-IDLE/WOULD-DEFER).
# ---------------------------------------------------------------------------


def test_report_restarts_column_sits_left_of_verdict_and_stays_read_only(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    wdog = _load_watchdog()
    commit_epoch = 1_800_000_000
    looping = synthetic_unit("restarts-looping")
    stuck = synthetic_unit("restarts-stuck")
    unreadable = synthetic_unit("restarts-unreadable")
    restart_answers = {
        looping: "Result=success\nNRestarts=3\n",
        stuck: "Result=start-limit-hit\nNRestarts=10\n",
    }
    recorded_calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(
                f"{u} loaded active running desc\n" for u in (looping, stuck, unreadable)
            )
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"] and _RESTARTS_PROP in cmd:
            unit = cmd[3]
            if unit not in restart_answers:
                return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="no such unit")
            return subprocess.CompletedProcess(cmd, 0, stdout=restart_answers[unit], stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{commit_epoch + 100}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    journal: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(journal))

    exit_code = wdog.report()

    assert exit_code == 0, "staleness alone decides the exit code"
    warnings = [line for line in journal if line.startswith("WARNING: ")]
    assert len(warnings) == 1 and unreadable in warnings[0] and "no such unit" in warnings[0], (
        f"the one unreadable NRestarts/Result probe journals one WARNING naming it: {journal}"
    )
    lines = capsys.readouterr().out.splitlines()
    header = next(line for line in lines if line.startswith("UNIT"))
    assert "RESTARTS" in header
    assert header.index("RESTARTS") < header.index("VERDICT")
    rows = {line.split()[0]: line.split() for line in lines if line.split()[:1]}
    expected = {looping: "3/success", stuck: "10/start-limit-hit", unreadable: "?/?"}
    for unit, restarts in expected.items():
        tokens = rows[unit]
        assert tokens[-4] == "fresh", tokens
        assert tokens[-5] == restarts, tokens
    systemctl_verbs = {c[2] for c in recorded_calls if c[:1] == ["systemctl"]}
    assert systemctl_verbs <= {"list-units", "show"}, systemctl_verbs


# ---------------------------------------------------------------------------
# _cli tests
# ---------------------------------------------------------------------------


TIMER_PASSES = ("main", "staleness_pass", "unit_parity_pass", "triage_watchdog_pass")


def _offline_recon_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    """--report's recon-busy line fetches fm's /health; fail that fetch in-process."""
    monkeypatch.setattr(urllib.request, "urlopen", offline_urlopen)


@pytest.mark.parametrize("report_rc", [0, 1])
def test_cli_report_prints_the_fm_section_and_keeps_the_fleet_exit_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], report_rc: int
) -> None:
    """--report runs the read-only rows only, and fm's raw-stale verdict does not move the exit code."""
    wdog = _load_watchdog()
    calls: list[str] = []
    monkeypatch.setattr(wdog, "report", lambda: calls.append("report") or report_rc)
    for name in TIMER_PASSES:
        monkeypatch.setattr(
            wdog, name, lambda *_a, name=name, **_k: pytest.fail(f"{name} must not run under --report")
        )
    parity_args: list[tuple[object, ...]] = []
    monkeypatch.setattr(wdog, "print_unit_parity", lambda *a: parity_args.append(a))
    monkeypatch.setattr(wdog, "print_triage_status", lambda *_: None)
    _offline_recon_busy(monkeypatch)
    host = _stale_fm_host()

    assert wdog._cli(["--report"], host=host) == report_rc

    out = capsys.readouterr().out.splitlines()
    assert calls == ["report"]
    (fm_line,) = [line for line in out if line.startswith("fused-memory: ")]
    assert fm_line.startswith(
        "fused-memory: fused-memory.service liveness (port 8002 + /alive): healthy | streak: none"
    )
    assert fm_line.endswith("staleness: stale")
    assert "fused-memory.service recon-busy: unknown" in out
    assert host.mutating_calls == 0
    assert parity_args == [(wdog.REPO_DIR, wdog.log)]


@pytest.mark.parametrize("argv", [[], ["--bogus"]])
def test_cli_timer_path_runs_liveness_then_staleness_then_the_observers(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    """main(), fm liveness, the fleet staleness pass, fm staleness, then parity and triage; never report()."""
    wdog = _load_watchdog()
    host = _stale_fm_host()
    host.commit_epoch = None
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, name=name, **_k: host.calls.append((name, ())))
    monkeypatch.setattr(wdog, "report", lambda: pytest.fail("report() must not run on the timer path"))

    assert wdog._cli(argv, host=host) == 0

    milestones = {*TIMER_PASSES, "http_status", "read_clock"}
    assert [name for name, _args in host.calls if name in milestones] == [
        "main",
        "http_status",
        "staleness_pass",
        "read_clock",
        "unit_parity_pass",
        "triage_watchdog_pass",
    ]


def test_cli_runs_the_fleet_staleness_and_the_observers_past_an_fm_state_read_that_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    host = _stale_fm_host()
    host.raising["read_state"] = OverflowError("int too large to convert to float")
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, name=name, **_k: host.calls.append((name, ())))

    assert wdog._cli([], host=host) == 0

    assert [name for name, _args in host.calls if name in TIMER_PASSES] == list(TIMER_PASSES)
    assert host.mutating_calls == 0
    assert len([line for line in host.lines if "int too large" in line]) == 2


def test_three_cli_ticks_with_the_fm_port_down_revive_it_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, **_k: None)
    host = _stale_fm_host()
    host.commit_epoch = None
    host.listening[wdog.FUSED_MEMORY_PORT] = False

    for _ in range(3):
        wdog._cli([], host=host)
        host.advance(60)

    assert host.systemd.revives == [("fused-memory.service", True, True)]
    assert host.systemd.registrations == []


def test_cli_defaults_to_sys_argv(monkeypatch: pytest.MonkeyPatch) -> None:
    """_cli() with no argv argument reads sys.argv[1:]."""
    wdog = _load_watchdog()
    calls: list[str] = []
    monkeypatch.setattr(wdog, "report", lambda: calls.append("report") or 0)
    monkeypatch.setattr(wdog.sys, "argv", ["orchestrator-watchdog.py", "--report"])
    monkeypatch.setattr(wdog, "print_unit_parity", lambda *_: None)
    monkeypatch.setattr(wdog, "print_triage_status", lambda *_: None)
    _offline_recon_busy(monkeypatch)

    assert wdog._cli(host=_stale_fm_host()) == 0
    assert calls == ["report"]


def test_watchdog_runs_as_a_directly_executed_script(tmp_path: pathlib.Path) -> None:
    """systemd's ExecStart runs the file directly, so its flat-sibling imports resolve from the script's own directory, which pytest's conftest insertion otherwise masks."""
    clock_file = tmp_path / "fm.json"
    env = {
        k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "PYTHONSAFEPATH")
    }
    env["FM_DEPLOY_CLOCK"] = str(clock_file)

    result = subprocess.run(
        [sys.executable, str(WATCHDOG_PATH), "--stamp-fm-deploy-clock"],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, f"direct execution failed: {result.stderr}"
    body = json.loads(clock_file.read_text())
    assert body[CLOCK_PROVENANCE_SOURCE_KEY] == "orchestrator-watchdog.py"


# ---------------------------------------------------------------------------
# Boundary-scenario acceptance gate (task 2399, ε of
# plans/orchestrator-fleet-redeploy-throughput-prd.md's §Boundary-test-sketch,
# scenarios 1-10). Ties invariants I1-I9 to end-to-end behavior across the
# now-landed α (fleet_heartbeat.py) / β (shared fleet-deploy clock) / γ
# (drain gate) / δ (coordinator fire-while-busy) work.
#
# NOT to be confused with the "staleness_pass END-TO-END tests (δ task 2027,
# scenarios 1-4)" block earlier in this file -- that numbering belongs to the
# OLDER, now-superseded plans/orchestrator-fleet-staleness-prd.md. Every test
# below is prefixed test_boundaryN_ (N = THIS PRD's own 1-10 numbering) to
# keep the two schemes unambiguous.
#
# Per-contract UNIT coverage already exists in the α/β/γ/δ suites (this
# module's own β-adjacent tests above, scripts/tests/test_restart_all_
# orchestrators.py, orchestrator/tests/test_fleet_staleness_composition.py,
# orchestrator/tests/test_merge_queue_restart_hook.py) -- this section adds
# the acceptance-level restatement the PRD calls for, not duplicate unit
# tests.
# ---------------------------------------------------------------------------


def test_boundary1_staleness_inside_window_real_clock_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Scenario 1 (I1) -- staleness inside the 8h window, via a REAL on-disk
    fleet-deploy clock file (not a monkeypatched _within_fleet_deploy_min_
    interval -- see test_staleness_pass_skips_when_within_fleet_deploy_min_
    interval above for that unit-level variant). Exercises the real
    _read_last_fleet_deploy_epoch() file-read + _within_fleet_deploy_min_
    interval() comparison end-to-end, with a would-be-stale unit present in
    the fleet, via the _fleet_fake_run harness.

    Asserts neither tier acts (zero mutating systemctl calls AND zero
    systemd-run fleet-restart delegation) and that a "skip: within
    fleet-deploy min-interval" journal line naming
    ORCH_RESTART_MIN_INTERVAL_SECS is logged -- "now" is pinned to a
    SKIP_LOG_INTERVAL_SECS bucket boundary so the skip line is guaranteed
    (not suppressed by the log-rate-limit throttle exercised by
    test_staleness_pass_suppresses_skip_log_outside_log_bucket above).
    """
    wdog = _load_watchdog()

    now = wdog.SKIP_LOG_INTERVAL_SECS * 1000.0
    clock_ts = now - 2 * 3600  # ~2h ago -- well inside the 259200s default window
    clock_file = tmp_path / "clock.json"
    clock_file.write_text(json.dumps({"ts": clock_ts, "iso": "2026-07-16T00:00:00+00:00"}))
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
    monkeypatch.setattr(wdog, "_due_module_removals", lambda: ())

    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100  # older than grace, if ever reached
    unit = "orchestrator-know-live.service"
    start_epochs = {unit: commit_epoch - 100}  # would-be-stale if the gate did not close first

    recorded_calls: list[list[str]] = []
    log_messages: list[str] = []
    fake_run = _fleet_fake_run(
        units=[unit],
        commit_epoch=commit_epoch,
        start_epochs=start_epochs,
        recorded_calls=recorded_calls,
        log_messages=log_messages,
    )

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog.time, "clock_gettime", lambda _clk_id: _E2E_CLOCK_MONOTONIC_NOW)

    wdog.staleness_pass()

    assert not any(c[:3] == ["systemctl", "--user", "list-units"] for c in recorded_calls), (
        f"the real fleet-deploy clock gate must close before enumeration; got {recorded_calls}"
    )
    _assert_zero_mutating_calls(recorded_calls)
    assert not any(c[0] == "systemd-run" for c in recorded_calls), (
        f"must not delegate a fleet restart while inside the real clock's "
        f"min-interval window; got {recorded_calls}"
    )
    assert any(
        "skip" in m and str(wdog.ORCH_RESTART_MIN_INTERVAL_SECS) in m for m in log_messages
    ), f"Expected a skip log line naming the fleet-deploy min-interval: {log_messages}"


# ---------------------------------------------------------------------------
# Boundary scenarios 2-6 (I1/I2/I3/I4/I6): drive the REAL
# scripts/restart-all-orchestrators.sh --drain via subprocess, against a
# local fake multi-unit `systemctl` on PATH + crafted heartbeats.
#
# Reimplements -- rather than imports across test directories, which isn't
# clean -- the proven harnesses in tests/scripts/test_restart_all_
# orchestrators.py (fake-binary-on-PATH + clock-stamp pattern) and
# scripts/tests/test_restart_all_orchestrators.py (multi-unit fake systemctl
# with per-unit state + the drain env-knob techniques: force-fire=0 for
# force, unknown-grace=0 for absent, a bounded subprocess timeout for defer).
# ---------------------------------------------------------------------------

RESTART_ALL_SCRIPT = REPO_ROOT / "scripts" / "restart-all-orchestrators.sh"

# Stateful fake `systemctl`: `list-units` reports every entry in
# running_units; `show -p FIELDS UNIT` and `restart UNIT` operate on
# state["units"][UNIT], keyed by a "scenario" ("fresh" advances MainPID/
# ActiveState/ActiveEnterTimestampMonotonic on restart, simulating a verified
# restart; "stale" -- the default -- never advances, simulating a restart
# that never came back up fresh; "delayed-fresh" (task 2967) reports stale
# for the first `fresh_after` post-restart `show` calls, then flips fresh --
# simulating a slow-draining unit that only verifies during the
# VERIFY_TIMEOUT grace re-probe, task 2961). Every call is recorded into
# state["calls"] for assertions. Verbatim reimplementation of
# scripts/tests/test_restart_all_orchestrators.py's FAKE_SYSTEMCTL_SRC.
_BOUNDARY_FAKE_SYSTEMCTL_SRC = '''#!/usr/bin/env python3
"""Fake multi-unit `systemctl` for ε's --drain boundary scenarios."""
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


def _boundary_make_fake_systemctl(base_dir, *, running_units, units=None):
    """Write a fake multi-unit `systemctl` into <base_dir>/bin/.

    Returns (bin_dir, state_path). parents=True/exist_ok=True so callers may
    pass a not-yet-created base_dir (e.g. a fresh sub-scenario directory).

    Every unit name handed in must be SYNTHETIC (task 3799). This is the
    PATH-shimming seam -- the point where a name starts being answerable by a
    fake that only shadows `systemctl` while its tmpdir lives -- so checking it
    here covers every caller, including the ones nobody has written yet, and
    cannot touch the in-process contract pins elsewhere in this file. See
    test_boundary_fake_systemctl_rejects_a_real_unit_name for the hazard.
    """
    assert_synthetic_units(
        [*running_units, *(units or {})],
        where="tests/scripts/test_orchestrator_watchdog.py::_boundary_make_fake_systemctl",
    )
    bin_dir = base_dir / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    fake = bin_dir / "systemctl"
    fake.write_text(_BOUNDARY_FAKE_SYSTEMCTL_SRC)
    fake.chmod(0o755)

    state_path = base_dir / "systemctl_state.json"
    state_path.write_text(json.dumps({
        "running_units": list(running_units),
        "units": units or {},
        "calls": [],
    }))
    return bin_dir, state_path


def _boundary_write_heartbeat(fleet_dir, unit, **overrides):
    """Write a heartbeat JSON matching fleet_heartbeat.py's on-disk contract.

    Every unit name handed in must be SYNTHETIC (task 3799, extended to this
    helper by task 4890). This is the heartbeat-WRITING seam -- the point where
    a name starts naming a FILE in whatever directory ORCH_FLEET_DIR currently
    resolves to -- so checking it here covers every caller, including the ones
    nobody has written yet, and cannot touch the in-process contract pins
    elsewhere in this file. Without it the live-fleet leak guard, which is keyed
    on the `orchestrator-fake` prefix, would report all-clear on a
    production-shaped heartbeat written into the live dir. See
    test_boundary_write_heartbeat_rejects_a_real_unit_name for the hazard.
    """
    assert_synthetic_units(
        [unit],
        where="tests/scripts/test_orchestrator_watchdog.py::_boundary_write_heartbeat",
    )
    fleet_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "unit": unit,
        "merge_idle": True,
        "depth": 0,
        "queue_empty": True,
        "ts_epoch": time.time(),
    }
    payload.update(overrides)
    (fleet_dir / f"{unit}.json").write_text(json.dumps(payload))


# _BOUNDARY_DRAIN_RUN_BASE_SECS: UNCHANGED from the literal 20 this default
# has always carried. Deliberately not raised -- the fix for task 4207 is to
# scale under contention, not to widen the idle path, and load_scaled_grace
# floors at its base so an unloaded run is byte-identical to before.
_BOUNDARY_DRAIN_RUN_BASE_SECS = 20

# _BOUNDARY_DRAIN_RUN_CAP_SECS: derived, not tuned -- same value and same
# reasoning as `tests/scripts/test_spawn_claude.py::_SPAWN_RUN_CAP_SECS`.
# This budget bounds ONE subprocess and never FEEDS a force-fire grace: boundary4
# uses it as its readiness deadline and does set a grace, but anchors that grace
# to the gate's defer line, not to this budget. So the only ceiling above it is
# pytest-timeout's --timeout=300 per-test axe that both test roots'
# test_command carries. 120 leaves >2x margin inside it.
#
# A subprocess wall-clock bound can afford a larger cap than a readiness
# wait: it is paid only when the child genuinely HANGS, since the happy path
# returns the instant the child exits. Against the 11.66s the flaking caller
# measured in isolation, 120 is ~10x.
_BOUNDARY_DRAIN_RUN_CAP_SECS = 120


def _boundary_drain_run_budget(base_secs: int = _BOUNDARY_DRAIN_RUN_BASE_SECS) -> int:
    """Load-scale the drain-script spawn's must-not-hang bound.

    Delegates entirely to `df_pytest_isolation::load_scaled_grace`, which
    floors at *base_secs*: an idle host returns 20 exactly, so this can only
    LENGTHEN the budget under contention and never shortens or slows an
    unloaded run. Pinned by
    `test_boundary_drain_run_budget_is_load_scaled_off_the_unchanged_base`.
    """
    return load_scaled_grace(base_secs, cap_secs=_BOUNDARY_DRAIN_RUN_CAP_SECS)


def _boundary_run_drain_script(
    bin_dir, state_path, fleet_dir, clock_file, *, env=None, timeout=None
):
    """Run the REAL restart-all-orchestrators.sh --drain with the fake
    systemctl prepended onto PATH.

    ``timeout=None`` (the default) resolves to `_boundary_drain_run_budget`:
    load-scaled and FLOORED at 20, so an unloaded run is unchanged. An
    explicit ``timeout=`` still wins and is NOT scaled -- callers that pin a
    number are pinning a behaviour (a deliberate timeout test, or a value
    coupled to a wait-proving grace), and double-scaling it would break the
    invariant they encode. This is the same never-double-scale rule
    `tests/scripts/test_spawn_claude.py::_run_spawn` documents.

    The sentinel is ``None`` rather than a scaled DEFAULT EXPRESSION on
    purpose: a default argument is evaluated once at IMPORT, which would
    freeze whatever loadavg happened to hold at collection time instead of
    sampling it at each spawn.

    The spawn is SESSION-ISOLATED via run_in_new_session (task 3798), not a
    plain subprocess.run: subprocess.run's timeout kill()s the direct child
    only, and this script forks poll loops that outlived it by up to 27.8h,
    reparented to systemd --user. `_boundary_decode` below still applies -- the
    re-raised TimeoutExpired carries the partial output the timeout tests
    assert on.

    That helper is now the SINGLE spawn implementation shared with
    scripts/tests/test_restart_all_orchestrators.py::_run_script. These two
    directories cannot import each other's test modules, so their duplicated
    harnesses have historically had to be policed by hand (task 3336's three
    collapsed tasks.db fixtures; test_boundary_fake_systemctl_matches_unit_
    suite_verbatim, which exists solely to cross-check the two fake systemctls).
    For the spawn path specifically, the "which of the two copies did I fix"
    hazard can no longer recur -- there is only one copy.
    """
    timeout = _boundary_drain_run_budget() if timeout is None else timeout
    cmd, full_env = _boundary_drain_script_invocation(
        bin_dir, state_path, fleet_dir, clock_file, env,
    )
    return run_in_new_session(cmd, env=full_env, timeout=timeout)


def _boundary_run_drain_script_until(
    bin_dir, state_path, fleet_dir, clock_file, *, condition, env=None, timeout=None
):
    """`_boundary_run_drain_script`, stopped as soon as *condition* holds.

    Returns df_pytest_isolation.run_in_new_session_until's RunUntilOutcome.
    For a proof that must observe the script MID-RUN, stopping it on a
    readiness condition it makes observable (its drain poll ledger, say)
    rather than on a wall-clock kill. ``timeout`` follows
    `_boundary_run_drain_script`'s ``None`` sentinel and never-double-scale
    rules; here it is a must-not-hang deadline, paid only when *condition*
    never holds.
    """
    timeout = _boundary_drain_run_budget() if timeout is None else timeout
    cmd, full_env = _boundary_drain_script_invocation(
        bin_dir, state_path, fleet_dir, clock_file, env,
    )
    return run_in_new_session_until(cmd, condition=condition, env=full_env, timeout=timeout)


def _boundary_drain_script_invocation(bin_dir, state_path, fleet_dir, clock_file, env):
    """The argv and env both boundary spawn wrappers run the drain script with:
    the fake systemctl prepended onto PATH, the fleet dir and deploy clock
    pointed into the test's tmpdir, then *env* on top.

    RESTART_ALL_SCRIPT is read HERE, at call time, which is what lets the
    containment tests redirect it at a synthetic leaker.
    """
    full_env = dict(os.environ)
    full_env["PATH"] = f"{bin_dir}{os.pathsep}{full_env['PATH']}"
    full_env["FAKE_SYSTEMCTL_STATE"] = str(state_path)
    full_env["ORCH_FLEET_DIR"] = str(fleet_dir)
    full_env["ORCH_FLEET_DEPLOY_CLOCK"] = str(clock_file)
    if env:
        full_env.update(env)
    return ["bash", str(RESTART_ALL_SCRIPT), "--drain"], full_env


def _boundary_load_state(state_path):
    return json.loads(state_path.read_text())


# ---------------------------------------------------------------------------
# Process-group containment (task 3798).
#
# Mirrors scripts/tests/test_restart_all_orchestrators.py::
# test_run_script_timeout_kills_the_whole_process_group. The two are
# deliberately NOT cross-imported -- these directories cannot import each
# other's test modules, the same constraint that forced
# test_boundary_fake_systemctl_matches_unit_suite_verbatim into existence.
# What they DO share is the one thing that matters: a single spawn
# implementation in df_pytest_isolation.run_in_new_session, and (since the
# amendment pass) a single set of probes -- PIPE_CLOSING_LEAKER_SRC /
# read_leaked_pid / wait_pid_gone. The copies that used to live here and in the
# mirror were byte-identical under a `_boundary_` prefix, i.e. the same "which
# of the copies did I fix" hazard one function over from the one the shared
# spawn exists to close.
# ---------------------------------------------------------------------------


def test_boundary_run_drain_script_timeout_kills_the_whole_process_group(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_boundary_run_drain_script's timeout must reach the forked poll loops.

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

    Points RESTART_ALL_SCRIPT at the synthetic leaker rather than the real
    script: it is read at call time inside _boundary_run_drain_script, and the
    production script must never be driven by a test that exists to observe a
    timeout.
    """
    pidfile = tmp_path / "leaked.pid"
    leaker = tmp_path / "leaker.sh"
    leaker.write_text(PIPE_CLOSING_LEAKER_SRC)
    monkeypatch.setattr(sys.modules[__name__], "RESTART_ALL_SCRIPT", leaker)

    fleet_dir = tmp_path / "fleet"
    unit_r = synthetic_unit("reify")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path, running_units=[unit_r], units={unit_r: {"scenario": "fresh"}},
    )

    leaked_pid = None
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            _boundary_run_drain_script(
                bin_dir, state_path, fleet_dir, tmp_path / "clock.json",
                env={"LEAK_PIDFILE": str(pidfile)},
                timeout=2,
            )

        leaked_pid = read_leaked_pid(pidfile)
        assert wait_pid_gone(leaked_pid), (
            f"pid {leaked_pid} -- a grandchild backgrounded by the spawned "
            "script -- is STILL ALIVE after _boundary_run_drain_script timed "
            "out. The timeout killed only the direct child, so every poll loop "
            "the script forked is now an orphan free to spend its grace and "
            "then issue a REAL systemctl restart. Fix: spawn via "
            "df_pytest_isolation.run_in_new_session."
        )
    finally:
        if leaked_pid is not None:
            with contextlib.suppress(OSError):
                os.kill(leaked_pid, signal.SIGKILL)


def test_boundary_run_drain_script_until_stops_the_whole_process_group(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_boundary_run_drain_script_until's condition stop must reach the forked
    poll loops too, as the timeout does in
    test_boundary_run_drain_script_timeout_kills_the_whole_process_group above,
    whose pipe-closing leaker and RESTART_ALL_SCRIPT redirect this reuses for
    the same reasons. Pins that the wrapper routes through
    df_pytest_isolation.run_in_new_session_until.
    """
    pidfile = tmp_path / "leaked.pid"
    leaker = tmp_path / "leaker.sh"
    leaker.write_text(PIPE_CLOSING_LEAKER_SRC)
    monkeypatch.setattr(sys.modules[__name__], "RESTART_ALL_SCRIPT", leaker)

    fleet_dir = tmp_path / "fleet"
    unit_r = synthetic_unit("reify")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path, running_units=[unit_r], units={unit_r: {"scenario": "fresh"}},
    )

    def leaked_pid_recorded() -> bool:
        try:
            return pidfile.read_text().strip().isdigit()
        except OSError:
            return False

    leaked_pid = None
    try:
        outcome = _boundary_run_drain_script_until(
            bin_dir, state_path, fleet_dir, tmp_path / "clock.json",
            condition=leaked_pid_recorded,
            env={"LEAK_PIDFILE": str(pidfile)},
        )

        leaked_pid = read_leaked_pid(pidfile)
        assert outcome.stopped_on_condition is True, outcome
        assert wait_pid_gone(leaked_pid), (
            f"pid {leaked_pid} -- a grandchild backgrounded by the spawned "
            "script -- is STILL ALIVE after _boundary_run_drain_script_until "
            "stopped on its condition. The stop reached only the direct child. "
            "Fix: spawn via df_pytest_isolation.run_in_new_session_until."
        )
    finally:
        if leaked_pid is not None:
            with contextlib.suppress(OSError):
                os.kill(leaked_pid, signal.SIGKILL)


def _boundary_decode(maybe_bytes):
    """subprocess.run's TimeoutExpired attaches partial output as bytes even
    when text=True was passed to the original call -- normalize."""
    if maybe_bytes is None:
        return ""
    if isinstance(maybe_bytes, bytes):
        return maybe_bytes.decode(errors="replace")
    return maybe_bytes


_UNIT_SUITE_FAKE_SYSTEMCTL_PATH = REPO_ROOT / "scripts" / "tests" / "test_restart_all_orchestrators.py"


def _fake_systemctl_functional_body(fake_systemctl_src: str) -> str:
    """Strip the module-level shebang/docstring preamble, returning the fake
    systemctl's actual behavior (from the first `import json` line onward).

    The two copies' module docstrings are intentionally different -- each is
    contextualized to its own test file -- so comparing from here down
    isolates what actually matters for drift (the verbs/fields the fake
    models) from that cosmetic difference.
    """
    marker = "\nimport json\n"
    idx = fake_systemctl_src.index(marker)
    return fake_systemctl_src[idx:]


def test_boundary_fake_systemctl_matches_unit_suite_verbatim() -> None:
    """DRIFT GUARD: _BOUNDARY_FAKE_SYSTEMCTL_SRC (this file's local
    reimplementation, used by scenarios 2-6 above) must stay in lockstep
    with scripts/tests/test_restart_all_orchestrators.py's
    FAKE_SYSTEMCTL_SRC, which it deliberately reimplements rather than
    imports across test directories (see the module comment above the
    boundary-harness block). If the real restart-all-orchestrators.sh
    starts querying a systemctl field neither fake models, or the unit
    suite's fake gains support for it and this module's copy doesn't, this
    test fails loudly instead of the two suites silently drifting apart.
    """
    unit_suite_src = _UNIT_SUITE_FAKE_SYSTEMCTL_PATH.read_text()
    match = re.search(r"^FAKE_SYSTEMCTL_SRC = '''(.*?)'''$", unit_suite_src, re.S | re.M)
    assert match, (
        f"could not locate FAKE_SYSTEMCTL_SRC in {_UNIT_SUITE_FAKE_SYSTEMCTL_PATH} "
        "-- has it been renamed or restructured?"
    )
    # literal_eval, not group(1) raw: the right-hand side of this comparison is
    # an ALREADY-EVALUATED literal, so scraping the left one as source text
    # compares `\\x00` against `\x00` and reports drift where the two fakes
    # write byte-identical scripts. Surfaced by task 4755's _observe_lease,
    # the first shared body to contain a backslash at all; both fakes write the
    # NUL byte /proc/<pid>/cmdline actually uses.
    unit_suite_fake = ast.literal_eval("'''" + match.group(1) + "'''")

    assert _fake_systemctl_functional_body(unit_suite_fake) == _fake_systemctl_functional_body(
        _BOUNDARY_FAKE_SYSTEMCTL_SRC
    ), (
        "_BOUNDARY_FAKE_SYSTEMCTL_SRC has drifted from "
        f"{_UNIT_SUITE_FAKE_SYSTEMCTL_PATH}'s FAKE_SYSTEMCTL_SRC -- update this "
        "file's copy (or promote both to a shared fixture) to match."
    )


def test_boundary_fake_systemctl_rejects_a_real_unit_name(
    tmp_path: pathlib.Path,
) -> None:
    """_boundary_make_fake_systemctl must refuse a genuinely installed unit name.

    THE HAZARD, in the terms the incident established: the fake shadows
    `systemctl` only for as long as its tmpdir sits on PATH. A poll loop that
    outlives the test -- task 3798 measured orphans surviving 27.8 HOURS, well
    past pytest's tmpdir GC -- resolves /usr/bin/systemctl instead and issues a
    REAL restart of whatever unit name this factory handed it.
    `orchestrator-reify.service` is INSTALLED on this box, so that worst case is
    a real fleet restart; a synthetic name makes it a no-op against a unit that
    does not exist.

    Sits beside test_boundary_fake_systemctl_matches_unit_suite_verbatim, the
    other cross-root drift guard on this harness, and mirrors
    scripts/tests/test_restart_all_orchestrators.py::
    test_fake_systemctl_rejects_a_real_unit_name -- two copies because these
    directories cannot import each other's test modules, so a green test in one
    root says nothing about the other's factory.

    The check is at the FACTORY rather than over test sources on purpose: this
    file holds ~40 real unit-name literals that are CONTRACT PINS against real
    production configuration (the WATCHED port table, unit-file parity, the
    in-process restart_unit call-shape assertions), and a source-text guard
    would false-positive on every one of them.
    """
    with pytest.raises(pytest.fail.Exception) as excinfo:
        _boundary_make_fake_systemctl(
            tmp_path, running_units=["orchestrator-reify.service"],
        )
    message = str(excinfo.value)
    assert "orchestrator-reify.service" in message, message
    assert "_boundary_make_fake_systemctl" in message, message


def test_boundary_write_heartbeat_rejects_a_real_unit_name(
    tmp_path: pathlib.Path,
) -> None:
    """_boundary_write_heartbeat must refuse a genuinely installed unit name.

    THE HAZARD (cycle-4 review #6): the guard
    `_df_no_synthetic_heartbeats_in_live_fleet` is keyed on the
    `orchestrator-fake` prefix, but the helper that actually CREATES heartbeat
    files accepts any name. If a `monkeypatch.setenv("ORCH_FLEET_DIR", ...)`
    were ever dropped AND the session redirect regressed, a production-SHAPED
    heartbeat would land in the live cross-project fleet dir and the guard
    would report all-clear -- blind to the one code path that literally
    creates heartbeat files.

    This is a CONSTRUCTION-POINT check, exactly like the one on
    `_boundary_make_fake_systemctl`: a name starts naming a FILE here, in
    whatever directory ORCH_FLEET_DIR currently resolves to, so checking at
    the seam covers every caller including the ones nobody has written yet,
    and cannot touch the ~40 in-process contract pins elsewhere in this file.

    Protects FUTURE callers rather than fixing a live defect -- all current
    call sites already pass `synthetic_unit(...)` values -- which is the same
    thing the fake-systemctl seam guard does and for the same reason.
    """
    with pytest.raises(pytest.fail.Exception) as excinfo:
        _boundary_write_heartbeat(
            tmp_path / "fleet", "orchestrator-reify.service", merge_idle=True,
        )
    message = str(excinfo.value)
    assert "orchestrator-reify.service" in message, message
    assert "_boundary_write_heartbeat" in message, message
    # Points at the REMEDY symbol, so a reader is not left to guess the fix.
    assert "synthetic_unit" in message, message


def test_boundary_drain_run_budget_is_load_scaled_off_the_unchanged_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`_boundary_run_drain_script`'s DEFAULT budget scales with host load.

    THE FLAKE (task 4207): `test_boundary2_all_idle_restarts_and_stamps_clock`
    relies on this default and measured 11.66s against it in isolation -- 58%
    of a fixed 20s, only ~1.7x headroom. What has to fit inside that one clock
    is 9 python3 spawns (list-units, then per unit a drain_check + baseline
    show + restart + verify show) plus the stamp's mktemp/date/date/mv, and a
    single drain_check.py run was measured spreading 0.07s-0.44s (6x) at this
    host's load-per-core. Nine spawns then land right at the 20s cliff.

    Pinned by CALLING the budget function -- zero sleeping, no subprocess --
    which is why that function is shaped to return its number rather than
    being inlined into the signature (the same shape, for the same reason, as
    `tests/scripts/test_spawn_claude.py::_spawn_run_budget`).

    `os.getloadavg`/`os.cpu_count` are patched on the `os` MODULE so the patch
    is visible from `df_pytest_isolation`'s namespace, where the shared scaler
    this delegates to actually reads them.
    """
    monkeypatch.setattr(os, "cpu_count", lambda: 32)

    # Idle host: EXACTLY the 20 that was hardcoded before, so no unloaded run
    # changes by so much as a millisecond. This is the whole safety argument
    # for adopting a scaler under an existing literal.
    monkeypatch.setattr(os, "getloadavg", lambda: (10.0, 10.0, 10.0))
    assert _boundary_drain_run_budget() == _BOUNDARY_DRAIN_RUN_BASE_SECS == 20

    # Oversubscribed 5x: the budget lengthens with the contention that is
    # actually stretching those 9 spawns.
    monkeypatch.setattr(os, "getloadavg", lambda: (160.0, 160.0, 160.0))
    assert _boundary_drain_run_budget() == 100

    # Pathological: clamped, not unbounded.
    monkeypatch.setattr(os, "getloadavg", lambda: (3200.0, 3200.0, 3200.0))
    assert _boundary_drain_run_budget() == _BOUNDARY_DRAIN_RUN_CAP_SECS


def test_boundary_drain_run_cap_stays_inside_the_per_test_axe() -> None:
    """The cap is DERIVED from pytest-timeout's axe, not tuned to taste.

    This budget never FEEDS a force-fire grace (boundary4 sets one, but
    anchors it to the gate's defer line rather than to this budget), so the
    binding ceiling is the `--timeout=300` per-test axe both roots'
    test_command carries, and a single spawn is the only thing this budget
    bounds. Constants only, no
    monkeypatching: the scale/floor/clamp arithmetic is already pinned by
    `TestLoadScaledGrace` in tests/scripts/test_fleet_dir_isolation.py, and
    re-deriving it here would be pure duplication. Mirrors the identical
    guard on `_SPAWN_RUN_CAP_SECS` in tests/scripts/test_spawn_claude.py.
    """
    assert _BOUNDARY_DRAIN_RUN_CAP_SECS < 300
    # Comfortable margin, not a hair's breadth: the axe has to cover the whole
    # test, not just the spawn this bounds.
    assert _BOUNDARY_DRAIN_RUN_CAP_SECS * 2 < 300


def test_boundary2_all_idle_restarts_and_stamps_clock(tmp_path: pathlib.Path) -> None:
    """Scenario 2 (I1/I2/I6) -- staleness past 8h, all idle: the REAL
    restart-all-orchestrators.sh --drain restarts every unit, verifies each
    fresh, and stamps the shared fleet-deploy clock afterward.

    Drives the actual bash script + drain_check.py end-to-end via subprocess
    against a local fake multi-unit `systemctl` on PATH, with >=2 running
    units, all heartbeats fresh + merge_idle=True (idle -> transparent, no
    defer/force line). The clock file does not exist beforehand -- the
    script's own stamp_fleet_deploy_clock is what creates it: a new
    integration combo (drain-idle + verify + stamp together) beyond the
    pre-existing per-contract suites, which test drain and stamping
    separately.
    """
    fleet_dir = tmp_path / "fleet"
    unit_a = synthetic_unit("alpha")
    unit_b = synthetic_unit("bravo")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path,
        running_units=[unit_a, unit_b],
        units={unit_a: {"scenario": "fresh"}, unit_b: {"scenario": "fresh"}},
    )
    _boundary_write_heartbeat(fleet_dir, unit_a, merge_idle=True, ts_epoch=time.time())
    _boundary_write_heartbeat(fleet_dir, unit_b, merge_idle=True, ts_epoch=time.time())

    clock_file = tmp_path / "clock.json"
    assert not clock_file.exists()

    result = _boundary_run_drain_script(
        bin_dir, state_path, fleet_dir, clock_file,
        env={"RESTART_VERIFY_TIMEOUT": "5"},
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    state = _boundary_load_state(state_path)
    assert ["--user", "restart", unit_a] in state["calls"], state["calls"]
    assert ["--user", "restart", unit_b] in state["calls"], state["calls"]
    assert clock_file.exists(), "a fully-verified drain-aware restart must stamp the clock"
    stamped = json.loads(clock_file.read_text())
    assert isinstance(stamped["ts"], (int, float)), f"ts must be numeric; got {stamped!r}"


def test_boundary3_failed_verify_leaves_clock_unchanged(tmp_path: pathlib.Path) -> None:
    """Scenario 3 (I2 negative) -- stamp-on-verify only, WITH --drain: when
    one unit's fake systemctl never advances ActiveEnterTimestampMonotonic
    (never verifies fresh) after --drain restarts it, the script exits 1 and
    the shared fleet-deploy clock is left byte-identical -- a failed/partial
    verify must NOT stamp even under --drain, so a failed detached deploy
    can never silence the watchdog backstop for a full min-interval window.
    """
    fleet_dir = tmp_path / "fleet"
    unit_ok = synthetic_unit("alpha")
    unit_bad = synthetic_unit("bravo")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path,
        running_units=[unit_ok, unit_bad],
        units={unit_ok: {"scenario": "fresh"}, unit_bad: {"scenario": "stale"}},
    )
    _boundary_write_heartbeat(fleet_dir, unit_ok, merge_idle=True, ts_epoch=time.time())
    _boundary_write_heartbeat(fleet_dir, unit_bad, merge_idle=True, ts_epoch=time.time())

    clock_file = tmp_path / "clock.json"
    sentinel = '{"ts": 1.0}'
    clock_file.write_text(sentinel)

    result = _boundary_run_drain_script(
        bin_dir, state_path, fleet_dir, clock_file,
        # RESTART_VERIFY_GRACE_SECS (task 2961): the real script re-probes
        # for this many additional seconds past RESTART_VERIFY_TIMEOUT
        # before declaring a unit failed -- kept small here so a
        # genuinely-never-fresh unit still fails within this test's own
        # bounded subprocess timeout.
        env={"RESTART_VERIFY_TIMEOUT": "2", "RESTART_VERIFY_GRACE_SECS": "2"},
    )

    assert result.returncode == 1, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert clock_file.read_text() == sentinel, (
        f"clock file must be byte-identical after a failed verify even under "
        f"--drain; got {clock_file.read_text()!r}"
    )


def test_boundary4_defers_busy_unit_while_others_proceed(tmp_path: pathlib.Path) -> None:
    """Scenario 4 (I3) -- drain-defer: a unit R with a fresh
    merge_idle:false heartbeat is withheld from restart while its force-fire
    grace is in effect, mirroring scripts/tests/test_restart_all_orchestrators.py::
    test_defer_withholds_restart_while_busy. Beside it a plain idle unit is
    gated concurrently (task 7314), so the idle unit's restart being recorded
    while R defers shows other units proceed.

    The run is stopped on the gate's own poll ledger, not by a wall-clock
    kill. Once R has polled busy twice -- the opening read that produced the
    defer, then one in-loop re-read after a sleep -- the busy loop has
    provably iterated without force-firing or restarting: the script is
    still polling, not merely fast. drain_gate anchors its force-fire clock
    at the defer line, so the grace only has to outlast one poll after it
    rather than the spawn budget, which is what frees the deadline to
    load-scale (task 5838's approach in the unit suite).
    """
    fleet_dir = tmp_path / "fleet"
    unit_idle = synthetic_unit("alpha")
    unit_r = synthetic_unit("reify")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path,
        running_units=[unit_idle, unit_r],
        units={unit_idle: {"scenario": "fresh"}, unit_r: {"scenario": "fresh"}},
    )
    _boundary_write_heartbeat(fleet_dir, unit_idle, merge_idle=True, ts_epoch=time.time())
    _boundary_write_heartbeat(fleet_dir, unit_r, merge_idle=False, ts_epoch=time.time())

    clock_file = tmp_path / "clock.json"
    trace_path = tmp_path / "drain-poll-trace.tsv"
    busy_polls_needed = 2
    largest_leak_safe_grace = wait_proof_grace_secs(WAIT_PROOF_SPAWN_TIMEOUT_CAP_SECS)

    def r_polled_busy_enough() -> bool:
        polls_so_far = read_drain_poll_trace(trace_path, complete_only=True)
        idle_restarted = ["--user", "restart", unit_idle] in _boundary_load_state(state_path)["calls"]
        return idle_restarted and polls_so_far.count(("busy", unit_r)) >= busy_polls_needed

    try:
        outcome = _boundary_run_drain_script_until(
            bin_dir, state_path, fleet_dir, clock_file,
            condition=r_polled_busy_enough,
            env={
                "RESTART_VERIFY_TIMEOUT": "5",
                "ORCH_DRAIN_POLL_INTERVAL_SECS": "1",
                "ORCH_DRAIN_POLL_TRACE_FILE": str(trace_path),
                "ORCH_RESTART_FORCE_FIRE_AFTER_SECS": str(largest_leak_safe_grace),
            },
        )
    except subprocess.TimeoutExpired as exc:
        pytest.fail(
            f"{unit_r} never polled busy {busy_polls_needed} times inside the "
            f"{exc.timeout}s must-not-hang budget (cap "
            f"{_BOUNDARY_DRAIN_RUN_CAP_SECS}s); "
            f"ledger={read_drain_poll_trace(trace_path, complete_only=True)!r} "
            f"stdout={_boundary_decode(exc.stdout)!r}"
        )

    polls = read_drain_poll_trace(trace_path)
    stdout = outcome.completed.stdout
    context = f"ledger={polls!r} stdout={stdout!r} stderr={outcome.completed.stderr!r}"
    assert outcome.stopped_on_condition is True, (
        f"the script exited on its own before {unit_r} polled busy "
        f"{busy_polls_needed} times, i.e. it stopped deferring (force-fired or "
        f"restarted {unit_r}) instead of still polling; {context}"
    )
    assert polls.count(("idle", unit_idle)) == 1, (
        f"{unit_idle}'s gate must poll once and pass transparently; {context}"
    )
    r_polls = [poll for poll in polls if poll != ("idle", unit_idle)]
    assert len(r_polls) >= busy_polls_needed, (
        f"expected at least {busy_polls_needed} polls of {unit_r}; a short "
        f"ledger means the run was stopped early; {context}"
    )
    assert all(poll == ("busy", unit_r) for poll in r_polls), (
        f"every poll but {unit_idle}'s must read {unit_r} busy; a different "
        f"record means drain_check_verdict wrote the wrong thing; {context}"
    )
    assert f"deferring restart of {unit_r}: mid-merge" in stdout, context
    assert "force-restarting" not in stdout.lower(), context
    state = _boundary_load_state(state_path)
    assert ["--user", "restart", unit_r] not in state["calls"], (
        f"{unit_r}'s restart must NOT have been recorded; got calls={state['calls']!r}"
    )
    assert ["--user", "restart", unit_idle] in state["calls"], (
        f"the idle unit gated beside {unit_r} must already be restarted "
        f"while {unit_r} defers; got calls={state['calls']!r}"
    )


def test_boundary5_force_restarts_busy_unit_after_grace(tmp_path: pathlib.Path) -> None:
    """Scenario 5 (I3) -- drain force after grace: a unit R continuously
    busy (fresh merge_idle:false heartbeat) is force-restarted once
    ORCH_RESTART_FORCE_FIRE_AFTER_SECS elapses -- here 0, so immediately --
    printing a "force-restarting" line, actually issuing the restart call,
    and exiting 0 (one re-verified merge accepted; recover_pending_merges
    makes it crash-safe -- see test_boundary10 below).
    """
    fleet_dir = tmp_path / "fleet"
    unit_r = synthetic_unit("reify")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path, running_units=[unit_r], units={unit_r: {"scenario": "fresh"}},
    )
    _boundary_write_heartbeat(fleet_dir, unit_r, merge_idle=False, ts_epoch=time.time())

    clock_file = tmp_path / "clock.json"

    result = _boundary_run_drain_script(
        bin_dir, state_path, fleet_dir, clock_file,
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_RESTART_FORCE_FIRE_AFTER_SECS": "0",
        },
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert "force-restarting" in result.stdout.lower(), (
        f"expected a force-restart line; got stdout={result.stdout!r}"
    )
    state = _boundary_load_state(state_path)
    assert ["--user", "restart", unit_r] in state["calls"], (
        f"expected a restart call for {unit_r}; got calls={state['calls']!r}"
    )


def test_boundary6_absent_and_stale_heartbeat_proceed_after_grace(tmp_path: pathlib.Path) -> None:
    """Scenario 6 (I4) -- absent/stale heartbeat proceeds after the short
    unknown-grace: a unit with NO heartbeat file at all (absent) still
    restarts once ORCH_DRAIN_UNKNOWN_GRACE_SECS elapses -- here 0, so
    immediately -- a not-reporting unit must not block the fleet restart
    forever (fail-toward-convergence, the opposite fail direction from the
    confirmed-busy defer in test_boundary4/5 above). A second, stale-
    heartbeat sub-case (heartbeat file present but its ts_epoch is far
    outside the freshness window) exercises the same outcome via the other
    "unknown" branch drain_check.classify() recognizes.
    """
    fleet_dir = tmp_path / "fleet"
    unit_absent = synthetic_unit("alpha")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path, running_units=[unit_absent], units={unit_absent: {"scenario": "fresh"}},
    )
    # No heartbeat file written for unit_absent at all.
    clock_file = tmp_path / "clock.json"

    result = _boundary_run_drain_script(
        bin_dir, state_path, fleet_dir, clock_file,
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
        },
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    state = _boundary_load_state(state_path)
    assert ["--user", "restart", unit_absent] in state["calls"], (
        f"expected a restart call for {unit_absent}; got calls={state['calls']!r}"
    )

    # --- stale-heartbeat sub-case: same outcome via the other unknown branch ---
    fleet_dir_2 = tmp_path / "fleet2"
    unit_stale_hb = synthetic_unit("bravo")
    bin_dir_2, state_path_2 = _boundary_make_fake_systemctl(
        tmp_path / "run2",
        running_units=[unit_stale_hb], units={unit_stale_hb: {"scenario": "fresh"}},
    )
    _boundary_write_heartbeat(
        fleet_dir_2, unit_stale_hb, merge_idle=True, ts_epoch=time.time() - 99999
    )
    clock_file_2 = tmp_path / "clock2.json"

    result_2 = _boundary_run_drain_script(
        bin_dir_2, state_path_2, fleet_dir_2, clock_file_2,
        env={
            "RESTART_VERIFY_TIMEOUT": "5",
            "ORCH_DRAIN_UNKNOWN_GRACE_SECS": "0",
            "ORCH_DRAIN_FRESH_WINDOW_SECS": "120",
        },
    )

    assert result_2.returncode == 0, f"stdout={result_2.stdout!r} stderr={result_2.stderr!r}"
    state_2 = _boundary_load_state(state_path_2)
    assert ["--user", "restart", unit_stale_hb] in state_2["calls"], (
        f"expected a restart call for {unit_stale_hb}; got calls={state_2['calls']!r}"
    )


def test_boundary7_liveness_during_window_does_not_stamp_clock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Scenario 7 (I5) -- liveness during the 8h window, non-stamping: with
    a REAL on-disk fleet-deploy clock dated ~1h ago (inside the window,
    sentinel {ts, iso}), main() still immediately revives a port-down unit
    (liveness is not deploy-clock-gated) AND the clock file is left
    byte-identical afterward -- a single wedged-unit revive must never
    advance the fleet-wide deploy clock. Extends
    test_main_liveness_unaffected_by_fleet_deploy_gate above (which
    monkeypatches _within_fleet_deploy_min_interval directly) with a real
    on-disk clock file and the file-level non-stamping assertion.
    """
    wdog = _load_watchdog()

    now = 2_000_000_000.0
    clock_ts = now - 3600  # ~1h ago -- inside the 8h default window
    clock_file = tmp_path / "clock.json"
    sentinel_payload = json.dumps({"ts": clock_ts, "iso": "2026-07-15T23:00:00+00:00"})
    clock_file.write_text(sentinel_payload)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))
    monkeypatch.setattr(wdog.time, "time", lambda: now)

    # Sanity: the fleet-deploy min-interval gate IS engaged for this pair.
    assert wdog._within_fleet_deploy_min_interval() is True

    restarted: list[str] = []
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port != 8102)  # df probe fails (down)
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == ["orchestrator-dark-factory.service"], (
        f"main() must immediately revive a port-down unit even inside the "
        f"fleet-deploy min-interval window; got {restarted}"
    )
    assert clock_file.read_text() == sentinel_payload, (
        "main()'s per-unit liveness revive must never stamp the shared "
        "fleet-deploy clock -- that clock records a verified FLEET-WIDE "
        "deploy, not a single wedged-unit revive"
    )


def test_boundary8_coordinator_fire_while_busy_link_seam(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Scenario 8 (I6) -- coordinator fire-while-busy, cross-tier LINK/
    composition assertion. The coordinator's internal arm/debounce/force-
    fire decision logic is owned by
    orchestrator/tests/test_fleet_staleness_composition.py and is NOT
    re-derived here -- ε only asserts the integration seam that makes
    fire-while-busy safe under the shared 8h cap:

    (a) the watchdog's FLEET_DEPLOY_CLOCK_PATH resolves to C1's
        FLEET_DEPLOY_CLOCK (shared/src/shared/fleet_coordination.py), the
        single shared clock both tiers honor; the coordinator's copy is pinned
        to it by test_interim_copies_match_fleet_coordination above.
    (b) a bare OrchestratorConfig() exposes
        orchestrator_restart_force_fire_after_secs (δ's fire-while-busy
        knob), default 4500 (75 min).

    Uses pytest.importorskip("orchestrator.config") so the otherwise
    stdlib-only watchdog suite still collects and passes in a minimal env
    where the orchestrator package/venv is not importable.
    """
    pytest.importorskip("orchestrator.config")
    from orchestrator.config import OrchestratorConfig

    monkeypatch.delenv("ORCH_FLEET_DEPLOY_CLOCK", raising=False)
    wdog = _load_watchdog()
    expected_path = str(resolve(FLEET_DEPLOY_CLOCK, {}))
    assert expected_path == wdog.FLEET_DEPLOY_CLOCK_PATH, (
        "the watchdog and the coordinator must honor the exact same shared "
        "fleet-deploy clock path for fire-while-busy to be safe under the "
        "8h cap"
    )

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ORCH_CONFIG_PATH", raising=False)
    cfg = OrchestratorConfig()
    assert cfg.orchestrator_restart_force_fire_after_secs == 4500.0


def test_boundary9_report_mixed_fleet_seven_columns(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """Scenario 9 (I8) -- `--report` on a mixed fleet: the flagship
    user-observable signal, combining what
    test_report_mixed_fleet_returns_1_and_lists_all_units /
    test_report_includes_deploy_age_column /
    test_report_includes_merge_idle_and_would_defer_columns /
    test_report_extended_columns_stay_read_only exercise separately into one
    integrated acceptance scenario: >=2 units (one stale start_epoch with a
    busy heartbeat, one fresh with an idle heartbeat) and a tmp
    ORCH_FLEET_DEPLOY_CLOCK ~3h old, pre-seeded and byte-captured.

    Asserts report() lists every unit; the header carries all seven columns
    (UNIT/START/NEWEST WATCHED COMMIT/VERDICT/DEPLOY-AGE/MERGE-IDLE/
    WOULD-DEFER); each row's VERDICT/DEPLOY-AGE/MERGE-IDLE/WOULD-DEFER
    values (extracted positionally -- the last four whitespace-separated
    tokens -- since the START/NEWEST WATCHED COMMIT date columns embed
    spaces, mirroring test_report_includes_merge_idle_and_would_defer_
    columns's technique) are correct; report() returns 1 (a stale unit is
    present); recorded subprocess argv contains ZERO mutating systemctl
    verbs; and the clock file is byte-identical afterward (no clock write).
    """
    wdog = _load_watchdog()

    commit_epoch = 1_800_000_000
    now = 2_000_000_000.0
    # SYNTHETIC (task 4890): heartbeat FILES are written for both below.
    unit_stale = synthetic_unit("stale")  # started before the commit, busy heartbeat
    unit_fresh = synthetic_unit("fresh")  # started after the commit, idle heartbeat
    units = [unit_stale, unit_fresh]
    start_epochs = {unit_stale: commit_epoch - 100, unit_fresh: commit_epoch + 100}

    recorded_calls: list[list[str]] = []

    def fake_run(cmd, **kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in units)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            unit = cmd[3]
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{start_epochs[unit]}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(
        wdog, "restart_unit", lambda u: pytest.fail(f"report() must never restart {u}")
    )

    clock_file = tmp_path / "clock.json"
    clock_payload = json.dumps({"ts": now - 3 * 3600, "iso": "2026-07-15T21:00:00+00:00"})
    clock_file.write_text(clock_payload)
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(clock_file))

    fleet_dir = tmp_path / "fleet"
    fleet_dir.mkdir()
    monkeypatch.setenv("ORCH_FLEET_DIR", str(fleet_dir))
    (fleet_dir / f"{unit_stale}.json").write_text(
        json.dumps(
            {
                "unit": unit_stale,
                "merge_idle": False,
                "depth": 1,
                "queue_empty": False,
                "ts_epoch": now - 10,
            }
        )
    )
    (fleet_dir / f"{unit_fresh}.json").write_text(
        json.dumps(
            {
                "unit": unit_fresh,
                "merge_idle": True,
                "depth": 0,
                "queue_empty": True,
                "ts_epoch": now - 10,
            }
        )
    )

    exit_code = wdog.report()

    assert exit_code == 1, "a stale unit is present -> report() must return 1"

    captured = capsys.readouterr()
    header_line = next(line for line in captured.out.splitlines() if line.startswith("UNIT"))
    for col in (
        "UNIT", "START", "NEWEST WATCHED COMMIT", "VERDICT",
        "DEPLOY-AGE", "MERGE-IDLE", "WOULD-DEFER",
    ):
        assert col in header_line, f"expected column {col!r} in header: {header_line!r}"

    for unit in units:
        assert unit in captured.out, f"report() output must list {unit}: {captured.out}"

    stale_line = next(line for line in captured.out.splitlines() if line.startswith(unit_stale))
    fresh_line = next(line for line in captured.out.splitlines() if line.startswith(unit_fresh))

    s_verdict, s_deploy_age, s_merge, s_defer = stale_line.split()[-4:]
    f_verdict, f_deploy_age, f_merge, f_defer = fresh_line.split()[-4:]

    assert s_verdict == "stale"
    assert s_deploy_age == "3.0h"
    assert s_merge == "busy"
    assert s_defer == "yes"

    assert f_verdict == "fresh"
    assert f_deploy_age == "3.0h"
    assert f_merge == "idle"
    assert f_defer == "no"

    assert recorded_calls, "report() must have driven subprocess.run through its real helpers"
    _assert_zero_mutating_calls(recorded_calls)
    assert clock_file.read_text() == clock_payload, (
        "report() must never write the shared fleet-deploy clock file"
    )


def test_boundary10_recover_pending_merges_link_seam() -> None:
    """Scenario 10 (I9) -- crash-safe force-restart, existing-behavior LINK
    test. The drain gate's force-restart-after-grace path (scenario 5 above)
    can safely kill a unit mid-merge only because a crash-safe recovery path
    exists: on boot, `recover_pending_merges` replays the durable merge-queue
    journal and re-enqueues surviving records while dropping any branch
    that's gone / already an ancestor of main (idempotency -- no double-land)
    -- so a force-restarted merge is neither double-landed nor lost.

    That behavior -- idempotent recovery, no double-land, task-not-lost -- is
    owned and already exercised by
    orchestrator/tests/test_merge_queue_restart_hook.py and is NOT
    re-derived here, per the task's explicit "existing-behavior link test"
    framing (PRD scenario 10 / I9). ε only asserts the integration seam: the
    recovery function the drain gate's crash-safety story depends on is
    present and callable.

    Uses pytest.importorskip("orchestrator.merge_lane.queue_store") so the
    otherwise stdlib-only watchdog suite still collects and passes in a
    minimal env where the orchestrator package/venv is not importable.
    """
    pytest.importorskip("orchestrator.merge_lane.queue_store")
    from orchestrator.merge_lane.queue_store import recover_pending_merges

    assert callable(recover_pending_merges), (
        "the drain gate's force-restart-mid-merge path (scenario 5) relies "
        "on recover_pending_merges for crash-safe recovery on boot -- it "
        "must be present and callable"
    )


# NOTE: this test is intentionally NOT named test_boundaryN_ -- that prefix
# is reserved for THIS PRD's own fixed 1-10 scenario numbering (see the
# module comment above test_boundary1), which scenarios 1-10 above already
# fully occupy. This is follow-up coverage (task 2967, from task 2961's
# grace re-probe + a reviewer test-coverage gap), not an 11th PRD scenario.
def test_drain_grace_reprobe_delayed_fresh_unit_verifies_and_stamps_clock(
    tmp_path: pathlib.Path,
) -> None:
    """Follow-up (task 2967, from task 2961's VERIFY_TIMEOUT grace re-probe
    + a reviewer test-coverage gap): the SUCCESSFUL grace re-probe under
    `--drain`.

    restart_and_verify()'s grace re-probe (task 2961,
    scripts/restart-all-orchestrators.sh: "...re-probing for up to
    ${VERIFY_GRACE}s more..." then "OK (... verified fresh during grace
    re-probe)") is covered on the non-drain path by tests/scripts/
    test_restart_all_orchestrators.py::
    test_unit_fresh_only_during_grace_still_verifies_and_stamps. Scenarios
    2-6 above cover fresh-on-first-check (test_boundary2) and never-fresh
    (test_boundary3) under --drain, but none exercise a unit that is still
    stale when VERIFY_TIMEOUT expires and only turns fresh during the grace
    re-probe window while --drain is active. This closes that gap against
    the boundary suite's REAL script + fake multi-unit systemctl harness.

    The run is on the script's virtual clock
    (shared.testing_script_virtual_clock), so the initial window holds
    exactly one probe and the flip lands on the third probe inside the grace
    whatever the host load (task 13575).

    The unit's heartbeat is fresh+idle so drain_gate is transparent (returns
    immediately with zero extra `show` calls), keeping the post-restart
    show-counter cadence identical to the non-drain reference test.
    """
    fleet_dir = tmp_path / "fleet"
    unit_r = synthetic_unit("reify")
    bin_dir, state_path = _boundary_make_fake_systemctl(
        tmp_path,
        running_units=[unit_r],
        units={unit_r: {"scenario": "delayed-fresh", "fresh_after": 2}},
    )
    vclock = install_virtual_clock(bin_dir, tmp_path / "virtual-clock")
    _boundary_write_heartbeat(fleet_dir, unit_r, merge_idle=True, ts_epoch=time.time())

    clock_file = tmp_path / "clock.json"
    assert not clock_file.exists()

    result = _boundary_run_drain_script(
        bin_dir, state_path, fleet_dir, clock_file,
        env={"RESTART_VERIFY_TIMEOUT": "1", "RESTART_VERIFY_GRACE_SECS": "5", **vclock.env},
    )

    assert result.returncode == 0, f"stdout={result.stdout!r} stderr={result.stderr!r}"
    assert "FAILED" not in result.stdout, (
        f"must not declare FAILED; got stdout={result.stdout!r}"
    )
    assert "re-probing" in result.stdout, (
        f"expected the grace re-probe line; got stdout={result.stdout!r}"
    )
    state = _boundary_load_state(state_path)
    assert ["--user", "restart", unit_r] in state["calls"], (
        f"expected a restart call for {unit_r}; got calls={state['calls']!r}"
    )
    assert clock_file.exists(), "a verified-fresh drain-aware restart must stamp the clock"
    stamped = json.loads(clock_file.read_text())
    assert isinstance(stamped["ts"], (int, float)), f"ts must be numeric; got {stamped!r}"
    assert state["units"][unit_r]["post_restart_shows"] == 3, (
        "with fresh_after=2 the script must stop probing exactly at the third "
        f"post-restart show; got state={state['units'][unit_r]!r}"
    )


# ---------------------------------------------------------------------------
# fused-memory: the probed constants and their contract with the server
# ---------------------------------------------------------------------------


def test_fused_memory_constants_exposed() -> None:
    """The module exposes the fused-memory unit name, port, and health URL."""
    wdog = _load_watchdog()
    assert wdog.FUSED_MEMORY_UNIT == "fused-memory.service"
    assert wdog.FUSED_MEMORY_PORT == 8002
    assert hasattr(wdog, "FUSED_MEMORY_HEALTH_URL"), (
        "Module must expose a FUSED_MEMORY_HEALTH_URL constant"
    )
    assert "8002" in wdog.FUSED_MEMORY_HEALTH_URL
    assert "/health" in wdog.FUSED_MEMORY_HEALTH_URL


def test_fused_memory_alive_constants_exposed() -> None:
    """The module exposes a /alive URL + timeout DISTINCT from the /health pair.

    The kill decision fetches /alive (task 3765); /health remains the readiness
    signal for --report's recon-busy column and the recon gate. The two are
    separate constants, not a rename — assert both survive.
    """
    wdog = _load_watchdog()
    assert hasattr(wdog, "FUSED_MEMORY_ALIVE_URL"), (
        "Module must expose a FUSED_MEMORY_ALIVE_URL constant"
    )
    assert hasattr(wdog, "FUSED_MEMORY_ALIVE_TIMEOUT_SECS"), (
        "Module must expose a FUSED_MEMORY_ALIVE_TIMEOUT_SECS constant"
    )
    assert str(wdog.FUSED_MEMORY_PORT) in wdog.FUSED_MEMORY_ALIVE_URL, (
        f"FUSED_MEMORY_ALIVE_URL ({wdog.FUSED_MEMORY_ALIVE_URL!r}) must be built "
        f"from FUSED_MEMORY_PORT ({wdog.FUSED_MEMORY_PORT})"
    )
    assert wdog.FUSED_MEMORY_ALIVE_URL.endswith("/alive"), (
        f"FUSED_MEMORY_ALIVE_URL must target /alive; got {wdog.FUSED_MEMORY_ALIVE_URL!r}"
    )
    # NOT a rename: /health must still exist for the recon-busy gate.
    assert wdog.FUSED_MEMORY_HEALTH_URL.endswith("/health"), (
        f"FUSED_MEMORY_HEALTH_URL must still target /health; got "
        f"{wdog.FUSED_MEMORY_HEALTH_URL!r}"
    )
    assert wdog.FUSED_MEMORY_ALIVE_URL != wdog.FUSED_MEMORY_HEALTH_URL, (
        "the aliveness and readiness URLs must stay distinct"
    )
    assert isinstance(wdog.FUSED_MEMORY_ALIVE_TIMEOUT_SECS, (int, float)), (
        f"FUSED_MEMORY_ALIVE_TIMEOUT_SECS must be numeric; got "
        f"{wdog.FUSED_MEMORY_ALIVE_TIMEOUT_SECS!r}"
    )
    assert wdog.FUSED_MEMORY_ALIVE_TIMEOUT_SECS > 0, (
        f"FUSED_MEMORY_ALIVE_TIMEOUT_SECS must be positive; got "
        f"{wdog.FUSED_MEMORY_ALIVE_TIMEOUT_SECS!r}"
    )


def test_watchdog_probed_routes_are_registered_in_fused_memory_server() -> None:
    """Every URL this watchdog probes must be a route fused-memory actually serves.

    Cross-package wire-contract guard, sitting alongside (not replacing) the
    config.yaml port guard below and copying its structure, including the
    fail-open skip. Neither side can import the other: tests/scripts/ runs
    under `uv run --project shared pytest tests/scripts/`, whose environment
    does not carry the fused-memory package, and orchestrator-watchdog.py is a
    stdlib-only systemd oneshot that could not import it at runtime either. So
    the server's routes are read as TEXT out of its @mcp.custom_route
    decorators.

    WHAT THIS DOES AND DOES NOT PROTECT (the tempting reading is wrong, and
    getting it wrong invites a harmful "fix"). A typo'd path 404s, and
    the PortAndHttp probe treats ANY HTTP response — 404 included — as ALIVE. That does
    NOT blind the kill decision: a 404 is still SERVED BY THE ASYNCIO LOOP, so
    a genuinely wedged loop fails to answer a mistyped path exactly as it fails
    to answer a correct one, and is still classified 'wedged' and killed. A
    typo only degrades the probe from "zero-I/O route served" to "router 404
    served" — both valid liveness signals, restart behaviour unchanged. (Which
    is also why the rollout window, watchdog deployed from the repo before
    fused-memory.service restarts carrying /alive, is safe rather than
    dangerous.)

    So this guard exists to keep the probe pointed at the INTENDED zero-I/O
    route — i.e. to stop the kill decision quietly drifting back onto a
    load-bearing one — not to stop the detector going blind. Do not "harden"
    the probe into rejecting non-200 on the strength of this test: that
    would resurrect the false-wedge class task 3765 removed, because /health's
    503-means-degraded-but-alive would start reading as dead.
    """
    wdog = _load_watchdog()

    tools_path = (
        REPO_ROOT / "fused-memory" / "src" / "fused_memory" / "server" / "tools.py"
    )
    if not tools_path.exists():
        pytest.skip(f"{tools_path} not reachable in this environment")

    registered = set(
        re.findall(r"""@mcp\.custom_route\(\s*['"]([^'"]+)['"]""", tools_path.read_text())
    )
    # A zero-match regex must fail LOUDLY rather than pass vacuously: a change
    # to the decorator syntax is itself the drift this test exists to catch.
    assert registered, (
        f"no @mcp.custom_route(...) registrations found in {tools_path} — the "
        "decorator syntax changed and this drift guard has gone blind"
    )

    import urllib.parse

    for const_name in ("FUSED_MEMORY_ALIVE_URL", "FUSED_MEMORY_HEALTH_URL"):
        path = urllib.parse.urlsplit(getattr(wdog, const_name)).path
        assert path in registered, (
            f"{const_name} probes {path!r}, which scripts/orchestrator-watchdog.py "
            f"expects but {tools_path} does not register "
            f"(registered routes: {sorted(registered)}). These two files live in "
            "packages that cannot import each other, so this text guard is the "
            "only thing holding the contract."
        )


def test_fused_memory_port_matches_configured_server_port() -> None:
    """FUSED_MEMORY_PORT must equal fused-memory/config/config.yaml's server.port.

    Config-drift guard mirroring test_watched_ports_match_configured_escalation_ports
    above: skipped gracefully if the config file is unreachable in this environment.
    """
    yaml = pytest.importorskip("yaml")
    wdog = _load_watchdog()

    config_path = REPO_ROOT / "fused-memory" / "config" / "config.yaml"
    if not config_path.exists():
        pytest.skip(f"{config_path} not reachable in this environment")
    cfg = yaml.safe_load(config_path.read_text())
    server = cfg.get("server") if isinstance(cfg, dict) else None
    port = server.get("port") if isinstance(server, dict) else None
    assert port is not None, f"{config_path}: missing 'server.port' (schema may have changed)"
    assert port == wdog.FUSED_MEMORY_PORT, (
        f"FUSED_MEMORY_PORT ({wdog.FUSED_MEMORY_PORT}) != "
        f"fused-memory/config/config.yaml server.port ({port})"
    )


class _FakeHealthResponse:
    """Minimal context-manager stand-in for urllib.request.urlopen's return value."""

    def __init__(self, status: int = 200) -> None:
        self.status = status

    def __enter__(self) -> "_FakeHealthResponse":
        return self

    def __exit__(self, *exc_info: object) -> bool:
        return False

    def getcode(self) -> int:
        return self.status


# ---------------------------------------------------------------------------
# fused-memory: a url-dispatching urlopen for the recon-busy /health fetch
# ---------------------------------------------------------------------------


def _install_url_dispatching_urlopen(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    outcomes: dict[str, object],
) -> list[str]:
    """Fake urlopen that answers PER URL; returns the list of urls it was asked for.

    *outcomes* maps a url to what that fetch does: an int status code (returned
    as a _FakeHealthResponse), an Exception instance (raised), or a callable
    (invoked with the url — e.g. pytest.fail, for "this url must never be
    fetched"). An unmapped url fails the test outright.

    This is what makes "probed /alive and NEVER /health" assertable: the two
    routes have opposite cost profiles (zero-I/O vs two backing-store
    round-trips), so which one the KILL decision fetches is the whole point of
    task 3765 and cannot be checked by a url-blind stub.
    """
    asked: list[str] = []

    def fake_urlopen(url, *args, **kwargs):
        asked.append(url)
        if url not in outcomes:
            pytest.fail(f"unexpected fetch of {url!r} (mapped: {sorted(outcomes)})")
        outcome = outcomes[url]
        if isinstance(outcome, Exception):
            raise outcome
        if callable(outcome):
            return outcome(url)
        if not isinstance(outcome, int):
            pytest.fail(
                f"outcome for {url!r} must be an int status code, an Exception "
                f"instance, or a callable — got {outcome!r}"
            )
        return _FakeHealthResponse(outcome)

    monkeypatch.setattr(wdog.urllib.request, "urlopen", fake_urlopen)
    return asked


# ---------------------------------------------------------------------------
# fused-memory: --report's recon-busy line
# ---------------------------------------------------------------------------


_SS_LISTEN_8002 = _SS_HEADER + "LISTEN 0      2048       127.0.0.1:8002      0.0.0.0:*\n"


def test_recon_busy_verdict_still_reads_health(monkeypatch: pytest.MonkeyPatch) -> None:
    """The recon gate was NOT collaterally repointed — it still reads /health.

    /alive carries no recon_busy field by construction, and
    scripts/recon_busy_check.py's parse_health() plus
    restart-fused-memory.sh's defer-if-busy gate depend on /health's exact
    body shape. Repointing this too would silently break the restart script's
    cycle-awareness.
    """
    wdog = _load_watchdog()
    body = json.dumps(
        {"status": "ok", "recon_busy": [{"project_id": "dark_factory", "run_id": "r1"}]}
    )
    _install_url_dispatching_urlopen(
        wdog,
        monkeypatch,
        {
            wdog.FUSED_MEMORY_HEALTH_URL: lambda _url: _FakeHealthBodyResponse(body),
            wdog.FUSED_MEMORY_ALIVE_URL: lambda url: pytest.fail(
                f"the recon-busy gate must NOT read {url} — it carries no recon_busy body"
            ),
        },
    )

    assert wdog._fused_memory_recon_busy_verdict() == "busy"


# ---------------------------------------------------------------------------
# _fused_memory_recon_busy_verdict() lazily reuses scripts/recon_busy_check.py,
# the classifier restart-fused-memory.sh reads; it degrades to 'unknown' on any
# fetch or import failure. The rest of fm's --report line is the supervision
# engine's report, pinned in tests/scripts/test_supervision.py.
# ---------------------------------------------------------------------------


class _FakeHealthBodyResponse:
    """urlopen stand-in whose .read() returns a fixed /health body as bytes.

    Distinct from _FakeHealthResponse (which only models a status code for the
    liveness probe): _fused_memory_recon_busy_verdict() reads the response
    BODY and runs it through recon_busy_check.parse_health()/classify().
    """

    def __init__(self, body: str) -> None:
        self._body = body.encode("utf-8")

    def __enter__(self) -> "_FakeHealthBodyResponse":
        return self

    def __exit__(self, *exc_info: object) -> bool:
        return False

    def read(self) -> bytes:
        return self._body


def _run_recon_busy_verdict_with_body(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch, body: str
) -> str:
    """Drive _fused_memory_recon_busy_verdict() with a faked /health *body*
    flowing through the REAL lazy-imported recon_busy_check.classify()."""

    def fake_urlopen(*args, **kwargs):
        return _FakeHealthBodyResponse(body)

    monkeypatch.setattr(wdog.urllib.request, "urlopen", fake_urlopen)
    return wdog._fused_memory_recon_busy_verdict()


def test_fused_memory_recon_busy_verdict_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    """A non-empty recon_busy list classifies as 'busy' (a full cycle is in flight)."""
    wdog = _load_watchdog()
    body = json.dumps(
        {"status": "ok", "recon_busy": [{"project_id": "dark_factory", "run_id": "r1"}]}
    )
    assert _run_recon_busy_verdict_with_body(wdog, monkeypatch, body) == "busy"


def test_fused_memory_recon_busy_verdict_idle_empty_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty recon_busy list classifies as 'idle'."""
    wdog = _load_watchdog()
    body = json.dumps({"status": "ok", "recon_busy": []})
    assert _run_recon_busy_verdict_with_body(wdog, monkeypatch, body) == "idle"


def test_fused_memory_recon_busy_verdict_idle_absent_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An absent recon_busy field classifies as 'idle'."""
    wdog = _load_watchdog()
    body = json.dumps({"status": "ok"})
    assert _run_recon_busy_verdict_with_body(wdog, monkeypatch, body) == "idle"


def test_fused_memory_recon_busy_verdict_unreachable_on_blank_body(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blank/whitespace body (unreachable/degraded endpoint) → 'unreachable'.

    The fetch SUCCEEDS but returns an unparseable body — recon_busy_check.
    parse_health() returns None and classify() maps that to 'unreachable'.
    This is the case distinct from an outright fetch exception (→ 'unknown').
    """
    wdog = _load_watchdog()
    assert _run_recon_busy_verdict_with_body(wdog, monkeypatch, "   ") == "unreachable"


def test_fused_memory_recon_busy_verdict_unknown_on_fetch_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Any fetch/import exception degrades to 'unknown' (fail-soft) and is logged."""
    wdog = _load_watchdog()

    def fake_urlopen(*args, **kwargs):
        raise ConnectionRefusedError("connection refused")

    monkeypatch.setattr(wdog.urllib.request, "urlopen", fake_urlopen)
    lines: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(lines))

    assert wdog._fused_memory_recon_busy_verdict() == "unknown"
    warnings = [line for line in lines if line.startswith("WARNING: ")]
    assert warnings, "the swallowed fetch exception must be logged"
    assert any("connection refused" in w for w in warnings), warnings


# ---------------------------------------------------------------------------
# fused-memory staleness: the FM_* constants FM_TIER's staleness row reads
# ---------------------------------------------------------------------------


def test_fm_deploy_clock_path_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_DEPLOY_CLOCK_PATH defaults to fm's OWN clock file, C1's FM_DEPLOY_CLOCK."""
    monkeypatch.delenv("FM_DEPLOY_CLOCK", raising=False)
    wdog = _load_watchdog()
    assert str(resolve(FM_DEPLOY_CLOCK, {})) == wdog.FM_DEPLOY_CLOCK_PATH


def test_fm_deploy_clock_path_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_DEPLOY_CLOCK_PATH honors the FM_DEPLOY_CLOCK env override.

    _load_watchdog() re-execs the module, so an env var set before the call is
    picked up at (re)import time — mirrors FLEET_DEPLOY_CLOCK_PATH's
    ORCH_FLEET_DEPLOY_CLOCK override.
    """
    monkeypatch.setenv("FM_DEPLOY_CLOCK", "/tmp/custom_fm_clock.json")
    wdog = _load_watchdog()
    assert wdog.FM_DEPLOY_CLOCK_PATH == "/tmp/custom_fm_clock.json"


def test_fm_deploy_clock_path_separate_from_fleet_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """fm's deploy clock must be a DIFFERENT file than the orchestrator fleet clock.

    fused-memory and the orchestrator fleet are independent deploy targets
    whose redeploy cadences must not couple — an orchestrator fleet redeploy
    must not reset fm's min-interval window and vice-versa.
    """
    monkeypatch.delenv("FM_DEPLOY_CLOCK", raising=False)
    monkeypatch.delenv("ORCH_FLEET_DEPLOY_CLOCK", raising=False)
    wdog = _load_watchdog()
    assert wdog.FM_DEPLOY_CLOCK_PATH != wdog.FLEET_DEPLOY_CLOCK_PATH


def test_fm_restart_min_interval_secs_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_RESTART_MIN_INTERVAL_SECS defaults to 28800 (8h) with no env override.

    Mirrors ORCH_RESTART_MIN_INTERVAL_SECS's 8h backstop cadence, but as fm's
    OWN independent knob.
    """
    monkeypatch.delenv("FM_RESTART_MIN_INTERVAL_SECS", raising=False)
    wdog = _load_watchdog()
    assert wdog.FM_RESTART_MIN_INTERVAL_SECS == 28800


def test_fm_restart_min_interval_secs_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_RESTART_MIN_INTERVAL_SECS honors a valid env override."""
    monkeypatch.setenv("FM_RESTART_MIN_INTERVAL_SECS", "60")
    wdog = _load_watchdog()
    assert wdog.FM_RESTART_MIN_INTERVAL_SECS == 60


def test_fm_restart_min_interval_secs_malformed_env_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed FM_RESTART_MIN_INTERVAL_SECS env value falls back to 28800.

    A typo'd env var must not crash the oneshot watchdog — fall-safe ethos,
    mirroring ORCH_RESTART_MIN_INTERVAL_SECS's malformed-env test.
    """
    monkeypatch.setenv("FM_RESTART_MIN_INTERVAL_SECS", "not-an-int")
    wdog = _load_watchdog()
    assert wdog.FM_RESTART_MIN_INTERVAL_SECS == 28800


def test_fm_staleness_redeploy_unit_constant() -> None:
    """FM_STALENESS_REDEPLOY_UNIT is the fixed transient redeploy unit name."""
    wdog = _load_watchdog()
    assert wdog.FM_STALENESS_REDEPLOY_UNIT == "fm-staleness-redeploy.service"


# ---------------------------------------------------------------------------
# fm's OWN deploy clock (data/fused-memory/last_redeploy_fused_memory.json),
# stamped by the `--stamp-fm-deploy-clock` subcommand the detached restart
# chains on its verified exit-0; the FM_TIER row's staleness gates read it.
# ---------------------------------------------------------------------------


def test_stamp_and_read_fm_deploy_clock_roundtrip(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """_stamp_fm_deploy_clock writes a {ts,iso} body (creating the parent dir)
    that read_clock_epoch reads back as float(ts)."""
    wdog = _load_watchdog()
    # Parent dir does NOT exist yet — the stamp must create it (makedirs).
    clock_file = tmp_path / "data" / "fused-memory" / "last_redeploy_fused_memory.json"
    assert not clock_file.parent.exists()
    monkeypatch.setattr(wdog, "FM_DEPLOY_CLOCK_PATH", str(clock_file))
    monkeypatch.setattr(wdog.time, "time", lambda: 1783000000.5)

    wdog._stamp_fm_deploy_clock()

    assert clock_file.exists(), "stamp must create the clock file and its parent dir"
    body = json.loads(clock_file.read_text())
    assert "ts" in body and "iso" in body, f"clock body must carry ts+iso: {body}"
    read_back = read_clock_epoch(str(clock_file), "fm-deploy clock", print)
    assert read_back == pytest.approx(1783000000.0)
    assert isinstance(read_back, float)


# ---------------------------------------------------------------------------
# task 4823: the fm deploy clock's stamp carries provenance in its own right.
#
# The stamp_clock primitive's half of the contract, and why every key is named
# through the df_pytest_isolation constants, is pinned in
# tests/scripts/test_watchdog_state.py.
# ---------------------------------------------------------------------------

# A stand-in for a real uuid4().hex; the shape a live session actually stamps.
_SESSION_TOKEN_SENTINEL = "3f9c1a8b2d7e4f60a5b3c1d9e7f50246"


def test_the_fm_deploy_clock_stamp_carries_provenance(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """The fm clock covered EXPLICITLY, not by inheritance from stamp_clock.

    It is the second PROTECTED_DEPLOY_CLOCK_RELPATHS entry and the one the
    measured 2026-08-28 incidents actually pointed at — the genuine event there
    was a fused-memory component redeploy, not an orchestrator one — so the path
    that stamps it must be shown to carry provenance in its own right.
    """
    wdog = _load_watchdog()
    monkeypatch.setenv(PYTEST_SESSION_TOKEN_ENV, _SESSION_TOKEN_SENTINEL)
    clock_file = tmp_path / "data" / "fused-memory" / "last_redeploy_fused_memory.json"
    monkeypatch.setattr(wdog, "FM_DEPLOY_CLOCK_PATH", str(clock_file))

    wdog._stamp_fm_deploy_clock()

    body = json.loads(clock_file.read_text())
    assert body[CLOCK_PROVENANCE_SOURCE_KEY] == "orchestrator-watchdog.py"
    assert body[CLOCK_PROVENANCE_SESSION_KEY] == _SESSION_TOKEN_SENTINEL


def test_cli_stamp_fm_deploy_clock_subcommand(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """--stamp-fm-deploy-clock stamps the FM_DEPLOY_CLOCK path and runs nothing else."""
    clock = tmp_path / "fm-deploy.json"
    state = tmp_path / "watchdog-fused-memory.json"
    monkeypatch.setenv("FM_DEPLOY_CLOCK", str(clock))
    monkeypatch.setenv("FM_WATCHDOG_STATE", str(state))
    wdog = _load_watchdog()
    for name in (*TIMER_PASSES, "report"):
        monkeypatch.setattr(
            wdog, name, lambda *_a, name=name, **_k: pytest.fail(f"{name} must not run under --stamp")
        )
    host = FakeHost()

    assert wdog._cli(["--stamp-fm-deploy-clock"], host=host) == 0
    assert read_clock_epoch(str(clock), "fm-deploy clock", print) is not None
    assert host.calls == []
    assert not state.exists()


# ---------------------------------------------------------------------------
# fused-memory: the staleness redeploy payload FM_TIER registers
# ---------------------------------------------------------------------------


_FM_DRAIN_FAKE_SYSTEMCTL = """#!/usr/bin/env bash
polls=$(cat "$FAKE_STATE_DIR/journal_polls" 2>/dev/null || echo 0)
echo "$* polls=$polls" >> "$FAKE_STATE_DIR/systemctl.log"
"""

# The running run finishes on the third poll: only then does the drained marker appear.
_FM_DRAIN_FAKE_JOURNALCTL = """#!/usr/bin/env bash
polls=$(( $(cat "$FAKE_STATE_DIR/journal_polls" 2>/dev/null || echo 0) + 1 ))
echo "$polls" > "$FAKE_STATE_DIR/journal_polls"
if [[ $polls -ge 3 ]]; then
    echo "Harness fully drained — safe to restart"
fi
"""

_FM_DRAIN_FAKE_CURL = "#!/usr/bin/env bash\nexit 0\n"


def test_fm_staleness_redeploy_payload_drains_until_the_running_run_finishes_then_stamps(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registered `bash -c` payload, run for real against fake systemctl,
    journalctl and curl, drains under the shared bound and stamps the fm clock.

    The payload resolves the restart script beside the watchdog module, so it
    runs this tree's copy, not the live checkout's.
    """
    clock_path = tmp_path / "fm_clock.json"
    monkeypatch.setenv("FM_DEPLOY_CLOCK", str(clock_path))
    wdog = _load_watchdog()
    cmd = list(wdog.FM_TIER.staleness.redeploy.argv)

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    for name, body in (
        ("systemctl", _FM_DRAIN_FAKE_SYSTEMCTL),
        ("journalctl", _FM_DRAIN_FAKE_JOURNALCTL),
        ("curl", _FM_DRAIN_FAKE_CURL),
    ):
        fake = bin_dir / name
        fake.write_text(body)
        fake.chmod(0o755)

    env = dict(os.environ)
    env["PATH"] = f"{bin_dir}{os.pathsep}{env.get('PATH', '')}"
    env["FAKE_STATE_DIR"] = str(state_dir)
    env["ORCH_FLEET_LEASE"] = str(tmp_path / "lease.json")
    env["FM_DEPLOY_CLOCK"] = str(clock_path)
    env["DRAIN_POLL_INTERVAL"] = "0"
    env["HEALTH_TIMEOUT"] = "5"
    env.pop("DRAIN_TIMEOUT", None)

    result = run_in_new_session(cmd, env=env, timeout=_boundary_drain_run_budget())

    assert result.returncode == 0, (
        f"payload must exit 0: rc={result.returncode}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    systemctl_log = (state_dir / "systemctl.log").read_text().splitlines()
    signal_idx = next(
        (i for i, line in enumerate(systemctl_log)
         if line.startswith("--user kill --kill-who=main --signal=SIGUSR1 fused-memory ")),
        None,
    )
    restart_idx = next(
        (i for i, line in enumerate(systemctl_log)
         if line.startswith("--user restart fused-memory ")),
        None,
    )
    assert signal_idx is not None and restart_idx is not None and signal_idx < restart_idx, (
        f"the payload must send SIGUSR1 before it restarts fused-memory: {systemctl_log}"
    )
    restart_polls = int(systemctl_log[restart_idx].rsplit("polls=", 1)[1])
    assert restart_polls >= 3, (
        "the restart must wait for the drained marker (the running run finishing on "
        f"the third journal poll): {systemctl_log}"
    )
    draining = [line for line in result.stdout.splitlines() if line.startswith("Draining")]
    assert draining and f"{FM_DRAIN_MAX_WAIT_SECS}s" in draining[0], (
        f"the drain must announce the shared bound FM_DRAIN_MAX_WAIT_SECS: {result.stdout}"
    )
    assert "recon_gate:" not in result.stdout, (
        f"the backstop must not take the default recon gate: {result.stdout}"
    )
    assert "Drain timed out" not in result.stderr, result.stderr
    stamped = json.loads(clock_path.read_text())
    assert isinstance(stamped.get("ts"), int), (
        f"the chained stamp must write the fm clock after the verified restart: {stamped}"
    )


# ---------------------------------------------------------------------------
# Part C: transient-unit registration outcomes (task 4131, task item 5)
#
# Both staleness delegates used to discard systemd-run's CompletedProcess
# entirely, so a genuine registration failure was indistinguishable from the
# benign in-flight collision their own docstrings describe — and a persistent
# failure was invisible in the journal. These pin the classification.
#
# MEASURED ON THIS HOST, because the obvious reading of "check the exit code"
# is FALSIFIED: `systemd-run --user --collect --no-block --unit=X` exits 1 for
# a name collision ("Unit X was already loaded or has a fragment file"), 1 for
# an unrecognised option, and 1 for a missing executable. The exit CODE alone
# cannot carry the distinction, so a test asserting that it can would be
# un-GREENable. The discriminator that WAS measured to work is a structured
# state probe: during a live collision `systemctl --user is-active X` prints
# "active" (rc=0); for a never-registered or already-collected unit it prints
# "inactive" (rc=4). Everything below is written against that, and against
# systemd's own ActiveState enum rather than any human-readable message.
#
# The fused-memory tier's registration outcomes are the supervision engine's,
# pinned in tests/scripts/test_supervision.py.
# ---------------------------------------------------------------------------

_REGISTRATION_DELEGATES = [
    ("_delegate_fleet_restart", "orch-fleet-staleness-redeploy.service"),
]

# What an operator greps for. The in-flight line must NOT match it — that is
# the entire deliverable of task item (5).
_REGISTRATION_FAILURE_TOKEN = "fail"


def _registration_run(
    calls: list[list[str]],
    *,
    register_rc: int = 0,
    register_stderr: str = "",
    register_raises: BaseException | None = None,
    probe_stdout: str = "inactive\n",
    probe_rc: int = 4,
    probe_raises: BaseException | None = None,
):
    """A subprocess.run stand-in dispatching on argv[0] (systemd-run vs systemctl).

    Records every call into *calls* so a test can assert how many probes fired
    as well as what was logged.
    """

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        if cmd[0] == "systemd-run":
            if register_raises is not None:
                raise register_raises
            return subprocess.CompletedProcess(
                cmd, register_rc, stdout="", stderr=register_stderr
            )
        if cmd[0] == "systemctl":
            if probe_raises is not None:
                raise probe_raises
            return subprocess.CompletedProcess(
                cmd, probe_rc, stdout=probe_stdout, stderr=""
            )
        raise AssertionError(f"unexpected command in a registration test: {cmd}")

    return fake_run


def _probe_calls(calls: list[list[str]]) -> list[list[str]]:
    return [c for c in calls if c[0] == "systemctl"]


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_registration_happy_path_probes_nothing_and_reports_no_failure(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """Exit 0: ONE subprocess call, and systemd-run's banner survives capture.

    The path that runs ~always must not grow a second subprocess call — that is
    also the compatibility constraint the existing argv-shape tests encode
    (`len(calls) == 1`). Capturing the banner rather than letting it reach the
    journal raw is what makes the registration attributable to the watchdog's
    own log prefix.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    banner = f"Running as unit: {unit}"
    monkeypatch.setattr(
        subprocess, "run", _registration_run(calls, register_rc=0, register_stderr=banner)
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()

    assert len(calls) == 1, f"the happy path must make exactly one call: {calls}"
    assert _probe_calls(calls) == [], "no state probe may fire on a successful registration"
    assert not any(_REGISTRATION_FAILURE_TOKEN in m.lower() for m in log_messages), (
        f"a successful registration must not read as a failure: {log_messages}"
    )
    assert any(banner in m for m in log_messages), (
        f"systemd-run's captured banner must be surfaced, not swallowed: {log_messages}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_registration_collision_reports_the_redeploy_as_in_flight(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """Non-zero exit + an ACTIVE unit is the benign overlap, and must not read as a failure."""
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(calls, register_rc=1, probe_stdout="active\n", probe_rc=0),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()

    assert len(_probe_calls(calls)) == 1, f"exactly one state probe must fire: {calls}"
    assert unit in _probe_calls(calls)[0], f"the probe must name the unit: {calls}"
    in_flight = [m for m in log_messages if unit in m and "in flight" in m.lower()]
    assert in_flight, f"the collision must be reported as already in flight: {log_messages}"
    assert not any(_REGISTRATION_FAILURE_TOKEN in m.lower() for m in log_messages), (
        f"a benign collision must not read as a failure: {log_messages}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
@pytest.mark.parametrize("register_rc", [1, 203])
def test_registration_failure_reports_the_exit_code_and_the_reason(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str, register_rc: int
) -> None:
    """Non-zero exit + an INACTIVE unit is a genuine failure, reported with its reason.

    "The exit code is checked and logged" is the task's literal ask, so the
    integer must appear — but a bare number is not actionable, which is why
    systemd-run's own captured stderr rides along.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    reason = "Failed to find executable /nonexistent/binary: No such file or directory"
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(
            calls,
            register_rc=register_rc,
            register_stderr=reason,
            probe_stdout="inactive\n",
            probe_rc=4,
        ),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()

    assert len(_probe_calls(calls)) == 1, f"exactly one state probe must fire: {calls}"
    loud = [m for m in log_messages if _REGISTRATION_FAILURE_TOKEN in m.lower()]
    assert loud, f"a genuine registration failure must be reported loudly: {log_messages}"
    assert any(unit in m for m in loud), f"the failure must name the unit: {loud}"
    assert any(str(register_rc) in m for m in loud), (
        f"the failure must carry systemd-run's exit code {register_rc}: {loud}"
    )
    assert any(reason in m for m in loud), (
        f"the failure must carry systemd-run's captured stderr, not just a number: {loud}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_a_failure_with_nothing_captured_still_says_the_capture_was_empty(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """An empty stderr must render as a placeholder, not as a truncated line.

    The failure line interpolates systemd-run's capture, so an empty one would
    otherwise end in a bare colon — indistinguishable in the journal from a
    line that was cut off, and it silently loses the fact that systemd-run
    explained nothing. The exit code is the whole of what is known, and the
    placeholder is what says so.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(
            calls,
            register_rc=203,
            register_stderr="",
            probe_stdout="inactive\n",
            probe_rc=4,
        ),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()

    loud = [m for m in log_messages if _REGISTRATION_FAILURE_TOKEN in m.lower()]
    assert loud, f"an empty capture must not silence the failure: {log_messages}"
    assert any("203" in m for m in loud), (
        f"the exit code is all that is known here, so it must survive: {loud}"
    )
    assert any("<no stderr captured>" in m for m in loud), (
        f"an empty capture must be stated, not rendered as a dangling colon: {loud}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_a_successful_registration_with_no_banner_stays_silent(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """Exit 0 with nothing captured logs NOTHING — the empty-capture branch.

    The happy path runs on essentially every stale tick, so relaying an empty
    banner would add a content-free line per tick to the journal this task
    exists to make readable. Paired with the banner-surfacing arm above, this
    pins both sides of `if banner:`.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    monkeypatch.setattr(
        subprocess, "run", _registration_run(calls, register_rc=0, register_stderr="")
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()

    assert len(calls) == 1, f"the happy path must make exactly one call: {calls}"
    assert log_messages == [], (
        f"an empty banner has nothing to report, so it must not be relayed: {log_messages}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_the_two_registration_outcomes_are_distinguishable(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """THE assertion the task exists to make true: same exit code, different line.

    Both runs exit 1 — exactly as measured on this host — so the only thing
    that separates them is the state probe. An operator grepping the journal
    must be able to select one and not the other.
    """
    wdog = _load_watchdog()

    def run_with(probe_stdout: str, probe_rc: int) -> tuple[list[str], list[list[str]]]:
        messages: list[str] = []
        calls: list[list[str]] = []
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                subprocess,
                "run",
                _registration_run(
                    calls, register_rc=1, probe_stdout=probe_stdout, probe_rc=probe_rc
                ),
            )
            mp.setattr(wdog, "log", recording_journal(messages))
            getattr(wdog, delegate)()
        return messages, calls

    in_flight, in_flight_calls = run_with("active\n", 0)
    failed, failed_calls = run_with("inactive\n", 4)

    # The recorder is bound per arm rather than thrown away, because "the probe
    # is what separates them" is the mechanism under test: two different lines
    # produced WITHOUT a probe would satisfy every assertion below.
    assert len(_probe_calls(in_flight_calls)) == 1, (
        f"the in-flight line must come from a state probe: {in_flight_calls}"
    )
    assert len(_probe_calls(failed_calls)) == 1, (
        f"the failure line must come from a state probe: {failed_calls}"
    )
    assert in_flight and failed, f"both outcomes must log: {in_flight} / {failed}"
    assert in_flight != failed, (
        f"an in-flight collision and a genuine failure must not log the same line: {failed}"
    )
    selected = [
        m
        for m in in_flight + failed
        if _REGISTRATION_FAILURE_TOKEN in m.lower() and unit in m
    ]
    assert len(selected) == 1, (
        f"one grep token must select exactly one of the two outcomes, got {selected}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_an_unclassifiable_registration_falls_loud(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """A probe that cannot answer must NOT be excused as a benign collision.

    no-silent-fail-soft: an outcome we cannot classify is reported as a
    failure, never downgraded. The probe's own error must also not escape.
    Every way the probe can fail is swept in tests/scripts/test_systemd_host.py;
    this pins the watchdog's journal for one of them.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(
            calls, register_rc=1, probe_raises=PermissionError(1, "Operation not permitted")
        ),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()  # must not raise

    assert len(_probe_calls(calls)) == 1, f"the probe must have been attempted: {calls}"
    assert any(
        _REGISTRATION_FAILURE_TOKEN in m.lower() and unit in m for m in log_messages
    ), f"an unclassifiable registration must be reported loudly: {log_messages}"


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_a_probe_error_reports_systemd_runs_own_reason_not_the_probes(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """A probe failure must not be misreported AS the registration's failure.

    Two facts survive a probe error, separately and accurately: the probe says
    it could not answer, and the caller says what systemd-run actually did.
    This is what forbids routing the probe's exception into
    _register_transient_unit's own handler, whose line reads "systemd-run
    registration of {unit} failed: {exc!r}" — attributing the probe's error to
    a registration that in fact returned a real exit code and a real stderr the
    operator needs to act on.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    probe_marker = "probe-could-not-answer-sentinel"
    reason = "Failed to start transient service unit: Bad message"
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(
            calls,
            register_rc=203,
            register_stderr=reason,
            probe_raises=PermissionError(1, probe_marker),
        ),
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()  # must not raise

    attributed = [m for m in log_messages if "203" in m and reason in m]
    assert attributed, (
        "the failure line must carry systemd-run's OWN exit code and stderr, "
        f"not the probe's exception: {log_messages}"
    )
    assert not any(probe_marker in m for m in attributed), (
        f"the probe's error must not be reported as the registration's reason: {attributed}"
    )
    assert any(unit in m and "probe" in m.lower() for m in log_messages), (
        f"the probe must still report its own inability, on its own line: {log_messages}"
    )


def test_a_fleet_probe_error_does_not_abort_the_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fleet registration probe that raises must not drop the fm staleness pass or the observers.

    staleness_pass() runs FOR REAL here (its helpers stubbed to present one
    stale unit) so the delegation is reached the way a live tick reaches it.
    """
    wdog = _load_watchdog()
    reached: list[str] = []
    calls: list[list[str]] = []

    monkeypatch.setattr(wdog, "main", lambda: reached.append("main"))
    monkeypatch.setattr(
        wdog, "unit_parity_pass", lambda *_: reached.append("unit_parity_pass")
    )
    monkeypatch.setattr(
        wdog, "triage_watchdog_pass", lambda *_a, **_k: reached.append("triage_watchdog_pass")
    )
    monkeypatch.setattr(wdog, "log", recording_journal([]))
    host = _stale_fm_host()

    unit = "orchestrator-probe-escape.service"
    commit_epoch = int(time.time()) - wdog.STALENESS_GRACE_SECS - 100
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog, "_enumerate_running_units", lambda: [unit])
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(
        wdog, "_unit_start_elapsed_secs", lambda _u: float(wdog.STARTUP_GRACE_SECS * 10)
    )
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)
    monkeypatch.setattr(
        subprocess,
        "run",
        _registration_run(
            calls,
            register_rc=1,
            probe_raises=PermissionError(1, "Operation not permitted"),
        ),
    )

    assert wdog._cli([], host=host) == 0, "a probe error must not turn a tick into a crash"
    assert _probe_calls(calls), (
        f"the stale unit must have reached the delegation and its probe: {calls}"
    )
    assert reached == ["main", "unit_parity_pass", "triage_watchdog_pass"]
    assert host.systemd.registrations, "the fm staleness pass must still run after a fleet probe error"


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
@pytest.mark.parametrize(
    "register_error",
    [
        FileNotFoundError(2, "No such file or directory", "systemd-run"),
        subprocess.TimeoutExpired("systemd-run", 10),
    ],
    ids=["missing-binary", "timeout"],
)
def test_a_registration_that_never_ran_is_logged_and_never_probed(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str, register_error: BaseException
) -> None:
    """Fail-soft preserved, and no probe on a path where no unit was submitted.

    The existing _swallows_timeout / _swallows_missing_binary tests cover the
    not-raising half; this adds the half that keeps the new classification from
    probing a unit name that was never registered.
    """
    wdog = _load_watchdog()
    calls: list[list[str]] = []
    log_messages: list[str] = []
    monkeypatch.setattr(
        subprocess, "run", _registration_run(calls, register_raises=register_error)
    )
    monkeypatch.setattr(wdog, "log", recording_journal(log_messages))

    getattr(wdog, delegate)()  # must not raise

    assert log_messages, "a registration that never ran must still be logged"
    assert _probe_calls(calls) == [], (
        f"nothing was registered, so there is nothing to classify: {calls}"
    )


@pytest.mark.parametrize(("delegate", "unit"), _REGISTRATION_DELEGATES)
def test_classification_never_rewrites_what_was_registered(
    monkeypatch: pytest.MonkeyPatch, delegate: str, unit: str
) -> None:
    """Classification is strictly observational: the argv is byte-identical.

    A non-zero exit must not retry, reshape or re-submit the command — only
    report what happened to it.
    """
    wdog = _load_watchdog()

    def argv_for(register_rc: int, probe_stdout: str, probe_rc: int) -> list[str]:
        calls: list[list[str]] = []
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                subprocess,
                "run",
                _registration_run(
                    calls,
                    register_rc=register_rc,
                    probe_stdout=probe_stdout,
                    probe_rc=probe_rc,
                ),
            )
            mp.setattr(wdog, "log", recording_journal([]))
            getattr(wdog, delegate)()
        registrations = [c for c in calls if c[0] == "systemd-run"]
        assert len(registrations) == 1, f"exactly one registration attempt: {calls}"
        return registrations[0]

    happy = argv_for(0, "inactive\n", 4)
    collided = argv_for(1, "active\n", 0)
    failed = argv_for(1, "inactive\n", 4)

    assert collided == happy, f"a collision must not change the argv: {collided}"
    assert failed == happy, f"a failure must not change the argv: {failed}"
    assert f"--unit={unit}" in happy, f"argv must fire the fixed transient unit name: {happy}"


# ---------------------------------------------------------------------------
# The module journal is scripts/_systemd.py::JournalLog (S24 β). Its bound,
# stderr fallback and never-raises contract are pinned in
# tests/scripts/test_systemd_host.py; these pin the watchdog's wiring to it.
# ---------------------------------------------------------------------------


def test_the_module_journal_is_the_shared_journal_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    seen: list[tuple[list[str], object]] = []

    def fake_run(cmd, **kwargs):
        seen.append((list(cmd), kwargs.get("input")))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    wdog.log("hello")
    wdog.log.warning("x")

    assert seen == [
        (["systemd-cat", "-t", "orchestrator-watchdog"], "hello"),
        (["systemd-cat", "-t", "orchestrator-watchdog"], "WARNING: x"),
    ]


def test_the_modules_own_warning_sites_route_through_the_journal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    lines: list[str] = []

    def fake_run(cmd, **kwargs):
        raise RuntimeError("boom: git subprocess exploded")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(wdog, "log", recording_journal(lines))

    assert wdog._newest_watched_commit_epoch() is None
    assert [line for line in lines if line.startswith("WARNING: ")] == lines
    assert len(lines) == 1, lines


# ---------------------------------------------------------------------------
# orchestrator-watchdog.service TimeoutStartSec pin (task 3392)
# ---------------------------------------------------------------------------


def test_service_bounds_the_whole_tick() -> None:
    """TimeoutStartSec must be present under [Service], finite, and above the
    script's own worst-case sequential subprocess bound.

    systemd disables TimeoutStartSec for Type=oneshot by default, and the
    timer's OnUnitActiveSec measures from the unit's last activation — so a
    tick that never returns does not merely run late, it ENDS supervision:
    the timer never re-triggers and nothing reports it. The bound must clear
    the script's own worst realistic sequential path (main() walking all 7
    WATCHED units plus the fm liveness pass plus the staleness passes,
    each unit's own children already individually bounded) — roughly 1100s —
    or the whole-tick kill could land mid-way through a legitimate multi-unit
    restart rather than only on a genuine wedge.

    systemd honours TimeoutStartSec= only in [Service]; under [Unit] or
    [Install] it is silently ignored, which would leave the tick unbounded
    again while a presence-only check still passed — so the section is
    asserted, not just the line.
    """
    service_path = REPO_ROOT / "scripts" / "orchestrator-watchdog.service"
    unit = service_path.read_text(encoding="utf-8")
    sections = parse_sections(unit)

    def _values(lines: list[str]) -> list[str]:
        return [
            ln.split("=", 1)[1].strip()
            for ln in lines
            if ln.startswith("TimeoutStartSec=")
        ]

    misplaced = {
        name: _values(lines)
        for name, lines in sections.items()
        if name != "Service" and _values(lines)
    }
    assert not misplaced, (
        f"TimeoutStartSec= outside [Service] is silently ignored by systemd, "
        f"leaving the tick unbounded: {misplaced}"
    )

    values = _values(sections.get("Service", []))
    assert len(values) == 1, (
        f"expected exactly one TimeoutStartSec= under [Service]: {values}"
    )
    assert values[0].isdigit(), (
        f"TimeoutStartSec={values[0]!r} is not a plain seconds count; "
        "'infinity' would leave the tick unbounded and a unit suffix is not "
        "parsed here — keep it a bare integer"
    )
    assert int(values[0]) > 1100, (
        f"TimeoutStartSec={values[0]} does not clear the script's own "
        "~1100s worst-case sequential path (7 WATCHED units + fm liveness + "
        "the staleness passes), so the whole-tick kill could land on a "
        "legitimate multi-unit restart tick instead of only a genuine wedge"
    )



# ---------------------------------------------------------------------------
# fused-memory liveness: the env knobs FM_TIER's streak and revive cap read (task 3764)
# ---------------------------------------------------------------------------


def test_fm_liveness_streak_threshold_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_LIVENESS_STREAK_THRESHOLD defaults to 3 consecutive non-healthy verdicts."""
    monkeypatch.delenv("FM_LIVENESS_STREAK_THRESHOLD", raising=False)
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_THRESHOLD == 3


def test_fm_liveness_streak_threshold_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_LIVENESS_STREAK_THRESHOLD honors a valid env override."""
    monkeypatch.setenv("FM_LIVENESS_STREAK_THRESHOLD", "5")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_THRESHOLD == 5


def test_fm_liveness_streak_threshold_malformed_env_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed FM_LIVENESS_STREAK_THRESHOLD falls back to 3, not a crash."""
    monkeypatch.setenv("FM_LIVENESS_STREAK_THRESHOLD", "three")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_THRESHOLD == 3


@pytest.mark.parametrize("raw", ["0", "-1", "-7"])
def test_fm_liveness_streak_threshold_clamps_to_at_least_one(
    monkeypatch: pytest.MonkeyPatch, raw: str
) -> None:
    """A non-positive FM_LIVENESS_STREAK_THRESHOLD is CLAMPED to 1, not honoured.

    0/-1 parse fine, so the try/except fallback cannot catch them. Left
    unclamped, `streak < FM_LIVENESS_STREAK_THRESHOLD` would never hold (the
    recorder always returns >=1), silently restoring the exact
    one-non-healthy-verdict-per-kill behaviour this task removes. The other
    two knobs in this block DO treat <=0 as "disable", so an operator
    reasonably tries the same spelling here — it must fail safe.
    """
    monkeypatch.setenv("FM_LIVENESS_STREAK_THRESHOLD", raw)
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_THRESHOLD == 1


def test_fm_liveness_streak_max_age_secs_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_LIVENESS_STREAK_MAX_AGE_SECS defaults to 300 (5x the 60s timer cadence)."""
    monkeypatch.delenv("FM_LIVENESS_STREAK_MAX_AGE_SECS", raising=False)
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_MAX_AGE_SECS == 300


def test_fm_liveness_streak_max_age_secs_env_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """FM_LIVENESS_STREAK_MAX_AGE_SECS honors a valid env override."""
    monkeypatch.setenv("FM_LIVENESS_STREAK_MAX_AGE_SECS", "42")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_MAX_AGE_SECS == 42


def test_fm_liveness_streak_max_age_secs_malformed_env_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed FM_LIVENESS_STREAK_MAX_AGE_SECS falls back to 300, not a crash."""
    monkeypatch.setenv("FM_LIVENESS_STREAK_MAX_AGE_SECS", "5m")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_STREAK_MAX_AGE_SECS == 300


def test_fm_liveness_restart_min_interval_secs_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FM_LIVENESS_RESTART_MIN_INTERVAL_SECS defaults to 3600 (1h)."""
    monkeypatch.delenv("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", raising=False)
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS == 3600


def test_fm_liveness_restart_min_interval_secs_env_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FM_LIVENESS_RESTART_MIN_INTERVAL_SECS honors a valid env override."""
    monkeypatch.setenv("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", "60")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS == 60


def test_fm_liveness_restart_min_interval_secs_malformed_env_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed FM_LIVENESS_RESTART_MIN_INTERVAL_SECS falls back to 3600.

    A typo'd env var must not crash the oneshot watchdog — fall-safe ethos,
    mirroring FM_RESTART_MIN_INTERVAL_SECS's malformed-env test.
    """
    monkeypatch.setenv("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", "1h")
    wdog = _load_watchdog()
    assert wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS == 3600


def test_fm_liveness_streak_threshold_exceeds_longest_observed_stall(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DERIVED INVARIANT: the required non-response window must exceed the evidence.

    The controlled experiment (2026-08-06 07:14-09:14Z, kill path disconnected)
    recorded six /health stalls >=8s, four >15s, three exceeding a 25s probe
    cap — and every single one SELF-RECOVERED. The watchdog ticks every 60s
    (orchestrator-watchdog.timer's OnUnitActiveSec=60), so N consecutive
    non-healthy verdicts demand N*60s of CONTINUOUS non-response. That window
    must strictly exceed the longest observed transient stall, otherwise a
    stall the system recovers from on its own can still get fused-memory
    killed — which is the exact defect this task fixes.

    Asserted as a derived property rather than only the literal default so the
    load-bearing relationship survives a future retune of the number.
    """
    monkeypatch.delenv("FM_LIVENESS_STREAK_THRESHOLD", raising=False)
    wdog = _load_watchdog()
    longest_observed_stall_secs = 25
    tick_cadence_secs = 60
    assert wdog.FM_LIVENESS_STREAK_THRESHOLD * tick_cadence_secs > longest_observed_stall_secs, (
        f"FM_LIVENESS_STREAK_THRESHOLD={wdog.FM_LIVENESS_STREAK_THRESHOLD} at a "
        f"{tick_cadence_secs}s cadence requires only "
        f"{wdog.FM_LIVENESS_STREAK_THRESHOLD * tick_cadence_secs}s of continuous "
        f"non-response, which does not exceed the longest observed "
        f"({longest_observed_stall_secs}s+) SELF-RECOVERING /health stall"
    )


def test_fm_liveness_restart_min_interval_exceeds_worst_observed_lifetime(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DERIVED INVARIANT: the cap must exceed the worst observed instance lifetime.

    The pathological behaviour this task bounds is fused-memory instances being
    killed and re-killed; the worst observed lifetime was ~53 minutes (3180s).
    The min-interval cap must strictly EXCEED that, so that even a WRONG
    liveness verdict cannot reproduce the observed pathology. A cap SHORTER
    than the observed lifetime (e.g. 900s) would make the failure mode worse,
    not better — it would license a 15-minute lifetime.

    Also pinned: the liveness cap stays well below the staleness pass's
    deliberately-slow 8h deploy cadence, since a brokenness revive must react
    faster than a scheduled deploy (I5).
    """
    monkeypatch.delenv("FM_LIVENESS_RESTART_MIN_INTERVAL_SECS", raising=False)
    monkeypatch.delenv("FM_RESTART_MIN_INTERVAL_SECS", raising=False)
    wdog = _load_watchdog()
    worst_observed_instance_lifetime_secs = 3180  # 53 min
    assert (
        worst_observed_instance_lifetime_secs < wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS
    ), (
        f"FM_LIVENESS_RESTART_MIN_INTERVAL_SECS="
        f"{wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS} does not exceed the "
        f"{worst_observed_instance_lifetime_secs}s worst observed pathological "
        f"instance lifetime, so even a wrong verdict could reproduce it"
    )
    assert (
        wdog.FM_LIVENESS_RESTART_MIN_INTERVAL_SECS < wdog.FM_RESTART_MIN_INTERVAL_SECS
    ), (
        "a brokenness revive must react faster than the scheduled fm deploy "
        "cadence (I5)"
    )


# ---------------------------------------------------------------------------
# Part D: the fm deploy clock still round-trips through the shared state
# primitives (task 3764). The primitives' own contract tests live in
# tests/scripts/test_watchdog_state.py.
# ---------------------------------------------------------------------------


def test_fm_deploy_clock_still_roundtrips_through_shared_helpers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """REGRESSION: the existing deploy-clock pair still round-trips unchanged.

    _stamp_fm_deploy_clock and the shared read_clock_epoch are thin
    wrappers over the shared helpers in this task. Their observable contract —
    a {ts, iso} body, read back as float(ts), with the parent dir created —
    must not change, and the wrappers must read their module-global path at
    CALL time so monkeypatching wdog.FM_DEPLOY_CLOCK_PATH keeps working.
    """
    wdog = _load_watchdog()
    clock_file = tmp_path / "data" / "fused-memory" / "last_redeploy_fused_memory.json"
    assert not clock_file.parent.exists()
    monkeypatch.setattr(wdog, "FM_DEPLOY_CLOCK_PATH", str(clock_file))
    monkeypatch.setattr(wdog.time, "time", lambda: 1783000000.5)

    wdog._stamp_fm_deploy_clock()

    body = json.loads(clock_file.read_text())
    assert "ts" in body and "iso" in body, f"clock body must still carry ts+iso: {body}"
    read_back = read_clock_epoch(str(clock_file), "fm-deploy clock", print)
    assert read_back == pytest.approx(1783000000.0)
    assert isinstance(read_back, float)


# ---------------------------------------------------------------------------
# The redeploy lease, read through shared.fleet_coordination (S24 C2)
#
# "In flight" is a held sweep lock (C2 L2), so every gate below is driven by a
# REAL lock taken in-process with shared.testing_fleet_lease.hold_sweep_lock;
# C2 reads ORCH_FLEET_LEASE at call time, so a per-test lease file is the seam.
# The classify matrix itself (pid, age, unusable and legacy bodies) lives in
# shared/tests/test_fleet_coordination.py.
# ---------------------------------------------------------------------------


def _lease_env(monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path) -> dict[str, str]:
    """Point C2 at tmp_path/'lease.json' for this test; return that environment."""
    env = {"ORCH_FLEET_LEASE": str(tmp_path / "lease.json")}
    monkeypatch.setenv("ORCH_FLEET_LEASE", env["ORCH_FLEET_LEASE"])
    return env


def _keyed_body(entries: dict[Tier, dict]) -> dict:
    return {"schema": 1, "tiers": {tier.value: entry for tier, entry in entries.items()}}


def _entry(*, started_ts: float, units: tuple[str, ...] = (), pid: int | None = None) -> dict:
    return {
        "pid": os.getpid() if pid is None else pid,
        "started_ts": started_ts,
        "current_units": list(units),
    }


def _held_description(tier: Tier, now: float) -> str:
    """describe() of *tier*'s lease as C2 reads it right now."""
    return fleet_coordination.describe(fleet_coordination.classify(tier, now=now).lease, now=now)


# ---------------------------------------------------------------------------
# The backstop honours the lease (task 4755, S24 C2)
#
# The backstop's clock gates order it against the OTHER tier at each window
# boundary; none of them can see the backstop's OWN in-flight sweep, because
# the restart script stamps the clock only on its verified-fresh exit-0 path
# (I2). The held sweep lock is that missing state, and it gates in both
# directions: any held state suppresses (OVERRUN included), and a free lock
# lets the backstop act whatever entry is left on disk.
# ---------------------------------------------------------------------------

#: A wall clock pinned to a SKIP_LOG_INTERVAL_SECS bucket boundary, where a
#: rate-limited skip line is guaranteed to be emitted (``t % 1800 < 120``).
_BUCKET_BOUNDARY_NOW = 1800.0 * 1000.0


def _wire_stale_unit(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    *,
    now: float,
) -> list[None]:
    """Drive staleness_pass to the delegation point with one genuinely stale unit.

    Leaves the lease gate reading whatever ORCH_FLEET_LEASE names, and returns
    the recorder every caller asserts on.
    """
    delegated: list[None] = []
    commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100
    _neutralize_fleet_clock_gates(wdog, monkeypatch)
    monkeypatch.setattr(
        wdog, "_enumerate_running_units", lambda: [synthetic_unit("stale")]
    )
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: 300.0)
    monkeypatch.setattr(wdog, "_newest_watched_commit_epoch", lambda: commit_epoch)
    monkeypatch.setattr(wdog, "_unit_start_epoch", lambda _u: commit_epoch - 100)
    monkeypatch.setattr(wdog, "_delegate_fleet_restart", lambda: delegated.append(None))
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    return delegated


def test_staleness_pass_defers_to_a_live_in_flight_lease(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A sweep already in flight must not be collided with by the backstop.

    This is the measured incident: the backstop delegated a second redeploy
    while its own --drain sweep was mid-flight, because the clock the gates
    read is stamped only when that sweep FINISHES.
    """
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    held_unit = synthetic_unit("being-restarted")
    write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(started_ts=_BUCKET_BOUNDARY_NOW - 60.0, units=(held_unit,)),
    }))
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env):
        expected = _held_description(Tier.ORCHESTRATOR_FLEET, _BUCKET_BOUNDARY_NOW)
        wdog.staleness_pass()

    assert delegated == [], (
        f"a held sweep lock must suppress the backstop's own second sweep; got {delegated}"
    )
    skip_lines = [m for m in logged if "lease" in m]
    assert skip_lines, f"the skip must be journalled, not silent: {logged}"
    assert expected in skip_lines[0], (
        f"an operator must be able to see who holds the lease: {skip_lines}"
    )
    assert "live" in skip_lines[0], skip_lines


def test_staleness_pass_defers_to_an_overrunning_sweep(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Past the max-age a held sweep reads OVERRUN and is still in flight."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    monkeypatch.setenv("ORCH_FLEET_LEASE_MAX_AGE_SECS", "600")
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(started_ts=_BUCKET_BOUNDARY_NOW - 601.0),
    }))
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env):
        wdog.staleness_pass()

    assert delegated == [], f"an overrunning sweep is still in flight; got {delegated}"
    assert [m for m in logged if "lease" in m and "overrun" in m], logged


def test_staleness_pass_delegates_when_the_holder_is_gone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A keyed entry left behind with the lock free (HOLDER_GONE) holds nothing."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(
            started_ts=_BUCKET_BOUNDARY_NOW - 60.0, units=(synthetic_unit("orphaned"),),
        ),
    }))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"an entry whose sweep lock is free must not suppress the backstop; got {delegated}"
    )


def test_staleness_pass_delegates_past_an_expired_legacy_lease(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A pre-gamma single-tier body past the max-age (EXPIRED) holds nothing,
    even though its pid is alive: the bound is what releases a reused pid."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    monkeypatch.setenv("ORCH_FLEET_LEASE_MAX_AGE_SECS", "600")
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    write_lease_body(env, {
        "pid": os.getpid(),
        "started_ts": _BUCKET_BOUNDARY_NOW - 601.0,
        "current_unit": synthetic_unit("sigkilled"),
    })
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"a legacy lease past its max-age must not hold the fleet; got {delegated}"
    )


def test_staleness_pass_delegates_when_no_lease_file_exists(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """REGRESSION: the lease must never become a REQUIRED file."""
    wdog = _load_watchdog()
    _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, f"no lease means no suppression; got {delegated}"


def test_lease_gate_evaluates_every_tick_while_only_its_skip_line_is_throttled(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Mid-bucket the skip line is silent, but the GATE still suppresses."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    mid_bucket = _BUCKET_BOUNDARY_NOW + wdog.SKIP_LOG_INTERVAL_SECS / 2
    delegated = _wire_stale_unit(wdog, monkeypatch, now=mid_bucket)
    write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(started_ts=mid_bucket - 60.0),
    }))
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env):
        wdog.staleness_pass()

    assert delegated == [], (
        f"the gate must apply on every tick, not only on logged ones; got {delegated}"
    )
    assert [m for m in logged if "lease" in m] == [], (
        f"mid-bucket ticks must stay out of the journal: {logged}"
    )


# ---------------------------------------------------------------------------
# Read-then-act: the gates are re-evaluated at the DELEGATE call site (4755)
#
# Between the top-of-pass gates and the delegation there is a `git log` plus
# is_unit_enabled and TWO `systemctl show` calls PER UNIT, a multi-second
# window. A sweep started, or a clock stamped, by another tier inside that
# window would otherwise be raced by a decision taken before it existed. The
# re-check lives AT THE CALL SITE: every gate test stubs the delegate as a
# recorder, so a check buried inside it would be invisible here.
# ---------------------------------------------------------------------------


def _returning_in_sequence(*values):
    """A zero-arg stub returning *values* in order, then repeating the last."""
    remaining = list(values)

    def _next():
        return remaining.pop(0) if len(remaining) > 1 else remaining[0]

    return _next


def test_staleness_pass_rereads_the_clock_immediately_before_delegating(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Another tier stamping the clock mid-pass must cancel this delegation."""
    wdog = _load_watchdog()
    now = _BUCKET_BOUNDARY_NOW
    real_min_interval_gate = wdog._within_fleet_deploy_min_interval
    _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=now)
    # Put the REAL min-interval gate back -- _wire_stale_unit neutralizes it for
    # the many tests that are about something else, and here it IS the subject
    # -- then feed its reader a clock that goes from "long ago" to "just now"
    # between the two reads, as another tier stamping mid-pass would.
    monkeypatch.setattr(
        wdog,
        "_read_last_fleet_deploy_epoch",
        _returning_in_sequence(now - wdog.ORCH_RESTART_MIN_INTERVAL_SECS - 1, now),
    )
    monkeypatch.setattr(
        wdog, "_within_fleet_deploy_min_interval", real_min_interval_gate
    )
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert delegated == [], (
        "a clock stamped between the top-of-pass gate and the delegate call "
        f"must cancel the delegation; got {delegated}"
    )


def test_staleness_pass_rereads_the_lease_immediately_before_delegating(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A sweep that takes its lock mid-pass must cancel this delegation."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    with contextlib.ExitStack() as mid_pass:
        def _units_then_a_sweep_starts():
            mid_pass.enter_context(hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env))
            return [synthetic_unit("stale")]

        monkeypatch.setattr(wdog, "_enumerate_running_units", _units_then_a_sweep_starts)
        wdog.staleness_pass()

    assert delegated == [], (
        "a sweep lock taken between the top-of-pass gate and the delegate call "
        f"must cancel the delegation; got {delegated}"
    )
    assert [m for m in logged if "lease" in m], logged


def test_staleness_pass_still_delegates_exactly_once_when_nothing_changes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """REGRESSION: the second read must not cost the ordinary path its restart."""
    wdog = _load_watchdog()
    _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, (
        f"an unchanged pass must still delegate exactly once; got {delegated}"
    )


def test_staleness_pass_survives_an_out_of_range_legacy_lease_pid(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """A legacy body whose pid no C pid_t can hold neither aborts the tick nor
    holds the fleet: the pass completes and delegates."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    delegated = _wire_stale_unit(wdog, monkeypatch, now=_BUCKET_BOUNDARY_NOW)
    write_lease_body(env, {
        "pid": 2**70,
        "started_ts": _BUCKET_BOUNDARY_NOW - 60.0,
        "current_unit": synthetic_unit("huge-pid-holder"),
    })
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.staleness_pass()

    assert len(delegated) == 1, delegated


# ---------------------------------------------------------------------------
# Liveness is suppressed only for the units a held sweep is restarting (F4)
#
# A unit mid-restart is indistinguishable from a wedged one to a port probe,
# precisely BECAUSE the sweep is restarting it. The suppression is scoped to
# the held lease's current_units and NOTHING else: I5 (liveness is not
# deploy-clock-gated) must survive for every other unit. The lease read is
# LAZY: it happens only after a probe has already come back down.
# ---------------------------------------------------------------------------

#: The (port, unit) pair main() probes first -- the one the measured incident hit.
_DF_PORT, _DF_UNIT = 8102, "orchestrator-dark-factory.service"


def _wire_liveness_probe(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    *,
    down_port: int | None = None,
    down_ports: frozenset[int] = frozenset(),
) -> list[str]:
    """Drive main() with *down_port* (or every port in *down_ports*) failing its
    probe; record restart_unit calls.

    Every other unit reads as up, so main() also consults _unit_active_state()
    for it, stubbed 'active' so the assertions depend only on the port signal.
    """
    restarted: list[str] = []
    down = down_ports | ({down_port} if down_port is not None else set())

    monkeypatch.setattr(wdog, "_unit_start_elapsed_secs", lambda _u: None)
    monkeypatch.setattr(wdog, "is_unit_enabled", lambda _u: True)
    monkeypatch.setattr(wdog, "probe_port", lambda port: port not in down)
    monkeypatch.setattr(wdog, "_unit_active_state", lambda _u: "active")
    monkeypatch.setattr(wdog, "restart_unit", recording_revive(restarted))
    return restarted


def test_main_skips_every_unit_in_the_held_leases_current_units(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Row 18: dead A and dead B, both named by the held sweep, are left to it;
    dead C, which it does not name, is still revived."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    (port_a, unit_a), (port_b, unit_b), (port_c, unit_c) = wdog.WATCHED[:3]
    restarted = _wire_liveness_probe(
        wdog, monkeypatch, down_ports=frozenset({port_a, port_b, port_c}),
    )
    write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(started_ts=time.time(), units=(unit_a, unit_b)),
    }))
    logged: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(logged))

    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env):
        wdog.main(read_status=_healthy_restart_status)

    assert restarted == [unit_c], (
        f"only the unit the held sweep does not name may be revived; got {restarted}"
    )
    for unit in (unit_a, unit_b):
        assert [m for m in logged if unit in m and "lease" in m], (
            f"the suppression of {unit} must be journalled: {logged}"
        )


@pytest.mark.parametrize(
    "entry_units", [None, ()], ids=["no-entry-yet", "entry-names-no-unit"],
)
def test_main_revives_while_the_held_sweep_names_no_unit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, entry_units
) -> None:
    """I5: a held lock whose entry is not written yet, or names no unit yet,
    suppresses liveness for NO unit -- never fleet-wide."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    restarted = _wire_liveness_probe(wdog, monkeypatch, down_port=_DF_PORT)
    if entry_units is not None:
        write_lease_body(env, _keyed_body({
            Tier.ORCHESTRATOR_FLEET: _entry(started_ts=time.time(), units=entry_units),
        }))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    with hold_sweep_lock(Tier.ORCHESTRATOR_FLEET, env):
        wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT], restarted


@pytest.mark.parametrize("body", ["keyed-holder-gone", "legacy-expired"])
def test_main_restarts_the_unit_when_the_lease_is_not_live(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, body: str
) -> None:
    """An entry naming the unit, with its sweep lock free, does not shield it."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    restarted = _wire_liveness_probe(wdog, monkeypatch, down_port=_DF_PORT)
    if body == "keyed-holder-gone":
        write_lease_body(env, _keyed_body({
            Tier.ORCHESTRATOR_FLEET: _entry(started_ts=time.time(), units=(_DF_UNIT,)),
        }))
    else:
        monkeypatch.setenv("ORCH_FLEET_LEASE_MAX_AGE_SECS", "600")
        write_lease_body(env, {
            "pid": os.getpid(), "started_ts": time.time() - 601, "current_unit": _DF_UNIT,
        })
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT], (
        f"a {body} lease must not suppress a liveness restart; got {restarted}"
    )


def test_main_liveness_is_byte_identical_when_no_lease_file_exists(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """REGRESSION: with no lease, every unit behaves exactly as before 4755."""
    wdog = _load_watchdog()
    _lease_env(monkeypatch, tmp_path)
    restarted = _wire_liveness_probe(wdog, monkeypatch, down_port=_DF_PORT)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [_DF_UNIT], f"no lease means no suppression; got {restarted}"


def test_main_does_not_read_the_lease_when_every_probe_is_up(
    monkeypatch: pytest.MonkeyPatch
) -> None:
    """LAZY: the healthy path must cost zero extra I/O per 60s tick."""
    wdog = _load_watchdog()
    restarted = _wire_liveness_probe(wdog, monkeypatch, down_port=None)
    reads: list[None] = []

    def _counting_classify(*args, **kwargs):
        reads.append(None)
        return fleet_coordination.classify(*args, **kwargs)

    monkeypatch.setattr(wdog, "classify", _counting_classify)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    wdog.main(read_status=_healthy_restart_status)

    assert restarted == [], "sanity: no probe failed, so nothing may restart"
    assert reads == [], (
        f"the lease must be read only AFTER a probe has come back down; "
        f"got {len(reads)} read(s) on an all-healthy tick"
    )


# ---------------------------------------------------------------------------
# --report surfaces both tiers' leases, and still mutates nothing (4755, C2)
#
# One FLEET-LEASE: line per tier, orchestrator-fleet then fused-memory, above
# the per-unit table, each rendered by fleet_coordination.report_line so the
# format has one home. The read-only contract (I7/I8) covers the lock and
# body-lock files too: --report creates none of them.
# ---------------------------------------------------------------------------


def _fresh_fleet_run(
    units: list[str], recorded_calls: list[list[str]]
) -> Callable[..., subprocess.CompletedProcess]:
    """A subprocess.run for report() over *units*, all running and fresh; records every argv."""
    commit_epoch = 1_800_000_000

    def fake_run(cmd, **kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in units)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{commit_epoch + 100}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    return fake_run


def _wire_report_fleet(
    wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch
) -> list[list[str]]:
    """Drive report() over a one-unit fresh fleet; record every subprocess argv."""
    recorded_calls: list[list[str]] = []
    monkeypatch.setattr(
        subprocess, "run", _fresh_fleet_run([synthetic_unit("reported")], recorded_calls)
    )
    monkeypatch.setattr(
        wdog, "restart_unit", lambda u: pytest.fail(f"report() must never restart {u}")
    )
    return recorded_calls


def _fleet_lease_lines(captured_out: str) -> list[str]:
    """Every FLEET-LEASE: line, asserted to sit above the per-unit table."""
    out_lines = captured_out.splitlines()
    lines = [ln for ln in out_lines if ln.startswith("FLEET-LEASE:")]
    header_index = next(i for i, ln in enumerate(out_lines) if ln.startswith("UNIT"))
    assert all(out_lines.index(ln) < header_index for ln in lines), (
        f"the FLEET-LEASE lines belong above the per-unit table: {captured_out}"
    )
    return lines


def _report_scene(state: str, tier: Tier, env: dict[str, str], now: float, stack) -> None:
    if state == "live":
        write_lease_body(env, _keyed_body({
            tier: _entry(started_ts=now - 600, units=(synthetic_unit("mid-restart"),)),
        }))
        stack.enter_context(hold_sweep_lock(tier, env))
    elif state == "overrun":
        write_lease_body(env, _keyed_body({tier: _entry(started_ts=now - 7200)}))
        stack.enter_context(hold_sweep_lock(tier, env))
    elif state == "unreadable":
        write_lease_body(env, "{not json")


@pytest.mark.parametrize("tier", list(Tier), ids=lambda t: t.value)
@pytest.mark.parametrize("state", ["none", "live", "overrun", "unreadable"])
def test_report_prints_one_fleet_lease_line_per_tier(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    capsys: pytest.CaptureFixture[str],
    state: str,
    tier: Tier,
) -> None:
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    monkeypatch.setenv("ORCH_FLEET_LEASE_MAX_AGE_SECS", "3600")
    monkeypatch.setenv("FM_LEASE_MAX_AGE_SECS", "3600")
    now = time.time()
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    _wire_report_fleet(wdog, monkeypatch)
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    with contextlib.ExitStack() as stack:
        _report_scene(state, tier, env, now, stack)
        wdog.report()
        expected = [
            fleet_coordination.report_line(t, now=now, log=lambda _m: None)
            for t in (Tier.ORCHESTRATOR_FLEET, Tier.FUSED_MEMORY)
        ]

    lines = _fleet_lease_lines(capsys.readouterr().out)
    assert lines == expected, lines
    line = lines[list(Tier).index(tier)]
    assert line.startswith(f"FLEET-LEASE: {tier.value} {state}"), line
    if state == "live":
        assert f"pid {os.getpid()}" in line, line
        assert synthetic_unit("mid-restart") in line, line
        assert "age 600s" in line, line


def test_report_never_creates_or_removes_the_lease(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """I7/I8 extended to the lease: read-only means it never removes or
    rewrites the body, and creates no sweep-lock or body-lock file."""
    wdog = _load_watchdog()
    env = _lease_env(monkeypatch, tmp_path)
    recorded_calls = _wire_report_fleet(wdog, monkeypatch)
    lease_file = write_lease_body(env, _keyed_body({
        Tier.ORCHESTRATOR_FLEET: _entry(started_ts=time.time(), units=(synthetic_unit("untouched"),)),
    }))
    before = lease_file.read_bytes()

    wdog.report()

    assert lease_file.read_bytes() == before, "--report must never rewrite or remove the lease"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["lease.json"], (
        f"--report must create no lock file: {sorted(tmp_path.iterdir())}"
    )
    assert recorded_calls, "report() must have driven its real helpers"
    _assert_zero_mutating_calls(recorded_calls)
    capsys.readouterr()


def test_report_code_sha_column_shows_each_units_deployed_sha_and_flags(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """Task 6565 D1: CODE-SHA sits beside START and is read from the unit's heartbeat.

    ``?`` marks an indeterminate sha and ``*`` a dirty wire path; a heartbeat
    without the block (a pre-6565 unit) or with a null block reads ``none``,
    and a unit with no heartbeat file reads ``none`` too.
    """
    clean, flagged, old, missing = (
        synthetic_unit(n) for n in ("clean", "flagged", "old", "missing")
    )
    units = [clean, flagged, old, missing]
    wdog, _, _ = _heartbeat_report_scene(monkeypatch, tmp_path, {
        clean: {"deployed_sha": {"sha": "1" * 40, "indeterminate": False, "dirty_wire_path": False}},
        flagged: {"deployed_sha": {"sha": "2" * 40, "indeterminate": True, "dirty_wire_path": True}},
        old: {},
        missing: None,
    })

    wdog.report()

    out = capsys.readouterr().out
    header = next(line for line in out.splitlines() if line.startswith("UNIT"))
    assert header.index("START") < header.index("CODE-SHA") < header.index("NEWEST")
    rows = [line.split() for line in out.splitlines()]
    # START renders as three tokens ("YYYY-MM-DD HH:MM:SS UTC"), so CODE-SHA is the fifth.
    code_sha = {row[0]: row[4] for row in rows if row and row[0] in units}
    assert code_sha == {
        clean: "1" * 12,
        flagged: "2" * 12 + "?*",
        old: "none",
        missing: "none",
    }


# ---------------------------------------------------------------------------
# VERIFY-HOST-BENCHES line (task 9050)
#
# One fleet LINE per unit with benched verify hosts, printed beside
# FLEET-LEASE above the header, so the whitespace-indexed table rows keep
# their positions.
# ---------------------------------------------------------------------------

_POWER_REASON = "battery BAT1 Discharging 30%: discharging below the floor (floor 40%, readmit at 60%)"
_POWER_BENCH = {
    "host": "leo-laptop", "quarantine_class": "power", "kind": "power",
    "reason": f"{_POWER_REASON}\nsecond line", "unavailable_since": 1_999_999_000.0,
}


def _heartbeat_report_scene(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    heartbeats: dict[str, dict | None],
) -> tuple[types.ModuleType, list[list[str]], list[str]]:
    """A watchdog whose running fleet is *heartbeats*' units, each written as given (None: no file)."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    recorded_calls: list[list[str]] = []
    logged: list[str] = []
    monkeypatch.setattr(subprocess, "run", _fresh_fleet_run(list(heartbeats), recorded_calls))
    monkeypatch.setattr(wdog.time, "time", lambda: now)
    monkeypatch.setattr(wdog, "log", recording_journal(logged))
    monkeypatch.setattr(
        wdog, "restart_unit", lambda u: pytest.fail(f"report() must never restart {u}")
    )
    monkeypatch.setattr(wdog, "FLEET_DEPLOY_CLOCK_PATH", str(tmp_path / "absent_clock.json"))
    fleet_dir = tmp_path / "fleet"
    fleet_dir.mkdir()
    monkeypatch.setenv("ORCH_FLEET_DIR", str(fleet_dir))
    base = {"merge_idle": True, "depth": 0, "queue_empty": True, "ts_epoch": now - 5}
    for unit, extra in heartbeats.items():
        if extra is not None:
            (fleet_dir / f"{unit}.json").write_text(json.dumps({"unit": unit, **base, **extra}))
    return wdog, recorded_calls, logged


def _lines_above_header(out: str) -> list[str]:
    lines = out.splitlines()
    return lines[: next(i for i, line in enumerate(lines) if line.startswith("UNIT"))]


def test_report_names_each_units_benched_verify_hosts_above_the_header(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    benched, clear = synthetic_unit("benched"), synthetic_unit("clear")
    wdog, _, _ = _heartbeat_report_scene(monkeypatch, tmp_path, {
        benched: {"verify_host_benches": [_POWER_BENCH]},
        clear: {"verify_host_benches": []},
    })

    wdog.report()

    [line] = [
        line for line in _lines_above_header(capsys.readouterr().out)
        if line.startswith("VERIFY-HOST-BENCHES")
    ]
    assert benched in line
    assert clear not in line
    assert "leo-laptop=power" in line
    assert _POWER_REASON in line
    assert "second line" not in line


def test_report_says_none_when_no_unit_reports_a_bench(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    wdog, _, _ = _heartbeat_report_scene(monkeypatch, tmp_path, {
        synthetic_unit("clear"): {"verify_host_benches": []},
        synthetic_unit("silent"): None,
    })

    wdog.report()

    assert "VERIFY-HOST-BENCHES: none" in _lines_above_header(capsys.readouterr().out)


def test_report_degrades_one_unit_whose_bench_field_is_malformed(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    """A pre-9050 heartbeat (no field) and a malformed field each cost only that unit."""
    benched, legacy, broken = (synthetic_unit(n) for n in ("benched", "legacy", "broken"))
    wdog, _, logged = _heartbeat_report_scene(monkeypatch, tmp_path, {
        benched: {"verify_host_benches": [_POWER_BENCH]},
        legacy: {},
        broken: {"verify_host_benches": "oops"},
    })

    exit_code = wdog.report()

    assert exit_code == 0
    bench_lines = [
        line for line in _lines_above_header(capsys.readouterr().out)
        if line.startswith("VERIFY-HOST-BENCHES")
    ]
    assert len(bench_lines) == 1 and benched in bench_lines[0]
    assert not any(legacy in line or broken in line for line in bench_lines)
    assert any("_unit_verify_host_benches" in m and broken in m for m in logged), logged


def test_report_bench_line_leaves_the_table_rows_and_read_only_contract_intact(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: pathlib.Path,
) -> None:
    unit = synthetic_unit("benched")
    rows_by_benches: dict[bool, list[list[str]]] = {}
    for with_bench in (False, True):
        scene_dir = tmp_path / f"bench-{with_bench}"
        scene_dir.mkdir()
        wdog, recorded_calls, _ = _heartbeat_report_scene(monkeypatch, scene_dir, {
            unit: {"verify_host_benches": [_POWER_BENCH] if with_bench else []},
        })

        assert wdog.report() == 0

        out = capsys.readouterr().out
        rows_by_benches[with_bench] = [
            line.split() for line in out.splitlines() if line.startswith(unit)
        ]
        assert recorded_calls
        _assert_zero_mutating_calls(recorded_calls)

    assert rows_by_benches[True] == rows_by_benches[False]
    assert len(rows_by_benches[True]) == 1
