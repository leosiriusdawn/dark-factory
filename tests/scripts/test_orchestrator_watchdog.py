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
from _watchdog_host import WatchdogHost
from _watchdog_state import read_clock_epoch
from _watched_module_removals import ModuleRemovals
from fake_watchdog_host import NO_LEASE, Answers, FakeHost, held_lease, offline_urlopen
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    FM_DRAIN_MAX_WAIT_SECS,
    REDEPLOY_LEASE,
    SUPERVISION_STATE,
    WATCH_CLOSURE,
    Lease,
    LeaseReading,
    LeaseState,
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
from systemd_doubles import recording_journal, revive_outcome
from systemd_unit_invariants import extract_escalation_port, parse_sections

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
    """Point the crash-loop page queue and the uv that files it at tmp_path.

    REPO_DIR is the live checkout, so a test that reached the real
    WatchdogHost.file_page would otherwise queue a page in the live escalation
    queue through real uv.
    """
    root = tmp_path / "crash-loop"
    monkeypatch.setenv("ORCH_CRASH_LOOP_QUEUE_DIR", str(root / "escalations"))
    monkeypatch.setenv("ORCH_WATCHDOG_UV_BIN", str(root / "no-such-uv"))


def _stale_fm_host(now: float = 2_000_000_000.0) -> FakeHost:
    """fused-memory enabled, up an hour and healthy, and behind a watched commit past its grace."""
    host = FakeHost(now=now)
    host.start_unit("fused-memory.service", ago_secs=3600)
    host.commit_epoch = int(now) - 3000
    return host


# Verbatim `ss -ltn "sport = :<port>"` output from systemd 255 / iproute2-6.1.0.
# Note: NO leading Netid column in this version — fields are:
#   State  Recv-Q  Send-Q  Local Address:Port  Peer Address:Port
# (5 fields per data row, index 0-4)
_SS_HEADER = "State  Recv-Q Send-Q Local Address:Port Peer Address:Port\n"


# Decoy rows that must NOT trigger a false positive for port 8102


def _both_phases_timed_out(unit: str) -> ReviveOutcome:
    return revive_outcome(unit, timed_out=(Phase.RESET_FAILED, Phase.RESTART))


def _expected_fm_redeploy_argv() -> tuple[str, ...]:
    """The drain restart chained to the deploy-clock stamp, as the fm row must register it."""
    restart_script = os.path.join(
        os.path.dirname(os.path.abspath(WATCHDOG_PATH)), "restart-fused-memory.sh"
    )
    stamp = (
        f"{shlex.quote(sys.executable)} {shlex.quote(os.path.abspath(WATCHDOG_PATH))}"
        " --stamp-fm-deploy-clock"
    )
    return ("/bin/bash", "-c", f"{shlex.quote(restart_script)} --drain && {stamp}")


def test_the_fm_tier_is_one_supervision_row() -> None:
    wdog = _load_watchdog()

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
                _expected_fm_redeploy_argv(),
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

    assert recorded == [
        [
            "systemd-run",
            "--user",
            "--collect",
            "--no-block",
            f"--setenv=FM_DEPLOY_CLOCK={wdog.FM_DEPLOY_CLOCK_PATH}",
            "--unit=fm-staleness-redeploy.service",
            *_expected_fm_redeploy_argv(),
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


# ---------------------------------------------------------------------------
# The orchestrator fleet's liveness row: FLEET_TIER, run by
# scripts/_supervision.py over every installed orchestrator-*.socket unit.
# Driven on FakeHost, so no test reaches systemd, ss or a state file.
# ---------------------------------------------------------------------------

_FLEET = Tier.ORCHESTRATOR_FLEET.value
_DF_PORT, _DF_UNIT = 8102, "orchestrator-dark-factory.service"
_REIFY_PORT, _REIFY_UNIT = 8100, "orchestrator-reify.service"
_KNOW_LIVE_PORT, _KNOW_LIVE_UNIT = 8105, "orchestrator-know-live.service"
_FLEET_PAIRS = ((_DF_UNIT, _DF_PORT), (_REIFY_UNIT, _REIFY_PORT), (_KNOW_LIVE_UNIT, _KNOW_LIVE_PORT))


def _fleet_host(*units_and_ports: tuple[str, int], ago_secs: float = 3600) -> FakeHost:
    """A FakeHost with each (unit, port) installed as an enabled orchestrator socket."""
    host = FakeHost()
    for unit, port in units_and_ports or _FLEET_PAIRS:
        host.install_socket(unit, port, ago_secs=ago_secs)
    return host


def _fleet_tick(
    wdog: types.ModuleType, host: FakeHost, *, advance: float = 60
) -> dict[str, supervision.UnitDecision]:
    decisions = supervision.liveness_pass(wdog.FLEET_TIER, host)
    host.advance(advance)
    return {decision.unit: decision for decision in decisions}


def _restarts(host: FakeHost, unit: str, n_restarts: int, result: str = "success") -> None:
    host.systemd.props[unit].update({"NRestarts": str(n_restarts), "Result": result})


def test_the_fleet_tier_is_one_supervision_row() -> None:
    wdog = _load_watchdog()

    assert supervision.TierSpec(
        name="orchestrator-fleet",
        units=supervision.InstalledSockets("orchestrator-*.socket"),
        startup_grace_secs=wdog.STARTUP_GRACE_SECS,
        state_file=SUPERVISION_STATE["orchestrator-fleet"],
        lease_tier=Tier.ORCHESTRATOR_FLEET,
        liveness=supervision.LivenessPolicy(
            probe=supervision.PortAndActiveState(),
            streak=supervision.Streak(1, 300),
            revive=supervision.Revive(no_block=True, reset_socket=True),
            revive_cap=supervision.ReviveCap(wdog.ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS),
            storm_escape=None,
            crash_loop=supervision.CrashLoopPolicy(
                count=crash_loop.RESTART_RATE_ALARM_COUNT,
                window_secs=crash_loop.RESTART_RATE_ALARM_WINDOW_SECS,
                page_sentinel=crash_loop.CRASH_LOOP_SENTINEL_PREFIX,
                agent_role=crash_loop.CRASH_LOOP_AGENT_ROLE,
                severity=crash_loop.CRASH_LOOP_SEVERITY,
                category=crash_loop.CRASH_LOOP_CATEGORY,
            ),
        ),
        staleness=supervision.StalenessPolicy(
            start_property=supervision.StartProperty.EXEC_MAIN_START,
            watched_paths=WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET],
            clock=FLEET_DEPLOY_CLOCK,
            min_interval_secs=wdog.ORCH_RESTART_MIN_INTERVAL_SECS,
            head_start_secs=wdog.STALENESS_GRACE_SECS,
            redeploy=supervision.Redeploy(
                "orch-fleet-staleness-redeploy.service",
                (os.path.join(wdog.REPO_DIR, "scripts", "restart-all-orchestrators.sh"), "--drain"),
            ),
            removal_waiver=supervision.RemovalWaiver(
                WATCH_CLOSURE[Tier.ORCHESTRATOR_FLEET], wdog.MODULE_REMOVAL_GRACE_SECS
            ),
        ),
    ) == wdog.FLEET_TIER


FLEET_STALENESS_KNOBS = {
    "ORCH_RESTART_MIN_INTERVAL_SECS": 259200,
    "STALENESS_GRACE_SECS": 1800,
    "ORCH_MODULE_REMOVAL_GRACE_SECS": 600,
}


def _fleet_staleness_knobs(tier: supervision.TierSpec) -> dict[str, int]:
    staleness = tier.staleness
    assert staleness is not None and staleness.removal_waiver is not None
    return {
        "ORCH_RESTART_MIN_INTERVAL_SECS": staleness.min_interval_secs,
        "STALENESS_GRACE_SECS": staleness.head_start_secs,
        "ORCH_MODULE_REMOVAL_GRACE_SECS": staleness.removal_waiver.grace_secs,
    }


@pytest.mark.parametrize(
    ("knob", "raw", "value"),
    [
        ("ORCH_RESTART_MIN_INTERVAL_SECS", "60", 60),
        ("ORCH_RESTART_MIN_INTERVAL_SECS", "72h", 259200),
        ("STALENESS_GRACE_SECS", "900", 900),
        ("STALENESS_GRACE_SECS", "half-an-hour", 1800),
        ("ORCH_MODULE_REMOVAL_GRACE_SECS", "42", 42),
        ("ORCH_MODULE_REMOVAL_GRACE_SECS", "ten-minutes", 600),
    ],
)
def test_the_env_knobs_feed_the_fleet_staleness_row(
    monkeypatch: pytest.MonkeyPatch, knob: str, raw: str, value: int
) -> None:
    for name in FLEET_STALENESS_KNOBS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(knob, raw)

    assert _fleet_staleness_knobs(_load_watchdog().FLEET_TIER) == {
        **FLEET_STALENESS_KNOBS, knob: value
    }


def test_the_fleet_delegate_registers_a_byte_identical_systemd_run_argv() -> None:
    wdog = _load_watchdog()
    redeploy = wdog.FLEET_TIER.staleness.redeploy
    recorded: list[list[str]] = []

    def run(argv: Sequence[str], timeout: float, *, stdin: str | None = None) -> RunResult:
        recorded.append(list(argv))
        return RunResult(rc=0, stdout="", stderr="", failure=None)

    Systemd(run=run, warn=print).register_transient(
        redeploy.transient_unit, redeploy.argv, setenv=redeploy.setenv
    )

    assert recorded == [
        [
            "systemd-run",
            "--user",
            "--collect",
            "--no-block",
            "--unit=orch-fleet-staleness-redeploy.service",
            os.path.join(wdog.REPO_DIR, "scripts", "restart-all-orchestrators.sh"),
            "--drain",
        ]
    ]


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
    liveness = _load_watchdog().FLEET_TIER.liveness

    assert liveness is not None and liveness.revive_cap is not None
    assert liveness.revive_cap.min_interval_secs == expected


def test_the_fleet_state_file_is_its_own_family(monkeypatch: pytest.MonkeyPatch) -> None:
    """No clock, lease or other tier's state sits where the fleet row writes its streaks, caps and samples (I5, I6).

    Compared at their defaults: the session redirects these files to tmp
    paths, which would make the comparison vacuous.
    """
    for var in (
        "ORCH_WATCHDOG_STATE",
        "ORCH_FLEET_DEPLOY_CLOCK",
        "ORCH_FLEET_LEASE",
        "FM_DEPLOY_CLOCK",
        "FM_WATCHDOG_STATE",
    ):
        monkeypatch.delenv(var, raising=False)
    wdog = _load_watchdog()

    state = resolve(wdog.FLEET_TIER.state_file)

    assert state.name == "watchdog-orchestrator-fleet.json"
    assert state not in {
        resolve(FLEET_DEPLOY_CLOCK),
        resolve(FM_DEPLOY_CLOCK),
        resolve(REDEPLOY_LEASE),
        resolve(SUPERVISION_STATE["fused-memory"]),
    }


@pytest.mark.parametrize("timed_out", [False, True], ids=["clean", "both-phases-timed-out"])
def test_the_fleet_row_revives_only_the_dead_unit_at_once(timed_out: bool) -> None:
    wdog = _load_watchdog()
    host = _fleet_host()
    host.listening[_DF_PORT] = False
    if timed_out:
        host.systemd.revive_result = _both_phases_timed_out
    expected = (_both_phases_timed_out if timed_out else revive_outcome)(_DF_UNIT).describe()

    decisions = _fleet_tick(wdog, host)

    assert decisions[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert {decisions[u].kind for u in (_REIFY_UNIT, _KNOW_LIVE_UNIT)} == {
        supervision.UnitOutcome.HEALTHY
    }
    assert host.systemd.revives == [(_DF_UNIT, True, True)]
    assert expected in decisions[_DF_UNIT].detail
    (line,) = host.lines
    assert _FLEET in line and _DF_UNIT in line and expected in line
    assert f"port {_DF_PORT} not listening" in line


def test_one_units_failure_does_not_stop_the_next_units_revive() -> None:
    wdog = _load_watchdog()
    host = _fleet_host()
    host.systemd.failing_units[_DF_UNIT] = RuntimeError("systemctl show broke")
    host.listening[_REIFY_PORT] = False

    decisions = _fleet_tick(wdog, host)

    assert decisions[_DF_UNIT].kind is supervision.UnitOutcome.ERROR
    assert "systemctl show broke" in decisions[_DF_UNIT].detail
    assert decisions[_REIFY_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert host.systemd.revives == [(_REIFY_UNIT, True, True)]


@pytest.mark.parametrize(
    ("ago_secs", "kind"),
    [(30, supervision.UnitOutcome.IN_GRACE), (300, supervision.UnitOutcome.REVIVED)],
)
def test_a_unit_inside_its_startup_grace_is_not_probed(
    ago_secs: float, kind: supervision.UnitOutcome
) -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT), ago_secs=ago_secs)
    host.listening[_DF_PORT] = False

    decisions = _fleet_tick(wdog, host)

    assert decisions[_DF_UNIT].kind is kind
    probed = host.called("port_listening") != []
    assert probed is (kind is supervision.UnitOutcome.REVIVED)


def test_the_held_sweep_shields_only_the_units_it_names_row_18() -> None:
    wdog = _load_watchdog()
    host = _fleet_host()
    for port in (_DF_PORT, _REIFY_PORT, _KNOW_LIVE_PORT):
        host.listening[port] = False
    host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(
        _DF_UNIT, _REIFY_UNIT, tier=Tier.ORCHESTRATOR_FLEET, pid=4321, started_ts=host.now()
    )

    decisions = _fleet_tick(wdog, host)

    assert [decisions[u].kind for u in (_DF_UNIT, _REIFY_UNIT)] == [
        supervision.UnitOutcome.LEASED
    ] * 2
    assert host.systemd.revives == [(_KNOW_LIVE_UNIT, True, True)]
    for unit in (_DF_UNIT, _REIFY_UNIT):
        (line,) = [line for line in host.lines if line.startswith(f"{_FLEET}: {unit} ")]
        assert "orchestrator-fleet lease" in line and "pid 4321" in line


@pytest.mark.parametrize("shape", ["held-naming-no-unit", "not-held"])
def test_a_sweep_that_names_no_dead_unit_does_not_shield_it(shape: str) -> None:
    """I5: a held lease naming no unit yet, or one that is not held, suppresses no revive."""
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    host.listening[_DF_PORT] = False
    if shape == "held-naming-no-unit":
        reading = held_lease(tier=Tier.ORCHESTRATOR_FLEET, started_ts=host.now())
    else:
        reading = held_lease(_DF_UNIT, tier=Tier.ORCHESTRATOR_FLEET, state=LeaseState.HOLDER_GONE)
        reading = reading._replace(held=False)
    host.leases[Tier.ORCHESTRATOR_FLEET] = reading

    assert _fleet_tick(wdog, host)[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED


def test_a_second_dead_tick_inside_the_cap_is_capped_and_one_after_it_revives() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    host.listening[_DF_PORT] = False

    first = _fleet_tick(wdog, host, advance=600)
    second = _fleet_tick(wdog, host, advance=301)
    third = _fleet_tick(wdog, host)

    assert first[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert second[_DF_UNIT].kind is supervision.UnitOutcome.CAPPED
    assert "900s" in second[_DF_UNIT].detail and "300s remain" in second[_DF_UNIT].detail
    assert third[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert len(host.systemd.revives) == 2


def test_the_revive_cap_is_per_unit() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT), (_REIFY_UNIT, _REIFY_PORT))
    host.listening[_DF_PORT] = False
    _fleet_tick(wdog, host)

    host.listening[_REIFY_PORT] = False
    decisions = _fleet_tick(wdog, host)

    assert decisions[_DF_UNIT].kind is supervision.UnitOutcome.CAPPED
    assert decisions[_REIFY_UNIT].kind is supervision.UnitOutcome.REVIVED


def test_one_cap_is_shared_by_both_dead_signals() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    host.listening[_DF_PORT] = False
    _fleet_tick(wdog, host)

    host.listening[_DF_PORT] = True
    host.systemd.props[_DF_UNIT]["ActiveState"] = "failed"
    decision = _fleet_tick(wdog, host)[_DF_UNIT]

    assert decision.kind is supervision.UnitOutcome.CAPPED
    assert "'failed'" in decision.detail
    assert len(host.systemd.revives) == 1


def test_the_cap_is_armed_even_when_the_revive_raises() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    host.listening[_DF_PORT] = False
    host.systemd.revive_result = OSError("systemctl could not fork")

    first = _fleet_tick(wdog, host)
    second = _fleet_tick(wdog, host)

    assert first[_DF_UNIT].kind is supervision.UnitOutcome.ERROR
    assert second[_DF_UNIT].kind is supervision.UnitOutcome.CAPPED
    assert len(host.systemd.revives) == 1


def test_a_zero_revive_cap_revives_on_every_dead_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORCH_LIVENESS_RESTART_MIN_INTERVAL_SECS", "0")
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    host.listening[_DF_PORT] = False

    kinds = [_fleet_tick(wdog, host)[_DF_UNIT].kind for _ in range(3)]

    assert kinds == [supervision.UnitOutcome.REVIVED] * 3


def test_liveness_inside_the_fleet_deploy_window_revives_and_reads_no_clock() -> None:
    """I5 and boundary scenario 7: a deploy clock stamped an hour ago neither gates a revive nor is stamped by it."""
    wdog = _load_watchdog()
    host = _fleet_host()
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - 3600
    host.listening[_DF_PORT] = False

    decisions = _fleet_tick(wdog, host)

    assert decisions[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert host.called("read_clock") == []
    assert host.called("register_transient") == []


def test_every_installed_unit_is_sampled_inside_its_grace_and_when_disabled() -> None:
    """Task 8270: the crash-loop sample runs before the enabled and grace gates."""
    wdog = _load_watchdog()
    host = _fleet_host(ago_secs=30)
    host.systemd.enabled.discard(_REIFY_UNIT)

    decisions = _fleet_tick(wdog, host)

    sampled = [args[0] for args in host.called("show") if args[1:] == ("NRestarts", "Result")]
    assert sampled == [_DF_UNIT, _REIFY_UNIT, _KNOW_LIVE_UNIT]
    assert decisions[_REIFY_UNIT].kind is supervision.UnitOutcome.SKIPPED_DISABLED
    assert decisions[_DF_UNIT].kind is supervision.UnitOutcome.IN_GRACE


def test_a_restart_burst_pages_once_per_window() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    _restarts(host, _DF_UNIT, 0)
    _fleet_tick(wdog, host, advance=600)
    _restarts(host, _DF_UNIT, crash_loop.RESTART_RATE_ALARM_COUNT)
    _fleet_tick(wdog, host)
    _fleet_tick(wdog, host)

    (page,) = host.pages
    assert page.sentinel == f"orchestrator-crash-loop-{_DF_UNIT}"
    assert page.severity == "critical"
    assert page.agent_role == "orchestrator-watchdog"


@pytest.mark.parametrize("signal", ["port-down", "active-state-failed"])
def test_a_start_limit_hit_unit_is_left_down_and_paged_once(signal: str) -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    _restarts(host, _DF_UNIT, 4, "start-limit-hit")
    if signal == "port-down":
        host.listening[_DF_PORT] = False
    else:
        host.systemd.props[_DF_UNIT]["ActiveState"] = "failed"

    kinds = [_fleet_tick(wdog, host)[_DF_UNIT].kind for _ in range(3)]

    assert kinds == [supervision.UnitOutcome.CRASH_LOOP_PAGED] * 3
    assert [page.sentinel for page in host.pages] == [f"orchestrator-crash-loop-{_DF_UNIT}"]
    assert host.called("revive") == []


def test_a_unit_that_failed_with_any_other_result_is_still_revived() -> None:
    wdog = _load_watchdog()
    host = _fleet_host((_DF_UNIT, _DF_PORT))
    _restarts(host, _DF_UNIT, 1, "exit-code")
    host.systemd.props[_DF_UNIT]["ActiveState"] = "failed"

    assert _fleet_tick(wdog, host)[_DF_UNIT].kind is supervision.UnitOutcome.REVIVED
    assert host.pages == []


def test_a_socket_no_hand_kept_list_ever_named_is_probed_and_revived() -> None:
    """fk-c9390bf37295: installing a project's socket is all its liveness needs."""
    wdog = _load_watchdog()
    unit = "orchestrator-stream-touch.service"
    host = _fleet_host((unit, 8110))
    host.listening[8110] = False

    assert _fleet_tick(wdog, host)[unit].kind is supervision.UnitOutcome.REVIVED
    assert host.called("port_listening") == [(8110,)]
    assert host.systemd.revives == [(unit, True, True)]


# ---------------------------------------------------------------------------
# The orchestrator fleet's staleness row: FLEET_TIER's staleness policy, run by
# scripts/_supervision.py::staleness_pass over the installed sockets' running
# services. Driven on FakeHost; the WatchdogHost scenes further down run the
# same pass through a fake Runner with every file it touches under tmp_path.
# ---------------------------------------------------------------------------

_Outcome = supervision.StalenessOutcome
_GONE = "orchestrator/src/orchestrator/gone.py"
START_MONOTONIC = "ExecMainStartTimestampMonotonic"
_FLEET_UNITS = tuple(unit for unit, _port in _FLEET_PAIRS)


def _fleet_stale_host(
    wdog: types.ModuleType, *pairs: tuple[str, int], now: float = 2_000_000_000.0
) -> FakeHost:
    """Each (unit, port) installed and running, started before a watched commit that is past its grace."""
    host = FakeHost(now=now)
    for unit, port in pairs or _FLEET_PAIRS:
        host.install_socket(unit, port, ago_secs=wdog.STALENESS_GRACE_SECS + 3600)
    host.commit_epoch = int(now) - wdog.STALENESS_GRACE_SECS - 100
    return host


def _stale_tick(
    wdog: types.ModuleType, host: FakeHost, *, advance: float = 60
) -> supervision.TierDecision:
    decision = supervision.staleness_pass(wdog.FLEET_TIER, host)
    host.advance(advance)
    return decision


def _fleet_lines(host: FakeHost, kind: _Outcome) -> list[str]:
    return [line for line in host.lines if line.startswith(f"{_FLEET}: staleness {kind}:")]


def _freshen(host: FakeHost, *units: str) -> None:
    """Restart *units* 600s ago: after the watched commit, past their startup grace."""
    for unit in units:
        host.start_unit(unit, ago_secs=600)


def _restart_on_the_monotonic_clock(host: FakeHost, unit: str, *, ago_secs: float) -> None:
    """Move *unit*'s instance start alone, as a realtime clock step leaves its two start stamps disagreeing."""
    host.systemd.props[unit][START_MONOTONIC] = str(int((host.mono - ago_secs) * 1_000_000))


def _due_removal(wdog: types.ModuleType, host: FakeHost) -> supervision.RemovalProbe:
    landed = int(host.now()) - wdog.MODULE_REMOVAL_GRACE_SECS
    return supervision.RemovalProbe(ModuleRemovals((_GONE,), landed))


def _scene_one_stale(host: FakeHost) -> None:
    _freshen(host, _REIFY_UNIT, _KNOW_LIVE_UNIT)


def _scene_disabled(host: FakeHost) -> None:
    _scene_one_stale(host)
    host.systemd.enabled.discard(_DF_UNIT)


def _scene_in_startup_grace(host: FakeHost) -> None:
    _scene_one_stale(host)
    _restart_on_the_monotonic_clock(host, _DF_UNIT, ago_secs=60)


def _scene_future_dated_start(host: FakeHost) -> None:
    _scene_one_stale(host)
    _restart_on_the_monotonic_clock(host, _DF_UNIT, ago_secs=-300)


def _scene_no_monotonic_start(host: FakeHost) -> None:
    _scene_one_stale(host)
    del host.systemd.props[_DF_UNIT][START_MONOTONIC]


def _scene_commit_inside_grace(host: FakeHost) -> None:
    host.commit_epoch = int(host.now()) - 60


def _scene_no_commit(host: FakeHost) -> None:
    host.commit_epoch = None


@pytest.mark.parametrize(
    ("scene", "kind", "stale_units"),
    [
        (lambda host: None, _Outcome.DELEGATED, _FLEET_UNITS),
        (_scene_one_stale, _Outcome.DELEGATED, (_DF_UNIT,)),
        (lambda host: _freshen(host, *_FLEET_UNITS), _Outcome.FRESH, ()),
        (_scene_disabled, _Outcome.FRESH, ()),
        (_scene_in_startup_grace, _Outcome.FRESH, ()),
        (_scene_future_dated_start, _Outcome.FRESH, ()),
        (_scene_no_monotonic_start, _Outcome.DELEGATED, (_DF_UNIT,)),
        (_scene_commit_inside_grace, _Outcome.HEAD_START, ()),
        (_scene_no_commit, _Outcome.NO_COMMIT, ()),
    ],
    ids=[
        "all-stale", "one-stale", "all-fresh", "disabled", "in-startup-grace",
        "future-dated-start", "no-monotonic-start", "commit-inside-grace", "no-commit",
    ],
)
def test_the_fleet_staleness_row_redeploys_once_for_its_stale_enabled_units(
    scene: Callable[[FakeHost], None], kind: _Outcome, stale_units: tuple[str, ...]
) -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    scene(host)

    decision = _stale_tick(wdog, host)

    assert (decision.kind, decision.stale_units) == (kind, stale_units)
    expected = 1 if kind is _Outcome.DELEGATED else 0
    assert [unit for unit, _argv, _env in host.systemd.registrations] == [
        wdog.FLEET_STALENESS_REDEPLOY_UNIT
    ] * expected


def test_a_unit_whose_reads_raise_is_left_out_and_the_rest_still_redeploy() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    host.systemd.failing_units[_DF_UNIT] = RuntimeError("systemctl exploded")

    decision = _stale_tick(wdog, host)

    assert decision.kind is _Outcome.DELEGATED
    assert decision.stale_units == (_REIFY_UNIT, _KNOW_LIVE_UNIT)
    (error,) = [line for line in host.lines if "systemctl exploded" in line]
    assert error.startswith(f"{_FLEET}: {_DF_UNIT} error at gate enabled: "), error


def test_the_watchdogs_own_unit_is_never_a_fleet_member_to_redeploy() -> None:
    """It matches orchestrator-*.service, but no socket is installed for it."""
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    _freshen(host, *_FLEET_UNITS)
    host.start_unit("orchestrator-watchdog.service", ago_secs=wdog.STALENESS_GRACE_SECS + 3600)

    decision = _stale_tick(wdog, host)

    assert decision.kind is _Outcome.FRESH
    assert host.systemd.registrations == []
    assert ("orchestrator-watchdog.service",) not in host.called("is_enabled")
    assert host.called("running_units") == [("orchestrator-*.service",)]


@pytest.mark.parametrize(
    ("env", "clock_age", "kind"),
    [
        ({}, lambda min_interval, head_start: 100, _Outcome.MIN_INTERVAL),
        ({}, lambda min_interval, head_start: min_interval + 300, _Outcome.HEAD_START),
        ({}, lambda min_interval, head_start: min_interval + head_start + 60, _Outcome.DELEGATED),
        ({}, None, _Outcome.DELEGATED),
        ({"ORCH_RESTART_MIN_INTERVAL_SECS": "0"}, lambda m, h: 300, _Outcome.HEAD_START),
        ({"ORCH_RESTART_MIN_INTERVAL_SECS": "0"}, lambda m, h: h + 60, _Outcome.DELEGATED),
        (
            {"ORCH_RESTART_MIN_INTERVAL_SECS": "0", "STALENESS_GRACE_SECS": "0"},
            lambda m, h: 1,
            _Outcome.DELEGATED,
        ),
    ],
    ids=[
        "inside-min-interval", "head-start-after-window-opens", "head-start-elapsed",
        "clock-absent", "only-cap-disabled-holds-grace", "only-cap-disabled-elapsed",
        "both-disabled",
    ],
)
def test_the_fleet_clock_gates_hold_a_stale_fleet(
    monkeypatch: pytest.MonkeyPatch,
    env: dict[str, str],
    clock_age: Callable[[int, int], float] | None,
    kind: _Outcome,
) -> None:
    """The head start runs STALENESS_GRACE_SECS past the min interval's expiry (task 4754); a missing clock holds nothing."""
    for name in ("ORCH_RESTART_MIN_INTERVAL_SECS", "STALENESS_GRACE_SECS"):
        monkeypatch.delenv(name, raising=False)
    for name, raw in env.items():
        monkeypatch.setenv(name, raw)
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    if clock_age is not None:
        age = clock_age(wdog.ORCH_RESTART_MIN_INTERVAL_SECS, wdog.STALENESS_GRACE_SECS)
        host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - age

    assert _stale_tick(wdog, host).kind is kind
    assert len(host.systemd.registrations) == (1 if kind is _Outcome.DELEGATED else 0)


def test_the_fleet_and_fm_staleness_passes_read_separate_clocks() -> None:
    """A fresh redeploy of one tier opens neither gate of the other (task 4754)."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    fleet = _fleet_stale_host(wdog, now=now)
    fleet.clocks[FM_DEPLOY_CLOCK] = now - 60

    assert _stale_tick(wdog, fleet).kind is _Outcome.DELEGATED
    assert {args for args in fleet.called("read_clock")} == {(FLEET_DEPLOY_CLOCK,)}

    fm = _stale_fm_host(now)
    fm.clocks[FLEET_DEPLOY_CLOCK] = now - 60

    assert supervision.staleness_pass(wdog.FM_TIER, fm).kind is _Outcome.DELEGATED
    assert {args for args in fm.called("read_clock")} == {(FM_DEPLOY_CLOCK,)}


def test_a_min_interval_hold_journals_once_per_skip_log_interval_row_15b() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - 100

    kinds = {
        _stale_tick(wdog, host).kind for _ in range(2 * supervision.SKIP_LOG_INTERVAL_SECS // 60)
    }

    assert kinds == {_Outcome.MIN_INTERVAL}
    assert len(_fleet_lines(host, _Outcome.MIN_INTERVAL)) == 2, host.lines
    assert host.systemd.registrations == []


def test_a_head_start_journals_a_line_however_long_the_min_interval_held_first() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - wdog.ORCH_RESTART_MIN_INTERVAL_SECS + 600

    kinds: list[_Outcome] = []
    for _ in range((600 + wdog.STALENESS_GRACE_SECS) // 60 + 2):
        kinds.append(_stale_tick(wdog, host).kind)
        if kinds[-1] is _Outcome.DELEGATED:
            break

    assert kinds[0] is _Outcome.MIN_INTERVAL and kinds[-1] is _Outcome.DELEGATED, kinds
    assert _Outcome.HEAD_START in kinds
    assert len(_fleet_lines(host, _Outcome.HEAD_START)) >= 1, host.lines


def test_a_fresh_fleet_journals_nothing() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    _freshen(host, *_FLEET_UNITS)

    for _ in range(5):
        assert _stale_tick(wdog, host).kind is _Outcome.FRESH

    assert host.lines == []


def test_a_delegation_journals_one_line_naming_every_stale_unit_and_the_commit() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)

    _stale_tick(wdog, host)

    (line,) = _fleet_lines(host, _Outcome.DELEGATED)
    for unit in _FLEET_UNITS:
        start = host.systemd.props[unit]["ExecMainStartTimestamp"].removeprefix("@")
        assert (
            f"{unit} ExecMainStartTimestamp {start} precedes the newest watched commit "
            f"{host.commit_epoch}"
        ) in line, line
    assert f"registered {wdog.FLEET_STALENESS_REDEPLOY_UNIT}" in line


@pytest.mark.parametrize(
    ("reading", "registrations"),
    [
        (held_lease(_DF_UNIT, tier=Tier.ORCHESTRATOR_FLEET), 0),
        (held_lease(tier=Tier.ORCHESTRATOR_FLEET, state=LeaseState.OVERRUN), 0),
        (NO_LEASE, 1),
        (
            LeaseReading(
                LeaseState.HOLDER_GONE, Lease(Tier.ORCHESTRATOR_FLEET, 4242, 0.0, ()), False
            ),
            1,
        ),
        (LeaseReading(LeaseState.EXPIRED, None, False), 1),
    ],
    ids=["live", "overrun", "none", "holder-gone", "expired"],
)
def test_only_a_held_fleet_lease_defers_the_redeploy(
    reading: LeaseReading, registrations: int
) -> None:
    """Held means the sweep lock is held (C2 L2); its classification is shared/tests/test_fleet_coordination.py's."""
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    host.leases[Tier.ORCHESTRATOR_FLEET] = reading

    _stale_tick(wdog, host)

    assert len(host.systemd.registrations) == registrations


def test_a_held_lease_is_read_and_journaled_on_every_tick() -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(_DF_UNIT, tier=Tier.ORCHESTRATOR_FLEET)

    kinds = [_stale_tick(wdog, host).kind for _ in range(3)]

    assert kinds == [_Outcome.LEASED] * 3
    assert host.systemd.registrations == []
    assert len(host.called("lease_reading")) == 3
    assert len(_fleet_lines(host, _Outcome.LEASED)) == 3


@pytest.mark.parametrize("landed", ["clock", "lease"])
def test_a_deploy_or_sweep_that_lands_mid_pass_cancels_the_delegation(landed: str) -> None:
    """Both are re-read immediately before the registration (task 4755)."""
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    if landed == "clock":
        host.clocks[FLEET_DEPLOY_CLOCK] = Answers(None, host.now())
    else:
        host.leases[Tier.ORCHESTRATOR_FLEET] = Answers(
            NO_LEASE, held_lease(_DF_UNIT, tier=Tier.ORCHESTRATOR_FLEET)
        )

    decision = _stale_tick(wdog, host)

    assert (decision.kind, decision.stale_units) == (_Outcome.RECHECK_HELD, _FLEET_UNITS)
    assert host.systemd.registrations == []


@pytest.mark.parametrize("min_interval_holds", [False, True], ids=["clock-open", "clock-held"])
def test_an_overrun_fleet_lease_pages_hourly_and_never_redeploys_row_19b(
    min_interval_holds: bool,
) -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    first_tick = host.now()
    reading = held_lease(
        _DF_UNIT,
        tier=Tier.ORCHESTRATOR_FLEET,
        state=LeaseState.OVERRUN,
        started_ts=first_tick - 10 * 3600,
    )
    host.leases[Tier.ORCHESTRATOR_FLEET] = reading
    if min_interval_holds:
        host.clocks[FLEET_DEPLOY_CLOCK] = first_tick

    for _ in range(90):
        _stale_tick(wdog, host)

    assert host.systemd.registrations == []
    assert [
        (page.sentinel, page.severity, page.category) for page in host.pages
    ] == [("orchestrator-fleet-lease-overrun", "critical", "infra_issue")] * 2
    assert fleet_coordination.describe(reading.lease, now=first_tick) in host.pages[0].detail


@pytest.mark.parametrize("blocker", ["live-lease", "disabled", "startup-grace"])
def test_a_due_removal_never_crosses_the_lease_or_a_units_own_gates_row_19(blocker: str) -> None:
    wdog = _load_watchdog()
    host = _fleet_stale_host(wdog)
    _freshen(host, _REIFY_UNIT, _KNOW_LIVE_UNIT)
    host.clocks[FLEET_DEPLOY_CLOCK] = host.now() - 100
    host.removals = _due_removal(wdog, host)
    if blocker == "live-lease":
        host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(_DF_UNIT, tier=Tier.ORCHESTRATOR_FLEET)
    elif blocker == "disabled":
        host.systemd.enabled.discard(_DF_UNIT)
    else:
        _restart_on_the_monotonic_clock(host, _DF_UNIT, ago_secs=60)

    decision = _stale_tick(wdog, host)

    assert decision.waived, decision
    assert decision.kind is (_Outcome.LEASED if blocker == "live-lease" else _Outcome.FRESH)
    assert host.systemd.registrations == []


# The same pass on the real WatchdogHost: systemd, git and systemd-run answered
# by a fake Runner, and the clock, lease and tier state files under tmp_path.

_SCENE_UNIT = "orchestrator-know-live.service"
_SCENE_MONOTONIC = 1_000_000.0


class _FleetRunner:
    """A Runner answering the fleet staleness pass's argv; any argv it does not know fails the test."""

    def __init__(
        self, *, commit_epoch: int, starts: dict[str, int], enabled: set[str] | None = None
    ) -> None:
        self.commit_epoch, self.starts = commit_epoch, starts
        self.enabled = set(starts) if enabled is None else enabled
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str], timeout: float, *, stdin: str | None = None) -> RunResult:
        argv = list(argv)
        self.calls.append(argv)
        verb = argv[2] if argv[0] == "systemctl" else argv[3] if argv[0] == "git" else argv[0]
        if verb == "list-unit-files":
            return self._ok("".join(f"{self._socket(unit)} enabled enabled\n" for unit in self.starts))
        if verb == "list-units":
            return self._ok("".join(f"{unit} loaded active running x\n" for unit in self.starts))
        if verb == "is-enabled":
            return self._ok("", rc=0 if argv[-1] in self.enabled else 1)
        if verb == "show":
            return self._ok(self._show(argv[3], argv[6::2]))
        if verb == "log" and "--format=%ct" in argv and "-1" in argv:
            return self._ok(f"{self.commit_epoch}\n")
        if verb == "rev-list":
            return self._ok("base\n")
        if verb in ("diff", "systemd-run"):
            return self._ok("")
        pytest.fail(f"unexpected argv in a fleet staleness scene: {argv}")

    @staticmethod
    def _ok(stdout: str, *, rc: int = 0) -> RunResult:
        return RunResult(rc=rc, stdout=stdout, stderr="", failure=None)

    @staticmethod
    def _socket(unit: str) -> str:
        return unit.removesuffix(".service") + ".socket"

    def _show(self, unit: str, props: Sequence[str]) -> str:
        service = next((s for s in self.starts if self._socket(s) == unit), unit)
        values = {
            "Listen": f"127.0.0.1:{8100 + list(self.starts).index(service)} (Stream)",
            START_MONOTONIC: str(int((_SCENE_MONOTONIC - 300) * 1_000_000)),
            "ExecMainStartTimestamp": f"@{self.starts.get(service, 0)}",
        }
        return "".join(f"{prop}={values[prop]}\n" for prop in props)

    def ran(self, verb: str) -> list[list[str]]:
        return [argv for argv in self.calls if verb in argv[:4]]


def _watchdog_scene(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, runner: _FleetRunner, now: float
) -> tuple[WatchdogHost, list[str], pathlib.Path]:
    """A WatchdogHost on *runner* whose clock, lease and state files are under *tmp_path*; returns its clock file too."""
    monkeypatch.setattr(time, "time", lambda: now)
    monkeypatch.setattr(time, "clock_gettime", lambda _clock: _SCENE_MONOTONIC)
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = tmp_path / "last_redeploy_orchestrator.json"
    lines: list[str] = []
    host = WatchdogHost(
        repo_dir=str(tmp_path / "repo"),
        log=recording_journal(lines),
        run=runner,
        environ={
            FLEET_DEPLOY_CLOCK.env_var: str(clock),
            REDEPLOY_LEASE.env_var: str(tmp_path / "fleet_redeploy_lease.json"),
            SUPERVISION_STATE[_FLEET].env_var: str(tmp_path / "watchdog-orchestrator-fleet.json"),
        },
    )
    return host, lines, clock


def _stamp(clock: pathlib.Path, ts: float) -> None:
    clock.write_text(json.dumps({"ts": ts, "iso": "2026-08-26T00:00:00+00:00"}))


def test_a_watchdog_host_scene_redeploys_a_stale_unit_then_converges(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Scenario 1 (I6): one registration of the real argv, then nothing once the unit reads fresh."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    commit = int(now) - wdog.STALENESS_GRACE_SECS - 100
    runner = _FleetRunner(commit_epoch=commit, starts={_SCENE_UNIT: commit - 100})
    host, lines, _clock = _watchdog_scene(monkeypatch, tmp_path, runner, now)

    supervision.staleness_pass(wdog.FLEET_TIER, host)

    assert runner.ran("systemd-run") == [
        [
            "systemd-run", "--user", "--collect", "--no-block",
            f"--unit={wdog.FLEET_STALENESS_REDEPLOY_UNIT}",
            os.path.join(wdog.REPO_DIR, "scripts", "restart-all-orchestrators.sh"), "--drain",
        ]
    ]
    assert any(_SCENE_UNIT in line and "delegated" in line for line in lines), lines

    runner.starts[_SCENE_UNIT] = commit + 50
    supervision.staleness_pass(wdog.FLEET_TIER, host)

    assert len(runner.ran("systemd-run")) == 1
    _assert_zero_mutating_calls(runner.calls)


@pytest.mark.parametrize(
    ("scene", "enumerated"),
    [("commit-grace", False), ("fresh", True), ("disabled", True)],
)
def test_a_watchdog_host_scene_leaves_a_held_back_unit_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, scene: str, enumerated: bool
) -> None:
    """Scenarios 2-4 (I5): the commit grace returns before enumerating; a fresh or disabled unit is never compared stale."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    commit = int(now) - (300 if scene == "commit-grace" else wdog.STALENESS_GRACE_SECS + 100)
    start = commit + 100 if scene == "fresh" else commit - 100
    enabled = set() if scene == "disabled" else None
    runner = _FleetRunner(commit_epoch=commit, starts={_SCENE_UNIT: start}, enabled=enabled)
    host, _lines, _clock = _watchdog_scene(monkeypatch, tmp_path, runner, now)

    supervision.staleness_pass(wdog.FLEET_TIER, host)

    assert runner.ran("systemd-run") == []
    _assert_zero_mutating_calls(runner.calls)
    assert bool(runner.ran("list-units")) is enumerated
    if scene == "disabled":
        assert runner.ran("is-enabled") == [
            ["systemctl", "--user", "is-enabled", "--quiet", _SCENE_UNIT]
        ]
        assert not [argv for argv in runner.ran("show") if argv[3] == _SCENE_UNIT]


@pytest.mark.parametrize(
    ("clock_age", "delegations", "names"),
    [
        (lambda m, h: 2 * 3600, 0, lambda m, h: f"{m}s min interval"),
        (lambda m, h: m + 300, 0, lambda m, h: f"{h}s head start"),
        (lambda m, h: m + h + 60, 1, None),
    ],
    ids=["inside-min-interval-boundary1", "inside-head-start", "head-start-elapsed"],
)
def test_the_real_fleet_clock_file_anchors_the_head_start_on_min_interval_expiry(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: pathlib.Path,
    clock_age: Callable[[int, int], float],
    delegations: int,
    names: Callable[[int, int], str] | None,
) -> None:
    """ACCEPTANCE (task 4754, scenario 1 of the boundary set): the commit is hours old, so only the clock decides."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    commit = int(now) - 6 * 3600
    runner = _FleetRunner(commit_epoch=commit, starts={_SCENE_UNIT: commit - 100})
    host, lines, clock = _watchdog_scene(monkeypatch, tmp_path, runner, now)
    min_interval, head_start = wdog.ORCH_RESTART_MIN_INTERVAL_SECS, wdog.STALENESS_GRACE_SECS
    _stamp(clock, now - clock_age(min_interval, head_start))

    supervision.staleness_pass(wdog.FLEET_TIER, host)

    assert len(runner.ran("systemd-run")) == delegations
    _assert_zero_mutating_calls(runner.calls)
    if names is not None:
        assert any(names(min_interval, head_start) in line for line in lines), lines


@pytest.mark.parametrize("clock_state", ["absent", "corrupt"])
def test_an_unreadable_real_fleet_clock_file_fails_the_clock_gates_open(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path, clock_state: str
) -> None:
    """ACCEPTANCE (task 4754): a fail-closed gate on an unreadable clock would silence the backstop forever."""
    wdog = _load_watchdog()
    now = 2_000_000_000.0
    commit = int(now) - 6 * 3600
    runner = _FleetRunner(commit_epoch=commit, starts={_SCENE_UNIT: commit - 100})
    host, _lines, clock = _watchdog_scene(monkeypatch, tmp_path, runner, now)
    if clock_state == "corrupt":
        clock.write_text("{not-json")

    supervision.staleness_pass(wdog.FLEET_TIER, host)

    assert len(runner.ran("systemd-run")) == 1


# ---------------------------------------------------------------------------
# _unit_restart_status: the --report RESTARTS column's NRestarts/Result read
# ---------------------------------------------------------------------------

# The property a restart-status show requests; fakes dispatch on it.
_RESTARTS_PROP = "NRestarts"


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
    is read through C2 at call time and has no watchdog global; the fleet
    clock is FLEET_TIER's FleetFile, resolved by the host at call time.
    """
    for var in _FLEET_PATH_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    home = tmp_path / "fleet-home"
    monkeypatch.setattr(fleet_coordination, "fleet_home", lambda: home)
    wdog = _load_watchdog()
    assert resolve(wdog.FLEET_TIER.staleness.clock) == home / FLEET_DEPLOY_CLOCK.relpath
    assert str(home / FM_DEPLOY_CLOCK.relpath) == wdog.FM_DEPLOY_CLOCK_PATH


def test_an_empty_fleet_path_override_falls_through_to_the_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An empty override is no override, as bash's `${VAR:-...}` already reads it."""
    monkeypatch.setenv(FM_DEPLOY_CLOCK.env_var, "")
    wdog = _load_watchdog()
    assert str(resolve(FM_DEPLOY_CLOCK, {})) == wdog.FM_DEPLOY_CLOCK_PATH


def test_restart_orchestrator_unit_default_matches_across_tiers() -> None:
    """restart-orchestrator.sh's target-unit default must not diverge.

    Two mirrors of one unit name that cannot import each other:
    restart-orchestrator.sh's SERVICE default (bash, stdlib-free) and
    restart-all-orchestrators.sh's SELF_UNIT default (bash, the same unit for
    the same fleet). That unit is the dark-factory orchestrator: it has a
    committed socket template, the in-tree proxy of the installed socket set
    the watchdog's fleet liveness row walks, whose ListenStream port is
    dark-factory-orchestrator.yaml's escalation.port.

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
    expected = match.group(1)

    # --- bash mirror 2: restart-all-orchestrators.sh SELF_UNIT default ---
    fleet_src = (REPO_ROOT / "scripts" / "restart-all-orchestrators.sh").read_text()
    self_match = re.search(r'SELF_UNIT="\$\{SELF_UNIT:-([^}]+)\}"', fleet_src)
    assert self_match is not None, (
        "restart-all-orchestrators.sh SELF_UNIT default pattern not found -- did "
        "its literal shape change? Update this regex to match."
    )
    assert self_match.group(1) == expected, (
        f"restart-all-orchestrators.sh SELF_UNIT default {self_match.group(1)!r} "
        f"has drifted from restart-orchestrator.sh's SERVICE default ({expected!r}); "
        "it names the same unit for the same fleet -- the unit the fleet script "
        "restarts LAST, as its own." + drift_note
    )

    # --- that unit is the dark-factory orchestrator the fleet row watches ---
    template = REPO_ROOT / "scripts" / f"{expected.removesuffix('.service')}.socket.template"
    assert template.is_file(), (
        f"{expected} has no committed socket template ({template.name}), so the "
        "watchdog's fleet liveness row would never walk it." + drift_note
    )
    yaml = pytest.importorskip("yaml")
    config_path = REPO_ROOT / "dark-factory-orchestrator.yaml"
    port = extract_escalation_port(yaml.safe_load(config_path.read_text()), config_path)
    listens = [line for line in parse_sections(template.read_text())["Socket"] if line.strip()]
    assert listens == [f"ListenStream=127.0.0.1:{port}"], (
        f"{template.name} does not listen on dark-factory-orchestrator.yaml's "
        f"escalation.port ({port}), so {expected} is not the dark-factory "
        "orchestrator." + drift_note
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


#: orchestrator-watchdog.timer's OnUnitActiveSec — the staleness passes' tick
#: cadence, and the resolution at which a throttled skip line can be emitted.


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
    subprocess.run, dispatching on argv shape. This way recorded_calls captures the actual systemctl/git argv
    report() drives, so the "zero mutating calls" assertion below is
    meaningful — a prior version of this test monkeypatched all three
    helpers directly, so subprocess.run was never invoked inside report()
    and that assertion passed vacuously (recorded_calls was always empty).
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

    exit_code = wdog.report(FakeHost())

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

    assert wdog.report(FakeHost()) == 0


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

    assert wdog.report(FakeHost()) == 0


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

    wdog.report(FakeHost())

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

    wdog.report(FakeHost())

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

    wdog.report(FakeHost())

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

    exit_code = wdog.report(FakeHost())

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
    host = FakeHost()
    host.install_socket(unit, 8197)

    exit_code = wdog.report(host)

    assert exit_code == 0
    assert recorded_calls, "report() must have driven subprocess.run for this test to mean anything"
    _assert_zero_mutating_calls(recorded_calls)
    assert host.called("installed_sockets"), "the LIVENESS column must have read the host"
    assert host.mutating_calls == 0
    assert clock_file.read_text() == clock_payload, (
        "report() must never write the shared fleet-deploy clock file"
    )


# ---------------------------------------------------------------------------
# RESTARTS column (task 8270)
#
# NRestarts/Result per unit, one whitespace-free token left of LIVENESS and
# VERDICT, so the whitespace-positional readers above keep their indices
# (tokens[-4:] is still VERDICT/DEPLOY-AGE/MERGE-IDLE/WOULD-DEFER).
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

    exit_code = wdog.report(FakeHost())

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
        assert tokens[-6] == restarts, tokens
    systemctl_verbs = {c[2] for c in recorded_calls if c[:1] == ["systemctl"]}
    assert systemctl_verbs <= {"list-units", "show"}, systemctl_verbs


# ---------------------------------------------------------------------------
# LIVENESS column (row 17's report half)
#
# What this tick's FLEET_TIER liveness pass would do with each unit, from the
# installed-socket enumeration and gates the pass itself walks; `unwatched` is a
# running unit with no installed socket. One token between RESTARTS and VERDICT.
# ---------------------------------------------------------------------------


def _report_run(running: Sequence[str], recorded_calls: list[list[str]], commit_epoch: int):
    """A report()-shaped subprocess.run: *running* are listed and started after *commit_epoch*.

    Any other unit is stopped and, as systemd keeps it on an inactive unit,
    still reports its last ExecMainStartTimestamp, from before *commit_epoch*.
    """

    def fake_run(cmd, **_kwargs):
        recorded_calls.append(list(cmd))
        if cmd[:3] == ["systemctl", "--user", "list-units"]:
            stdout = "".join(f"{u} loaded active running desc\n" for u in running)
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"] and _RESTARTS_PROP in cmd:
            return subprocess.CompletedProcess(cmd, 0, stdout="Result=success\nNRestarts=0\n", stderr="")
        if cmd[:3] == ["systemctl", "--user", "show"]:
            started = commit_epoch + 100 if cmd[3] in running else commit_epoch - 1000
            return subprocess.CompletedProcess(
                cmd, 0, stdout=f"ExecMainStartTimestamp=@{started}\n", stderr=""
            )
        if cmd[0] == "git":
            return subprocess.CompletedProcess(cmd, 0, stdout=f"{commit_epoch}\n", stderr="")
        pytest.fail(f"unexpected subprocess.run call inside report(): {cmd}")

    return fake_run


def _report_rows(
    wdog: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    host: FakeHost,
    running: Sequence[str],
) -> tuple[str, dict[str, list[str]], list[list[str]]]:
    """Run report(host) over *running*; return its header, its rows' tokens by unit, and the argv it ran."""
    recorded_calls: list[list[str]] = []
    monkeypatch.setattr(subprocess, "run", _report_run(running, recorded_calls, 1_800_000_000))
    monkeypatch.setattr(wdog, "log", recording_journal([]))

    assert wdog.report(host) == 0

    lines = capsys.readouterr().out.splitlines()
    header = next(line for line in lines if line.startswith("UNIT"))
    rows = lines[lines.index(header) + 1 :]
    return header, {row.split()[0]: row.split() for row in rows}, recorded_calls


def test_report_liveness_column_sits_between_restarts_and_verdict(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    wdog = _load_watchdog()
    unit = synthetic_unit("liveness-header")
    host = FakeHost()
    host.install_socket(unit, 8190)

    header, rows, _calls = _report_rows(wdog, monkeypatch, capsys, host, [unit])

    assert header.index("RESTARTS") < header.index("LIVENESS") < header.index("VERDICT"), header
    tokens = rows[unit]
    assert tokens[-6:] == ["0/success", "probed", "fresh", tokens[-3], "absent", "no"], tokens


def test_report_liveness_column_walks_the_installed_sockets_and_stays_read_only(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Running A and B, installed-but-stopped disabled C, and running D with no socket: four rows, C after the running ones."""
    wdog = _load_watchdog()
    a, b, c, d = (synthetic_unit(stem) for stem in ("liveness-a", "liveness-b", "liveness-c", "liveness-d"))
    host = FakeHost()
    host.install_socket(a, 8191)
    host.install_socket(b, 8192)
    host.install_socket(c, 8193, enabled=False)

    _header, rows, recorded_calls = _report_rows(wdog, monkeypatch, capsys, host, [a, b, d])

    assert list(rows) == [a, b, d, c]
    assert {unit: tokens[-5] for unit, tokens in rows.items()} == {
        a: "probed", b: "probed", c: "disabled", d: "unwatched"
    }
    assert rows[c][-4] == "not-running", (
        "a stopped unit's retained start predates the commit, yet it is a revive "
        "candidate, not a redeploy one, and leaves the exit code at 0"
    )
    assert host.mutating_calls == 0
    assert not host.called("read_state")
    assert not host.called("port_listening")
    _assert_zero_mutating_calls(recorded_calls)
    systemctl_verbs = {call[2] for call in recorded_calls if call[:1] == ["systemctl"]}
    assert systemctl_verbs <= {"list-units", "show"}, systemctl_verbs


def test_report_liveness_column_names_the_gate_that_would_skip_a_unit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    wdog = _load_watchdog()
    leased, young, held = (synthetic_unit(stem) for stem in ("liveness-leased", "liveness-young", "liveness-held"))
    host = FakeHost()
    host.install_socket(leased, 8194)
    host.install_socket(young, 8195, ago_secs=30)
    host.install_socket(held, 8196)
    _restarts(host, held, 10, "start-limit-hit")
    host.leases[Tier.ORCHESTRATOR_FLEET] = held_lease(leased, tier=Tier.ORCHESTRATOR_FLEET)

    _header, rows, _calls = _report_rows(wdog, monkeypatch, capsys, host, [leased, young, held])

    assert {unit: tokens[-5] for unit, tokens in rows.items()} == {
        leased: "leased", young: "in-grace", held: "start-limit-hit"
    }
    assert host.mutating_calls == 0


def test_report_liveness_column_is_unknown_not_unwatched_when_no_socket_is_enumerated(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An empty enumeration is how a failed list-unit-files reaches the report, so it proves nothing about any unit."""
    wdog = _load_watchdog()
    a, b = (synthetic_unit(stem) for stem in ("liveness-empty-a", "liveness-empty-b"))
    host = FakeHost()
    host.systemd.sockets = []

    _header, rows, _calls = _report_rows(wdog, monkeypatch, capsys, host, [a, b])

    assert {unit: tokens[-5] for unit, tokens in rows.items()} == {a: "unknown", b: "unknown"}
    assert host.mutating_calls == 0


# ---------------------------------------------------------------------------
# _cli tests
# ---------------------------------------------------------------------------


TIMER_PASSES = ("unit_parity_pass", "triage_watchdog_pass")


def _guard_live_reads(wdog: types.ModuleType, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Fail any subprocess the watchdog starts outside its host, and journal into the returned list."""
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, *_a, **_k: pytest.fail(f"a pass reached a subprocess outside the host: {argv}"),
    )
    lines: list[str] = []
    monkeypatch.setattr(wdog, "log", recording_journal(lines))
    return lines


def _offline_recon_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    """--report's recon-busy line fetches fm's /health; fail that fetch in-process."""
    monkeypatch.setattr(urllib.request, "urlopen", offline_urlopen)


@pytest.mark.parametrize("report_rc", [0, 1])
def test_cli_report_prints_the_fm_section_and_keeps_the_fleet_exit_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], report_rc: int
) -> None:
    """--report runs the read-only rows only, and fm's raw-stale verdict does not move the exit code."""
    wdog = _load_watchdog()
    calls: list[object] = []
    monkeypatch.setattr(wdog, "report", lambda on: calls.append(on) or report_rc)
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
    assert calls == [host], "the fleet table reads the same host the fm section does"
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
    """Fleet liveness, fm liveness, the fleet staleness pass, fm staleness, then parity and triage; never report()."""
    wdog = _load_watchdog()
    _guard_live_reads(wdog, monkeypatch)
    host = _stale_fm_host()
    host.commit_epoch = None
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, name=name, **_k: host.calls.append((name, ())))
    monkeypatch.setattr(wdog, "report", lambda _host: pytest.fail("report() must not run on the timer path"))

    assert wdog._cli(argv, host=host) == 0

    milestones = {*TIMER_PASSES, "installed_sockets", "http_status", "read_clock"}
    assert [
        (name, *args) if name == "read_clock" else (name,)
        for name, args in host.calls
        if name in milestones
    ] == [
        ("installed_sockets",),
        ("http_status",),
        ("read_clock", FLEET_DEPLOY_CLOCK),
        ("read_clock", FM_DEPLOY_CLOCK),
        ("unit_parity_pass",),
        ("triage_watchdog_pass",),
    ]


def test_cli_runs_both_staleness_passes_and_the_observers_past_a_state_read_that_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    _guard_live_reads(wdog, monkeypatch)
    host = _stale_fm_host()
    host.raising["read_state"] = OverflowError("int too large to convert to float")
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, name=name, **_k: host.calls.append((name, ())))

    assert wdog._cli([], host=host) == 0

    assert [name for name, _args in host.calls if name in TIMER_PASSES] == list(TIMER_PASSES)
    assert host.mutating_calls == 0
    state_errors = [line for line in host.lines if "int too large" in line]
    assert [line.split(":")[0] for line in state_errors] == [
        "orchestrator-fleet", "fused-memory", "orchestrator-fleet", "fused-memory"
    ]


def test_a_failing_fleet_redeploy_registration_does_not_abort_the_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fleet pass's error is its own: the fm staleness pass and both observers still run."""
    wdog = _load_watchdog()
    _guard_live_reads(wdog, monkeypatch)
    reached: list[str] = []
    for name in TIMER_PASSES:
        monkeypatch.setattr(wdog, name, lambda *_a, name=name, **_k: reached.append(name))
    host = _stale_fm_host()
    for unit, port in _FLEET_PAIRS:
        host.install_socket(unit, port, ago_secs=3600)
    host.systemd.failing_units[wdog.FLEET_STALENESS_REDEPLOY_UNIT] = RuntimeError(
        "systemd-run exploded"
    )

    assert wdog._cli([], host=host) == 0

    (error,) = [line for line in host.lines if "systemd-run exploded" in line]
    assert error.startswith(f"{_FLEET}: staleness error: at gate delegate"), error
    assert [unit for unit, _argv, _env in host.systemd.registrations] == [
        wdog.FM_STALENESS_REDEPLOY_UNIT
    ]
    assert reached == list(TIMER_PASSES)


def test_three_cli_ticks_with_the_fm_port_down_revive_it_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wdog = _load_watchdog()
    _guard_live_reads(wdog, monkeypatch)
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
    monkeypatch.setattr(wdog, "report", lambda _host: calls.append("report") or 0)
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
    production configuration (the fleet row's socket ports, unit-file parity,
    the revive call-shape assertions), and a source-text guard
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


def test_boundary8_coordinator_fire_while_busy_link_seam(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path
) -> None:
    """Scenario 8 (I6) -- coordinator fire-while-busy, cross-tier LINK/
    composition assertion. The coordinator's internal arm/debounce/force-
    fire decision logic is owned by
    orchestrator/tests/test_fleet_staleness_composition.py and is NOT
    re-derived here -- ε only asserts the integration seam that makes
    fire-while-busy safe under the shared 8h cap:

    (a) the watchdog's fleet staleness clock resolves to C1's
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
    assert expected_path == str(resolve(wdog.FLEET_TIER.staleness.clock)), (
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

    exit_code = wdog.report(FakeHost())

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
    assert str(resolve(wdog.FLEET_TIER.staleness.clock)) != wdog.FM_DEPLOY_CLOCK_PATH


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
    the script's own worst realistic sequential path, each child already
    individually bounded: the fleet liveness pass over the 11 installed
    orchestrator sockets with every unit paging and reviving (~165s each),
    the socket enumeration, the fm liveness pass, both staleness passes and
    the observers — roughly 2320s. Otherwise the whole-tick kill could land
    mid-way through a legitimate multi-unit revive tick rather than only on
    a genuine wedge.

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
    assert int(values[0]) > 2320, (
        f"TimeoutStartSec={values[0]} does not clear the script's own "
        "~2320s worst-case sequential path (11 installed orchestrator sockets, "
        "each paging and reviving, + their enumeration + fm liveness + the "
        "staleness passes + the observers), so the whole-tick kill could land "
        "on a legitimate multi-unit revive tick instead of only a genuine wedge"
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
        wdog.report(FakeHost())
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

    wdog.report(FakeHost())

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

    wdog.report(FakeHost())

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

    wdog.report(FakeHost())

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

    wdog.report(FakeHost())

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

    exit_code = wdog.report(FakeHost())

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

        assert wdog.report(FakeHost()) == 0

        out = capsys.readouterr().out
        rows_by_benches[with_bench] = [
            line.split() for line in out.splitlines() if line.startswith(unit)
        ]
        assert recorded_calls
        _assert_zero_mutating_calls(recorded_calls)

    assert rows_by_benches[True] == rows_by_benches[False]
    assert len(rows_by_benches[True]) == 1
