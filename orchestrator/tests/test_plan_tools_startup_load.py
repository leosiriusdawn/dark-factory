"""Concurrent startup load guard for orchestrator.mcp.plan_tools.

Acceptance criterion (executable form): plan_tools cannot hang the agent
pre-turn-1 under realistic concurrent load.  This module drives K real
plan-tools servers through an actual MCP ``initialize`` handshake concurrently
under a bounded per-probe anyio deadline, proving:

- Clean, uncorrupted stdout (the JSON-RPC parse would fail otherwise)
- A live server reachable via the mcp stdio client
- The no-uv hot path (sys.executable) is what the production launch config
  uses — ``test_production_launch_config_uses_no_uv`` is the guard that catches
  a reintroduced uv; the concurrent test passes sys.executable explicitly

Task 1776's static tests (test_mcp_lifecycle.py) assert config-dict shape for
plan_tools_mcp_server.  This module asserts RUNTIME behaviour (live initialize
handshakes) and cross-checks the same no-uv property end-to-end.

Note: ``test_concurrent_startup_no_hang`` is heavyweight (6 real subprocesses).
It is marked ``@pytest.mark.slow`` so it can be deselected with
``-m "not slow and not warm_lane_bash"`` in fast unit runs.  The ``slow``
marker is registered in orchestrator/pyproject.toml's ``markers`` list
(task 3506); see that entry for the deselect-composition rationale.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from df_pytest_isolation import load_scaled_grace

import orchestrator.mcp_lifecycle as _lcmod
from orchestrator.mcp_lifecycle import plan_tools_mcp_server, verify_plan_tools_startup

pytestmark = pytest.mark.medium

PROBE_DEADLINE_BASE_SECS = 30  # idle-host per-probe hang detector
PROBE_TEARDOWN_HEADROOM_SECS = 60  # stdio_client teardown of six servers after the deadline fires
PROBE_DEADLINE_CAP_SECS = VERIFY_CLI_PER_TEST_TIMEOUT - PROBE_TEARDOWN_HEADROOM_SECS


def probe_deadline_secs() -> int:
    """Per-probe deadline scaled by host load (df_pytest_isolation.py::load_scaled_grace, task 13101)."""
    return load_scaled_grace(PROBE_DEADLINE_BASE_SECS, cap_secs=PROBE_DEADLINE_CAP_SECS)


def _loadavg_label() -> str:
    try:
        return f'{os.getloadavg()[0]:.1f} on {os.cpu_count()} cores'
    except (OSError, AttributeError):
        return 'unavailable'

# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def orch_project_dir() -> Path:
    """Orchestrator project root (directory containing pyproject.toml).

    Derived from mcp_lifecycle's __file__ path so it works regardless of the
    current working directory or how the test is invoked.

    mcp_lifecycle.__file__ = .../orchestrator/src/orchestrator/mcp_lifecycle.py
    parents[0] = .../orchestrator/src/orchestrator/
    parents[1] = .../orchestrator/src/
    parents[2] = .../orchestrator/  ← project root
    """
    return Path(_lcmod.__file__).resolve().parents[2]


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    """Minimal worktree with a bare .task/ directory.

    plan_tools.main() calls sys.exit(1) if (worktree / '.task').is_dir() is
    False.  TaskArtifacts.__init__ is pure path assignment — no plan.json is
    read at startup (tools read it lazily per-call) — so a bare .task/ is
    sufficient for the server to reach the stdio initialize loop.
    """
    wt = tmp_path / 'wt'
    (wt / '.task').mkdir(parents=True)
    return wt


# ---------------------------------------------------------------------------
# Happy-path: K concurrent servers each complete a real MCP initialize
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)  # per-probe anyio deadline is primary
@pytest.mark.slow  # heavyweight: 6 real subprocesses; deselect with -m "not slow and not warm_lane_bash"
@pytest.mark.timing(reason='per-probe hang deadline is the behaviour under test; load-scaled via load_scaled_grace')
async def test_concurrent_startup_no_hang(orch_project_dir: Path, worktree: Path) -> None:
    """6 concurrent plan-tools servers each complete MCP initialize within the per-probe deadline.

    Proves the acceptance criterion: plan_tools cannot hang the agent pre-turn-1
    under realistic load with the production no-uv (sys.executable) hot path.

    The per-probe deadline is load-scaled from PROBE_DEADLINE_BASE_SECS on an
    idle host up to PROBE_DEADLINE_CAP_SECS, and the backstop is the VERIFY_CLI_PER_TEST_TIMEOUT
    marker. The deadlines detect hangs/gross regressions, not micro-latency — a
    warm host completes in single-digit seconds (measured initialize ≈ 1.65s).
    """
    deadline = probe_deadline_secs()
    load = _loadavg_label()
    report = await verify_plan_tools_startup(
        orch_project_dir,
        worktree,
        python_executable=sys.executable,
        concurrency=6,
        deadline_s=deadline,
    )

    # All 6 probes must succeed — any failure means a hang, corruption, or crash.
    assert report.all_succeeded is True, (
        f'Expected all probes to succeed within {deadline}s per probe '
        f'(loadavg {load}); report: {report.probes!r}'
    )

    # Each probe must have completed the initialize handshake.
    assert len(report.probes) == 6, (
        f'Expected 6 probe outcomes, got {len(report.probes)}'
    )
    for i, probe in enumerate(report.probes):
        assert probe.ok is True, (
            f'Probe {i} failed: ok={probe.ok!r} error={probe.error!r} '
            f'(deadline {deadline}s, loadavg {load})'
        )
        assert probe.server_name is not None, (
            f'Probe {i}: server_name must be non-None after initialize; got {probe.server_name!r}'
        )
        assert probe.elapsed_s is not None and probe.elapsed_s >= 0, (
            f'Probe {i}: elapsed_s must be recorded; got {probe.elapsed_s!r}'
        )
        assert probe.error is None, (
            f'Probe {i}: no error expected on success; got {probe.error!r}'
        )


def _inject_load(monkeypatch, loadavg: float, cpu_count: int = 32) -> None:
    monkeypatch.setattr(os, 'getloadavg', lambda: (loadavg, loadavg, loadavg))
    monkeypatch.setattr(os, 'cpu_count', lambda: cpu_count)


def _deadline_at(monkeypatch, loadavg: float) -> int:
    _inject_load(monkeypatch, loadavg)
    return probe_deadline_secs()


def test_probe_deadline_scales_with_host_load_and_stays_under_the_per_test_timeout(
    monkeypatch,
) -> None:
    """The per-probe deadline keeps 30s idle, widens under load, and fires before pytest-timeout."""
    idle = _deadline_at(monkeypatch, 0.1)
    assert idle == PROBE_DEADLINE_BASE_SECS == 30, (
        f'loadavg 0.1 on 32 cores: expected the 30s idle base; got {idle!r}'
    )

    sighting_band = _deadline_at(monkeypatch, 192.0)
    assert sighting_band > PROBE_DEADLINE_BASE_SECS, (
        f'loadavg 192 on 32 cores: expected wider than the base; got {sighting_band!r}'
    )
    assert sighting_band >= 5 * PROBE_DEADLINE_BASE_SECS, (
        f'loadavg 192 on 32 cores: expected at least 5x the base; got {sighting_band!r}'
    )

    runaway = _deadline_at(monkeypatch, 6400.0)
    assert runaway == PROBE_DEADLINE_CAP_SECS, (
        f'loadavg 6400 on 32 cores: expected the cap {PROBE_DEADLINE_CAP_SECS!r}; got {runaway!r}'
    )
    assert PROBE_DEADLINE_CAP_SECS < VERIFY_CLI_PER_TEST_TIMEOUT, (
        f'cap {PROBE_DEADLINE_CAP_SECS!r} must expire before the pytest-timeout '
        f'marker {VERIFY_CLI_PER_TEST_TIMEOUT!r}'
    )

    loads = (0.0, 1.0, 32.0, 96.0, 192.0, 1000.0, 6400.0)
    deadlines = [_deadline_at(monkeypatch, load) for load in loads]
    assert deadlines == sorted(deadlines), (
        f'more load must never tighten the deadline; loads {loads!r} gave {deadlines!r}'
    )
    assert min(deadlines) >= PROBE_DEADLINE_BASE_SECS, (
        f'no load may go below the base; loads {loads!r} gave {deadlines!r}'
    )

    def _raise_oserror():
        raise OSError('getloadavg not supported on this platform')

    monkeypatch.setattr(os, 'getloadavg', _raise_oserror)
    unsupported = probe_deadline_secs()
    assert unsupported == PROBE_DEADLINE_BASE_SECS, (
        f'getloadavg raising OSError: expected the base; got {unsupported!r}'
    )

    monkeypatch.delattr(os, 'getloadavg')
    absent = probe_deadline_secs()
    assert absent == PROBE_DEADLINE_BASE_SECS, (
        f'os without getloadavg: expected the base; got {absent!r}'
    )


@pytest.mark.asyncio
@pytest.mark.timeout(30)
async def test_production_launch_config_uses_no_uv(
    orch_project_dir: Path, worktree: Path
) -> None:
    """The canonical launch config produced by plan_tools_mcp_server uses sys.executable.

    Proves the no-uv property holds for the ACTUAL runtime config — not just in
    isolation.  If uv is reintroduced into the startup path, this assertion
    fails before the concurrent load test even runs.
    """
    cfg = plan_tools_mcp_server(
        orch_project_dir, worktree, python_executable=sys.executable
    )
    assert cfg['command'] == sys.executable, (
        f"Expected command == sys.executable ({sys.executable!r}); "
        f"got {cfg['command']!r} — uv or another wrapper was reintroduced"
    )


# ---------------------------------------------------------------------------
# Negative / robustness: bogus interpreter is reported as failure, no raise
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.timeout(60)
async def test_nonexistent_interpreter_returns_failed_report(
    orch_project_dir: Path, worktree: Path
) -> None:
    """A bogus interpreter path yields all_succeeded=False without raising or hanging.

    Proves the preflight reports launch failures gracefully — returning a report
    with ok=False probes rather than propagating the exception or wedging.  A
    nonexistent interpreter raises FileNotFoundError (ENOENT) from stdio_client's
    subprocess spawn; the broad per-probe ``except Exception`` handler in
    ``verify_plan_tools_startup`` records it as a failed probe outcome
    (ok=False, error populated) without propagating or aborting sibling probes.
    """
    report = await verify_plan_tools_startup(
        orch_project_dir,
        worktree,
        python_executable='/nonexistent/python',
        concurrency=2,
        deadline_s=10,
    )

    assert report.all_succeeded is False, (
        f'Expected all_succeeded=False for bogus interpreter; got {report.all_succeeded!r}'
    )
    assert len(report.probes) == 2, (
        f'Expected 2 probe outcomes recorded (not raised); got {len(report.probes)}'
    )
    for i, probe in enumerate(report.probes):
        assert probe.ok is False, (
            f'Probe {i}: expected ok=False for failed launch; got {probe.ok!r}'
        )
        assert probe.error is not None, (
            f'Probe {i}: error must be populated for a failed probe; got {probe.error!r}'
        )
