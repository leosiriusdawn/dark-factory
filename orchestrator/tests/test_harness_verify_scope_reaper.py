"""Tests for Harness's leftover ``df-verify-*.scope`` reaper wiring (task 2829).

Companion to reify flipping ``verify_use_cgroup_scope: true``. Mirrors
test_harness_interactive_reaper.py's structure:

  step-07/08 — ``_run_leftover_verify_scope_reaper_pass(start)`` delegates to
               ``verify.reap_leftover_verify_scopes(project_root, start)``,
               logs one INFO line per reaped unit + a summary INFO line,
               returns the reaper's report, and never raises.
  step-09/10 — an unconditional sweep runs once at ``run()`` startup, and
               spares a verify scope a startup service launched after this
               incarnation began (task 3501).
  step-11    — the task's mandated real-systemd live-sleeper acceptance signal
               (skip-guarded): the tagged scope is stopped while a
               differently-tagged sibling scope SURVIVES (cross-project safety),
               and a same-tag scope started after the incarnation began is spared.
"""
from __future__ import annotations

import contextlib
import logging
import os
import select
import subprocess
import time
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _fake_systemctl import fake_systemctl as fake_systemctl
from _fake_systemctl import recorded_calls
from _fake_systemd_run import fake_systemd_run as fake_systemd_run
from _fake_verify_scope_reaper import no_leftover_verify_scopes as no_leftover_verify_scopes
from _orch_helpers import HermeticMcpSession
from _verify_scope_sweep_rig import (
    INCARNATION_START,
    PREDECESSOR_STAMP_USEC,
    show_properties_text,
    show_reply,
    signals_sent_to,
)
from shared.proc_group import pid_running
from shared.verify_scope_tag import scope_tag_for

from orchestrator import verify
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.run_store import RunStore

pytestmark = pytest.mark.medium

SCOPE_READY_TIMEOUT_SECS = 10.0

# ---------------------------------------------------------------------------
# Test factory (mirrors test_harness_interactive_reaper._make_harness)
# ---------------------------------------------------------------------------


def _make_harness(tmp_path: Path) -> tuple[Harness, MagicMock]:
    """Bare Harness with a real config and a spy RunStore."""
    config = OrchestratorConfig(project_root=tmp_path)
    harness = Harness(config)
    mock_run_store = MagicMock(spec=RunStore)
    harness._run_store = mock_run_store
    harness._run_id = 'run-verify-scope-reaper-0001'
    harness.event_store = EventStore(
        tmp_path / 'events.db', 'run-verify-scope-reaper-0001',
    )
    return harness, mock_run_store


# ---------------------------------------------------------------------------
# Step-07: _run_leftover_verify_scope_reaper_pass delegates to
# verify.reap_leftover_verify_scopes, logs per-unit + a summary, never raises.
# ---------------------------------------------------------------------------


class TestRunLeftoverVerifyScopeReaperPass:
    """RED until step-08 adds _run_leftover_verify_scope_reaper_pass to Harness."""

    @pytest.mark.asyncio
    async def test_pass_delegates_and_logs_per_unit_and_summary(
        self, tmp_path: Path, caplog,
    ) -> None:
        """Awaits reap_leftover_verify_scopes(project_root) once; logs one INFO
        line naming each reaped unit + a summary INFO line with the count."""
        harness, _rs = _make_harness(tmp_path)
        units = ['df-verify-proj-1a2b3c4d-abcabcabcabc.scope']
        report = verify.VerifyScopeReapReport(reaped=(units[0],))
        mock_reap = AsyncMock(return_value=report)

        with (
            patch('orchestrator.verify.reap_leftover_verify_scopes', mock_reap),
            caplog.at_level(logging.INFO, logger='orchestrator.harness'),
        ):
            result = await harness._run_leftover_verify_scope_reaper_pass(
                INCARNATION_START,
            )

        mock_reap.assert_awaited_once_with(
            harness.config.project_root, INCARNATION_START,
        )
        assert result is report

        info_records = [r for r in caplog.records if r.levelno == logging.INFO]
        assert any(units[0] in r.getMessage() for r in info_records), (
            f'expected an INFO line naming the reaped unit {units[0]!r}; '
            f'got: {[r.getMessage() for r in info_records]}'
        )
        assert any(
            'reaper' in r.getMessage().lower() and str(len(units)) in r.getMessage()
            for r in info_records
        ), (
            'expected a summary INFO line naming the reaped count; '
            f'got: {[r.getMessage() for r in info_records]}'
        )

    @pytest.mark.asyncio
    async def test_pass_logs_spared_units_at_info(
        self, tmp_path: Path, caplog,
    ) -> None:
        """A scope this incarnation started is named at INFO as spared."""
        harness, _rs = _make_harness(tmp_path)
        unit = 'df-verify-proj-1a2b3c4d-0e00e00e00e0.scope'
        report = verify.VerifyScopeReapReport(spared=(unit,))
        mock_reap = AsyncMock(return_value=report)

        with (
            patch('orchestrator.verify.reap_leftover_verify_scopes', mock_reap),
            caplog.at_level(logging.INFO, logger='orchestrator.harness'),
        ):
            result = await harness._run_leftover_verify_scope_reaper_pass(
                INCARNATION_START,
            )

        assert result is report
        assert any(
            r.levelno == logging.INFO and r.name == 'orchestrator.harness'
            and unit in r.getMessage()
            for r in caplog.records
        ), [r.getMessage() for r in caplog.records]

    @pytest.mark.asyncio
    async def test_pass_logs_debug_when_nothing_reaped(
        self, tmp_path: Path, caplog,
    ) -> None:
        """No leftovers -> no INFO summary noise (DEBUG instead), never raises."""
        harness, _rs = _make_harness(tmp_path)
        report = verify.VerifyScopeReapReport()
        mock_reap = AsyncMock(return_value=report)

        with (
            patch('orchestrator.verify.reap_leftover_verify_scopes', mock_reap),
            caplog.at_level(logging.INFO, logger='orchestrator.harness'),
        ):
            result = await harness._run_leftover_verify_scope_reaper_pass(
                INCARNATION_START,
            )

        mock_reap.assert_awaited_once_with(
            harness.config.project_root, INCARNATION_START,
        )
        assert result is report
        info_records = [r for r in caplog.records if r.levelno == logging.INFO]
        assert not info_records, (
            f'expected NO INFO lines when nothing was reaped; '
            f'got: {[r.getMessage() for r in info_records]}'
        )

    @pytest.mark.asyncio
    async def test_pass_swallows_exception_and_logs_error(
        self, tmp_path: Path, caplog,
    ) -> None:
        """A raising reap_leftover_verify_scopes() does not propagate; a bounded
        error line is logged instead."""
        harness, _rs = _make_harness(tmp_path)
        mock_reap = AsyncMock(side_effect=RuntimeError('boom'))

        with (
            patch('orchestrator.verify.reap_leftover_verify_scopes', mock_reap),
            caplog.at_level(logging.ERROR, logger='orchestrator.harness'),
        ):
            # Must not raise.
            result = await harness._run_leftover_verify_scope_reaper_pass(
                INCARNATION_START,
            )

        mock_reap.assert_awaited_once()
        assert result is None
        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert errors, (
            'expected an ERROR log when reap_leftover_verify_scopes raises'
        )

    @pytest.mark.asyncio
    @pytest.mark.usefixtures('no_leftover_verify_scopes')
    async def test_shared_fake_reaper_yields_an_empty_report(
        self, tmp_path: Path, caplog,
    ) -> None:
        """The run-loop rigs' in-process reaper honours the real contract, so
        the harness pass never logs a spurious ERROR under it."""
        harness, _rs = _make_harness(tmp_path)

        with caplog.at_level(logging.ERROR, logger='orchestrator.harness'):
            result = await harness._run_leftover_verify_scope_reaper_pass(
                INCARNATION_START,
            )

        assert result == verify.VerifyScopeReapReport()
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


# ---------------------------------------------------------------------------
# Step-09: an unconditional startup sweep runs once at run() startup, before
# first dispatch (crash recovery on boot). Mirrors
# test_harness_interactive_reaper.TestInteractiveReaperStartupSweep.
# ---------------------------------------------------------------------------


def _neutralise_heavy_startup(harness: Harness) -> None:
    """Stub heavyweight startup/shutdown so the real run() loop is drivable.

    Copied from test_harness_interactive_reaper._neutralise_heavy_startup —
    every background-loop starter and external-server touchpoint is stubbed so
    run() can be driven end-to-end against a bare tmp_path.
    """
    harness.mcp = MagicMock()
    harness.mcp.start = AsyncMock()
    harness.mcp.stop = AsyncMock()
    harness.mcp.url = 'http://localhost:0'
    harness.usage_gate = None
    harness.review_checkpoint = None

    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None
    harness._lifecycle.start_all = AsyncMock()
    harness._lifecycle.stop_all = AsyncMock()
    # Startup step 1c0a reads rejoin stamps through the Scheduler; a caller's
    # own task store (test_scheduled_deploy_hold_e2e's) is kept.
    if harness.scheduler._mcp_session is None:
        harness.scheduler._mcp_session = HermeticMcpSession()

    harness._dismiss_stale_escalations = AsyncMock()
    harness._rehydrate_merge_halt = AsyncMock()
    harness._file_restored_pause_escalation = MagicMock()
    harness.scheduler.seed_first_eligible = AsyncMock()
    harness._recover_crashed_tasks = AsyncMock()
    harness._reconcile_stranded_in_progress = AsyncMock(return_value=0)
    harness._enforce_orch_cost_ceiling = AsyncMock()


class TestVerifyScopeReaperStartupSweep:
    """An unconditional leftover-verify-scope reaper sweep runs once at
    ``run()`` startup, before the first dispatch — crash recovery on boot.

    RED until step-10 GREEN wires the unconditional startup call into run()
    adjacent to ``_run_interactive_worktree_reaper_pass()``.
    """

    async def _drive_empty_until_idle_run(
        self, harness: Harness, monkeypatch,
        start_all: AsyncMock | None = None,
    ) -> None:
        """Drive run() to a clean, immediate exit on a drained empty tree.

        *start_all* replaces the neutralised step-1b service start, so a test
        can act as a service that starts work during startup.
        """
        _neutralise_heavy_startup(harness)
        if start_all is not None:
            assert harness._lifecycle is not None
            harness._lifecycle.start_all = start_all
        harness.scheduler.acquire_next = AsyncMock(return_value=None)
        harness.scheduler.get_statuses = AsyncMock(
            return_value=({'1': 'pending'}, None),
        )

        async def fake_sleep(_secs, *args, **kwargs):
            return

        monkeypatch.setattr('orchestrator.harness.asyncio.sleep', fake_sleep)

        await harness.run(
            prd_path=None, dry_run=False, force_dirty_start=True,
            until_idle=True,
        )

    @pytest.mark.asyncio
    async def test_startup_sweep_runs_once(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        """The leftover-verify-scope reaper pass is awaited exactly once during
        run() startup (before first dispatch / scheduler.finish_startup)."""
        harness, _rs = _make_harness(tmp_path)
        mock_pass = AsyncMock(return_value=None)
        harness._run_leftover_verify_scope_reaper_pass = mock_pass

        await self._drive_empty_until_idle_run(harness, monkeypatch)

        mock_pass.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_scope_launched_while_services_start_survives_the_sweep(
        self, tmp_path: Path, monkeypatch,
        fake_systemctl: Path, fake_systemd_run: Path,
    ) -> None:
        """A verify scope a startup service launched at step 1b, before the
        1c1h sweep ran, is this incarnation's own live verify: the sweep kills
        the predecessor's leftover and leaves the launched scope alone."""
        tag = scope_tag_for(tmp_path)
        predecessor = f'df-verify-{tag}-01d01d01d01d.scope'
        launched = f'df-verify-{tag}-0e00e00e00e0.scope'
        stamp_file = tmp_path / 'launched-stamp'
        script = tmp_path / 'systemctl-script.sh'
        script.write_text(f"""
case "$2" in
  list-units)
    echo '{predecessor} loaded active running Verify predecessor'
    echo '{launched} loaded active running Verify launched'
    exit 0;;
  show)
    case "$3" in
      '{predecessor}') {show_reply(PREDECESSOR_STAMP_USEC)}; exit 0;;
      '{launched}') cat '{stamp_file}'; exit 0;;
    esac;;
  is-active) echo inactive; exit 3;;
esac
""")
        monkeypatch.setenv('FAKE_SYSTEMCTL_SCRIPT', str(script))

        def launch_verify_scope() -> None:
            stamp_file.write_text(show_properties_text(time.monotonic_ns() // 1000))

        harness, _rs = _make_harness(tmp_path)
        await self._drive_empty_until_idle_run(
            harness, monkeypatch,
            start_all=AsyncMock(side_effect=launch_verify_scope),
        )

        assert stamp_file.exists(), 'step 1b never started the services'
        calls = recorded_calls(fake_systemctl)
        assert ['--user', 'kill', '--signal=SIGKILL', predecessor] in calls, calls
        assert signals_sent_to(launched, calls) == [], calls


# ---------------------------------------------------------------------------
# Step-11: the task's mandated real-systemd SIGNAL test (skip-guarded).
# Create a real live-sleeper df-verify-{tag}-*.scope plus a DIFFERENTLY-tagged
# sibling scope; run the reaper; assert its report confirms the tagged scope
# reaped, the scope + sleeper are dead, and the sibling SURVIVES (cross-project
# safety).
# ---------------------------------------------------------------------------


def _systemd_user_available() -> bool:
    """True iff a usable ``systemd --user`` manager can create a transient scope."""
    try:
        r = subprocess.run(
            ['systemd-run', '--user', '--scope', '--collect', 'true'],
            capture_output=True, timeout=15,
        )
        return r.returncode == 0
    except Exception:
        return False


def _sc(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ['systemctl', '--user', *args],
        capture_output=True, text=True, timeout=15,
    )


def _is_active(unit: str) -> str:
    return _sc('is-active', unit).stdout.strip()


def _scope_pids(unit: str) -> list[int]:
    """PIDs in the scope's cgroup. A ``--scope`` unit has no MainPID (it adopts
    processes rather than forking one), so membership is read from cgroup.procs."""
    cg = _sc('show', unit, '--property=ControlGroup', '--value').stdout.strip()
    if not cg:
        return []
    procs = Path('/sys/fs/cgroup') / cg.lstrip('/') / 'cgroup.procs'
    try:
        return [int(x) for x in procs.read_text().split()]
    except Exception:
        return []


def _launch_ready_scope(unit: str, fifo: Path) -> subprocess.Popen:
    """Launch a live-sleeper transient scope and return once it is running.

    ``systemd-run --scope`` starts the unit before it execs the command, so
    the command's write to *fifo* means the scope is active and its sleeper
    is in the scope's cgroup.
    """
    os.mkfifo(fifo)
    ready_fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        launcher = subprocess.Popen(
            [
                'systemd-run', '--user', '--scope', f'--unit={unit}',
                'sh', '-c', 'echo ready > "$0"; exec sleep 300', str(fifo),
            ],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        readable, _, _ = select.select([ready_fd], [], [], SCOPE_READY_TIMEOUT_SECS)
        assert readable and os.read(ready_fd, 64), f'{unit} never started its command'
        return launcher
    finally:
        os.close(ready_fd)


@pytest.mark.skipif(
    not _systemd_user_available(),
    reason='systemd --user manager unavailable (CI/session degraded)',
)
class TestVerifyScopeReaperRealSystemd:
    """The task's mandated acceptance signal over REAL systemd --user."""

    @pytest.mark.host
    @pytest.mark.asyncio
    async def test_tagged_scope_reaped_sibling_survives(
        self, tmp_path: Path,
    ) -> None:
        # Two distinct project roots -> two distinct tags (unique tmp_path, so
        # the sweep can never touch a real orchestrator's scopes).
        root = tmp_path / 'proj'
        sibling_root = tmp_path / 'sibling'
        root.mkdir()
        sibling_root.mkdir()

        tag = scope_tag_for(root)
        sibling_tag = scope_tag_for(sibling_root)
        assert tag != sibling_tag, (tag, sibling_tag)

        unit = f'df-verify-{tag}-{uuid.uuid4().hex[:12]}.scope'
        late_unit = f'df-verify-{tag}-{uuid.uuid4().hex[:12]}.scope'
        sibling_unit = f'df-verify-{sibling_tag}-{uuid.uuid4().hex[:12]}.scope'

        launchers: list[subprocess.Popen] = []
        try:
            launchers.append(_launch_ready_scope(unit, tmp_path / 'unit.fifo'))
            launchers.append(_launch_ready_scope(sibling_unit, tmp_path / 'sibling.fifo'))

            sleeper_pids = _scope_pids(unit)
            assert sleeper_pids and all(pid_running(p) for p in sleeper_pids), (
                f'sleeper(s) for {unit} not running (cgroup pids={sleeper_pids})'
            )

            start = verify.IncarnationStart.now()
            launchers.append(_launch_ready_scope(late_unit, tmp_path / 'late.fifo'))

            harness, _rs = _make_harness(root)
            report = await harness._run_leftover_verify_scope_reaper_pass(start)
            assert report is not None, 'the reaper raised; see the harness ERROR log'
            assert report.reaped == (unit,), (
                f'reaper did not confirm {unit} gone: {report!r}'
            )
            assert sibling_unit not in (
                report.reaped + report.survivors + report.unconfirmed
            ), report
            assert report.spared == (late_unit,), report

            # The tagged scope + its sleeper(s) are reaped (poll briefly for the
            # SIGKILL/stop to settle).
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline and (
                _is_active(unit) == 'active'
                or any(pid_running(p) for p in sleeper_pids)
            ):
                time.sleep(0.2)
            assert _is_active(unit) != 'active', (
                f'{unit} still active after reap (state={_is_active(unit)!r})'
            )
            assert not any(pid_running(p) for p in sleeper_pids), (
                f'sleeper(s) {sleeper_pids} still alive after reap'
            )

            # Cross-project safety: the DIFFERENTLY-tagged sibling SURVIVES.
            assert _is_active(sibling_unit) == 'active', (
                f'sibling {sibling_unit} must survive the tag-scoped sweep '
                f'(state={_is_active(sibling_unit)!r})'
            )
            # A same-tag scope started after the incarnation began is spared.
            assert _is_active(late_unit) == 'active', (
                f'{late_unit} started after the incarnation began must survive '
                f'(state={_is_active(late_unit)!r})'
            )
        finally:
            for u in (unit, sibling_unit, late_unit):
                with contextlib.suppress(Exception):
                    _sc('kill', '--signal=SIGKILL', u)
                with contextlib.suppress(Exception):
                    _sc('stop', u)
                with contextlib.suppress(Exception):
                    _sc('reset-failed', u)
            for p in launchers:
                with contextlib.suppress(Exception):
                    p.terminate()
                with contextlib.suppress(Exception):
                    p.wait(timeout=5)
