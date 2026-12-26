"""Tests for Harness's LifecycleRegistry wiring (task 2241, W10-η).

PRD ``plans/harness-supervision-prd.md`` §5.3 (LR-1/2/3): the eleven
background-loop/service lifecycles scattered across harness.py collapse
behind ONE reusable seam — ``orchestrator.background_service``'s
``LifecycleRegistry`` — so the recurring shutdown-hang class (survey 2.3;
tasks 108/161/162/169/875/1080) becomes structurally impossible.

Covers:
  step-15 RED — (a) LR-3/S2 registration-list literal: with all eleven
                enable-gates at their (True) default, harness._lifecycle's
                registered service names equal the canonical START order;
                a disabled sweep is conditionally absent.
            (b) Wiring: run() awaits start_all() during startup (before the
                recovery block) and stop_all() in the finally.

RED until step-16 GREEN adds ``Harness._build_lifecycle_registry`` /
``Harness._lifecycle``. This module accesses both defensively — inside test
bodies, never at module/class scope — so collection stays clean while they
do not yet exist.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import os
import threading
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta, tzinfo
from pathlib import Path
from typing import Self
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _escalation_server_capture import create_server_kwargs
from _fake_verify_scope_reaper import no_leftover_verify_scopes as no_leftover_verify_scopes
from _flake_ledger_seed import REIFY_ROOT_TEST_COMMAND, seed_occurrence
from _known_red_fakes import evidence, file_check, make_book
from _l0_sweep_harness import pending_l0
from _recording_event_store import _RecordingEventStore
from _startup_harness import journal_merge_request, merge_lane_harness_factory
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared import process_identity
from shared.project_layout import escalation_queue_dir
from shared.task_deferral import HeldBySessionDeferral, record_to_json
from shared.task_submit import SubmitOutcome, SubmittedTask
from shared.testing_mcp_stub import StubMcpServer

from orchestrator import flake_debt_drain
from orchestrator.agent_cgroups_config import AgentCgroupsConfig
from orchestrator.artifacts import TaskArtifacts, TaskRootArtifacts
from orchestrator.background_service import BackgroundService, LifecycleService, ManagedService
from orchestrator.config import OrchestratorConfig
from orchestrator.deferred_suggestion_recovery import RECOVERY_INTERVAL_SECS
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_debt_drain import STALE_DUE_ESCALATION_SENTINEL
from orchestrator.flake_health import HEALTH_TICK_SECS
from orchestrator.flake_ledger import (
    UNKNOWN_TEST_ID,
    DueItem,
    FlakeCallSite,
    FlakeVerdict,
    enqueue_debt,
    ensure_schema,
    ledger_db_path,
    open_debt,
    read_debt,
    read_due_items,
    record_failed_due_attempt,
)
from orchestrator.harness import Harness
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.known_red import ArmSource, ClearReason, KnownRedBook
from orchestrator.merge_lane.known_red_audit_hook import KnownRedAuditHook
from orchestrator.merge_test_schedule.model import Mode, ModelFit
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    read_leaks,
    read_model_fit,
    schedule_db_path,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.offline_lane import OfflineLaneWorker
from orchestrator.review_suggestions.deferral import DeferredSuggestion
from orchestrator.scheduler import Scheduler
from orchestrator.task_meta_gc import TASK_META_GC_SENTINEL
from orchestrator.verify_admission_gate import AdmissionPlan, AdmissionPolicy, gate_for
from orchestrator.verify_cache.audit_hook import VerifyCacheAuditHook

pytestmark = pytest.mark.medium

# Canonical start-order registration list — task 2241 plan.json "HARNESS
# MIGRATION": the loop-stall monitor first, so it watches every other
# service's whole life and stops last (task 7366); then escalation-server and
# merge-worker (the recovery block needs the escalation server live and the
# merge worker constructed, not running; task 8268); the remaining bespoke adapter (offline-lane)
# and the nine BackgroundService sweeps follow, then the always-on services
# that keep their cadence whatever the dispatch loop does (task 5344; the
# verify-admission watch, task 5628; the flake-debt drain, task 6934; the
# flake-debt resolution sweep, task 8409; the flake-ledger health sweep, task
# 3792). deferred-suggestion-recovery, always on, follows warm-lane-gc (task
# 12181); task-meta-gc follows it on its own timer (task 3159), and
# progress-age, whose kill switch is read per pass, follows (task 3171), and
# idle-workflow-reaper, registered unconditionally with its kill switch also
# read per pass, follows it (task 5153). merge-test-schedule-fit, always
# registered with its mode read per pass, follows it (task 12429), and
# task-selector-index, registered the same way, follows that, and
# task-selector-governor, registered the same way, follows it (task 8396).
# shadow-eval precedes merge-worker, which is built with its coordinator as
# the finalized sink, and shadow-settle comes last (task 5388). rejoin-wait,
# always on, follows stranded-reconcile on its interval (task 10216), with
# deferral-sweep between them (task 6526).
# claimant-lease follows merge-worker, so it stops before it and freezes the
# claims of the merge requests still queued at shutdown (task 10941).
_CANONICAL_ORDER = [
    'loop-stall-monitor',
    'escalation-server',
    'shadow-eval',
    'merge-worker',
    'claimant-lease',
    'offline-lane',
    'orphan-l0-reaper',
    'stale-l0-surface',
    'terminal-status-watcher',
    'watcher-supervisor',
    'stranded-reconcile',
    'deferral-sweep',
    'rejoin-wait',
    'main-tip-sweep',
    'no-landings-breaker',
    'deterministic-recon-sweep',
    'scheduled-deploy-settle',
    'warm-lane-gc',
    'deferred-suggestion-recovery',
    'task-meta-gc',
    'stale-service-restart',
    'merge-heartbeat',
    'verify-admission-watch',
    'flake-debt-drain',
    'flake-debt-resolution',
    'flake-ledger-health',
    'progress-age',
    'idle-workflow-reaper',
    'merge-test-schedule-fit',
    'task-selector-index',
    'task-selector-governor',
    'known-red-tick',
    'known-red-search',
    'agent-cgroup-sweep',
    'shadow-settle',
]


# ---------------------------------------------------------------------------
# step-15a: LR-3/S2 registration-list literal
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures('code_default_config')
class TestLifecycleRegistrationOrder:
    """harness._build_lifecycle_registry() wires the canonical name order."""

    def test_all_enabled_matches_canonical_order(self, tmp_path: Path) -> None:
        """A real OrchestratorConfig defaults every enable-gate to True, so
        the freshly built registry's services are exactly the canonical START
        order (LR-3)."""
        config = OrchestratorConfig(project_root=tmp_path)
        harness = Harness(config)

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        assert [s.name for s in harness._lifecycle.services] == _CANONICAL_ORDER

    def test_disabled_sweep_is_conditionally_absent(self, tmp_path: Path) -> None:
        """A disabled BackgroundService-shaped sweep is absent from the
        registry, while the rest of the canonical order is undisturbed —
        conditional registration, not a new ``enabled`` field on
        BackgroundService itself."""
        config = OrchestratorConfig(project_root=tmp_path)
        config.warm_lane_gc_enabled = False
        harness = Harness(config)

        names = _registered_names(harness)
        assert 'warm-lane-gc' not in names
        assert names == [n for n in _CANONICAL_ORDER if n != 'warm-lane-gc']

    def test_disabled_stale_l0_surface_is_absent(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path, stale_l0_surface_enabled=False))

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        names = [s.name for s in harness._lifecycle.services]
        assert names == [n for n in _CANONICAL_ORDER if n != 'stale-l0-surface']

    def test_deferral_sweep_disabled_is_absent(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path, deferral_sweep_enabled=False))

        assert _registered_names(harness) == [n for n in _CANONICAL_ORDER if n != 'deferral-sweep']

    def test_the_deferral_sweep_runs_at_its_configured_interval(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, deferral_sweep_interval_secs=30.0)

        sweep = _sweep(Harness(config), 'deferral-sweep')

        assert sweep.interval_secs == config.deferral_sweep_interval_secs == 30.0

    @pytest.mark.usefixtures("code_default_config")
    def test_stale_l0_surface_runs_at_its_configured_interval(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        harness = Harness(config)

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        [surface] = [s for s in harness._lifecycle.services if s.name == 'stale-l0-surface']
        assert isinstance(surface, BackgroundService)
        assert surface.interval_secs == config.stale_l0_surface_interval_secs == 900.0

    @pytest.mark.asyncio
    async def test_the_registered_stale_l0_surface_pass_surfaces_a_strand_once_across_ticks(
        self, tmp_path: Path,
    ) -> None:
        config = OrchestratorConfig(project_root=tmp_path, stale_l0_surface_enabled=True)
        harness = Harness(config)
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None
        [surface] = [s for s in harness._lifecycle.services if s.name == 'stale-l0-surface']
        assert isinstance(surface, BackgroundService)
        queue = EscalationQueue(tmp_path / 'escalations')
        harness._escalation_queue = queue
        event_store = _RecordingEventStore()
        harness.event_store = event_store
        esc = pending_l0(
            queue.make_id('5189'), task_id='5189',
            pending_secs=2 * config.stale_l0_surface_threshold_secs, now=datetime.now(UTC),
        )
        queue.submit(esc)

        await surface.pass_fn()
        await surface.pass_fn()

        surfaced = [
            payload['data']['escalation_id']
            for name, payload in event_store.events if name == 'stale_l0_strand_surfaced'
        ]
        assert surfaced == [esc.id]

    def test_scheduled_deploy_settle_follows_the_recon_sweep_gate(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.deterministic_recon_sweep_enabled = False
        harness = Harness(config)

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        gated = {'deterministic-recon-sweep', 'scheduled-deploy-settle'}
        names = [s.name for s in harness._lifecycle.services]
        assert names == [n for n in _CANONICAL_ORDER if n not in gated]

    def test_disabled_task_meta_gc_is_absent(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.task_meta_gc.enabled = False
        harness = Harness(config)

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        names = [s.name for s in harness._lifecycle.services]
        assert names == [n for n in _CANONICAL_ORDER if n != 'task-meta-gc']

    @pytest.mark.asyncio
    async def test_the_agent_cgroup_sweep_runs_at_its_interval_and_is_a_no_op_unsplit(
        self, tmp_path: Path,
    ) -> None:
        config = OrchestratorConfig(project_root=tmp_path, agent_cgroups=AgentCgroupsConfig(sweep_interval_secs=123.0))
        harness = Harness(config)
        [sweep] = [s for s in harness.lifecycle_services() if s.name == 'agent-cgroup-sweep']
        assert isinstance(sweep, BackgroundService)
        assert sweep.interval_secs == 123.0

        with patch.object(harness.agent_cgroups, 'sweep', wraps=harness.agent_cgroups.sweep) as swept:
            await sweep.pass_fn()

        swept.assert_called_once_with()
        assert harness.agent_cgroups.sweep() is None

    @pytest.mark.asyncio
    async def test_a_scheduled_deploy_settle_pass_without_a_queue_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None
        [settle] = [s for s in harness._lifecycle.services if s.name == 'scheduled-deploy-settle']
        assert isinstance(settle, BackgroundService)

        with caplog.at_level('WARNING', logger='orchestrator.harness'):
            await settle.pass_fn()

        assert any(
            'scheduled-deploy settle' in r.getMessage() and 'no escalation queue' in r.getMessage()
            for r in caplog.records if r.levelname == 'WARNING'
        )

    def test_an_enabled_ptodo_liveness_sweep_registers_after_warm_lane_gc(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.ptodo_liveness_sweep_enabled = True
        harness = Harness(config)

        harness._build_lifecycle_registry()

        assert harness._lifecycle is not None
        after_gc = _CANONICAL_ORDER.index('warm-lane-gc') + 1
        assert [s.name for s in harness._lifecycle.services] == [
            *_CANONICAL_ORDER[:after_gc], 'ptodo-liveness-sweep', *_CANONICAL_ORDER[after_gc:],
        ]
        [sweep] = [s for s in harness._lifecycle.services if s.name == 'ptodo-liveness-sweep']
        assert isinstance(sweep, BackgroundService)
        assert sweep.interval_secs == config.ptodo_liveness_sweep_interval_secs

    def test_the_landing_test_probe_is_absent_by_default(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))

        assert 'landing-test-probe' not in _registered_names(harness)

    def test_an_enabled_landing_test_probe_registers_after_warm_lane_gc(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.landing_test_probe.enabled = True
        config.landing_test_probe.interval_secs = 1234.0
        harness = Harness(config)

        after_gc = _CANONICAL_ORDER.index('warm-lane-gc') + 1
        assert _registered_names(harness) == [
            *_CANONICAL_ORDER[:after_gc], 'landing-test-probe', *_CANONICAL_ORDER[after_gc:],
        ]
        assert _sweep(harness, 'landing-test-probe').interval_secs == 1234.0

    def test_the_landing_test_probe_follows_an_enabled_ptodo_liveness_sweep(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.ptodo_liveness_sweep_enabled = True
        config.landing_test_probe.enabled = True
        harness = Harness(config)

        names = _registered_names(harness)
        assert names.index('landing-test-probe') == names.index('ptodo-liveness-sweep') + 1
        assert names.index('deferred-suggestion-recovery') == names.index('landing-test-probe') + 1

    @pytest.mark.asyncio
    async def test_a_landing_test_probe_pass_without_a_runs_db_returns(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.landing_test_probe.enabled = True
        probe = _sweep(Harness(config), 'landing-test-probe')

        await probe.pass_fn()

    @pytest.mark.asyncio
    async def test_a_ptodo_liveness_sweep_pass_without_a_binary_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.ptodo_liveness_sweep_enabled = True
        harness = Harness(config)
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None
        [sweep] = [s for s in harness._lifecycle.services if s.name == 'ptodo-liveness-sweep']
        assert isinstance(sweep, BackgroundService)

        with caplog.at_level('WARNING', logger='orchestrator.ptodo_liveness_sweep'):
            await sweep.pass_fn()

        missing_binary = str(tmp_path / 'target' / 'release' / 'reify-audit')
        assert any(
            missing_binary in r.getMessage() and 'no escalation queue' in r.getMessage()
            for r in caplog.records if r.levelname == 'WARNING'
        )

    @pytest.mark.asyncio
    async def test_the_first_service_is_a_live_loop_stall_monitor(
        self, tmp_path: Path,
    ) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        harness._build_lifecycle_registry()
        assert harness._lifecycle is not None
        first = harness._lifecycle.services[0]
        assert isinstance(first, ManagedService)
        assert first.name == 'loop-stall-monitor'

        await first.start()
        try:
            assert len(_live_stall_watchdogs()) == 1
        finally:
            await first.stop()

        assert _live_stall_watchdogs() == []


def _live_stall_watchdogs() -> list[threading.Thread]:
    return [
        t for t in threading.enumerate()
        if t.name == 'loop-stall-watchdog' and t.is_alive()
    ]


# ---------------------------------------------------------------------------
# step-15b: run() wiring — start_all() at startup, stop_all() in the finally
# ---------------------------------------------------------------------------


def _make_run_wired_harness(tmp_path: Path) -> tuple[Harness, MagicMock]:
    """Real Harness with run()'s non-lifecycle side-effects stubbed.

    Mirrors test_harness_watcher_supervisor._make_run_wired_harness /
    test_singleton_lock._build_dirty_tree_startup_harness: patches
    McpLifecycle/Scheduler/BriefingAssembler at construction so no real
    servers start, and short-circuits the dispatch loop via a sentinel
    RuntimeError from scheduler.acquire_next so run() returns (via its
    finally:) almost immediately.
    """
    config = OrchestratorConfig(project_root=tmp_path)

    with patch('orchestrator.harness.McpLifecycle') as mock_mcp_cls, \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        h = Harness(config)

    mock_mcp = mock_mcp_cls.return_value
    mock_mcp.start = AsyncMock()
    mock_mcp.stop = AsyncMock()

    h.git_ops = MagicMock()
    h.git_ops.has_dirty_working_tree = AsyncMock(return_value=None)
    h.git_ops.worktree_base = tmp_path / '.worktrees'

    h._dismiss_stale_escalations = AsyncMock()
    h._recover_crashed_tasks = AsyncMock()
    h._reconcile_lane_checkouts = AsyncMock()
    h._reconcile_stranded_in_progress = AsyncMock()
    h._tag_prd_metadata = AsyncMock()

    h.scheduler = MagicMock()
    h.scheduler.get_tasks = AsyncMock(return_value=[{'id': '1', 'status': 'pending'}])
    h.scheduler.get_statuses = AsyncMock(return_value=({'1': 'pending'}, None))
    h.scheduler.set_task_status = AsyncMock()
    h.scheduler.acquire_next = AsyncMock(side_effect=RuntimeError('__stop_sentinel__'))

    return h, mock_mcp


@pytest.mark.usefixtures('no_leftover_verify_scopes')
class TestLifecycleRegistryRunWiring:
    """run() awaits start_all() during startup and stop_all() in the finally.

    Pre-builds harness._lifecycle and monkeypatches its start_all/stop_all to
    fresh AsyncMocks BEFORE calling run(). _build_lifecycle_registry() is
    idempotent (a no-op once harness._lifecycle is already set), so run()'s
    own internal call does not clobber the pre-built (patched) registry —
    the SAME instance, with the patched methods, is what run() awaits.
    """

    @pytest.mark.asyncio
    async def test_start_all_awaited_during_startup(self, tmp_path: Path) -> None:
        h, _mock_mcp = _make_run_wired_harness(tmp_path)
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        h._lifecycle.start_all = AsyncMock()
        h._lifecycle.stop_all = AsyncMock()

        with pytest.raises(RuntimeError, match='__stop_sentinel__'):
            await h.run(prd_path=None)

        h._lifecycle.start_all.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_stop_all_awaited_in_finally(self, tmp_path: Path) -> None:
        h, _mock_mcp = _make_run_wired_harness(tmp_path)
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        h._lifecycle.start_all = AsyncMock()
        h._lifecycle.stop_all = AsyncMock()

        with pytest.raises(RuntimeError, match='__stop_sentinel__'):
            await h.run(prd_path=None)

        h._lifecycle.stop_all.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_start_all_awaited_before_dismiss_stale_escalations(
        self, tmp_path: Path,
    ) -> None:
        """start_all() sits at the former escalation-server startup
        position — BEFORE the recovery block, whose first step is
        _dismiss_stale_escalations (task 2241 design decision: the
        startup-ritual collapse is safe because escalation-server +
        merge-worker are registered first-in-order and the seven sweeps are
        sleep-first). The recovery block needs the merge worker constructed,
        not running: its loop launches after finish_startup() (task 8268)."""
        h, _mock_mcp = _make_run_wired_harness(tmp_path)
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        h._lifecycle.start_all = AsyncMock()
        h._lifecycle.stop_all = AsyncMock()

        parent = MagicMock(name='order')
        dismiss_mock = AsyncMock()
        h._dismiss_stale_escalations = dismiss_mock
        parent.attach_mock(h._lifecycle.start_all, 'start_all')
        parent.attach_mock(dismiss_mock, '_dismiss_stale_escalations')

        with pytest.raises(RuntimeError, match='__stop_sentinel__'):
            await h.run(prd_path=None)

        call_strs = [str(c) for c in parent.mock_calls]
        start_idx = next(i for i, s in enumerate(call_strs) if 'start_all' in s)
        dismiss_idx = next(
            i for i, s in enumerate(call_strs) if '_dismiss_stale_escalations' in s
        )
        assert start_idx < dismiss_idx, (
            f'start_all() must be awaited before _dismiss_stale_escalations(); '
            f'calls: {call_strs}'
        )


# ---------------------------------------------------------------------------
# task 5628: the verify-admission watch pass reads the harness's own gate
# ---------------------------------------------------------------------------


class TestVerifyAdmissionWatchPass:
    """``_run_verify_admission_watch_pass`` ticks the watch on the gate for the
    harness's configured slots dir, onto the harness's event store."""

    @staticmethod
    async def _with_one_queued_waiter(slots_dir: Path, run) -> None:
        gate = gate_for(slots_dir)
        policy = AdmissionPolicy(slots=1, order='arrival', promote_after_secs=7200.0)
        release = asyncio.Event()

        async def leg(task_id: str) -> None:
            request = AdmissionPlan.begin(role='task', task_id=task_id).request(
                module=task_id, scope_kind=None,
            )
            async with gate.admit(request, lambda: policy):
                await release.wait()

        legs = [asyncio.create_task(leg('H')), asyncio.create_task(leg('W'))]
        try:
            async with asyncio.timeout(5):
                while gate.snapshot().depth != 1:
                    await asyncio.sleep(0.005)
            await run()
        finally:
            release.set()
            async with asyncio.timeout(5):
                await asyncio.gather(*legs)

    @pytest.mark.asyncio
    async def test_pass_writes_a_heartbeat_for_a_queued_waiter(self, tmp_path: Path) -> None:
        slots_dir = tmp_path / 'slots'
        h = Harness(OrchestratorConfig(
            project_root=tmp_path, verify_admission_slots_dir=str(slots_dir),
        ))
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        h.event_store = store

        await self._with_one_queued_waiter(slots_dir, h._run_verify_admission_watch_pass)

        [beat] = store.fetch_events_by_type(EventType.verify_admission_heartbeat)
        assert beat['data']['depth'] == 1
        assert beat['data']['oldest']['task_id'] == 'W'

    @pytest.mark.asyncio
    async def test_pass_without_an_event_store_leaves_the_alarm_for_a_later_one(
        self, tmp_path: Path,
    ) -> None:
        slots_dir = tmp_path / 'slots'
        alarm_secs = 0.01
        h = Harness(OrchestratorConfig(
            project_root=tmp_path, verify_admission_slots_dir=str(slots_dir),
            verify_admission_wait_alarm_secs=alarm_secs,
        ))
        store = EventStore(tmp_path / 'runs.db', run_id='t')

        async def pass_without_then_with_a_store() -> None:
            async with asyncio.timeout(5):
                while (gate_for(slots_dir).snapshot().oldest_wait_secs or 0.0) < alarm_secs:
                    await asyncio.sleep(0.005)
            h.event_store = None
            await h._run_verify_admission_watch_pass()
            h.event_store = store
            await h._run_verify_admission_watch_pass()

        await self._with_one_queued_waiter(slots_dir, pass_without_then_with_a_store)

        assert len(store.fetch_events_by_type(EventType.verify_admission_heartbeat)) == 1
        [aged] = store.fetch_events_by_type(EventType.verify_admission_wait_aged)
        assert aged['data']['waiter']['task_id'] == 'W'


# ---------------------------------------------------------------------------
# task 6934: the flake-debt drain pass reads the escalation queue the harness
# creates AFTER the registry is built
# ---------------------------------------------------------------------------


class TestFlakeDebtDrainPass:
    """The registered ``flake-debt-drain`` pass reaches the live escalation queue.

    ``_build_lifecycle_registry`` runs before ``_start_escalation_server`` creates
    the queue, so a queue captured at registration would be ``None`` for the
    drain's whole life and its stale-item escalation would degrade to a log line.
    """

    @pytest.mark.asyncio
    async def test_pass_files_the_stale_item_escalation_on_the_harness_queue(
        self, tmp_path: Path,
    ) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.escalation.host = '127.0.0.1'
        config.escalation.port = 0
        h = Harness(config)
        h.review_checkpoint = None
        h._build_lifecycle_registry()
        await create_server_kwargs(h)

        db_path = ledger_db_path(tmp_path)
        now = datetime.now(UTC)
        enqueue_debt(
            db_path,
            config.fused_memory.project_id,
            [DueItem(
                test_id='tests/test_flaky.py::test_x',
                observed_at=now.isoformat(),
                call_site=FlakeCallSite.merge_gate,
                head=None,
                observing_task_id=None,
            )],
            now=now - timedelta(minutes=31),
        )
        [item] = read_due_items(db_path, now=now + timedelta(days=1), limit=10) or []
        assert record_failed_due_attempt(
            db_path, item.id, reason='task_client_failed',
            next_attempt_at=now + timedelta(hours=1),
        )

        assert h._lifecycle is not None
        [drain] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'flake-debt-drain'
        ]
        await drain.pass_fn()

        fresh = EscalationQueue(escalation_queue_dir(tmp_path))
        [record] = fresh.get_by_task(STALE_DUE_ESCALATION_SENTINEL, status='pending')
        assert record.level == 1
        assert record.category == 'infra_issue'


class TestDeferredSuggestionRecoveryPass:
    """The registered ``deferred-suggestion-recovery`` pass files a done task's queue (task 12181).

    Every MCP call, the scheduler's included, reaches a local stub: the
    config's default fused-memory URL is a live server on this host.
    """

    _SUGGESTION = {
        'reviewer': 'reviewer-alpha', 'category': 'category-alpha',
        'description': 'description-alpha', 'location': 'src/a.py:5',
    }

    @staticmethod
    def _curator(name: str, arguments: object) -> dict:
        return {'ticket': 'tkt-1'} if name == 'submit_task' else {'success': True}

    def _harness(self, tmp_path: Path, server: StubMcpServer) -> Harness:
        config = OrchestratorConfig(project_root=tmp_path)
        config.fused_memory.url = server.url
        h = Harness(config)
        h._build_lifecycle_registry()
        h.scheduler.get_statuses = AsyncMock(return_value=({'77': 'done'}, None))
        h.scheduler.get_task = AsyncMock(
            return_value={'id': '77', 'title': 'T', 'description': 'd', 'metadata': {}},
        )
        h.scheduler.update_task = AsyncMock(return_value=True)
        return h

    def _queue(self, h: Harness) -> TaskArtifacts:
        TaskArtifacts.task_root_for(h.git_ops.worktree_base, '77').mkdir(parents=True)
        artifacts = TaskRootArtifacts.of(h.git_ops.worktree_base, '77')
        artifacts.append_deferred_suggestions(
            [DeferredSuggestion(dict(self._SUGGESTION), 'abc123').to_record()],
        )
        return artifacts

    @staticmethod
    def _service(h: Harness) -> BackgroundService:
        assert h._lifecycle is not None
        [service] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'deferred-suggestion-recovery'
        ]
        return service

    @pytest.mark.defect('explore:20261204T055413:1')
    @pytest.mark.asyncio
    async def test_pass_files_a_done_tasks_queue_once_and_empties_it(
        self, tmp_path: Path,
    ) -> None:
        with StubMcpServer(stateful=False, tools=self._curator) as server:
            h = self._harness(tmp_path, server)
            artifacts = self._queue(h)
            service = self._service(h)

            assert service.interval_secs == RECOVERY_INTERVAL_SECS
            await service.pass_fn()

            [filed] = server.tool_call_arguments('submit_task')
        assert self._SUGGESTION['description'] in str(filed)
        assert artifacts.read_deferred_suggestions() == []

    @pytest.mark.defect('explore:20261204T055413:1')
    @pytest.mark.asyncio
    async def test_pass_leaves_a_held_tasks_queue(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        with StubMcpServer(stateful=False, tools=self._curator) as server:
            h = self._harness(tmp_path, server)
            artifacts = self._queue(h)
            monkeypatch.setattr(h.scheduler, 'is_actively_held', lambda task_id: True)

            await self._service(h).pass_fn()

            assert server.tool_call_arguments('submit_task') == ()
        assert len(artifacts.read_deferred_suggestions()) == 1

class _DeferredRowsSession:
    """An in-process MCP session serving deferred rows and echoing the deferral gate's deferral_cleared."""

    def __init__(self, tasks: list[dict]) -> None:
        self._tasks = tasks
        self.status_writes: list[dict] = []

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_tasks':
            payload: dict = {'tasks': self._tasks}
        elif name == 'set_task_status':
            self.status_writes.append(dict(arguments))
            payload = {'success': True, 'deferral_cleared': {'kind': 'until_condition'}}
        else:
            raise NotImplementedError(f'_DeferredRowsSession serves no {name!r}')
        return {'jsonrpc': '2.0', 'id': 1, 'result': {'content': [{'type': 'text', 'text': json.dumps(payload)}]}}


def _freeze_harness_clock(monkeypatch: pytest.MonkeyPatch, at: datetime) -> None:
    """Make ``datetime.now`` inside orchestrator.harness answer *at*."""

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> Self:
            return cls.fromtimestamp(at.timestamp(), tz)

    monkeypatch.setattr('orchestrator.harness.datetime', Frozen)


class TestDeferralSweepPass:
    """The registered ``deferral-sweep`` pass reads the harness's collaborators when it runs (task 6526).

    The scheduler (over an in-process session serving two rows of one lost
    holder), the escalation queue and a real InFlightMergeRegistry slot all
    reach the harness after registration. The holder is this process with
    another start time, so it reads DEAD; the harness clock is frozen so the
    second pass falls after the holder's grace.
    """

    @staticmethod
    def _lost_holder_row(task_id: str) -> dict:
        this_process = process_identity.capture(os.getpid())
        assert this_process is not None
        earlier_incarnation = dataclasses.replace(
            this_process, start_ticks=this_process.start_ticks + 1,
        )
        stamped_at = datetime.now(UTC) - timedelta(hours=1)
        record = HeldBySessionDeferral(
            holder=earlier_incarnation, grace_secs=600, deferred_at=stamped_at, stamped_at=stamped_at,
        )
        return {'id': task_id, 'status': 'deferred', 'metadata': {'deferral': record_to_json(record)}}

    @pytest.mark.asyncio
    @pytest.mark.usefixtures('code_default_config')
    async def test_pass_notices_on_the_live_queue_and_releases_the_row_outside_the_merge_lane(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        in_merge, free = self._lost_holder_row('31'), self._lost_holder_row('32')
        session = _DeferredRowsSession([in_merge, free])
        config = OrchestratorConfig(project_root=tmp_path)
        h = Harness(config)
        service = _sweep(h, 'deferral-sweep')
        h.scheduler = Scheduler(config, mcp_session=session)
        h.scheduler.finish_startup()
        h._escalation_queue = queue = EscalationQueue(tmp_path / 'escalations')
        merging = asyncio.get_running_loop().create_future()
        assert h._merge_inflight_registry.acquire('task/31', '31', merging)
        first_seen_dead = datetime.now(UTC)

        try:
            _freeze_harness_clock(monkeypatch, first_seen_dead)
            await service.pass_fn()

            [notice] = queue.get_pending()
            assert notice.category == 'deferral_holder_lost'
            assert session.status_writes == []

            _freeze_harness_clock(monkeypatch, first_seen_dead + timedelta(seconds=601))
            await service.pass_fn()
        finally:
            merging.cancel()

        [write] = session.status_writes
        assert write['id'] == '32'
        assert write['status'] == 'pending'
        assert write['agent_id'] == 'orchestrator-deferral-sweep'
        assert write['expected_stamped_at'] == free['metadata']['deferral']['stamped_at']


class TestMergeTestScheduleFitPass:
    """The registered ``merge-test-schedule-fit`` pass writes the daily fit in a scheduling mode (task 12429)."""

    @staticmethod
    def _service(config: OrchestratorConfig, tmp_path: Path) -> BackgroundService:
        h = Harness(config)
        h.event_store = EventStore(tmp_path / 'runs.db', run_id='t')
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        [service] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'merge-test-schedule-fit'
        ]
        return service

    @pytest.mark.asyncio
    async def test_a_log_mode_pass_writes_one_model_fit(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, merge_test_schedule=MergeTestScheduleConfig(mode=Mode.LOG))

        await self._service(config, tmp_path).pass_fn()

        assert isinstance(await read_model_fit(ScheduleStore(schedule_db_path(tmp_path))), ModelFit)

    @pytest.mark.asyncio
    async def test_a_mode_off_pass_creates_no_schedule_store(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, merge_test_schedule=MergeTestScheduleConfig(mode=Mode.OFF))

        await self._service(config, tmp_path).pass_fn()

        assert not schedule_db_path(tmp_path).exists()


class TestTaskMetaGcPass:
    """The registered ``task-meta-gc`` pass reads the scheduler and the queue when it runs.

    Both are bound after ``_build_lifecycle_registry``: the escalation queue is
    created later by ``_start_escalation_server``.
    """

    @staticmethod
    def _config(tmp_path: Path) -> OrchestratorConfig:
        """Operational config, with the sweep's own registration and grace pinned."""
        config = OrchestratorConfig(project_root=tmp_path)
        config.task_meta_gc.enabled = True
        config.task_meta_gc.grace_days = 14.0
        return config

    @staticmethod
    def _aged_task_root(h: Harness, task_id: str) -> Path:
        root = TaskArtifacts.task_root_for(h.git_ops.worktree_base, task_id)
        root.mkdir(parents=True)
        (root / 'plan.json').write_text('{}')
        old = time.time() - h.config.task_meta_gc.grace_secs - 86400
        os.utime(root / 'plan.json', (old, old))
        os.utime(root, (old, old))
        return root

    @staticmethod
    def _gc_service(h: Harness) -> BackgroundService:
        assert h._lifecycle is not None
        [service] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'task-meta-gc'
        ]
        return service

    @pytest.mark.asyncio
    async def test_pass_reclaims_an_aged_terminal_root(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger='orchestrator.task_meta_gc')
        config = self._config(tmp_path)
        h = Harness(config)
        h._build_lifecycle_registry()
        h.scheduler.get_statuses = AsyncMock(return_value=({'77': 'done'}, None))
        root = self._aged_task_root(h, '77')
        service = self._gc_service(h)

        assert service.interval_secs == config.task_meta_gc.interval_secs
        await service.pass_fn()

        assert not root.exists()
        assert any('task-meta gc: reclaimed 1 task roots' in m for m in _messages(caplog))

    @pytest.mark.asyncio
    async def test_a_failed_pass_files_on_the_live_harness_queue(self, tmp_path: Path) -> None:
        config = self._config(tmp_path)
        config.escalation.host = '127.0.0.1'
        config.escalation.port = 0
        config.task_meta_gc.failure_streak_threshold = 1
        h = Harness(config)
        h.review_checkpoint = None
        h._build_lifecycle_registry()
        await create_server_kwargs(h)
        h.scheduler.get_statuses = AsyncMock(
            side_effect=[({'77': 'done'}, None), ({}, RuntimeError('fm down'))],
        )
        root = self._aged_task_root(h, '77')

        await self._gc_service(h).pass_fn()

        fresh = EscalationQueue(escalation_queue_dir(tmp_path))
        [record] = fresh.get_by_task(TASK_META_GC_SENTINEL, status='pending')
        assert record.level == 1
        assert record.task_meta_gc_failure is not None
        assert record.task_meta_gc_failure['failed_total'] == 1
        assert root.is_dir()


# ---------------------------------------------------------------------------
# task 8409: the flake-debt resolution sweep closes a done owner's cycle and
# records one event per pass
# ---------------------------------------------------------------------------

_FLAKY_TEST = 'tests/test_flaky.py::test_x'


class _FilingClient:
    """A ``flake_ledger.FlakeLedgerTaskClient`` that files one pending de-flake task."""

    async def submit_task(self, arguments: dict) -> SubmitOutcome:
        return SubmittedTask('deflake-1', 'pending')

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        return {'deflake-1': 'pending'}, None

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]:
        return {'id': 'deflake-1', 'status': 'pending', 'metadata': {}}, None

    async def commit_planning(self, task_ids: list[str]) -> None:
        return None

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        return [], None

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        return None


class TestFlakeDebtResolutionPass:
    """The registered ``flake-debt-resolution`` pass reads owners through the harness's
    scheduler and writes its report to the harness's event store, when one is wired."""

    @staticmethod
    async def _seeded_harness(tmp_path: Path) -> Harness:
        config = OrchestratorConfig(project_root=tmp_path)
        h = Harness(config)
        await open_debt(
            ledger_db_path(tmp_path), config.fused_memory.project_id, _FLAKY_TEST,
            task_client=_FilingClient(),
        )
        row = read_debt(ledger_db_path(tmp_path), _FLAKY_TEST)
        assert row is not None and row.owner_task_id == 'deflake-1'
        return h

    @staticmethod
    async def _run_registered_pass(h: Harness) -> None:
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        [service] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'flake-debt-resolution'
        ]
        assert service.interval_secs == flake_debt_drain.RESOLUTION_INTERVAL_SECS
        done = {'id': 'deflake-1', 'status': 'done', 'metadata': {}}
        with patch.object(h.scheduler, 'dispatch_tool', AsyncMock(return_value=done)):
            await service.pass_fn()

    @staticmethod
    def _resolved(tmp_path: Path) -> bool:
        row = read_debt(ledger_db_path(tmp_path), _FLAKY_TEST)
        assert row is not None
        return row.resolved_at is not None

    @pytest.mark.asyncio
    async def test_pass_closes_a_done_owners_cycle_and_emits_one_event(
        self, tmp_path: Path,
    ) -> None:
        h = await self._seeded_harness(tmp_path)
        h.event_store = EventStore(tmp_path / 'events.db', run_id='t')

        await self._run_registered_pass(h)

        assert self._resolved(tmp_path)
        [event] = h.event_store.fetch_events_by_type(EventType.flake_debt_resolution_pass)
        assert event['data'] == {
            'examined': 1, 'resolved': 1, 'owner_unreadable': 0, 'stop': None,
        }

    @pytest.mark.asyncio
    async def test_a_pass_over_an_empty_ledger_still_emits_its_event(
        self, tmp_path: Path,
    ) -> None:
        """An hour with no event must mean the service is not running, never that it
        found nothing to examine."""
        h = Harness(OrchestratorConfig(project_root=tmp_path))
        h.event_store = EventStore(tmp_path / 'events.db', run_id='t')

        await self._run_registered_pass(h)

        [event] = h.event_store.fetch_events_by_type(EventType.flake_debt_resolution_pass)
        assert event['data'] == {
            'examined': 0, 'resolved': 0, 'owner_unreadable': 0, 'stop': None,
        }

    @pytest.mark.asyncio
    async def test_pass_without_an_event_store_still_resolves(self, tmp_path: Path) -> None:
        h = await self._seeded_harness(tmp_path)
        h.event_store = None

        await self._run_registered_pass(h)

        assert self._resolved(tmp_path)


# ---------------------------------------------------------------------------
# task 3792: the flake-ledger health sweep reads config, queue and claimant per pass
# ---------------------------------------------------------------------------


class TestFlakeLedgerHealthPass:
    """The registered ``flake-ledger-health`` pass files on the queue the harness holds
    when it runs, against the config the harness holds then (reload is live)."""

    @staticmethod
    def _config(tmp_path: Path) -> OrchestratorConfig:
        """Operational config, with every flake_ledger knob this test relies on pinned.

        The root test_command is pinned to a pytest run the isolated rerun can scope.
        A bare config inherits the operational YAML's chained command, and with no
        module configs discovered, merge_gate's class 1 would read not applicable
        (isolated_rerun_reach.py, task 13157).
        """
        config = OrchestratorConfig(project_root=tmp_path, test_command='pytest')
        config.flake_ledger.enabled = True
        config.flake_ledger.gate_blind_rate_threshold = 0.25
        config.flake_ledger.gate_blind_min_observations = 8
        config.flake_ledger.gate_blind_window_hours = 168
        config.flake_ledger.health_sweep_interval_secs = 900.0
        return config

    @staticmethod
    def _blind_harness(tmp_path: Path) -> Harness:
        h = Harness(TestFlakeLedgerHealthPass._config(tmp_path))
        h._build_lifecycle_registry()
        h._escalation_queue = EscalationQueue(tmp_path / 'esc')
        db_path = ledger_db_path(tmp_path)
        ensure_schema(db_path)
        now = datetime.now(UTC)
        for i in range(8):
            seed_occurrence(
                db_path,
                test_id=UNKNOWN_TEST_ID,
                observed_at=(now - timedelta(hours=1, minutes=i)).isoformat(),
                verdict=FlakeVerdict.unconfirmable,
            )
        return h

    @staticmethod
    def _health_service(h: Harness) -> BackgroundService:
        assert h._lifecycle is not None
        [service] = [
            s for s in h._lifecycle.services
            if isinstance(s, BackgroundService) and s.name == 'flake-ledger-health'
        ]
        return service

    @staticmethod
    def _gate_blind_records(h: Harness) -> list:
        assert h._escalation_queue is not None
        return [
            e for e in h._escalation_queue.get_pending()
            if e.category == EscalationCategory.FLAKE_LEDGER_GATE_BLIND
        ]

    @pytest.mark.asyncio
    async def test_pass_files_a_gate_blind_record_on_the_harness_queue(
        self, tmp_path: Path,
    ) -> None:
        h = self._blind_harness(tmp_path)
        owner_read = AsyncMock(return_value=({}, None))
        h.scheduler.get_statuses = owner_read
        service = self._health_service(h)

        assert service.interval_secs == HEALTH_TICK_SECS
        await service.pass_fn()

        [record] = self._gate_blind_records(h)
        assert record.level == 2
        owner_read.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_live_kill_switch_is_honoured_without_rebuilding_the_registry(
        self, tmp_path: Path,
    ) -> None:
        h = self._blind_harness(tmp_path)
        h.config.flake_ledger.enabled = False

        await self._health_service(h).pass_fn()

        assert self._gate_blind_records(h) == []

    @pytest.mark.asyncio
    async def test_a_live_threshold_is_honoured_without_rebuilding_the_registry(
        self, tmp_path: Path,
    ) -> None:
        h = self._blind_harness(tmp_path)
        h.config.flake_ledger.gate_blind_rate_threshold = 1.0

        await self._health_service(h).pass_fn()

        assert self._gate_blind_records(h) == []

    @pytest.mark.asyncio
    async def test_a_project_the_rerun_cannot_reach_files_no_gate_blind_record(
        self, tmp_path: Path,
    ) -> None:
        # reify's shape: no module registered, a root test_command that is not one
        # pytest run.  The pass reads that from the config the harness holds.
        h = self._blind_harness(tmp_path)
        h.config.test_command = REIFY_ROOT_TEST_COMMAND
        h.scheduler.get_statuses = AsyncMock(return_value=({}, None))
        # offline_lane has its own confirm, so the config does not silence it.  Its
        # record witnesses that the pass ran: run_tick swallows a failed pass, and an
        # empty queue alone would not tell a silenced merge_gate from that.
        now = datetime.now(UTC)
        for i in range(8):
            seed_occurrence(
                ledger_db_path(tmp_path),
                test_id=UNKNOWN_TEST_ID,
                observed_at=(now - timedelta(hours=1, minutes=i)).isoformat(),
                verdict=FlakeVerdict.unconfirmable,
                call_site=FlakeCallSite.offline_lane,
            )

        await self._health_service(h).pass_fn()

        [record] = self._gate_blind_records(h)
        assert 'offline_lane' in record.summary, record.summary
        assert 'merge_gate' not in record.summary, record.summary


# ---------------------------------------------------------------------------
# task 8268 (plans/startup-hardening-prd.md §3.4): the merge worker is
# constructed at 1b; its loop is launched only after finish_startup()
# ---------------------------------------------------------------------------

class _ProcessKillingFault(BaseException):
    """Escapes the startup-step runner, which catches only ``Exception``."""


@pytest.fixture
def make_merge_lane_harness(tmp_path: Path) -> Callable[[], Harness]:
    return merge_lane_harness_factory(tmp_path)


def _drain_queued(h: Harness) -> list:
    queued = []
    while not h._merge_queue.empty():
        queued.append(h._merge_queue.get_nowait())
    return queued


def _messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records]


def _index_of(messages: list[str], fragment: str) -> int:
    return next(i for i, m in enumerate(messages) if fragment in m)


def _merge_worker_loops() -> list[asyncio.Task]:
    return [t for t in asyncio.all_tasks() if t.get_name() == 'merge-worker']


@pytest.mark.asyncio
class TestMergeWorkerLaunchedAfterStartup:
    async def test_a_crash_in_2c_resolves_no_journaled_merge(
        self, make_merge_lane_harness,
    ) -> None:
        h = make_merge_lane_harness()
        request_id = await journal_merge_request(h, '41')
        h._recover_crashed_tasks = AsyncMock(side_effect=_ProcessKillingFault('injected 2c'))

        with pytest.raises(_ProcessKillingFault):
            await h.run(prd_path=None)

        assert h.event_store is not None
        assert h.event_store.fetch_events_by_type(EventType.merge_finalized) == []
        [queued] = _drain_queued(h)
        assert queued.request_id == request_id
        assert not queued.result.done()

        h2 = make_merge_lane_harness()
        await h2.run(prd_path=None, dry_run=True)

        assert [r.request_id for r in _drain_queued(h2)] == [request_id]

    async def test_a_healthy_start_launches_the_loop_after_the_task_tree_is_populated(
        self, make_merge_lane_harness, caplog: pytest.LogCaptureFixture,
    ) -> None:
        h = make_merge_lane_harness()
        loops_during_2c: list[asyncio.Task] = []
        loops_at_first_acquire: list[asyncio.Task] = []

        async def recover_crashed_tasks() -> None:
            loops_during_2c.extend(_merge_worker_loops())

        h._recover_crashed_tasks = recover_crashed_tasks

        async def first_acquire(*_args: object) -> None:
            loops_at_first_acquire.extend(_merge_worker_loops())
            raise RuntimeError('__stop_sentinel__')

        h.scheduler.acquire_next = AsyncMock(side_effect=first_acquire)

        with caplog.at_level(logging.INFO, logger='orchestrator.harness'), \
             pytest.raises(RuntimeError, match='__stop_sentinel__'):
            await h.run(prd_path=None)

        assert loops_during_2c == []
        assert len(loops_at_first_acquire) == 1
        messages = _messages(caplog)
        assert _index_of(messages, 'Task tree populated') < _index_of(
            messages, 'Speculative merge worker started',
        )

    async def test_a_dry_run_start_never_runs_the_loop(
        self, make_merge_lane_harness, caplog: pytest.LogCaptureFixture,
    ) -> None:
        h = make_merge_lane_harness()

        with caplog.at_level(logging.INFO, logger='orchestrator.harness'):
            await h.run(prd_path=None, dry_run=True)

        assert _merge_worker_loops() == []
        assert not any('Speculative merge worker started' in m for m in _messages(caplog))
        h.scheduler.finish_startup.assert_called_once()

    async def test_stopping_a_constructed_but_unlaunched_merge_worker_resolves_nothing(
        self, make_merge_lane_harness,
    ) -> None:
        h = make_merge_lane_harness()
        h._build_lifecycle_registry()
        assert h._lifecycle is not None
        [service] = [s for s in h._lifecycle.services if s.name == 'merge-worker']
        await service.start()
        assert h._merge_worker is not None
        assert _merge_worker_loops() == []

        with patch.object(h._merge_worker, 'stop', AsyncMock()) as stop, \
             patch.object(h._drain_participant, 'on_shutdown', MagicMock()) as on_shutdown:
            await service.stop()

        stop.assert_not_called()
        on_shutdown.assert_not_called()


# ---------------------------------------------------------------------------
# The known-red book's tick (task 12435)
# ---------------------------------------------------------------------------


def _registered(harness: Harness, name: str) -> LifecycleService:
    """The service *name* in the harness's freshly built lifecycle registry."""
    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None
    [service] = [s for s in harness._lifecycle.services if s.name == name]
    return service


def _registered_names(harness: Harness) -> list[str]:
    """The service names of the harness's freshly built lifecycle registry, in registration order."""
    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None
    return [s.name for s in harness._lifecycle.services]


def _sweep(harness: Harness, name: str) -> BackgroundService:
    service = _registered(harness, name)
    assert isinstance(service, BackgroundService)
    return service


async def _built_book(harness: Harness) -> KnownRedBook:
    """The book the harness builds beside its merge worker, installed with its leak tracker where its services
    read them."""
    await harness._install_known_red_book()
    book = harness._known_red_book
    assert book is not None
    return book


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestKnownRedTick:
    @staticmethod
    def _tick(harness: Harness) -> BackgroundService:
        return _sweep(harness, 'known-red-tick')

    async def test_a_pass_with_no_book_built_is_a_no_op(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))

        await self._tick(harness).pass_fn()

    async def test_a_pass_ticks_the_harness_book(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        scene = await make_book(tmp_path / 'book')
        check = file_check('t')
        await scene.book.arm(
            [check], first_red_sha='r' * 40, source=ArmSource.PROBE, evidence=evidence([check]),
        )
        harness._known_red_book = scene.book
        scene.store.clear_open(check.file, reason=ClearReason.OPERATOR, by='leo', note='env', at=scene.clock())

        await self._tick(harness).pass_fn()

        assert scene.book.open() == ()


# ---------------------------------------------------------------------------
# The known-red search for the causing landing, and the book's other call sites (task 12440)
# ---------------------------------------------------------------------------


def _tool_result(payload: dict) -> dict:
    """*payload* as an MCP tool call's result carries it."""
    return {'result': {'content': [{'type': 'text', 'text': json.dumps(payload)}]}}


async def _fix_task_store_tool(name: str, arguments: dict, **_kwargs) -> dict:
    """The task store as the fix filer reads it: no open owner, and every task it files pending."""
    if name == 'find_tasks_by_metadata':
        return _tool_result({'results': [], 'pagination': {'has_more': False}})
    if name == 'get_task':
        return _tool_result({'data': {'id': arguments['id'], 'status': 'pending', 'metadata': {}}})
    return _tool_result({'success': True})


def _filing_harness(tmp_path: Path) -> tuple[Harness, AsyncMock]:
    """A harness in mode on with search off, whose book files through a scheduler recording each submission."""
    harness = Harness(OrchestratorConfig(
        project_root=tmp_path, merge_known_red=MergeKnownRedConfig(mode=KnownRedMode.ON, search=False),
    ))
    submit_task = AsyncMock(return_value=SubmittedTask('5001', 'deferred'))
    harness.scheduler = MagicMock(
        submit_task=submit_task,
        dispatch_tool=AsyncMock(side_effect=_fix_task_store_tool),
        grant_main_health_fix_precedence=AsyncMock(return_value=None),
    )
    return harness, submit_task


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
class TestKnownRedSearch:
    async def test_a_pass_with_no_book_built_is_a_no_op(self, tmp_path: Path) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))

        await _sweep(harness, 'known-red-search').pass_fn()

        assert not schedule_db_path(tmp_path).exists()

    async def test_the_built_book_files_its_fix_task_with_the_composed_brief(self, tmp_path: Path) -> None:
        harness, submit_task = _filing_harness(tmp_path)
        book = await _built_book(harness)
        check = file_check('t')

        await book.arm([check], first_red_sha='r' * 40, source=ArmSource.PROBE, evidence=evidence([check]))
        await _sweep(harness, 'known-red-tick').pass_fn()

        submit_task.assert_awaited_once()
        assert submit_task.await_args is not None
        assert 'Marking this task done clears nothing' in submit_task.await_args.args[0]['details']

    async def test_the_built_book_tells_its_clears_to_the_search_pass(self, tmp_path: Path) -> None:
        harness, _ = _filing_harness(tmp_path)
        book = await _built_book(harness)
        check = file_check('t')
        await book.arm([check], first_red_sha='r' * 40, source=ArmSource.PROBE, evidence=evidence([check]))
        search = _sweep(harness, 'known-red-search')
        await search.pass_fn()

        await book.note_moved('m' * 40, reported_files={check.file}, still_failing=())
        await search.pass_fn()

        leaks = await read_leaks(ScheduleStore(schedule_db_path(tmp_path)))
        assert isinstance(leaks, tuple)
        assert [(leak.file, leak.is_open) for leak in leaks] == [(check.file, False)]

    @pytest.mark.parametrize('built', [True, False], ids=['book-built', 'no-book'])
    async def test_the_offline_lane_is_handed_the_audit_hook_of_the_built_book(self, tmp_path: Path, built: bool) -> None:
        config = OrchestratorConfig(project_root=tmp_path)
        config.git.offline_lane_enabled = True
        config.git.persistent_offline_deep_worktree = True
        harness = Harness(config)
        if built:
            await _built_book(harness)
        lane = _registered(harness, 'offline-lane')
        assert isinstance(lane, ManagedService)

        await lane.start()
        try:
            worker = harness._offline_lane_worker
            assert isinstance(worker, OfflineLaneWorker)
            hooks = [type(hook) for hook in worker.pass_outcome_hooks]
        finally:
            await lane.stop()

        assert hooks == ([VerifyCacheAuditHook, KnownRedAuditHook] if built else [VerifyCacheAuditHook])
