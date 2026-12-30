"""Tests for the scheduler-resume escape hatch and auto-resume-on-resolve.

Covers:
  - Harness.force_resume_scheduler (backs the resume_scheduler MCP tool):
    structured return, idempotency, persisted-pause clear.
  - _on_escalation_resolved auto-resuming the scheduler when the
    ``__scheduler__`` pause L1 is resolved (the documented-but-previously-
    unwired resume path).
  - The 2026-05-29 reify regression: the resolve callback can fire OFF the
    orchestrator loop (sync MCP resolve_issue on a FastMCP threadpool worker),
    where a bare asyncio.create_task raised "no running event loop".
    _schedule_coro_threadsafe must route the resume back onto the loop.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _escalation_events import deliver
from _harness_mock_rig import query_events
from _poll_responsive import poll_responsive
from escalation.models import Escalation
from shared.project_layout import runs_db
from shared.scheduler_state import read_scheduler_state_checked

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.pause_policy import PauseClass, policy_for
from orchestrator.run_store import RunStore

SENTINEL = Harness._SCHEDULER_PAUSE_SENTINEL


def _make_harness(tmp_path: Path) -> tuple[Harness, MagicMock]:
    """Harness with a real Scheduler + EventStore and a spy RunStore.

    Mirrors test_harness_park_stop._make_harness_with_mocks but kept local so
    this module stands alone.  Returns (harness, mock_run_store).
    """
    config = OrchestratorConfig(project_root=tmp_path)
    harness = Harness(config)
    mock_run_store = MagicMock(spec=RunStore)
    harness._run_store = mock_run_store
    harness._run_id = 'run-resume-0001'
    harness.event_store = EventStore(tmp_path / 'events.db', 'run-resume-0001')
    return harness, mock_run_store


def _sentinel_esc(status: str = 'resolved', resolved_by: str = 'interactive') -> Escalation:
    """A resolved scheduler-pause L1 against the synthetic __scheduler__ task."""
    return Escalation(
        id=f'esc-{SENTINEL}-36',
        task_id=SENTINEL,
        agent_role='orchestrator-scheduler',
        severity='blocking',
        category='scheduler_paused',
        summary='Scheduler paused — dispatch halted',
        level=1,
        status=status,
        resolved_by=resolved_by,
    )


class TestForceResumeScheduler:
    """Harness.force_resume_scheduler — the structured wrapper the MCP tool calls."""

    @pytest.mark.asyncio
    async def test_resume_when_paused_reports_and_clears(self, tmp_path: Path) -> None:
        harness, mock_run_store = _make_harness(tmp_path)
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: test burst', PauseClass.COST_CEILING)

        result = await harness.force_resume_scheduler(
            'collision burst cleared', pause_class='cost_ceiling',
        )

        assert harness.scheduler.is_paused is False
        assert result == {
            'resumed': True,
            'cleared': True,
            'was_paused': True,
            'pause_class': 'cost_ceiling',
            'prior_reason': 'cost_ceiling_orch_exceeded: test burst',
            'active_holds': [],
            'reason': 'collision burst cleared',
        }
        # Persisted pause cleared so a restart won't resurrect it.
        mock_run_store.clear_scheduler_pause.assert_called_once_with(
            harness.config.fused_memory.project_id, PauseClass.COST_CEILING,
        )

    @pytest.mark.asyncio
    async def test_resume_when_not_paused_is_idempotent(self, tmp_path: Path) -> None:
        """No pause → resumed=False, but still clears any stale persisted row."""
        harness, mock_run_store = _make_harness(tmp_path)
        assert harness.scheduler.is_paused is False

        result = await harness.force_resume_scheduler('nothing to do', pause_class='cost_ceiling')

        assert result == {
            'resumed': False,
            'cleared': False,
            'was_paused': False,
            'pause_class': 'cost_ceiling',
            'prior_reason': None,
            'active_holds': [],
            'reason': 'nothing to do',
        }
        # Disk-heal: clear is called unconditionally so a divergent runs.db row
        # (memory says running, disk says paused) cannot re-pause on restart.
        mock_run_store.clear_scheduler_pause.assert_called_once_with(
            harness.config.fused_memory.project_id, PauseClass.COST_CEILING,
        )


def _real_harness(tmp_path: Path) -> Harness:
    """Harness over a real runs.db and EventStore under *tmp_path*."""
    harness = Harness(OrchestratorConfig(project_root=tmp_path))
    harness._run_store = RunStore(runs_db(tmp_path))
    harness._run_id = 'run-resume-0001'
    harness.event_store = EventStore(tmp_path / 'events.db', 'run-resume-0001')
    return harness


def _rows(harness: Harness) -> list[tuple[PauseClass, str, str]]:
    assert harness._run_store is not None
    return [
        (row['pause_class'], row['reason'], row['pause_at'])
        for row in harness._run_store.load_scheduler_pauses(
            harness.config.fused_memory.project_id,
        )
    ]


def _event_data(harness: Harness, event_type: str) -> list[dict]:
    assert harness.event_store is not None
    return [json.loads(row['data']) for row in query_events(harness.event_store, event_type)]


class TestClassScopedResume:
    """One class's resume never clears another class's hold (PRD §7 rows 8 and 9)."""

    @pytest.mark.asyncio
    async def test_operator_resume_leaves_the_cost_ceiling_hold(self, tmp_path: Path) -> None:
        harness = _real_harness(tmp_path)
        await harness.pause_scheduler(
            'cost_ceiling_orch_exceeded', PauseClass.COST_CEILING, file_escalation=False,
        )
        await harness.force_halt_scheduler('operator quiesce')

        result = await harness.force_resume_scheduler('done', pause_class='operator')

        assert result['resumed'] is False
        assert result['cleared'] is True
        assert result['active_holds'] == ['cost_ceiling']
        assert harness.scheduler.is_paused is True
        view = await asyncio.to_thread(
            read_scheduler_state_checked, tmp_path, now=datetime.now(UTC),
        )
        assert view.pause_class == 'cost_ceiling'
        assert [hold.pause_class for hold in view.active_holds] == ['cost_ceiling']
        assert [cls for cls, _, _ in _rows(harness)] == [PauseClass.COST_CEILING]
        assert _event_data(harness, 'scheduler_hold_cleared') == [
            {'pause_class': 'operator', 'active_holds': ['cost_ceiling']},
        ]
        assert _event_data(harness, 'scheduler_resumed') == []

        await harness.resume_scheduler(PauseClass.COST_CEILING)

        assert _event_data(harness, 'scheduler_resumed') == [{'pause_class': 'cost_ceiling'}]
        assert harness.scheduler.is_paused is False

    @pytest.mark.asyncio
    async def test_a_repeat_pause_of_a_held_class_keeps_the_first_on_disk_and_in_memory(
        self, tmp_path: Path,
    ) -> None:
        harness = _real_harness(tmp_path)
        await harness.pause_scheduler('first', PauseClass.COST_CEILING, file_escalation=False)
        [first_row] = _rows(harness)
        first_hold = harness.scheduler.active_holds.get(PauseClass.COST_CEILING)

        await harness.pause_scheduler('second', PauseClass.COST_CEILING, file_escalation=False)

        assert _rows(harness) == [first_row]
        assert first_row[1] == 'first'
        assert harness.scheduler.active_holds.get(PauseClass.COST_CEILING) == first_hold
        assert first_hold is not None
        assert first_hold.held_since.isoformat() == first_row[2]

    @pytest.mark.asyncio
    async def test_a_restart_rehydrates_every_held_class(self, tmp_path: Path) -> None:
        harness = _real_harness(tmp_path)
        await harness.pause_scheduler(
            'cost_ceiling_orch_exceeded', PauseClass.COST_CEILING, file_escalation=False,
        )
        await harness.force_halt_scheduler('operator quiesce')
        before = [(h.pause_class, h.reason) for h in harness.scheduler.active_holds]

        restarted = _real_harness(tmp_path)
        await restarted._load_persisted_scheduler_pause()

        assert [(h.pause_class, h.reason) for h in restarted.scheduler.active_holds] == before
        assert before == [
            (PauseClass.COST_CEILING, 'cost_ceiling_orch_exceeded'),
            (PauseClass.OPERATOR, 'operator quiesce'),
        ]

    @pytest.mark.asyncio
    async def test_resuming_an_unheld_class_still_heals_only_its_own_stale_row(
        self, tmp_path: Path,
    ) -> None:
        harness = _real_harness(tmp_path)
        await harness.pause_scheduler(
            'cost_ceiling_orch_exceeded', PauseClass.COST_CEILING, file_escalation=False,
        )
        assert harness._run_store is not None
        harness._run_store.save_scheduler_pause(
            harness.config.fused_memory.project_id,
            'stale operator row',
            '2026-11-27T09:00:00+00:00',
            'prior-run-id',
            pause_class=PauseClass.OPERATOR,
        )

        result = await harness.force_resume_scheduler('heal', pause_class='operator')

        assert result['resumed'] is False
        assert result['cleared'] is False
        assert result['active_holds'] == ['cost_ceiling']
        assert [cls for cls, _, _ in _rows(harness)] == [PauseClass.COST_CEILING]
        assert harness.scheduler.is_paused is True

    @pytest.mark.asyncio
    async def test_an_unknown_class_is_a_structured_error_that_changes_nothing(
        self, tmp_path: Path,
    ) -> None:
        harness = _real_harness(tmp_path)
        await harness.force_halt_scheduler('operator quiesce')
        rows_before = _rows(harness)

        result = await harness.force_resume_scheduler('oops', pause_class='bogus')

        assert result['resumed'] is False
        assert 'bogus' in result['error']
        assert 'operator' in result['error']
        assert harness.scheduler.active_holds.classes() == (PauseClass.OPERATOR,)
        assert _rows(harness) == rows_before
        assert _event_data(harness, 'scheduler_hold_cleared') == []
        assert _event_data(harness, 'scheduler_resumed') == []


class TestAutoResumeOnEscalationResolve:
    """Resolving the __scheduler__ pause L1 must auto-resume the scheduler."""

    @pytest.mark.asyncio
    async def test_resolve_sentinel_resumes_in_loop(self, tmp_path: Path) -> None:
        harness, _ = _make_harness(tmp_path)
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: collision burst', PauseClass.COST_CEILING)

        # Called on the loop thread (like the watcher supervisor) → create_task.
        deliver(harness, _sentinel_esc())
        await asyncio.gather(*list(harness._background_tasks))

        assert harness.scheduler.is_paused is False, (
            'Resolving the scheduler-pause L1 must auto-resume dispatch'
        )

    @pytest.mark.asyncio
    async def test_resolve_sentinel_releases_the_automatic_hold_but_not_the_operator_one(
        self, tmp_path: Path,
    ) -> None:
        harness, _ = _make_harness(tmp_path)
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: burst', PauseClass.COST_CEILING)
        await harness.force_halt_scheduler('operator quiesce')

        deliver(harness, _sentinel_esc())
        await asyncio.gather(*list(harness._background_tasks))

        assert harness.scheduler.active_holds.classes() == (PauseClass.OPERATOR,)
        assert harness.scheduler.is_paused is True
        assert harness.event_store is not None
        cleared = [
            json.loads(row['data'])
            for row in query_events(harness.event_store, 'scheduler_hold_cleared')
        ]
        assert [event['pause_class'] for event in cleared] == ['cost_ceiling']
        assert query_events(harness.event_store, 'scheduler_resumed') == []

    @pytest.mark.asyncio
    async def test_resolve_sentinel_over_only_an_operator_hold_schedules_nothing(
        self, tmp_path: Path,
    ) -> None:
        harness, _ = _make_harness(tmp_path)
        await harness.force_halt_scheduler('operator quiesce')

        deliver(harness, _sentinel_esc())

        assert harness._background_tasks == set()
        assert harness.scheduler.is_paused is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'pause_class', [c for c in PauseClass if policy_for(c).may_halt], ids=str,
    )
    async def test_resolve_sentinel_releases_exactly_the_automatic_classes(
        self, tmp_path: Path, pause_class: PauseClass,
    ) -> None:
        harness, _ = _make_harness(tmp_path)
        await harness.pause_scheduler('held', pause_class, file_escalation=False)

        deliver(harness, _sentinel_esc())
        await asyncio.gather(*list(harness._background_tasks))

        released = pause_class not in harness.scheduler.active_holds
        assert released is (pause_class in {PauseClass.COST_CEILING, PauseClass.NO_LANDINGS})

    @pytest.mark.asyncio
    async def test_resolve_sentinel_when_not_paused_is_noop(self, tmp_path: Path) -> None:
        """Gate on the held releasable classes: with none held, a resolution schedules nothing."""
        harness, _ = _make_harness(tmp_path)
        assert harness.scheduler.is_paused is False

        deliver(harness, _sentinel_esc())

        # Nothing was scheduled (no resume coro), and we stay unpaused.
        assert harness._background_tasks == set()
        assert harness.scheduler.is_paused is False

    @pytest.mark.asyncio
    async def test_dismissed_sentinel_does_not_resume(self, tmp_path: Path) -> None:
        """Dismissing (not resolving) the pause L1 means abandon — stay paused."""
        harness, _ = _make_harness(tmp_path)
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: abandoned', PauseClass.COST_CEILING)

        deliver(harness, _sentinel_esc(status='dismissed'))
        await asyncio.gather(*list(harness._background_tasks))

        assert harness.scheduler.is_paused is True, (
            'A dismissed pause L1 must NOT resume the scheduler'
        )

    @pytest.mark.asyncio
    async def test_off_loop_resolve_still_resumes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """REGRESSION (2026-05-29): callback fires off the loop → resume still fires.

        Reproduces the sync-MCP-tool path: resolve_issue runs on a FastMCP
        threadpool worker, so _on_escalation_resolved executes with no running
        loop in its thread.  The old bare asyncio.create_task raised
        "no running event loop"; _schedule_coro_threadsafe must route the
        resume coroutine onto the captured loop instead.
        """
        harness, _ = _make_harness(tmp_path)
        # run() normally captures this; set it directly since we don't start run().
        harness._loop = asyncio.get_running_loop()
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: off-loop burst', PauseClass.COST_CEILING)

        # The off-loop resume keeps no handle, so wait for the real method to
        # return: it is still flushing the scheduler snapshot after is_paused clears.
        finished: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        real_resume = harness.resume_scheduler

        async def resume_then_signal(pause_class: PauseClass) -> bool:
            try:
                return await real_resume(pause_class)
            finally:
                if not finished.done():
                    finished.set_result(None)

        monkeypatch.setattr(harness, 'resume_scheduler', resume_then_signal)

        # Run the callback on a worker thread — no event loop in that thread.
        await asyncio.to_thread(deliver, harness, _sentinel_esc())

        await asyncio.wait_for(finished, timeout=1.0)
        assert harness.scheduler.is_paused is False, (
            'Off-loop resolve must still resume via run_coroutine_threadsafe'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('error', 'verdict'),
        [
            (RuntimeError('boom'), "raised: RuntimeError('boom')"),
            (asyncio.CancelledError(), 'cancelled'),
        ],
        ids=['raised', 'cancelled'],
    )
    async def test_off_loop_resume_that_does_not_finish_is_logged(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        error: BaseException,
        verdict: str,
    ) -> None:
        harness, _ = _make_harness(tmp_path)
        harness._loop = asyncio.get_running_loop()
        await harness.pause_scheduler('cost_ceiling_orch_exceeded: off-loop burst', PauseClass.COST_CEILING)

        async def resume_that_fails(pause_class: PauseClass) -> bool:
            raise error

        monkeypatch.setattr(harness, 'resume_scheduler', resume_that_fails)
        escalation = _sentinel_esc()
        label = f'auto-resume-scheduler (via {escalation.id})'

        def warnings_about_the_resume() -> list[str]:
            return [
                r.getMessage() for r in caplog.records
                if r.name == 'orchestrator.harness'
                and r.levelno == logging.WARNING
                and label in r.getMessage()
            ]

        with caplog.at_level(logging.WARNING, logger='orchestrator.harness'):
            await asyncio.to_thread(deliver, harness, escalation)
            (warning,) = await poll_responsive(
                warnings_about_the_resume, timeout=10.0, label='the failed resume is logged',
            )

        assert verdict in warning
