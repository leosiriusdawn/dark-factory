"""The retry caps count a task's requeues across orchestrator restarts.

Each test runs real Schedulers over one task store. The counts are in
``metadata.retry_ledger``; nothing else carries them from one process to the next.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest
from _retry_cap_rig import StubEscalationQueue, build_529_report, build_report, make_harness
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _task_store_session import AppliedWritesTaskStoreSession

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.harness import Harness
from orchestrator.requeue_ledger import RequeueCounts
from orchestrator.run_reports import TaskReport
from orchestrator.scheduler import Scheduler
from orchestrator.workflow import WorkflowOutcome

_TID = '1'
_OTHER_LEDGER_KEYS = {'total_no_plan_failures': 1, 'merge_first_enqueued_at': '5.0'}


@dataclass(frozen=True)
class _Process:
    """One orchestrator process: what a restart throws away."""

    harness: Harness
    escalations: StubEscalationQueue

    async def attempt(self, report: TaskReport) -> bool:
        """Dispatch the task, end the attempt with *report*, and return whether it requeues."""
        assignment = await self.harness.scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == _TID
        requeued = await self.harness._apply_retry_cap(
            _TID, report, report.outcome is WorkflowOutcome.REQUEUED,
        )
        self.harness.scheduler.release(_TID)
        return requeued


class _RestartRig:
    """One task row, and the orchestrator processes that run over it in turn."""

    def __init__(
        self, schedulers: Schedulers, project_root: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self._schedulers = schedulers
        self._monkeypatch = monkeypatch
        self._config = OrchestratorConfig(
            project_root=project_root, psi_admission=PsiAdmissionConfig(enabled=False),
        )
        self.session = AppliedWritesTaskStoreSession([{
            'id': _TID, 'title': 'thrashing task', 'status': 'pending', 'priority': 'medium',
            'dependencies': [],
            'metadata': {'files': ['a.py'], 'retry_ledger': dict(_OTHER_LEDGER_KEYS)},
        }])

    def start(self) -> _Process:
        scheduler = self._schedulers.own(Scheduler(self._config, mcp_session=self.session))
        scheduler.finish_startup()
        harness = make_harness(self._config, scheduler=scheduler)
        escalations = StubEscalationQueue()
        self._monkeypatch.setattr(harness, '_escalation_queue', escalations)
        return _Process(harness, escalations)

    @property
    def status(self) -> str:
        return self.session.row(_TID)['status']

    @property
    def stored_counts(self) -> RequeueCounts:
        return RequeueCounts.from_metadata(self.session.row(_TID)['metadata'])

    @property
    def other_ledger_keys(self) -> dict:
        ledger = self.session.row(_TID)['metadata']['retry_ledger']
        return {key: ledger[key] for key in _OTHER_LEDGER_KEYS}


@pytest.fixture
def rig(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    code_default_config: None,
) -> _RestartRig:
    return _RestartRig(schedulers, tmp_path, monkeypatch)


def _requeued() -> TaskReport:
    return build_report(WorkflowOutcome.REQUEUED)


@pytest.mark.asyncio
class TestCountsSurviveARestart:
    @pytest.mark.parametrize('build', [
        pytest.param(build_report, id='genuine'),
        pytest.param(build_529_report, id='transient'),
    ])
    async def test_the_cap_fires_at_its_total_across_a_restart(
        self, rig: _RestartRig, build: Callable[[WorkflowOutcome], TaskReport],
    ):
        """Both shipped caps are 10: 4 attempts, a restart, and the 6th after it is the tenth."""
        before = rig.start()
        for _ in range(4):
            assert await before.attempt(build(WorkflowOutcome.REQUEUED)) is True

        after = rig.start()
        for _ in range(5):
            assert await after.attempt(build(WorkflowOutcome.REQUEUED)) is True
        assert rig.status == 'pending'
        assert after.escalations.submitted == []

        assert await after.attempt(build(WorkflowOutcome.REQUEUED)) is False

        assert rig.status == 'blocked'
        assert len(after.escalations.submitted) == 1
        assert rig.stored_counts == RequeueCounts()
        assert rig.other_ledger_keys == _OTHER_LEDGER_KEYS

    async def test_a_trip_after_a_restart_reports_every_requeue_the_cap_counted(
        self, rig: _RestartRig, tmp_path: Path,
    ):
        before = rig.start()
        for _ in range(4):
            await before.attempt(_requeued())
        after = rig.start()
        for _ in range(6):
            await after.attempt(_requeued())

        [escalation] = after.escalations.submitted
        assert '10 REQUEUED iterations (10 genuine/0 transient, cap=10)' in escalation.summary
        assert escalation.retry_cap_trip['requeue_count'] == 10
        [report] = (tmp_path / 'data' / 'orchestrator' / 'retry_cap_reports').glob('*.md')
        lines = report.read_text().splitlines()
        assert len([line for line in lines if line.startswith('### Attempt ')]) == 6
        assert '- **Attempts recorded:** 6' in lines
        assert '- **Counted before a restart, not listed:** 4' in lines

    async def test_a_done_attempt_zeroes_the_stored_counts(self, rig: _RestartRig):
        await rig.start().attempt(_requeued())
        assert rig.stored_counts == RequeueCounts(genuine=1)

        await rig.start().attempt(build_report(WorkflowOutcome.DONE))

        assert rig.stored_counts == RequeueCounts()
        assert rig.other_ledger_keys == _OTHER_LEDGER_KEYS

    async def test_a_landing_outside_a_slot_zeroes_the_stored_counts(self, rig: _RestartRig):
        await rig.start().attempt(_requeued())
        assert rig.stored_counts == RequeueCounts(genuine=1)

        await rig.start().harness.scheduler.mark_done(_TID, kind='merged', sha='d' * 40)

        assert rig.status == 'done'
        assert rig.stored_counts == RequeueCounts()
        assert rig.other_ledger_keys == _OTHER_LEDGER_KEYS

    async def test_a_non_counting_requeue_writes_no_metadata(self, rig: _RestartRig):
        report = _requeued()
        report.counts_against_requeue_cap = False

        assert await rig.start().attempt(report) is True

        assert rig.session.count('update_task') == 0

    async def test_a_lost_count_write_is_repaired_by_the_next_attempt(self, rig: _RestartRig):
        process = rig.start()
        rig.session.failing.add('update_task')
        assert await process.attempt(_requeued()) is True
        assert rig.stored_counts == RequeueCounts()

        rig.session.failing.clear()
        assert await process.attempt(_requeued()) is True

        assert rig.stored_counts == RequeueCounts(genuine=2)
