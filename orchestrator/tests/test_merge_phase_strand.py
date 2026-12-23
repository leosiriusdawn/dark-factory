"""Recovery of a live workflow stranded in the merge phase before it enqueued (task 4589).

Drives ``MergePhaseStrandSweep.run_pass`` against a real escalation queue, with
the pre-enqueue stamps, the task statuses, the merge lane and the live
workflows as plain fakes.
``recover`` is a recorder that also notes whether the record naming it was
already in the queue, so filing before acting is observable.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from escalation.action_effects import effect_for
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.task_statuses import TaskStatus

from orchestrator.merge_phase_strand import (
    MERGE_PHASE_STRAND_ROLE,
    MergePhaseStrandSweep,
    StrandEscalations,
    StrandHolder,
    StrandPassReport,
    StrandRecovery,
    StrandSources,
)
from orchestrator.merge_phase_strand_config import MergePhaseStrandConfig

pytestmark = pytest.mark.medium

_THRESHOLD = 1800.0
_SETTINGS = MergePhaseStrandConfig(threshold_secs=_THRESHOLD)
_NOW = datetime(2026, 12, 11, 4, 0, tzinfo=UTC)


class _Stamps:
    def __init__(self, ages: dict[str, float]) -> None:
        self.ages = ages

    def merge_phase_ages(self) -> dict[str, float]:
        return dict(self.ages)


class _Workflows:
    def __init__(self, live: set[str]) -> None:
        self.live = live

    def is_workflow_active(self, task_id: str) -> bool:
        return task_id in self.live


@dataclass(frozen=True)
class _Recovered:
    task_id: str
    recovery: StrandRecovery
    escalation_id: str
    filed_first: bool


@dataclass
class _Scene:
    queue: EscalationQueue
    stamps: _Stamps = field(default_factory=lambda: _Stamps({'42': _THRESHOLD + 1}))
    lane: set[str] = field(default_factory=set)
    workflows: _Workflows = field(default_factory=lambda: _Workflows({'42'}))
    statuses: dict[str, str | None] = field(default_factory=dict)
    escalations: StrandEscalations | None = None
    recovered: list[_Recovered] = field(default_factory=list)
    on_recover: Callable[[str], None] | None = None
    sweep: MergePhaseStrandSweep = field(default_factory=MergePhaseStrandSweep)

    async def run(
        self, *, now: datetime = _NOW, paused: bool = False, reverify_in_window: bool = False,
        settings: MergePhaseStrandConfig = _SETTINGS,
    ) -> StrandPassReport:
        sources = StrandSources(
            stamps=self.stamps,
            status_of=self._status_of,
            lane_held=lambda: frozenset(self.lane),
            workflows=self.workflows,
            escalations=self.escalations,
            recover=self._recover,
        )
        return await self.sweep.run_pass(
            settings=settings, reverify_in_window=reverify_in_window, fleet_paused=paused, now=now, sources=sources,
        )

    async def _status_of(self, task_id: str) -> str | None:
        return self.statuses.get(task_id, 'in-progress')

    async def _recover(self, task_id: str, recovery: StrandRecovery, escalation_id: str) -> None:
        self.recovered.append(
            _Recovered(task_id, recovery, escalation_id, filed_first=self.queue.get(escalation_id) is not None),
        )
        if self.on_recover is not None:
            self.on_recover(task_id)

    def records(self, task_id: str = '42', *, status: str | None = None) -> list[Escalation]:
        return self.queue.get_by_task(task_id, status=status)


def _scene_over(queue: EscalationQueue) -> _Scene:
    return _Scene(queue=queue, escalations=queue)


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _scene_over(EscalationQueue(tmp_path / 'esc'))


def _file(
    queue: EscalationQueue, task_id: str = '42', *, severity: str = 'blocking', level: int = 0,
    agent_role: str = 'implementer', category: str = 'design_concern',
) -> str:
    return queue.submit(Escalation(
        id=queue.make_id(task_id), task_id=task_id, agent_role=agent_role,
        severity=severity, category=category, summary='filed by the test', level=level,
    ))


def _resolve(queue: EscalationQueue, escalation_id: str) -> datetime:
    """Resolve *escalation_id* and return the resolved_at the queue stamped from its wall clock."""
    queue.resolve(escalation_id, 'resolved by the test')
    resolved = queue.get(escalation_id)
    assert resolved is not None and resolved.resolved_at is not None
    return datetime.fromisoformat(resolved.resolved_at)


@pytest.mark.asyncio
class TestNothingToRecover:
    async def test_no_stamp_does_nothing(self, scene: _Scene):
        scene.stamps.ages = {}

        report = await scene.run()

        assert report.recovered == {}
        assert scene.recovered == []
        assert scene.records() == []

    async def test_a_stamp_under_the_threshold_does_nothing(self, scene: _Scene):
        scene.stamps.ages = {'42': _THRESHOLD - 1}

        await scene.run()

        assert scene.recovered == []
        assert scene.records() == []

    async def test_a_disabled_sweep_does_nothing(self, scene: _Scene):
        report = await scene.run(settings=MergePhaseStrandConfig(enabled=False))

        assert report.recovered == {}
        assert scene.recovered == []
        assert scene.records() == []

    async def test_a_reverify_in_the_window_does_nothing(self, scene: _Scene):
        report = await scene.run(reverify_in_window=True)

        assert report == StrandPassReport(holders={}, recovered={})
        assert scene.recovered == []
        assert scene.records() == []


@pytest.mark.asyncio
class TestFirstStrand:
    async def test_it_is_restarted_after_an_info_receipt_is_filed(self, scene: _Scene):
        report = await scene.run()

        [receipt] = scene.records(status='pending')
        assert scene.recovered == [_Recovered('42', StrandRecovery.RESTART, receipt.id, filed_first=True)]
        assert report.recovered == {'42': StrandRecovery.RESTART}
        assert report.holders == {'42': StrandHolder.NONE}
        assert receipt.category == 'merge_phase_stranded'
        assert receipt.level == 0
        assert receipt.severity == 'info'
        assert receipt.agent_role == MERGE_PHASE_STRAND_ROLE == 'harness-merge-phase-strand'
        assert receipt.suggested_action == 'close_only'


@pytest.mark.asyncio
class TestOwnedTasksAreHeld:
    async def test_the_merge_lane_holds_it(self, scene: _Scene):
        scene.lane.add('42')

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.MERGE_LANE}
        assert scene.recovered == []
        assert scene.records() == []

    async def test_no_live_workflow_holds_it(self, scene: _Scene):
        scene.workflows.live.clear()

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.NO_WORKFLOW}
        assert scene.recovered == []
        assert scene.records() == []

    @pytest.mark.parametrize('status', ['deferred', 'blocked', None])
    async def test_a_status_other_than_in_progress_holds_it(self, scene: _Scene, status: str | None):
        scene.statuses['42'] = status

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.NOT_IN_PROGRESS}
        assert scene.recovered == []
        assert scene.records() == []

    async def test_a_pending_blocking_l0_holds_it(self, scene: _Scene):
        _file(scene.queue, severity='blocking', level=0)

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.ESCALATION}
        assert scene.recovered == []
        assert [r.agent_role for r in scene.records()] == ['implementer']

    async def test_a_pinning_open_record_is_found_without_reading_the_archive(self, tmp_path: Path):
        scene = _scene_over(_ReadRecordingQueue(tmp_path / 'esc'))
        _file(scene.queue, severity='blocking', level=0)

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.ESCALATION}
        assert cast(_ReadRecordingQueue, scene.queue).statuses_read == ['pending']

    async def test_a_pending_info_record_does_not_hold_it(self, scene: _Scene):
        _file(scene.queue, severity='info', level=0)

        report = await scene.run()

        assert report.recovered == {'42': StrandRecovery.RESTART}
        assert [r.recovery for r in scene.recovered] == [StrandRecovery.RESTART]


@pytest.mark.asyncio
class TestRepeatStrand:
    async def test_it_is_parked_after_a_blocking_l1_is_filed(self, scene: _Scene):
        earlier = _file(
            scene.queue, severity='info', level=0,
            agent_role=MERGE_PHASE_STRAND_ROLE, category='merge_phase_stranded',
        )
        resolved_at = _resolve(scene.queue, earlier)

        report = await scene.run(now=resolved_at + timedelta(seconds=_THRESHOLD + 1))

        [parked] = scene.records(status='pending')
        assert scene.recovered == [_Recovered('42', StrandRecovery.PARK, parked.id, filed_first=True)]
        assert report.recovered == {'42': StrandRecovery.PARK}
        assert parked.category == 'merge_phase_stranded'
        assert parked.level == 1
        assert parked.severity == 'blocking'
        assert parked.agent_role == MERGE_PHASE_STRAND_ROLE


@pytest.mark.asyncio
class TestResolutionFloor:
    async def test_a_recent_resolution_holds_it_until_the_threshold_passes(self, scene: _Scene):
        scene.stamps.ages = {'42': 5000.0}
        resolved_at = _resolve(scene.queue, _file(scene.queue, severity='blocking', level=0))

        held = await scene.run(now=resolved_at + timedelta(seconds=600))

        assert held.holders == {'42': StrandHolder.ESCALATION}
        assert scene.recovered == []

        acted = await scene.run(now=resolved_at + timedelta(seconds=_THRESHOLD + 1))

        assert acted.recovered == {'42': StrandRecovery.RESTART}

    async def test_an_unparsable_resolved_at_holds_it(self, scene: _Scene):
        scene.escalations = _GarbledHistory(scene.queue)

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.ESCALATION}
        assert scene.recovered == []
        assert scene.records() == []


class _GarbledHistory:
    """The real queue, but its history read returns one record whose resolved_at does not parse."""

    def __init__(self, queue: EscalationQueue) -> None:
        self._queue = queue

    def get_by_task(self, task_id: str, status: str | None = None) -> list[Escalation]:
        return [Escalation(
            id=f'esc-{task_id}-99', task_id=task_id, agent_role='implementer', severity='blocking',
            category='design_concern', summary='garbled', status='resolved', resolved_at='not-a-timestamp',
        )]

    def make_id(self, key: str) -> str:
        return self._queue.make_id(key)

    def submit(self, escalation: Escalation) -> str:
        return self._queue.submit(escalation)


class _ReadRecordingQueue(EscalationQueue):
    """The real queue, recording the status filter of every history read."""

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.statuses_read: list[str | None] = []

    def get_by_task(self, task_id: str, status: str | None = None, *args, **kwargs) -> list[Escalation]:
        self.statuses_read.append(status)
        return super().get_by_task(task_id, status, *args, **kwargs)


class _UnreadableQueue(EscalationQueue):
    def get_by_task(self, *args, **kwargs) -> list[Escalation]:
        raise OSError('escalation store unreadable')


class _UnwritableQueue(EscalationQueue):
    def submit(self, escalation: Escalation) -> str:
        raise OSError('escalation store unwritable')


@pytest.mark.asyncio
class TestFailuresMeanNoAction:
    async def test_no_escalation_queue(self, scene: _Scene):
        scene.escalations = None

        report = await scene.run()

        assert report.recovered == {}
        assert scene.recovered == []

    async def test_an_unreadable_history(self, tmp_path: Path):
        scene = _scene_over(_UnreadableQueue(tmp_path / 'esc'))

        report = await scene.run()

        assert report.holders == {'42': StrandHolder.ESCALATION}
        assert scene.recovered == []

    async def test_a_failed_filing(self, tmp_path: Path):
        scene = _scene_over(_UnwritableQueue(tmp_path / 'esc'))

        report = await scene.run()

        assert report.recovered == {}
        assert scene.recovered == []

    async def test_a_failed_recovery_does_not_stop_the_pass(self, scene: _Scene):
        scene.stamps.ages = {'A': _THRESHOLD + 1, 'B': _THRESHOLD + 1}
        scene.workflows.live.update({'A', 'B'})

        def fail_on_a(task_id: str) -> None:
            if task_id == 'A':
                raise RuntimeError('teardown failed')

        scene.on_recover = fail_on_a

        report = await scene.run()

        assert [r.task_id for r in scene.recovered] == ['A', 'B']
        assert report.recovered == {'B': StrandRecovery.RESTART}


@pytest.mark.asyncio
class TestPauseFloor:
    async def test_no_pass_acts_while_paused_and_ages_restart_at_the_resume(self, scene: _Scene):
        scene.stamps.ages = {'42': 5000.0}
        resumed = _NOW

        paused = await scene.run(now=resumed - timedelta(seconds=60), paused=True)
        at_resume = await scene.run(now=resumed)

        assert paused == at_resume == StrandPassReport(holders={}, recovered={})
        assert scene.recovered == []

        later = await scene.run(now=resumed + timedelta(seconds=_THRESHOLD + 1))

        assert later.recovered == {'42': StrandRecovery.RESTART}


@pytest.mark.asyncio
class TestEachCandidateIsJudgedAtItsOwnTurn:
    async def test_a_lane_claim_made_during_an_earlier_recovery_holds_the_later_task(self, scene: _Scene):
        scene.stamps.ages = {'A': _THRESHOLD + 1, 'B': _THRESHOLD + 1}
        scene.workflows.live.update({'A', 'B'})
        scene.on_recover = lambda task_id: scene.lane.add('B')

        report = await scene.run()

        assert [r.task_id for r in scene.recovered] == ['A']
        assert report.recovered == {'A': StrandRecovery.RESTART}
        assert report.holders['B'] is StrandHolder.MERGE_LANE

    @pytest.mark.parametrize('b_stamp', [None, _THRESHOLD - 1], ids=['cleared', 're-stamped'])
    async def test_a_stamp_cleared_or_renewed_during_an_earlier_recovery_drops_the_later_task(
        self, scene: _Scene, b_stamp: float | None,
    ):
        scene.stamps.ages = {'A': _THRESHOLD + 1, 'B': _THRESHOLD + 1}
        scene.workflows.live.update({'A', 'B'})

        def renew_b(task_id: str) -> None:
            del scene.stamps.ages['B']
            if b_stamp is not None:
                scene.stamps.ages['B'] = b_stamp

        scene.on_recover = renew_b

        report = await scene.run()

        assert [r.task_id for r in scene.recovered] == ['A']
        assert report.recovered == {'A': StrandRecovery.RESTART}
        assert 'B' not in report.holders


class TestStrandRecovery:
    @pytest.mark.parametrize(('recovery', 'level'), [(StrandRecovery.RESTART, 0), (StrandRecovery.PARK, 1)])
    def test_its_status_is_table_bs(self, recovery: StrandRecovery, level: int):
        effect = effect_for(recovery.value, level, 'merge_phase_stranded')

        assert effect is not None
        assert recovery.target_status == effect.target_status
        assert isinstance(recovery.target_status, TaskStatus)
