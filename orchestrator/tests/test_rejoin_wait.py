"""A rejoining task left undispatched past ``merge_rejoin.max_wait_secs`` gets one L1, and keeps its hold (plans/one-merge-request-per-task-prd.md D19)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _orch_helpers import HermeticMcpSession
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.merge_rejoin_record import RejoinKind, RejoinStamp

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.module_charter import derive_modules
from orchestrator.recovered_merge_holds import RecoveredMergeHolds
from orchestrator.rejoin_wait import RejoinWaitPass
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium

_TID = '40'
_FILES = ['a.py', 'b.py']
_REQUEST_ID = 'mr-rejoined'
_STAMPED_AT = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)
_SIX_HOURS = 6 * 3600.0


@dataclass
class _Statuses:
    """The task store's status read, as the pass sees it."""

    statuses: dict[str, str] = field(default_factory=lambda: {_TID: 'pending'})
    error: Exception | None = None
    raises: Exception | None = None

    async def get_statuses(
        self, ids: list[str] | None = None,
    ) -> tuple[dict[str, str], Exception | None]:
        if self.raises is not None:
            raise self.raises
        return {tid: s for tid, s in self.statuses.items() if ids is None or tid in ids}, self.error


@dataclass
class _Clock:
    now: datetime

    def __call__(self) -> datetime:
        return self.now


@dataclass
class _Scene:
    scheduler: Scheduler
    holds: RecoveredMergeHolds
    escalations: EscalationQueue
    store: EventStore
    statuses: _Statuses
    clock: _Clock
    max_wait: list[float]
    keys: tuple[str, ...]

    def wait_pass(self) -> RejoinWaitPass:
        return RejoinWaitPass(
            holds=self.holds, tasks=self.statuses, escalations=self.escalations,
            event_store=self.store, max_wait_secs=lambda: self.max_wait[0], clock=self.clock,
        )

    def filed(self) -> list[Escalation]:
        return self.escalations.get_by_task(_TID)

    def held(self) -> tuple[str, ...] | None:
        return self.scheduler.get_state_snapshot().held_by_task.get(_TID)


def _stamp() -> RejoinStamp:
    return RejoinStamp(
        request_id=_REQUEST_ID,
        outcome_kind=RejoinKind.RED_VERIFY,
        reason='merge verify red',
        tip=None,
        stamped_at=_STAMPED_AT.isoformat(),
        files=tuple(_FILES),
    )


@pytest_asyncio.fixture
async def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    config = OrchestratorConfig(project_root=tmp_path)
    config.psi_admission = PsiAdmissionConfig(enabled=False)
    store = EventStore(tmp_path / 'runs.db', 'run-test')
    scheduler = Scheduler(config, event_store=store, mcp_session=HermeticMcpSession())
    monkeypatch.setattr(scheduler, 'get_statuses', AsyncMock(
        side_effect=lambda ids=None: ({tid: 'pending' for tid in ids or []}, None),
    ))
    holds = RecoveredMergeHolds(scheduler, lock_depth=config.lock_depth, event_store=store)
    await holds.restore_from_stamps([(_TID, _stamp())])
    keys = tuple(sorted(derive_modules(_FILES, config.lock_depth, task_id=_TID)))
    assert scheduler.get_state_snapshot().held_by_task[_TID] == keys
    return _Scene(
        scheduler=scheduler, holds=holds,
        escalations=EscalationQueue(tmp_path / 'escalations'), store=store,
        statuses=_Statuses(), clock=_Clock(_STAMPED_AT + timedelta(hours=7)),
        max_wait=[_SIX_HOURS], keys=keys,
    )


@pytest.mark.asyncio
class TestAnOverdueRejoinIsEscalatedOnce:
    async def test_one_l1_names_the_stamp_and_its_age(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()

        [esc] = scene.filed()
        assert (esc.agent_role, esc.category, esc.level, esc.severity) == (
            'harness-rejoin-wait', 'merge_request_stuck', 1, 'blocking',
        )
        for fact in (_REQUEST_ID, RejoinKind.RED_VERIFY.value, _STAMPED_AT.isoformat(), '25200'):
            assert fact in esc.detail
        [created] = scene.store.fetch_events_by_type('escalation_created')
        assert created['task_id'] == _TID
        assert created['data']['escalation_id'] == esc.id

    async def test_the_hold_is_kept(self, scene: _Scene) -> None:
        await scene.wait_pass().run_pass()

        assert scene.held() == scene.keys
        assert scene.holds.stamp_owned(_TID) == _stamp()

    async def test_a_second_pass_files_nothing_more(self, scene: _Scene) -> None:
        wait_pass = scene.wait_pass()

        await wait_pass.run_pass()
        await wait_pass.run_pass()

        assert len(scene.filed()) == 1

    async def test_an_open_l1_of_that_category_suppresses_filing(self, scene: _Scene) -> None:
        scene.escalations.submit(Escalation(
            id=scene.escalations.make_id(_TID), task_id=_TID, agent_role='steward',
            severity='blocking', category='merge_request_stuck', summary='already stuck',
            detail='', suggested_action='investigate_and_retry', level=1,
        ))

        await scene.wait_pass().run_pass()

        assert [esc.summary for esc in scene.filed()] == ['already stuck']

    async def test_the_wait_bound_is_read_at_each_pass(self, scene: _Scene) -> None:
        wait_pass = scene.wait_pass()
        scene.max_wait[0] = 8 * 3600.0
        await wait_pass.run_pass()
        assert scene.filed() == []

        scene.max_wait[0] = _SIX_HOURS
        await wait_pass.run_pass()

        assert len(scene.filed()) == 1


@pytest.mark.asyncio
async def test_a_younger_stamp_files_nothing(scene: _Scene) -> None:
    scene.clock.now = _STAMPED_AT + timedelta(hours=5)

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() == scene.keys


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['done', 'cancelled'])
async def test_a_landed_or_cancelled_task_is_released_and_not_escalated(
    scene: _Scene, status: str,
) -> None:
    scene.statuses.statuses = {_TID: status}

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() is None
    assert scene.holds.stamp_owned(_TID) is None


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [
    pytest.param({'error': RuntimeError('store down')}, id='read_error'),
    pytest.param({'raises': RuntimeError('store down')}, id='read_raised'),
])
async def test_an_unread_status_files_nothing_and_releases_nothing(
    scene: _Scene, failure: dict,
) -> None:
    scene.statuses = _Statuses(statuses={_TID: 'done'}, **failure)

    await scene.wait_pass().run_pass()

    assert scene.filed() == []
    assert scene.held() == scene.keys
