"""The scheduler keeps each task's resume row equal to the files its workflow holds (task 13855).

plans/resume-interrupted-tasks-prd.md section 5.1 and section 7, invariants 1
and 2: after every lock change made for a task, its row has exactly its held
keys; a row is removed on every release except one made while the process
shuts down; a hold no workflow continues (a restored hold of the rejoin kinds)
has no row.  Every scene runs through the scheduler's public seams with a real
lock table, and reads rows as a restarted process would.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

import pytest
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _task_store_session import AppliedWritesTaskStoreSession
from escalation.queue import EscalationQueue
from shared.scheduler_overrides import OverrideStore

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.module_charter import derive_modules
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.resume_record import ResumeRecord, ResumeRow
from orchestrator.resume_row_faults import RESUME_ROW_FAULT_SENTINEL, RESUME_ROW_FAULT_STREAK_LIMIT
from orchestrator.run_slots import DispatchScope
from orchestrator.scheduler import Scheduler, TaskAssignment

pytestmark = [pytest.mark.asyncio, pytest.mark.real_dispatch_row_refresh, pytest.mark.medium]

_T0 = datetime(2026, 12, 14, 6, 0, tzinfo=UTC)
_LOCK_DEPTH = 2


#: The attempt a test's restored hold of each kind is (recovered_merge_holds.py's owners name it).
_ORIGIN_OF_KIND: dict[RestoredHoldKind, AttemptOrigin] = {
    RestoredHoldKind.RECOVERED_REQUEST: AttemptOrigin.RECOVERED_REQUEST,
    RestoredHoldKind.WAITING_FOR_START: AttemptOrigin.REJOIN_STAMP,
}


def _row(
    tid: str, *, status: str = 'pending', files: list[str] | None = None,
    dependencies: list[str] | None = None,
) -> dict:
    return {
        'id': tid, 'title': f'Task {tid}', 'status': status, 'priority': 'medium',
        'dependencies': list(dependencies or []),
        'metadata': {'files': files if files is not None else [f'{tid}/src.py']},
    }


class _Rig(NamedTuple):
    scheduler: Scheduler
    session: AppliedWritesTaskStoreSession
    db: Path

    def keys(self, tid: str, files: list[str] | None = None) -> frozenset[str]:
        return frozenset(derive_modules(
            files if files is not None else [f'{tid}/src.py'], _LOCK_DEPTH, task_id=tid,
        ))

    def take(self) -> list[ResumeRow]:
        """Every row, read as a restarted process reads them, then written back as they were so a scene can read again."""
        record = ResumeRecord(self.db, lock_depth=_LOCK_DEPTH)
        rows = record.take_rows_for_restart()
        for row in rows:
            record.record_restored(row, unclean_stop=False)
            if not row.restored_not_started:
                record.record_started(row.task_id)
        return rows

    def rows(self) -> dict[str, frozenset[str]]:
        return {row.task_id: row.keys for row in self.take()}

    def held(self) -> dict[str, frozenset[str]]:
        return {
            tid: frozenset(keys)
            for tid, keys in self.scheduler.get_state_snapshot().held_by_task.items()
        }

    def seed_old_row(self, tid: str) -> None:
        """A row the stopped process left for *tid*."""
        ResumeRecord(self.db, lock_depth=_LOCK_DEPTH).record_held(tid, self.keys(tid))

    def rejoin_hold(
        self, tid: str, kind: RestoredHoldKind = RestoredHoldKind.WAITING_FOR_START,
    ) -> frozenset[str]:
        acquisition = self.scheduler.restore_hold(
            tid, sorted(self.keys(tid)), reason='rejoin_stamp', kind=kind,
            attempt_origin=_ORIGIN_OF_KIND[kind],
            waiting_since=_T0 if kind.waits_for_start else None,
        )
        assert acquisition.contested == ()
        return frozenset(acquisition.acquired)

    async def assignment(self) -> TaskAssignment | None:
        return await self.scheduler.acquire_next(DispatchScope.ANY)

    async def start(self) -> str | None:
        assignment = await self.assignment()
        return assignment.task_id if assignment is not None else None


def _rig(schedulers: Schedulers, tmp_path: Path, rows: list[dict]) -> _Rig:
    config = OrchestratorConfig(project_root=tmp_path, max_per_module=1, lock_depth=_LOCK_DEPTH)
    config.psi_admission = PsiAdmissionConfig(enabled=False)
    session = AppliedWritesTaskStoreSession(rows)
    db = tmp_path / 'resume_record.db'
    scheduler = schedulers.own(Scheduler(
        config, event_store=EventStore(tmp_path / 'runs.db', 'run-resume-rows'),
        override_store=OverrideStore(tmp_path / 'overrides.db'), mcp_session=session,
        state_snapshot_path=tmp_path / 'scheduler_state.json',
        resume_record=ResumeRecord(db, lock_depth=_LOCK_DEPTH),
    ))
    scheduler.finish_startup()
    return _Rig(scheduler, session, db)


def _reopen_when_reread(rig: _Rig, task_id: str, dependency: str) -> list[bool]:
    """Reopen *dependency* the moment *task_id*'s row is re-read after its claim; the list records that it fired."""
    reopened: list[bool] = []

    async def reopen(arguments: dict) -> None:
        if str(arguments.get('id')) == task_id and not reopened:
            reopened.append(True)
            rig.session.set_status(dependency, 'pending')

    rig.session.before_reply['get_task'] = reopen
    return reopened


class TestAWorkflowsHoldHasARowOfItsKeys:
    async def test_a_dispatch_writes_its_held_keys(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10')])

        assert await rig.start() == '10'

        [row] = rig.take()
        assert row.task_id == '10'
        assert row.keys == rig.keys('10') == rig.held()['10']
        assert row.lock_depth == _LOCK_DEPTH

    async def test_a_plan_refinement_swapping_a_file_leaves_the_refined_keys(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10')])
        assert await rig.start() == '10'
        refined = rig.keys('10', ['lib/other.py'])

        result = await rig.scheduler.handle_blast_radius_expansion(
            '10', current=sorted(rig.keys('10')), needed=sorted(refined),
            persist_files=['lib/other.py'],
        )

        assert result.applied
        assert rig.rows() == {'10': refined}

    async def test_an_implement_phase_widening_adds_the_new_key(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10')])
        assert await rig.start() == '10'
        widened = rig.keys('10', ['lib/new.py'])

        acquisition = await rig.scheduler.acquire_uncontested(
            '10', sorted(widened), reason='implement_scope_expanded',
        )

        assert acquisition.acquired == tuple(sorted(widened))
        assert rig.rows() == {'10': rig.keys('10') | widened}

    async def test_a_release_removes_the_row(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10')])
        assert await rig.start() == '10'
        assert rig.rows() == {'10': rig.keys('10')}

        rig.scheduler.release('10')

        assert rig.rows() == {}

    async def test_a_claim_refused_at_the_store_re_read_leaves_no_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [
            _row('90', dependencies=['5']), _row('91'), _row('5', status='done'),
        ])
        reopened = _reopen_when_reread(rig, '90', '5')

        assert await rig.start() == '91'

        assert reopened == [True]
        assert rig.rows() == {'91': rig.keys('91')}

    async def test_a_release_while_shutting_down_keeps_the_row(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10')])
        assert await rig.start() == '10'
        held = rig.held()['10']

        rig.scheduler.note_shutting_down()
        rig.scheduler.release('10')

        assert not rig.scheduler.lock_table.is_held('10')
        assert rig.rows() == {'10': held}


class TestARestoredHoldNoWorkflowContinuesHasNoRow:
    async def test_restored_holds_of_the_rejoin_kinds_remove_the_old_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [])
        rig.seed_old_row('90')
        rig.seed_old_row('91')

        recovered = rig.rejoin_hold('90', RestoredHoldKind.RECOVERED_REQUEST)
        waiting = rig.rejoin_hold('91', RestoredHoldKind.WAITING_FOR_START)
        assert rig.scheduler.mark_restored_hold_waiting('90', _T0)

        assert rig.held() == {'90': recovered, '91': waiting}
        assert rig.rows() == {}

    async def test_a_rejoin_hold_taken_while_shutting_down_has_no_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [])
        rig.seed_old_row('91')
        rig.scheduler.note_shutting_down()

        rig.rejoin_hold('91')

        assert rig.rows() == {}

    async def test_a_confirmed_claim_over_a_rejoin_hold_has_a_row_and_a_put_back_removes_it(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_row('90')])
        restored = rig.rejoin_hold('90')

        assignment = await rig.assignment()

        assert assignment is not None and assignment.task_id == '90'
        assert rig.rows() == {'90': rig.held()['90']}

        rig.scheduler.put_back('90', assignment.restored_hold)

        assert rig.rows() == {}
        assert rig.scheduler.lock_table.held_modules('90') == restored

    async def test_a_claim_over_a_rejoin_hold_refused_at_the_re_read_leaves_no_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_row('90', dependencies=['5']), _row('5', status='done')])
        restored = rig.rejoin_hold('90')
        reopened = _reopen_when_reread(rig, '90', '5')

        assert await rig.start() is None

        assert reopened == [True]
        assert rig.rows() == {}
        assert rig.scheduler.lock_table.held_modules('90') == restored

    async def test_a_rejoin_hold_released_while_shutting_down_leaves_no_row(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [])
        rig.rejoin_hold('90')
        rig.scheduler.note_shutting_down()

        assert rig.scheduler.release_restored_hold('90')

        assert rig.rows() == {}


async def test_at_a_quiet_moment_the_rows_are_the_held_keys_of_every_workflow(
    schedulers: Schedulers,
    tmp_path: Path,
) -> None:
    rig = _rig(schedulers, tmp_path, [_row('10'), _row('11')])
    assert await rig.start() == '10'
    assert await rig.start() == '11'
    refinement = await rig.scheduler.handle_blast_radius_expansion(
        '10', current=sorted(rig.keys('10')),
        needed=sorted(rig.keys('10') | rig.keys('10', ['lib/other.py'])),
        persist_files=['10/src.py', 'lib/other.py'],
    )
    assert refinement.applied
    rig.rejoin_hold('90', RestoredHoldKind.RECOVERED_REQUEST)

    held = rig.held()

    assert set(held) == {'10', '11', '90'}
    assert rig.rows() == {tid: keys for tid, keys in held.items() if tid != '90'}


async def test_a_failing_record_never_fails_a_lock_change(
    schedulers: Schedulers,
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    rig = _rig(schedulers, tmp_path, [_row('10')])
    rig.db.chmod(0o444)

    with caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
        assert await rig.start() == '10'

    assert rig.scheduler.lock_table.held_modules('10') == rig.keys('10')
    assert any(
        record.levelno == logging.WARNING and '10' in record.getMessage()
        and 'resume' in record.getMessage().lower()
        for record in caplog.records if record.name == 'orchestrator.scheduler'
    )


async def test_a_record_that_keeps_failing_files_one_l1_until_a_write_lands(
    schedulers: Schedulers,
    tmp_path: Path,
) -> None:
    rig = _rig(schedulers, tmp_path, [_row('10')])
    queue = EscalationQueue(tmp_path / 'esc')
    rig.scheduler.escalation_queue = queue
    rig.db.chmod(0o444)

    assert await rig.start() == '10'
    for n in range(RESUME_ROW_FAULT_STREAK_LIMIT - 1):
        widened = rig.keys('10', [f'lib/m{n}.py'])
        acquisition = await rig.scheduler.acquire_uncontested(
            '10', sorted(widened), reason='implement_scope_expanded',
        )
        assert acquisition.acquired == tuple(sorted(widened))

    [l1] = queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending')
    assert 'task 10' in l1.detail

    for store_file in rig.db.parent.glob(f'{rig.db.name}*'):
        store_file.chmod(0o644)
    rig.scheduler.release('10')

    assert queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending') == []
    assert rig.rows() == {}


@pytest.mark.defect('review:13855:1e3454d32864')
async def test_a_release_while_shutting_down_leaves_the_fault_l1_open(schedulers: Schedulers, tmp_path: Path) -> None:
    rig = _rig(schedulers, tmp_path, [_row('10')])
    queue = EscalationQueue(tmp_path / 'esc')
    rig.scheduler.escalation_queue = queue
    rig.db.chmod(0o444)

    assert await rig.start() == '10'
    for n in range(RESUME_ROW_FAULT_STREAK_LIMIT - 1):
        widened = rig.keys('10', [f'lib/m{n}.py'])
        acquisition = await rig.scheduler.acquire_uncontested(
            '10', sorted(widened), reason='implement_scope_expanded',
        )
        assert acquisition.acquired == tuple(sorted(widened))
    [l1] = queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending')

    rig.scheduler.note_shutting_down()
    rig.scheduler.release('10')

    assert [e.id for e in queue.get_by_task(RESUME_ROW_FAULT_SENTINEL, status='pending')] == [l1.id]
    assert not rig.scheduler.lock_table.is_held('10')
