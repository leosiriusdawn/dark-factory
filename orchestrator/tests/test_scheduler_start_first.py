"""The start-first step: a task whose restored hold waits for a start is started ahead of every pin and critical task (task 13821),
except the main-health-fix pin, which goes first (task 13854).

Every scene runs through ``Scheduler.acquire_next`` with a real lock table, a
real override store and the claim's real store re-read. A member is a pending
candidate whose restored hold waits for a start.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import pytest
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _task_store_session import AppliedWritesTaskStoreSession
from shared.psi import PsiSample
from shared.scheduler_overrides import OverrideStore
from shared.scheduler_state import SchedulerStateSnapshot
from shared.testing_reserve import (
    DEFAULT_RESERVE_BLOCK,
    ReserveClock,
    cap_all_but_reserve,
    reserve_gate,
)

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.main_health_fix_owner import SIGNATURE_KEY
from orchestrator.module_charter import derive_modules
from orchestrator.pause_policy import PauseClass
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.run_slots import DispatchScope
from orchestrator.scheduler import Scheduler, SchedulerCallbacks

pytestmark = [pytest.mark.asyncio, pytest.mark.real_dispatch_row_refresh]

_T0 = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)
_SHARED_FILE = 'shared/contested.py'


def _row(
    tid: str, priority: str = 'medium', *, status: str = 'pending',
    files: list[str] | None = None, dependencies: list[str] | None = None,
    metadata: dict | None = None,
) -> dict:
    return {
        'id': tid, 'title': f'Task {tid}', 'status': status, 'priority': priority,
        'dependencies': list(dependencies or []),
        'metadata': {'files': files if files is not None else [f'{tid}/src.py'], **(metadata or {})},
    }


def _fix_row(tid: str, files: list[str] | None = None) -> dict:
    return _row(tid, 'low', files=files, metadata={SIGNATURE_KEY: f'sig-{tid}'})


class _Rig(NamedTuple):
    scheduler: Scheduler
    session: AppliedWritesTaskStoreSession
    store: EventStore
    overrides: OverrideStore

    @property
    def root(self) -> str:
        return str(self.scheduler.config.project_root)

    def keys(self, tid: str, files: list[str] | None = None) -> frozenset[str]:
        return frozenset(derive_modules(
            files if files is not None else [f'{tid}/src.py'],
            self.scheduler.config.lock_depth, task_id=tid,
        ))

    def member(self, tid: str, waiting_since: datetime) -> frozenset[str]:
        """Give *tid* a restored hold on its own file that waits for a start since *waiting_since*."""
        acquisition = self.scheduler.restore_hold(
            tid, sorted(self.keys(tid)), reason='rejoin_stamp',
            kind=RestoredHoldKind.WAITING_FOR_START, attempt_origin=AttemptOrigin.REJOIN_STAMP,
            waiting_since=waiting_since,
        )
        assert acquisition.contested == ()
        return frozenset(acquisition.acquired)

    def pin_fix(self, tid: str, *, reserve_now: bool = True) -> None:
        """Pin *tid* as the main-health-fix pin; without *reserve_now* the reserve_now phase installs no park for it."""
        assert self.overrides.pin_main_health_fix(self.root, tid) is not None
        if not reserve_now:
            self.overrides.clear_override(self.root, tid, field='reserve_now')

    async def start(self, scope: DispatchScope = DispatchScope.ANY) -> str | None:
        assignment = await self.scheduler.acquire_next(scope)
        return assignment.task_id if assignment is not None else None

    def assert_passed_over(self, tid: str, restored: frozenset[str]) -> None:
        """*tid* was not started and consumed nothing: it keeps its keys and its waiting hold, and has no skip count, park or reservation."""
        snapshot = self.scheduler.get_state_snapshot()
        assert tid not in snapshot.skip_counts
        assert tid not in snapshot.parks
        assert tid not in snapshot.pin_reservations
        assert self.scheduler.lock_table.held_modules(tid) == restored
        hold = self.scheduler.restored_hold(tid)
        assert hold is not None and hold.kind.waits_for_start


def _rig(
    schedulers: Schedulers,
    tmp_path: Path, rows: list[dict], *,
    psi: PsiAdmissionConfig | None = None, callbacks: SchedulerCallbacks | None = None,
) -> _Rig:
    config = OrchestratorConfig(project_root=tmp_path, max_per_module=1, lock_depth=2)
    config.psi_admission = psi or PsiAdmissionConfig(enabled=False)
    overrides = OverrideStore(tmp_path / 'overrides.db')
    session = AppliedWritesTaskStoreSession(rows)
    store = EventStore(tmp_path / 'runs.db', 'run-start-first')
    scheduler = schedulers.own(Scheduler(
        config, event_store=store, override_store=overrides, mcp_session=session,
        state_snapshot_path=tmp_path / 'scheduler_state.json',
        callbacks=callbacks,
    ))
    return _Rig(scheduler, session, store, overrides)


def _saturated() -> PsiSample:
    return PsiSample(
        cpu_some10=99.0, mem_some10=0.0, mem_full10=0.0, io_some10=0.0, read_ok=True,
    )


class TestAMemberStartsAheadOfEverything:
    async def test_a_member_starts_before_pins_and_critical_tasks(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [
            _row('10', 'low'), _row('11', 'low'), _row('12', 'critical'), _row('90', 'low'),
        ])
        rig.overrides.set_override(rig.root, '10', pinned=True)
        assert rig.overrides.create_watchdog_pin(
            rig.root, '11', ttl_until=datetime.now(UTC) + timedelta(days=30),
        ) is not None
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        pin_head = rig.scheduler.get_state_snapshot().pin_queue[0].task_id
        assert await rig.start() == pin_head

    async def test_the_older_wait_starts_first_whatever_its_id(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('91'), _row('92')])
        rig.member('92', _T0)
        rig.member('91', _T0 + timedelta(minutes=5))
        rig.scheduler.finish_startup()

        assert await rig.start() == '92'
        assert await rig.start() == '91'

    async def test_equal_waits_start_in_id_order(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('92'), _row('91')])
        rig.member('92', _T0)
        rig.member('91', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '91'
        assert await rig.start() == '92'

    async def test_the_tick_names_the_start_first_phase(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('12', 'critical'), _row('90', 'low')])
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['task_id'] == '90'
        assert tick['data']['terminal_phase'] == 'select_start_first'

    async def test_a_recovered_request_hold_is_not_a_member(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('10', 'low'), _row('90', 'low')])
        rig.overrides.set_override(rig.root, '10', pinned=True)
        rig.scheduler.restore_hold(
            '90', sorted(rig.keys('90')), reason='recovered_merge',
            kind=RestoredHoldKind.RECOVERED_REQUEST, attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
        )
        rig.scheduler.finish_startup()

        assert await rig.start() == '10'


class TestTheMainHealthFixPinStartsFirst:
    async def test_the_fix_starts_before_a_waiting_member_and_the_member_next(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_fix_row('30'), _row('90')])
        rig.pin_fix('30')
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '30'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['task_id'] == '30'
        assert tick['data']['terminal_phase'] == 'select_main_health_fix'

        assert await rig.start() == '90'

        [_, second] = rig.store.fetch_events_by_type('scheduler_tick')
        assert second['task_id'] == '90'
        assert second['data']['terminal_phase'] == 'select_start_first'

    async def test_a_fix_refused_its_locks_records_nothing_and_the_member_starts_in_the_same_pass(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [
            _fix_row('30', files=['30/src.py', _SHARED_FILE]), _row('90'),
            _row('50', status='in-progress', files=[_SHARED_FILE]),
        ])
        assert rig.scheduler.lock_table.try_acquire('50', sorted(rig.keys('50', [_SHARED_FILE])))
        rig.pin_fix('30', reserve_now=False)
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['data']['terminal_phase'] == 'select_start_first'
        snapshot = rig.scheduler.get_state_snapshot()
        assert '30' not in snapshot.skip_counts
        assert '30' not in snapshot.parks
        assert '30' not in snapshot.pin_reservations
        assert rig.store.fetch_events_by_type('pin_blocked') == []
        assert rig.scheduler.lock_table.held_modules('30') == frozenset()

    async def test_a_fix_refused_its_locks_with_nothing_waiting_is_reserved_by_the_pin_phase(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [
            _fix_row('30', files=['30/src.py', _SHARED_FILE]),
            _row('50', status='in-progress', files=[_SHARED_FILE]),
        ])
        assert rig.scheduler.lock_table.try_acquire('50', sorted(rig.keys('50', [_SHARED_FILE])))
        rig.pin_fix('30', reserve_now=False)
        rig.scheduler.finish_startup()

        assert await rig.start() is None

        assert '30' in rig.scheduler.get_state_snapshot().pin_reservations
        [blocked] = rig.store.fetch_events_by_type('pin_blocked')
        assert blocked['task_id'] == '30'
        assert blocked['data']['head'] is True

    async def test_two_fix_pins_start_in_pin_order_ahead_of_a_member(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_fix_row('30'), _fix_row('31'), _row('90')])
        rig.pin_fix('30')
        rig.pin_fix('31')
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '31'
        assert await rig.start() == '30'
        assert await rig.start() == '90'

        ticks = rig.store.fetch_events_by_type('scheduler_tick')
        assert [(t['task_id'], t['data']['terminal_phase']) for t in ticks] == [
            ('31', 'select_main_health_fix'),
            ('30', 'select_main_health_fix'),
            ('90', 'select_start_first'),
        ]


class TestWhoIsNotAMember:
    async def test_a_fix_that_is_not_pinned_is_not_a_member(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_fix_row('30'), _row('90')])
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['data']['terminal_phase'] == 'select_start_first'

    async def test_an_operator_pin_of_a_fix_is_not_a_member(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_fix_row('30'), _row('90')])
        rig.overrides.set_override(rig.root, '30', pinned=True)
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['data']['terminal_phase'] == 'select_start_first'

    async def test_an_owner_pin_of_a_task_that_is_not_a_fix_is_not_a_member(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_row('30'), _row('90')])
        rig.pin_fix('30', reserve_now=False)
        rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start() == '90'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['data']['terminal_phase'] == 'select_start_first'


class TestARestrictedScopeSkipsThePhase:
    async def test_a_main_health_fix_scoped_tick_starts_the_fix_from_the_scored_phase(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_fix_row('30')])
        rig.pin_fix('30')
        rig.scheduler.finish_startup()

        assert await rig.start(DispatchScope.MAIN_HEALTH_FIX) == '30'

        [tick] = rig.store.fetch_events_by_type('scheduler_tick')
        assert tick['data']['terminal_phase'] == 'select_scored'


class TestAMemberThatCannotStartIsPassedOver:
    async def test_a_head_refused_its_locks_is_passed_over(self, schedulers: Schedulers, tmp_path: Path) -> None:
        head_files = ['90/src.py', _SHARED_FILE]
        rig = _rig(schedulers, tmp_path, [
            _row('12', 'critical'), _row('90', files=head_files), _row('91'),
            _row('50', status='in-progress', files=[_SHARED_FILE]),
        ])
        head_keys = rig.member('90', _T0)
        rig.member('91', _T0 + timedelta(minutes=5))
        assert rig.scheduler.lock_table.try_acquire('50', sorted(rig.keys('50', [_SHARED_FILE])))
        rig.scheduler.finish_startup()

        assert await rig.start() == '91'

        rig.assert_passed_over('90', head_keys)

    async def test_a_head_refused_at_the_store_re_read_is_passed_over(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [
            _row('12', 'critical'), _row('90', dependencies=['5']), _row('91'),
            _row('5', status='done'),
        ])
        head_keys = rig.member('90', _T0)
        rig.member('91', _T0 + timedelta(minutes=5))
        reopened: list[bool] = []

        async def reopen_the_dependency(arguments: dict) -> None:
            if str(arguments.get('id')) == '90' and not reopened:
                reopened.append(True)
                rig.session.set_status('5', 'pending')

        rig.session.before_reply['get_task'] = reopen_the_dependency
        rig.scheduler.finish_startup()

        assert await rig.start() == '91'

        assert reopened == [True]
        rig.assert_passed_over('90', head_keys)


class TestEveryGateStillApplies:
    async def test_the_host_load_hold_defers_members_but_not_a_main_health_fix(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(
            schedulers,
            tmp_path,
            [_row('90'), _row('91'), _row('30', 'low', metadata={SIGNATURE_KEY: 'sig-1'})],
            psi=PsiAdmissionConfig(enabled=True, cpu_some_avg10=85.0, min_inflight_floor=1),
        )
        rig.scheduler._read_psi_sample = _saturated
        rig.scheduler._dispatched = {'in-flight'}
        first = rig.member('90', _T0)
        second = rig.member('91', _T0 + timedelta(minutes=5))
        rig.scheduler.finish_startup()

        assert await rig.start() == '30'

        assert rig.scheduler.lock_table.held_modules('90') == first
        assert rig.scheduler.lock_table.held_modules('91') == second
        [deferred] = rig.store.fetch_events_by_type('dispatch_deferred')
        assert deferred['task_id'] == '90'

    @pytest.mark.usefixtures('code_default_config')
    async def test_the_allowance_reserve_hold_refuses_a_member_it_does_not_admit(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        accounts = tmp_path / 'accounts'
        accounts.mkdir()
        gate = reserve_gate(
            accounts, clock=ReserveClock(),
            block={**DEFAULT_RESERVE_BLOCK, 'admit_tiers': {'default': ['pinned', 'critical', 'high']}},
        )
        cap_all_but_reserve(gate)
        rig = _rig(
            schedulers,
            tmp_path, [_row('90', 'medium'), _row('91', 'high')],
            callbacks=SchedulerCallbacks(allowance_reserve_refusal=gate.reserve_refusal),
        )
        held = rig.member('90', _T0)
        rig.member('91', _T0 + timedelta(minutes=5))
        rig.scheduler.finish_startup()

        assert await rig.start() == '91'
        assert await rig.start() is None

        assert rig.scheduler.lock_table.held_modules('90') == held

    async def test_a_paused_scheduler_starts_no_member(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [_row('90')])
        held = rig.member('90', _T0)
        rig.scheduler.finish_startup()
        rig.scheduler.pause('operator hold', PauseClass.OPERATOR)

        assert await rig.start() is None

        assert rig.scheduler.lock_table.held_modules('90') == held

    async def test_a_main_health_fix_scoped_pass_skips_the_members(self, schedulers: Schedulers, tmp_path: Path) -> None:
        rig = _rig(schedulers, tmp_path, [
            _row('90', 'low', metadata={SIGNATURE_KEY: 'sig-1'}),
            _row('30', 'critical', metadata={SIGNATURE_KEY: 'sig-2'}),
        ])
        held = rig.member('90', _T0)
        rig.scheduler.finish_startup()

        assert await rig.start(DispatchScope.MAIN_HEALTH_FIX) == '30'

        assert rig.scheduler.lock_table.held_modules('90') == held


class TestTheSnapshotListsTheMembers:
    async def test_get_scheduler_state_lists_the_waiting_members_in_start_order(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _rig(schedulers, tmp_path, [_row('90'), _row('91'), _row('92')])
        younger = _T0 + timedelta(minutes=5)
        rig.member('91', younger)
        rig.member('90', _T0)
        rig.scheduler.restore_hold(
            '92', sorted(rig.keys('92')), reason='recovered_merge',
            kind=RestoredHoldKind.RECOVERED_REQUEST, attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
        )
        rig.scheduler.finish_startup()

        expected = [
            {'task_id': '90', 'kind': 'waiting_for_start', 'waiting_since': _T0.isoformat()},
            {'task_id': '91', 'kind': 'waiting_for_start', 'waiting_since': younger.isoformat()},
        ]
        assert [entry.model_dump() for entry in rig.scheduler.get_state_snapshot().start_first_queue] == expected

        await rig.scheduler.flush_state_snapshot()
        served = SchedulerStateSnapshot.from_json(
            json.loads((tmp_path / 'scheduler_state.json').read_text()),
        )
        assert [entry.model_dump() for entry in served.start_first_queue] == expected

        assert await rig.start() == '90'
        assert [entry.task_id for entry in rig.scheduler.get_state_snapshot().start_first_queue] == ['91']
