"""What the test-unit cache's loop tells, and whom (units/notices.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 Telling Leo, R1, INV-15)."""
from __future__ import annotations

import dataclasses
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, rust_unit
from _verify_cache_units_sessions import (
    class_record,
    report,
    reported,
    unit_report,
    units_access,
    verify_record,
)
from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import state
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_cache.units.notices import NoticeFiling
from orchestrator.verify_cache.units.store import TestUnitStore
from orchestrator.verify_cache.units.verify_record import LegSession, OffReason
from orchestrator.verify_evidence import Leg

pytestmark = pytest.mark.medium

RUST = docs.TestUnitClass.RUST
_MINUTE, _HOUR, _DAY = timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)
_RAN = unit_report(rust_unit('beam::cantilever'))
_UNUSABLE = LegSession.off('alpha', Leg.TEST, OffReason.NO_CLIENT)
_FAILED = report(canary=docs.CanaryState.FAILED)
_PASSED = report(canary=docs.CanaryState.PASSED)


class _Loop:
    """A store whose clock a test moves, an escalation queue, and what files the one into the other."""

    def __init__(self, tmp_path: Path) -> None:
        self.now = NOW
        self.store = TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: self.now)
        self.queue = EscalationQueue(tmp_path / 'escalations')
        self.notices = NoticeFiling(lambda: self.queue, 'reify')

    async def deliver(self) -> list[Escalation]:
        """Files what is pending; every open record."""
        await self.notices.file_pending(self.store)
        return self.queue.get_pending()

    async def pending(self) -> list[state.NoticeKind]:
        return [pending.notice.kind for pending in await self.store.pending_notices()]

    async def turn_on(self) -> None:
        """rust meets every condition now and is decided."""
        await self.store.write_class_record(dataclasses.replace(
            class_record(RUST, docs.ClassState.LOG), period_start=self.now - _DAY, merge_verifies=12, checks=1234))
        await self.store.write_host_record(
            state.HostRecord('runner-1', canary_passed_at=self.now, verified_at=self.now))
        await self.store.decide_states({RUST})

    async def return_to_log(self, *earlier: timedelta) -> None:
        """rust, on, is inhibited and returns to log, as it did *earlier* ago each."""
        storm = state.Inhibition(state.InhibitionReason.ECONOMICS, self.now)
        await self.store.write_class_record(dataclasses.replace(
            class_record(RUST, docs.ClassState.ON), inhibitions=(storm,),
            returns_to_log=tuple(self.now - ago for ago in earlier)))
        await self.store.decide_states({RUST})

    async def storm(self) -> None:
        await self.store.write_class_record(dataclasses.replace(
            class_record(RUST, docs.ClassState.LOG),
            filings=tuple(state.FilingDay(self.now.date() - timedelta(days=ago), state.TASKS_A_DAY) for ago in (1, 0))))
        await self.store.decide_states({RUST})

    async def cost_more_than_it_saves(self) -> None:
        """Four days of verifies trace a rust unit that never holds, and rust is decided."""
        for _ in range(4):
            self.now += _DAY
            await self.store.count_verify(verify_record(reported(report(units=(_RAN,)))), evidence_event_id=7)
        await self.store.decide_states({RUST})

    async def fail_the_canary_for_a_day(self, host: str = 'runner-1') -> None:
        for at in (self.now, self.now + _DAY):
            self.now = at
            await self.store.note_hosts(verify_record(reported(_FAILED, started_at=at), host=host))

    async def be_unusable_three_times(self, host: str = 'runner-1') -> None:
        for _ in range(3):
            await self.store.note_hosts(verify_record(_UNUSABLE, host=host))


@pytest.fixture
def loop(tmp_path: Path) -> _Loop:
    return _Loop(tmp_path)


class TestAStateChange:
    @pytest.mark.asyncio
    async def test_is_one_level_2_record_with_the_counts_it_rests_on_that_asks_for_nothing(self, loop):
        await loop.turn_on()

        [record] = await loop.deliver()

        assert (record.level, record.category) == (2, EscalationCategory.TEST_UNIT_CACHE_STATE)
        text = f'{record.summary}\n{record.detail}'
        assert all(said in text for said in ('reify', 'rust is on', '12 merge verifies', '1234 held recordings'))
        assert 'asks for nothing' in text and 'closed unread' in text
        assert await loop.pending() == []
        assert [again.id for again in await loop.deliver()] == [record.id]

    @pytest.mark.asyncio
    async def test_and_its_return_are_two_records_even_while_the_first_is_open(self, loop):
        await loop.turn_on()
        await loop.deliver()
        loop.now += _HOUR
        await loop.return_to_log()

        records = await loop.deliver()

        assert [record.level for record in records] == [2, 2]
        assert {word for record in records for word in ('on', 'log') if f'rust is {word}' in record.summary} == {'on', 'log'}


class TestAFaultOfTheLoop:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('happen', 'names'), [
        (_Loop.storm, 'rust'),
        (_Loop.cost_more_than_it_saves, 'rust'),
        (lambda loop: loop.return_to_log(2 * _DAY, _DAY), 'rust'),
        (_Loop.fail_the_canary_for_a_day, 'runner-1'),
        (_Loop.be_unusable_three_times, 'runner-1'),
    ], ids=['storm', 'not-paying', 'third-return', 'canary-failing', 'cache-unusable'])
    async def test_is_one_level_1_record_naming_its_class_or_host(self, loop, happen, names):
        await happen(loop)

        [record] = [record for record in await loop.deliver() if record.level == 1]

        assert record.category == EscalationCategory.TEST_UNIT_CACHE_FAULT
        assert names in record.summary and record.suggested_action

    @pytest.mark.asyncio
    async def test_for_a_class_that_does_not_pay_proposes_to_set_its_switch_to_off(self, loop):
        await loop.cost_more_than_it_saves()

        [record] = await loop.deliver()

        assert 'cost 1.0 s and saving 0.0 s' in record.detail
        assert 'verify_cache.units_rust' in record.detail and 'off' in record.suggested_action.split()

    @pytest.mark.asyncio
    async def test_a_second_of_its_kind_and_host_adds_none_while_it_is_open(self, loop):
        await loop.be_unusable_three_times()
        [first] = await loop.deliver()
        await loop.store.note_hosts(verify_record(reported(report())))
        await loop.be_unusable_three_times()

        assert [record.id for record in await loop.deliver()] == [first.id]
        assert await loop.pending() == []

        await loop.be_unusable_three_times(host='runner-2')
        assert len(await loop.deliver()) == 2

    @pytest.mark.asyncio
    async def test_two_kinds_of_one_host_are_two_records(self, loop):
        await loop.be_unusable_three_times()
        await loop.fail_the_canary_for_a_day()

        assert len(await loop.deliver()) == 2


class _RefusingQueue(EscalationQueue):
    def submit(self, *args, **kwargs):
        raise OSError('No space left on device')


class TestNothingIsLost:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('missing', ['no-queue-yet', 'a-queue-that-raises'])
    async def test_what_could_not_be_filed_is_filed_by_the_next_delivery(self, loop, tmp_path, missing, caplog):
        works = loop.queue
        loop.queue = None if missing == 'no-queue-yet' else _RefusingQueue(tmp_path / 'refusing')
        await loop.turn_on()

        await loop.notices.file_pending(loop.store)
        assert await loop.pending() == [state.NoticeKind.STATE_CHANGED]

        loop.queue = works
        assert len(await loop.deliver()) == 1
        assert await loop.pending() == []


class TestThroughTheAccess:
    """A verify's admission files what it caused, or what an earlier one could not."""

    @staticmethod
    def _access(loop: _Loop, tmp_path: Path, queue: Callable[[], EscalationQueue | None]) -> TestUnitsAccess:
        return dataclasses.replace(
            units_access(tmp_path, store=loop.store, clock=lambda: loop.now), notices=NoticeFiling(queue, 'reify'))

    @staticmethod
    async def _ready(loop: _Loop) -> None:
        await loop.store.write_class_record(dataclasses.replace(
            class_record(RUST, docs.ClassState.LOG), period_start=NOW - _DAY, merge_verifies=9, checks=1000))

    @pytest.mark.asyncio
    async def test_the_verify_that_turns_a_class_on_files_it(self, loop, tmp_path):
        await self._ready(loop)

        await self._access(loop, tmp_path, lambda: loop.queue).admit(
            verify_record(reported(_PASSED)), evidence_event_id=7, run_id='r')

        [record] = loop.queue.get_pending()
        assert 'rust is on' in record.summary

    @pytest.mark.asyncio
    async def test_after_a_restart_the_next_verify_files_what_had_no_queue(self, loop, tmp_path):
        await self._ready(loop)
        await self._access(loop, tmp_path, lambda: None).admit(
            verify_record(reported(_PASSED)), evidence_event_id=7, run_id='r')
        assert loop.queue.get_pending() == []

        loop.now += _MINUTE
        await self._access(loop, tmp_path, lambda: loop.queue).admit(
            verify_record(reported(report(), started_at=loop.now)), evidence_event_id=8, run_id='r')

        [record] = loop.queue.get_pending()
        assert 'rust is on' in record.summary
