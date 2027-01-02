"""The loop of the test-unit cache through the dispatcher's own seam: a verify is prepared, its
sessions leave their reports, its record is settled and admitted, and the next verify sees what that
changed (plans/verify-result-cache-prd-a8-recorded-runs.md A8.6, A8.8 rows 17, 18 and 32, INV-15)."""
from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Awaitable, Callable, Sequence
from contextlib import AsyncExitStack
from datetime import timedelta
from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, build, run, rust_unit
from _verify_cache_units_sessions import (
    ClientBuilds,
    divergence,
    first_use,
    leave,
    report,
    unit_report,
    units_access,
)

from orchestrator.config import TestUnitSwitch, VerifyCacheConfig
from orchestrator.verify_cache.modes import VerifyRole
from orchestrator.verify_cache.units import dispatch, journal, pins, state
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.verify_record import NoVerdict, TestUnitsRecord
from orchestrator.verify_evidence import Leg

pytestmark = pytest.mark.medium

RUST = docs.TestUnitClass.RUST
LOG, ON = docs.ClassState.LOG, docs.ClassState.ON
_AUTO = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO)
_UNIT = rust_unit('beam::cantilever')
_CANARY = docs.CanaryState
_MINUTE, _HOUR, _DAY = timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)
_MISSED_INPUT = docs.DivergenceKind.MISSED_INPUT


def _checking(unit: str = _UNIT, *, canary: docs.CanaryState = _CANARY.NOT_DUE) -> docs.SessionReport:
    """One unit whose recording held was run all the same and passed."""
    held = unit_report(unit, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=docs.Citation(1, 1))
    return report(units=(held,), canary=canary)


def _recording(event_unit: str = _UNIT) -> docs.SessionReport:
    return report(units=(unit_report(event_unit),), recordings=(run(event_unit),), builds=(build(),))


_CANARY_PASSED = report(canary=_CANARY.PASSED)
_CANARY_FAILED = report(canary=_CANARY.FAILED)
_CANARY_DUE = report(canary=_CANARY.DUE)
_NO_CALL_DECIDED = report(units=(unit_report(_UNIT, reason=docs.DecisionReason.UNDECIDED),))
_DEBT_UNREADABLE = report(units=(unit_report(_UNIT, reason=docs.DecisionReason.FLAKE_DEBT_UNREADABLE),))


def _replaying(cites: docs.Citation, *, canary: docs.CanaryState = _CANARY.NOT_DUE) -> docs.SessionReport:
    return report(units=(unit_report(_UNIT, decision=docs.TestUnitDecision.REPLAY, cites=cites),), canary=canary)


class _Dispatcher:
    """One dispatcher of one host over tmp_path's registry, whose clock ticks a minute before a verify
    starts, before its commands end and before it is admitted."""

    def __init__(self, tmp_path: Path, *, host: str = 'runner-1') -> None:
        self._tmp_path, self._host = tmp_path, host
        self.now = NOW
        self._event = 0
        self.restart()

    def restart(self) -> None:
        """A fresh access and store over the same file, as a new process has."""
        self.access = self.another_access()

    def another_access(self) -> dispatch.TestUnitsAccess:
        """An access with a store of its own over the same file, as another process beside this one has."""
        return units_access(self._tmp_path, clock=lambda: self.now, host=self._host)

    @property
    def store(self):
        return self.access.store

    async def verify(
        self, *reports: docs.SessionReport, role: VerifyRole = 'merge', config: VerifyCacheConfig = _AUTO,
        before_its_last: Callable[[], Awaitable[object]] | None = None,
        before_it_ends: Callable[[], Awaitable[object]] | None = None, faults: Sequence[journal.Fault] = (),
    ) -> TestUnitsRecord:
        """A green *role* verify with one test command for each of *reports*, which it left; its settled
        record, once admitted. *before_its_last* runs a minute before its last command starts, and
        *before_it_ends* while all its commands do. Each command journals *faults* beside its first use."""
        settled = await self.ended(
            *reports, role=role, config=config, before_its_last=before_its_last, before_it_ends=before_it_ends,
            faults=faults)
        await self.admit(settled)
        return settled

    async def ended(
        self, *reports: docs.SessionReport, role: VerifyRole = 'merge', config: VerifyCacheConfig = _AUTO,
        before_its_last: Callable[[], Awaitable[object]] | None = None,
        before_it_ends: Callable[[], Awaitable[object]] | None = None, faults: Sequence[journal.Fault] = (),
    ) -> TestUnitsRecord:
        """As verify, its record settled and not admitted."""
        self.now += _MINUTE
        async with self._prepared(config, role) as sessions, AsyncExitStack() as commands:
            handed = []
            for number, _ in enumerate(reports, start=1):
                if number == len(reports) and before_its_last is not None:
                    await before_its_last()
                    self.now += _MINUTE
                handed.append(await commands.enter_async_context(sessions.session(
                    f'module-{number}', Leg.TEST, leg_env={}, first_of_leg=True, timeout=None)))
            if before_it_ends is not None:
                await before_it_ends()
            self.now += _MINUTE
            for command, left in zip(handed, reports, strict=True):
                if isinstance(command.session, Path):
                    leave(command.session, first_use(), *faults, report=left)
            record = sessions.record([await command.ended(timed_out=False) for command in handed])
            return await self.access.settle(record, passed=True)

    async def record_offline(self, left: docs.SessionReport) -> None:
        """An offline recording of rust whose command left *left*, admitted."""
        self.now += _MINUTE
        async with (
            self.access.prepare_recording(_AUTO, unit_class=RUST, worktree=Path('/work/tree'), environ={}) as sessions,
            sessions.session(None, Leg.TEST, leg_env={}, first_of_leg=True, timeout=None) as command,
        ):
            assert isinstance(command.session, Path)
            self.now += _MINUTE
            leave(command.session, first_use(), report=left)
            record = sessions.record([await command.ended(timed_out=False)])
        await self.admit(record)

    async def admit(self, record: TestUnitsRecord, access: dispatch.TestUnitsAccess | None = None) -> None:
        self.now += _MINUTE
        self._event += 1
        await (access or self.access).admit(record, evidence_event_id=self._event, run_id='r')

    def _prepared(self, config: VerifyCacheConfig, role: VerifyRole):
        return self.access.prepare_verify(
            config, role=role, worktree=Path('/work/tree'), dispatch_reason=None, retry=False, environ={})

    async def session_now(self) -> docs.Session:
        """The session.json a command starting now is handed."""
        async with (
            self._prepared(_AUTO, 'task') as sessions,
            sessions.session('alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=None) as handed,
        ):
            assert isinstance(handed.session, Path)
            return docs.load_session((handed.session / 'session.json').read_bytes())

    async def rust(self) -> state.ClassRecord:
        return (await self.store.class_records())[RUST]

    async def nearly_ready(self, **changes: object) -> None:
        """rust one merge verify and one check short of turning on."""
        record = dataclasses.replace(
            state.ClassRecord.started(RUST, self.now - 9 * _DAY), period_start=self.now - 25 * _HOUR,
            merge_verifies=9, checks=999)
        await self.store.write_class_record(dataclasses.replace(record, **changes))

    async def host(self) -> state.HostRecord:
        [host] = await self.store.host_records()
        return host


class _Overlapping:
    """A verify of *dispatcher* whose one command leaves *left*, handed over at one point of another verify
    and ended and admitted at a later one."""

    def __init__(self, dispatcher: _Dispatcher, left: docs.SessionReport) -> None:
        self._dispatcher, self._left = dispatcher, left
        self._handed_over, self._may_end = asyncio.Event(), asyncio.Event()
        self._running: asyncio.Task[TestUnitsRecord] | None = None

    async def hand_over(self) -> None:
        self._running = asyncio.create_task(
            self._dispatcher.verify(self._left, before_it_ends=self._until_it_may_end))
        await self._handed_over.wait()

    async def end(self) -> None:
        assert self._running is not None
        self._may_end.set()
        await self._running

    async def _until_it_may_end(self) -> None:
        self._handed_over.set()
        await self._may_end.wait()


@pytest.fixture
def dispatcher(tmp_path: Path) -> _Dispatcher:
    return _Dispatcher(tmp_path)


class TestTurningOn:
    """Row 17."""

    @pytest.mark.asyncio
    async def test_the_verify_that_meets_the_last_conditions_turns_it_on_for_the_next(self, dispatcher):
        await dispatcher.nearly_ready()
        assert (await dispatcher.session_now()).classes == {RUST: LOG}

        await dispatcher.verify(_checking(canary=_CANARY.PASSED))

        assert (await dispatcher.session_now()).classes == {RUST: ON}

    @pytest.mark.asyncio
    async def test_a_failed_canary_on_its_host_holds_it(self, dispatcher):
        await dispatcher.nearly_ready()

        await dispatcher.verify(_checking(canary=_CANARY.FAILED))

        assert (await dispatcher.session_now()).classes == {RUST: LOG}

    @pytest.mark.asyncio
    async def test_an_unclassified_pin_holds_it_until_the_pin_lifts(self, dispatcher):
        await dispatcher.nearly_ready()
        pin = pins.pinned_by(divergence(docs.DivergenceKind.UNCLASSIFIED, rust_unit('beam::plate')), None, NOW - 3 * _DAY)
        task = pins.TaskRef('dark_factory', 1)
        await dispatcher.store.write_pin(dataclasses.replace(pin, task=task, history=dataclasses.replace(
            pin.history, held_since=NOW - 25 * _HOUR, held_at=NOW)))

        await dispatcher.verify(_checking(canary=_CANARY.PASSED))
        assert (await dispatcher.rust()).state is LOG

        await dispatcher.store.lift_pins({task: NOW - 2 * _DAY})
        await dispatcher.verify(report())
        assert (await dispatcher.rust()).state is ON


class TestPayingForItself:
    """A8.5: a class is inhibited once its week cost more than it saved, until a later one does not."""

    @pytest.mark.asyncio
    async def test_four_days_that_cost_inhibit_it_and_a_later_week_that_saves_ends_it(self, dispatcher):
        ran = report(units=(unit_report(_UNIT, tracer_cpu_seconds=3.0),))
        held = report(units=(unit_report(
            _UNIT, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=docs.Citation(1, 1), cpu_seconds=8.0,
            tracer_cpu_seconds=3.0),))
        inhibited = []

        for left in (*(ran,) * 4, *(held,) * 3):
            await dispatcher.verify(left)
            inhibited.append([inhibition.reason for inhibition in (await dispatcher.rust()).inhibitions])
            dispatcher.now += _DAY
            dispatcher.restart()

        economics = [state.InhibitionReason.ECONOMICS]
        assert inhibited == [[], [], [], economics, economics, economics, []]
        told = [pending.notice.kind for pending in await dispatcher.store.pending_notices()]
        assert told == [state.NoticeKind.NOT_PAYING]


class TestReturningToLog:
    """Row 18."""

    @pytest.mark.asyncio
    async def test_two_missed_inputs_return_it_and_it_turns_on_again_and_stays_on(self, dispatcher):
        await dispatcher.verify(_CANARY_PASSED)
        await dispatcher.nearly_ready(state=ON)
        missed = [report(divergences=(divergence(_MISSED_INPUT, rust_unit(f'beam::{name}')),)) for name in ('a', 'b')]

        await dispatcher.verify(missed[0])
        assert (await dispatcher.rust()).state is ON
        await dispatcher.verify(missed[1])
        returned = await dispatcher.rust()
        assert (returned.state, returned.merge_verifies, returned.checks) == (LOG, 0, 0)

        dispatcher.now += 25 * _HOUR
        await dispatcher.store.write_class_record(dataclasses.replace(returned, merge_verifies=9, checks=999))
        await dispatcher.verify(_checking(canary=_CANARY.PASSED))
        assert (await dispatcher.rust()).state is ON
        await dispatcher.verify(report())
        assert (await dispatcher.rust()).state is ON


async def _nothing_admitted(dispatcher: _Dispatcher) -> bool:
    store = dispatcher.store
    return (
        await store.snapshot() == docs.SessionRecordings((), ()) and await store.pins() == ()
        and await store.class_records() == {}
    )


_BRINGS_EVERYTHING = dataclasses.replace(
    _recording(), units=_checking().units, divergences=(divergence(_MISSED_INPUT, rust_unit('beam::plate')),))


class TestAFailedCanary:
    """Row 32: nothing of a host's sessions that started before the failure was known is believed."""

    @pytest.mark.asyncio
    async def test_neither_of_two_overlapping_sessions_changes_anything_but_the_host(self, dispatcher):
        await dispatcher.store.record_runs([run()], host='runner-1', evidence_event_id=1, run_id='r')

        await dispatcher.verify(
            _BRINGS_EVERYTHING,
            before_it_ends=lambda: dispatcher.verify(dataclasses.replace(_BRINGS_EVERYTHING, canary=_CANARY.FAILED)),
        )

        assert await _nothing_admitted(dispatcher)
        assert (await dispatcher.host()).canary_failing_since is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failed_in', ['another verify', 'another leg of it'])
    async def test_a_pass_resting_on_a_replay_of_the_other_session_is_unbacked(self, dispatcher, failed_in):
        [other_hosts] = await dispatcher.store.record_runs([run()], host='ws-1', evidence_event_id=1, run_id='r')
        replay = _replaying(other_hosts.citation)

        if failed_in == 'another verify':
            settled = await dispatcher.ended(replay, before_it_ends=lambda: dispatcher.verify(_CANARY_FAILED))
        else:
            settled = await dispatcher.ended(replay, _CANARY_FAILED)

        assert (settled.no_verdict, settled.unbacked) == (NoVerdict.UNBACKED, (other_hosts.citation,))

    @pytest.mark.defect('review:15453:4c8eb1d92b66')
    @pytest.mark.asyncio
    async def test_a_command_started_between_the_failure_and_the_pass_brings_nothing(self, dispatcher):
        await dispatcher.verify(_CANARY_PASSED)

        await dispatcher.verify(
            report(), _recording(), before_its_last=lambda: dispatcher.verify(_CANARY_FAILED),
            before_it_ends=lambda: dispatcher.verify(_CANARY_PASSED))

        assert (await dispatcher.host()).canary_failing_since is None
        assert (await dispatcher.store.snapshot()).runs == ()

    @pytest.mark.defect('review:15453:4c8eb1d92b66')
    @pytest.mark.asyncio
    async def test_a_pass_resting_on_a_replay_of_such_a_command_is_unbacked(self, dispatcher):
        [other_hosts] = await dispatcher.store.record_runs([run()], host='ws-1', evidence_event_id=1, run_id='r')
        await dispatcher.verify(_CANARY_PASSED)

        settled = await dispatcher.ended(
            report(), _replaying(other_hosts.citation), before_its_last=lambda: dispatcher.verify(_CANARY_FAILED),
            before_it_ends=lambda: dispatcher.verify(_CANARY_PASSED))

        assert (settled.no_verdict, settled.unbacked) == (NoVerdict.UNBACKED, (other_hosts.citation,))

    @pytest.mark.asyncio
    async def test_a_command_started_before_it_was_known_that_the_host_passed_again_brings_nothing(self, dispatcher):
        passing = _Overlapping(dispatcher, _CANARY_PASSED)

        async def fail_and_hand_over_the_next() -> None:
            await dispatcher.verify(_CANARY_FAILED)
            await passing.hand_over()

        await dispatcher.verify(_CANARY_PASSED)
        await dispatcher.verify(
            report(), _recording(), before_its_last=fail_and_hand_over_the_next, before_it_ends=passing.end)

        assert (await dispatcher.host()).canary_failing_since is None
        assert (await dispatcher.store.snapshot()).runs == ()

    @pytest.mark.asyncio
    async def test_the_sessions_that_passed_it_since_the_failure_are_believed_whichever_ends_first(self, dispatcher):
        [other_hosts] = await dispatcher.store.record_runs([run()], host='ws-1', evidence_event_id=1, run_id='r')
        await dispatcher.verify(_CANARY_FAILED)

        settled = await dispatcher.ended(
            _replaying(other_hosts.citation, canary=_CANARY.PASSED),
            before_it_ends=lambda: dispatcher.verify(_CANARY_PASSED))

        assert settled.no_verdict is None

    @pytest.mark.asyncio
    async def test_after_a_pass_only_a_session_that_started_since_it_is_admitted(self, dispatcher):
        async def fail_and_pass() -> None:
            await dispatcher.verify(_CANARY_FAILED)
            await dispatcher.verify(_CANARY_PASSED)

        await dispatcher.verify(_recording(rust_unit('beam::before')), before_it_ends=fail_and_pass)
        await dispatcher.verify(_recording(rust_unit('beam::after')))

        recorded = (await dispatcher.store.snapshot()).runs
        assert [cited.run.test_unit for cited in recorded] == [rust_unit('beam::after')]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('processes', [1, 2])
    async def test_of_two_admissions_at_once_the_failure_leaves_none_of_the_others_recordings(self, dispatcher, processes):
        accesses = [dispatcher.access, dispatcher.access if processes == 1 else dispatcher.another_access()]
        records: list[TestUnitsRecord] = []

        async def fail() -> None:
            records.append(await dispatcher.ended(_CANARY_FAILED))

        records.append(await dispatcher.ended(_recording(), before_it_ends=fail))
        for order in (records, records[::-1]):
            await asyncio.gather(*(
                dispatcher.admit(record, access) for record, access in zip(order, accesses, strict=True)))
            assert (await dispatcher.store.snapshot()).runs == ()

    @pytest.mark.defect('review:15453:2a411eaeff0f')
    @pytest.mark.asyncio
    @pytest.mark.parametrize('admitted_first', ['the failure', 'the pass'])
    async def test_evicts_what_was_recorded_since_the_pass_before_it_whichever_is_admitted_first(
        self, dispatcher, admitted_first,
    ):
        before, suspect = rust_unit('beam::before'), rust_unit('beam::suspect')
        await dispatcher.verify(_recording(before))
        await dispatcher.verify(_CANARY_PASSED)
        await dispatcher.verify(_recording(suspect))
        dispatcher.now += _DAY
        passed: list[TestUnitsRecord] = []

        async def pass_meanwhile() -> None:
            passed.append(await dispatcher.ended(_CANARY_PASSED))
            if admitted_first == 'the pass':
                await dispatcher.admit(passed[0])

        await dispatcher.verify(_CANARY_FAILED, before_it_ends=pass_meanwhile)
        if admitted_first == 'the failure':
            await dispatcher.admit(passed[0])

        recorded = {cited.run.test_unit for cited in (await dispatcher.store.snapshot()).runs}
        assert suspect not in recorded
        assert recorded == ({before} if admitted_first == 'the failure' else set())

    @pytest.mark.asyncio
    async def test_is_due_at_first_daily_while_it_passes_and_always_while_it_fails(self, dispatcher):
        assert (await dispatcher.session_now()).canary is _CANARY.DUE
        await dispatcher.verify(_CANARY_PASSED)
        assert (await dispatcher.session_now()).canary is _CANARY.NOT_DUE

        for _ in range(2):
            await dispatcher.verify(_CANARY_FAILED)
            assert (await dispatcher.session_now()).canary is _CANARY.DUE

        await dispatcher.verify(_CANARY_PASSED)
        assert (await dispatcher.session_now()).canary is _CANARY.NOT_DUE
        dispatcher.now += _DAY
        assert (await dispatcher.session_now()).canary is _CANARY.DUE


class TestAnOfflineRecording:
    """It brings recordings and runs a canary, and is no verify."""

    @pytest.mark.asyncio
    async def test_brings_its_recordings_and_counts_as_no_merge_verify(self, dispatcher):
        await dispatcher.verify(_checking())
        before = (await dispatcher.rust()).merge_verifies

        await dispatcher.record_offline(_recording())

        assert [cited.run.test_unit for cited in (await dispatcher.store.snapshot()).runs] == [_UNIT]
        assert (await dispatcher.rust()).merge_verifies == before == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize('left', [_recording(), _NO_CALL_DECIDED], ids=['used the cache', 'could not'])
    async def test_leaves_what_the_hosts_verifies_say_of_it(self, dispatcher, left):
        await dispatcher.verify(_CANARY_DUE)
        before = await dispatcher.host()

        await dispatcher.record_offline(left)

        assert before.unusable_streak == 1
        assert await dispatcher.host() == before

    @pytest.mark.asyncio
    async def test_has_its_canary_noted_and_a_failed_one_evicts_what_was_recorded_since_the_pass(self, dispatcher):
        before, since = rust_unit('beam::before'), rust_unit('beam::since')
        await dispatcher.verify(_recording(before))
        await dispatcher.record_offline(_CANARY_PASSED)
        assert (await dispatcher.host()).canary_passed_at is not None
        await dispatcher.verify(_recording(since))

        await dispatcher.record_offline(_CANARY_FAILED)

        assert (await dispatcher.host()).canary_failing_since == dispatcher.now
        assert [cited.run.test_unit for cited in (await dispatcher.store.snapshot()).runs] == [before]


class TestAcrossARestart:
    """INV-15: the loop goes on where it was."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('restarted', [False, True])
    async def test_ten_merge_verifies_turn_it_on(self, dispatcher, restarted):
        await dispatcher.nearly_ready(merge_verifies=0)
        states = []
        for number in range(10):
            await dispatcher.verify(_checking(canary=_CANARY.PASSED))
            states.append((await dispatcher.rust()).state)
            if restarted and number == 4:
                dispatcher.restart()

        assert states == [LOG] * 9 + [ON]

    @pytest.mark.asyncio
    async def test_the_streak_and_the_canarys_two_days_are_told_once(self, tmp_path):
        dispatcher = _Dispatcher(tmp_path)
        for number in range(3):
            await dispatcher.verify(dataclasses.replace(_CANARY_FAILED))
            if number == 1:
                dispatcher.restart()
        dispatcher.now += _DAY
        dispatcher.restart()
        await dispatcher.verify(_CANARY_FAILED)

        told = [pending.notice.kind for pending in await dispatcher.store.pending_notices()]
        assert told == [state.NoticeKind.CACHE_UNUSABLE, state.NoticeKind.CANARY_FAILING]


class TestAVerifyWithoutTheCache:
    @pytest.mark.asyncio
    async def test_off_by_rule_opens_no_store(self, dispatcher):
        await dispatcher.verify(report(), config=VerifyCacheConfig())

        assert not dispatcher.store.path.exists()

    @pytest.mark.asyncio
    async def test_that_asked_for_it_and_could_not_use_it_writes_its_hosts_streak(self, dispatcher):
        dispatcher.access = dataclasses.replace(
            dispatcher.access, build_client=ClientBuilds(dispatch.NoClient('no cc')))

        await dispatcher.verify(report())

        assert (await dispatcher.host()).unusable_streak == 1

    @pytest.mark.defect('review:15453:633b312c283c')
    @pytest.mark.asyncio
    async def test_whose_canary_no_call_ended_adds_to_the_streak_told_once(self, dispatcher):
        for _ in range(4):
            await dispatcher.verify(_CANARY_DUE)

        told = [pending.notice.kind for pending in await dispatcher.store.pending_notices()]
        assert told == [state.NoticeKind.CACHE_UNUSABLE]
        assert (await dispatcher.host()).unusable_streak == 4

    @pytest.mark.defect('review:15453:a4109290f6f1')
    @pytest.mark.asyncio
    async def test_whose_units_no_call_decided_adds_to_the_streak_told_once(self, dispatcher):
        for _ in range(4):
            await dispatcher.verify(_NO_CALL_DECIDED)

        told = [pending.notice.kind for pending in await dispatcher.store.pending_notices()]
        assert told == [state.NoticeKind.CACHE_UNUSABLE]
        assert (await dispatcher.host()).unusable_streak == 4

    @pytest.mark.asyncio
    async def test_whose_flake_debt_cannot_be_read_adds_to_the_streak(self, dispatcher):
        await dispatcher.verify(_DEBT_UNREADABLE)

        assert (await dispatcher.host()).unusable_streak == 1

    @pytest.mark.defect('review:15453:bf283015ceee')
    @pytest.mark.asyncio
    async def test_whose_units_fell_back_adds_to_the_streak_told_once(self, dispatcher):
        for _ in range(4):
            await dispatcher.verify(report(), faults=[journal.Fault(_UNIT, 'prepare failed')])

        told = [pending.notice.kind for pending in await dispatcher.store.pending_notices()]
        assert told == [state.NoticeKind.CACHE_UNUSABLE]
        assert (await dispatcher.host()).unusable_streak == 4
