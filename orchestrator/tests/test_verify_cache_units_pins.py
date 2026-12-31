"""Pins (units/pins.py, and units/store.py, which keeps them; plans/verify-result-cache-prd-a8-recorded-runs.md A8.6): what a divergence
does to the pin of its subject, and when a pin lifts."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from _verify_cache_test_units import NOW, PROGRAM, build, run, rust_unit
from _verify_cache_units_sessions import INFRA, RUST, divergence

from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import pins
from orchestrator.verify_cache.units.store import RECORDINGS_PER_UNIT, TestUnitStore

K = docs.DivergenceKind
_UNIT = rust_unit('beam::cantilever')
_SCRIPT = 'scripts/check.sh'
_TASK = pins.TaskRef('dark_factory', 15451)
SECOND, HOUR, DAY, WEEK = timedelta(seconds=1), timedelta(hours=1), timedelta(days=1), timedelta(days=7)
_LATER = NOW + 3 * DAY


def _pin(history: pins.PinHistory | None = None, *, pinned_at: datetime = NOW) -> pins.Pin:
    """A missed input's pin of _UNIT, filed as _TASK."""
    pin = pins.Pin(pins.PinSubject.TEST_UNIT, _UNIT, RUST, K.MISSED_INPUT, _TASK, pinned_at)
    return pin if history is None else replace(pin, history=history)


class TestADivergencePinsItsSubject:
    def test_a_missed_input_pins_its_unit_with_no_task_dated_now(self):
        pin = pins.pinned_by(divergence(K.MISSED_INPUT, _SCRIPT, INFRA), None, NOW)

        assert (pin.subject_kind, pin.subject, pin.unit_class) == (pins.PinSubject.TEST_UNIT, _SCRIPT, INFRA)
        assert (pin.divergence, pin.task, pin.pinned_at) == (K.MISSED_INPUT, None, NOW)
        assert pin.last_divergence == NOW

    def test_a_wrong_build_pins_its_program(self):
        pin = pins.pinned_by(divergence(K.WRONG_BUILD, PROGRAM), None, NOW)

        assert (pin.subject_kind, pin.subject) == (pins.PinSubject.PROGRAM, PROGRAM)

    @pytest.mark.parametrize('kind', list(K))
    def test_the_subject_of_every_kind_is_the_kind_of_thing_it_pins(self, kind: docs.DivergenceKind):
        subject = PROGRAM if kind is K.WRONG_BUILD else _UNIT

        assert pins.pinned_by(divergence(kind, subject), None, NOW).subject_kind is pins.subject_kind_of(kind)

    def test_a_second_divergence_of_the_same_kind_keeps_the_task_and_date_and_restarts_the_history(self):
        earlier = _pin(pins.PinHistory(NOW, NOW + HOUR, NOW + 2 * HOUR, NOW + HOUR))

        pin = pins.pinned_by(divergence(K.MISSED_INPUT, _UNIT), earlier, _LATER)

        assert (pin.divergence, pin.task, pin.pinned_at) == (K.MISSED_INPUT, _TASK, NOW)
        assert pin.history == pins.PinHistory(diverged_at=_LATER)

    def test_one_of_another_kind_replaces_the_kind_the_task_and_the_date(self):
        earlier = _pin(pins.PinHistory(NOW, NOW + HOUR, NOW + 2 * HOUR, NOW + HOUR))

        pin = pins.pinned_by(divergence(K.UNSTABLE_RESULT, _UNIT), earlier, _LATER)

        assert (pin.divergence, pin.task, pin.pinned_at) == (K.UNSTABLE_RESULT, None, _LATER)
        assert pin.history == pins.PinHistory(diverged_at=_LATER)


CLOSED = NOW + 2 * DAY


def _held(since: datetime, last: datetime) -> pins.PinHistory:
    return pins.PinHistory(diverged_at=NOW, held_since=since, held_at=last, recorded_at=since)


class TestAPinLifts:
    @pytest.mark.parametrize('history', [
        pins.PinHistory(), pins.PinHistory(diverged_at=NOW), _held(NOW + HOUR, NOW + 50 * DAY),
    ])
    @pytest.mark.parametrize('has_recording', [True, False])
    def test_never_while_its_task_is_open(self, history: pins.PinHistory, has_recording: bool):
        assert not pins.lifts(_pin(history), None, has_recording=has_recording, now=NOW + 60 * DAY)

    @pytest.mark.parametrize(('since', 'last', 'lifts'), [
        pytest.param(CLOSED + HOUR, CLOSED + HOUR + DAY, True, id='held-a-day-after-it-first-held'),
        pytest.param(CLOSED + HOUR, CLOSED + HOUR + DAY - SECOND, False, id='held-less-than-a-day'),
        pytest.param(CLOSED + HOUR, CLOSED + HOUR, False, id='held-once'),
        pytest.param(NOW + HOUR, CLOSED + DAY, True, id='held-before-the-closing-and-a-day-after-it'),
        pytest.param(NOW + HOUR, CLOSED + DAY - SECOND, False, id='a-hold-before-the-closing-counts-from-the-closing'),
    ])
    def test_once_its_recordings_held_a_day_after_the_closing(self, since: datetime, last: datetime, lifts: bool):
        assert pins.lifts(_pin(_held(since, last)), CLOSED, has_recording=True, now=CLOSED + 5 * DAY) is lifts

    def test_not_on_a_hold_from_before_a_later_divergence(self):
        held = _pin(_held(CLOSED + HOUR, CLOSED + HOUR + DAY))

        diverged_again = pins.pinned_by(divergence(K.MISSED_INPUT, _UNIT), held, CLOSED + 2 * DAY)

        assert not pins.lifts(diverged_again, CLOSED, has_recording=True, now=CLOSED + 3 * DAY)

    @pytest.mark.parametrize(('diverged_at', 'from_when'), [
        pytest.param(NOW, CLOSED, id='closed-after-the-divergence'),
        pytest.param(CLOSED + DAY, CLOSED + DAY, id='diverged-after-the-closing'),
        pytest.param(None, CLOSED, id='no-divergence-but-the-pin'),
    ])
    def test_after_a_week_with_no_recording_and_not_a_second_before(
        self, diverged_at: datetime | None, from_when: datetime,
    ):
        pin = _pin(pins.PinHistory(diverged_at=diverged_at))

        assert pins.lifts(pin, CLOSED, has_recording=False, now=from_when + WEEK)
        assert not pins.lifts(pin, CLOSED, has_recording=False, now=from_when + WEEK - SECOND)

    def test_not_for_want_of_a_recording_while_it_has_one(self):
        assert not pins.lifts(_pin(), CLOSED, has_recording=True, now=CLOSED + 5 * WEEK)

    def test_the_week_begins_when_its_last_recording_expired(self):
        recorded_at = NOW + HOUR
        pin = _pin(pins.PinHistory(diverged_at=NOW, recorded_at=recorded_at))
        expired = recorded_at + RECORDING_MAX_AGE

        assert not pins.lifts(pin, CLOSED, has_recording=False, now=expired + WEEK - SECOND)
        assert pins.lifts(pin, CLOSED, has_recording=False, now=expired + WEEK)


@pytest.mark.parametrize(('diverged_at', 'closed_at', 'needed'), [
    pytest.param(CLOSED + SECOND, CLOSED, True, id='the-fix-did-not-hold'),
    pytest.param(CLOSED, CLOSED, False, id='as-the-task-closed'),
    pytest.param(NOW, CLOSED, False, id='before-the-closing'),
    pytest.param(CLOSED + DAY, None, False, id='its-task-is-open'),
])
def test_a_pin_needs_a_new_filing_once_it_diverged_after_its_task_closed(
    diverged_at: datetime, closed_at: datetime | None, needed: bool,
):
    assert pins.needs_new_filing(_pin(pins.PinHistory(diverged_at=diverged_at)), closed_at) is needed


@pytest.mark.parametrize('name', ['diverged_at', 'held_since', 'held_at', 'recorded_at'])
def test_a_naive_instant_in_the_history_is_refused_by_name(name: str):
    with pytest.raises(ValueError, match=name):
        pins.PinHistory(**{name: NOW.replace(tzinfo=None)})


# --- the store's pins --------------------------------------------------------------------------------

_OTHER = rust_unit('beam::plate')
_OTHER_PROGRAM = 'reify-core::lib@debug'
_PAST_ONE_QUERYS_NAMES = 501
StoreAt = Callable[[datetime], TestUnitStore]


@pytest.fixture
def store_at(tmp_path: Path) -> StoreAt:
    """The one store of a test, as it is at an instant."""
    return lambda now: TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: now)


async def _record(store: TestUnitStore, *runs: docs.RecordedRun) -> None:
    await store.record_runs(runs, host='runner-1', evidence_event_id=7, run_id='run-1')


async def _record_builds(store: TestUnitStore, *builds: docs.RecordedBuild) -> None:
    await store.record_builds(builds, host='runner-1', evidence_event_id=7, run_id='run-1')


async def _pins(store: TestUnitStore) -> dict[str, pins.Pin]:
    return {pin.subject: pin for pin in await store.pins()}


@pytest.mark.asyncio
class TestTheStoreRecordsDivergences:
    async def test_a_diverged_unit_loses_every_recording_and_is_pinned_and_no_other_is(self, store_at: StoreAt):
        store = store_at(NOW)
        await _record(store, run(_OTHER), *(run(_UNIT, ran_at=NOW - index * HOUR) for index in range(RECORDINGS_PER_UNIT)))

        await store.record_divergences([divergence(K.MISSED_INPUT, _UNIT)])

        assert list(await store.recordings([_UNIT, _OTHER])) == [_OTHER]
        assert await _pins(store) == {_UNIT: pins.pinned_by(divergence(K.MISSED_INPUT, _UNIT), None, NOW)}

    async def test_a_wrong_build_loses_its_program_every_build_recording_and_its_units_none(self, store_at: StoreAt):
        store = store_at(NOW)
        await _record(store, run(_UNIT))
        await _record_builds(store, build(selection='sel-1'), build(selection='sel-2'), build(_OTHER_PROGRAM))

        await store.record_divergences([divergence(K.WRONG_BUILD, PROGRAM)])

        assert list(await store.build_recordings([PROGRAM, _OTHER_PROGRAM])) == [_OTHER_PROGRAM]
        assert list(await store.recordings([_UNIT])) == [_UNIT]
        assert list(await _pins(store)) == [PROGRAM]

    async def test_a_unit_with_no_recording_is_pinned_all_the_same(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.UNCLASSIFIED, _SCRIPT, INFRA)])

        assert (await _pins(store_at(NOW)))[_SCRIPT].divergence is K.UNCLASSIFIED

    async def test_no_divergence_opens_no_store(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([])

        assert not store_at(NOW).path.exists()

    async def test_more_subjects_than_one_query_names_are_evicted_and_pinned(self, store_at: StoreAt):
        store = store_at(NOW)
        many = [rust_unit(f'case_{index}') for index in range(_PAST_ONE_QUERYS_NAMES)]
        await _record(store, *(run(unit) for unit in many))

        await store.record_divergences(divergence(K.UNSTABLE_RESULT, unit) for unit in many)

        assert await store.recordings(many) == {}
        assert set(await _pins(store)) == set(many)

    async def test_a_second_divergence_of_the_same_kind_keeps_the_task_the_pin_was_given(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        filed = replace((await _pins(store_at(NOW)))[_UNIT], task=_TASK)
        await store_at(NOW).write_pin(filed)

        await store_at(_LATER).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])

        pin = (await _pins(store_at(NOW)))[_UNIT]
        assert (pin.task, pin.pinned_at, pin.last_divergence) == (_TASK, NOW, _LATER)

    async def test_two_divergences_of_one_unit_in_one_call_leave_the_last_ones_pin(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([
            divergence(K.MISSED_INPUT, _UNIT), divergence(K.UNSTABLE_OBSERVATIONS, _UNIT),
        ])

        assert (await _pins(store_at(NOW)))[_UNIT].divergence is K.UNSTABLE_OBSERVATIONS


@pytest.mark.asyncio
class TestTheStoreKeepsAPinsHistory:
    async def test_a_hold_dates_the_first_since_the_divergence_and_the_last(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])

        await store_at(NOW + HOUR).note_held(pins.PinSubject.TEST_UNIT, [_UNIT, _OTHER])
        await store_at(NOW + 2 * HOUR).note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        assert await _pins(store_at(NOW)) == {
            _UNIT: _unfiled(pins.PinHistory(NOW, held_since=NOW + HOUR, held_at=NOW + 2 * HOUR)),
        }

    async def test_a_hold_after_another_divergence_starts_again(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        await store_at(NOW + HOUR).note_held(pins.PinSubject.TEST_UNIT, [_UNIT])
        await store_at(NOW + 2 * HOUR).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])

        await store_at(NOW + 3 * HOUR).note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        history = (await _pins(store_at(NOW)))[_UNIT].history
        assert history == pins.PinHistory(NOW + 2 * HOUR, held_since=NOW + 3 * HOUR, held_at=NOW + 3 * HOUR)

    async def test_a_hold_of_a_unit_says_nothing_of_a_pinned_program(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.WRONG_BUILD, PROGRAM)])

        await store_at(NOW + HOUR).note_held(pins.PinSubject.TEST_UNIT, [PROGRAM, _UNIT])

        assert (await _pins(store_at(NOW)))[PROGRAM].history == pins.PinHistory(NOW)

    async def test_no_subject_that_held_opens_no_store(self, store_at: StoreAt):
        await store_at(NOW).note_held(pins.PinSubject.TEST_UNIT, [])

        assert not store_at(NOW).path.exists()

    async def test_admitting_a_recording_of_a_pinned_subject_dates_it(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT), divergence(K.WRONG_BUILD, PROGRAM)])

        await _record(store_at(NOW + HOUR), run(_UNIT), run(_OTHER))
        await _record_builds(store_at(NOW + 2 * HOUR), build())

        found = await _pins(store_at(NOW))
        assert {subject: pin.history.recorded_at for subject, pin in found.items()} == {
            _UNIT: NOW + HOUR, PROGRAM: NOW + 2 * HOUR,
        }

    async def test_a_pin_written_with_a_full_history_is_read_back_by_a_fresh_store(self, store_at: StoreAt):
        pin = _pin(pins.PinHistory(NOW, NOW + HOUR, NOW + 2 * HOUR, NOW + 3 * HOUR))

        await store_at(NOW).write_pin(pin)

        assert await store_at(NOW).pins() == (pin,)


def _unfiled(history: pins.PinHistory) -> pins.Pin:
    return replace(_pin(history), task=None)


@pytest.mark.asyncio
class TestTheStoreLiftsPins:
    async def _pinned(self, store: TestUnitStore, *subjects: tuple[docs.DivergenceKind, str]) -> None:
        """Pins of *subjects* made at the store's instant, each filed as _TASK."""
        await store.record_divergences(divergence(kind, subject) for kind, subject in subjects)
        for pin in await store.pins():
            await store.write_pin(replace(pin, task=_TASK))

    async def test_one_whose_recordings_held_for_a_day_lifts_and_one_that_never_held_stays(self, store_at: StoreAt):
        await self._pinned(store_at(NOW), (K.MISSED_INPUT, _UNIT), (K.MISSED_INPUT, _OTHER))
        await _record(store_at(NOW + HOUR), run(_UNIT, ran_at=NOW + HOUR), run(_OTHER, ran_at=NOW + HOUR))
        for held_at in (CLOSED + HOUR, CLOSED + HOUR + DAY):
            await store_at(held_at).note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        lifted = await store_at(CLOSED + 2 * DAY).lift_pins({_TASK: CLOSED})

        assert [pin.subject for pin in lifted] == [_UNIT]
        assert list(await _pins(store_at(NOW))) == [_OTHER]

    async def test_one_whose_unit_had_no_recording_for_a_week_lifts(self, store_at: StoreAt):
        await self._pinned(store_at(NOW), (K.MISSED_INPUT, _UNIT))

        assert await store_at(CLOSED + WEEK - SECOND).lift_pins({_TASK: CLOSED}) == ()
        lifted = await store_at(CLOSED + WEEK).lift_pins({_TASK: CLOSED})

        assert [pin.subject for pin in lifted] == [_UNIT]
        assert await store_at(NOW).pins() == ()

    async def test_a_programs_pin_looks_at_build_recordings_not_at_its_units(self, store_at: StoreAt):
        await self._pinned(store_at(NOW), (K.WRONG_BUILD, PROGRAM), (K.WRONG_BUILD, _OTHER_PROGRAM))
        ran_at = CLOSED + DAY
        await _record(store_at(ran_at), run(_UNIT, ran_at=ran_at))
        await _record_builds(store_at(ran_at), build(_OTHER_PROGRAM, built_at=ran_at))

        lifted = await store_at(CLOSED + WEEK).lift_pins({_TASK: CLOSED})

        assert [pin.subject for pin in lifted] == [PROGRAM]

    async def test_an_expired_recording_is_none(self, store_at: StoreAt):
        await self._pinned(store_at(NOW), (K.MISSED_INPUT, _UNIT))
        await _record(store_at(NOW + HOUR), run(_UNIT, ran_at=NOW + HOUR))
        after_a_week_without = NOW + HOUR + RECORDING_MAX_AGE + WEEK

        assert await store_at(after_a_week_without - SECOND).lift_pins({_TASK: CLOSED}) == ()
        assert len(await store_at(after_a_week_without).lift_pins({_TASK: CLOSED})) == 1

    async def test_an_unfiled_pin_and_one_whose_task_is_not_given_stay(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT), divergence(K.MISSED_INPUT, _OTHER)])
        await store_at(NOW).write_pin(replace((await _pins(store_at(NOW)))[_OTHER], task=pins.TaskRef('reify', 9)))

        assert await store_at(CLOSED + 5 * WEEK).lift_pins({_TASK: CLOSED}) == ()
        assert set(await _pins(store_at(NOW))) == {_UNIT, _OTHER}


@pytest.mark.asyncio
class TestTheStoreGivesPinsTheirTasks:
    async def _filed(self, store: TestUnitStore, *subjects: str) -> None:
        """Missed inputs' pins of *subjects* made at the store's instant, each filed as _TASK."""
        await store.record_divergences(divergence(K.MISSED_INPUT, subject) for subject in subjects)
        await store.refer_pins(_TASK, await store.pins())

    async def test_every_named_unfiled_pin_takes_the_task_and_no_other_does(self, store_at: StoreAt):
        store = store_at(NOW)
        await store.record_divergences([divergence(K.MISSED_INPUT, _UNIT), divergence(K.MISSED_INPUT, _OTHER)])

        await store.refer_pins(_TASK, [(await _pins(store))[_UNIT]])

        assert {subject: pin.task for subject, pin in (await _pins(store)).items()} == {_UNIT: _TASK, _OTHER: None}

    async def test_what_an_admission_wrote_since_the_pin_was_read_stays(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        read = await store_at(NOW).pins()
        await store_at(NOW + HOUR).note_held(pins.PinSubject.TEST_UNIT, [_UNIT])

        await store_at(NOW).refer_pins(_TASK, read)

        pin = (await _pins(store_at(NOW)))[_UNIT]
        assert (pin.task, pin.history) == (_TASK, pins.PinHistory(NOW, held_since=NOW + HOUR, held_at=NOW + HOUR))

    async def test_a_pin_that_became_another_kinds_since_it_was_read_takes_no_task(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        read = await store_at(NOW).pins()
        await store_at(NOW + HOUR).record_divergences([divergence(K.UNSTABLE_RESULT, _UNIT)])

        await store_at(NOW).refer_pins(_TASK, read)

        assert (await _pins(store_at(NOW)))[_UNIT].task is None

    async def test_a_filed_pin_keeps_the_task_it_has(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        read = await store_at(NOW).pins()
        await store_at(NOW).refer_pins(_TASK, read)

        await store_at(NOW).refer_pins(pins.TaskRef('dark_factory', 99), read)

        assert (await _pins(store_at(NOW)))[_UNIT].task == _TASK

    async def test_a_pin_lifted_since_it_was_read_does_not_come_back(self, store_at: StoreAt):
        await store_at(NOW).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])
        read = await store_at(NOW).pins()
        await store_at(NOW).remove_pin(pins.PinSubject.TEST_UNIT, _UNIT)

        await store_at(NOW).refer_pins(_TASK, read)

        assert await store_at(NOW).pins() == ()

    async def test_one_that_diverged_after_its_task_closed_loses_it_and_does_not_lift(self, store_at: StoreAt):
        await self._filed(store_at(NOW), _UNIT, _OTHER)
        await store_at(CLOSED + HOUR).record_divergences([divergence(K.MISSED_INPUT, _UNIT)])

        released = await store_at(CLOSED + HOUR).release_pins({_TASK: CLOSED})

        assert [(pin.subject, pin.task) for pin in released] == [(_UNIT, None)]
        found = await _pins(store_at(NOW))
        assert {subject: pin.task for subject, pin in found.items()} == {_UNIT: None, _OTHER: _TASK}
        assert [pin.subject for pin in await store_at(CLOSED + 5 * WEEK).lift_pins({_TASK: CLOSED})] == [_OTHER]

    async def test_one_whose_closing_is_not_given_keeps_its_task(self, store_at: StoreAt):
        await self._filed(store_at(NOW), _UNIT)

        assert await store_at(CLOSED).release_pins({pins.TaskRef('reify', _TASK.task_id): NOW - DAY}) == ()
        assert (await _pins(store_at(NOW)))[_UNIT].task == _TASK
