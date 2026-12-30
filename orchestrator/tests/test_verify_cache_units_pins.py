"""Pins (units/pins.py; plans/verify-result-cache-prd-a8-recorded-runs.md A8.6): what a divergence
does to the pin of its subject, and when a pin lifts."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from _verify_cache_test_units import NOW, PROGRAM, rust_unit
from _verify_cache_units_sessions import INFRA, RUST, divergence

from orchestrator.verify_cache.recording import RECORDING_MAX_AGE
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import pins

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


@pytest.mark.parametrize('name', ['diverged_at', 'held_since', 'held_at', 'recorded_at'])
def test_a_naive_instant_in_the_history_is_refused_by_name(name: str):
    with pytest.raises(ValueError, match=name):
        pins.PinHistory(**{name: NOW.replace(tzinfo=None)})
