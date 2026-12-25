"""The leak vocabulary and row (plans/rotating-merge-test-schedule-prd.md §6.8): the data contract the readout
and the stop rule read."""
from __future__ import annotations

import dataclasses
from datetime import UTC, datetime

import pytest

from orchestrator.merge_test_schedule.leaks import (
    DetectedBy,
    LeakClass,
    LeakRow,
    LeakTransition,
    leak_event_data,
)

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
F = 'A/tests/test_a.py'
EVENT_KEYS = {
    'transition', 'episode_id', 'file', 'leak_class', 'cause_sha', 'cause_task_id', 'detected_by',
    'members_exposed', 'last_green_sha', 'first_red_sha',
}


def _row(**fields) -> LeakRow:
    base = dict(
        episode_id='e1', file=F, leak_class=LeakClass.PENDING, cause_sha=None, cause_task_id=None,
        detected_by=DetectedBy.ROOT_CONTROL, move_seq=None, members_exposed=None,
    )
    return LeakRow(**{**base, **fields})


class TestLeakClass:
    def test_it_has_exactly_the_seven_classes(self):
        assert [cls.name for cls in LeakClass] == [
            'PENDING', 'SCHEDULE', 'DIRECT_COMMIT', 'ENVIRONMENT', 'CACHE_REPLAY', 'RAN_AND_PASSED', 'UNSETTLED',
        ]

    def test_each_value_is_its_name(self):
        assert all(cls.value == cls.name for cls in LeakClass)

    def test_the_stored_name_parses_back(self):
        assert LeakClass('SCHEDULE') is LeakClass.SCHEDULE


class TestLeakEventData:
    @pytest.mark.parametrize(
        ('transition', 'spelled'),
        [(LeakTransition.OPENED, 'opened'), (LeakTransition.CLASSIFIED, 'classified'), (LeakTransition.CLOSED, 'closed')],
    )
    def test_the_keys_are_exactly_the_ten(self, transition, spelled):
        data = leak_event_data(transition, _row())

        assert set(data) == EVENT_KEYS
        assert data['transition'] == spelled

    def test_unknowns_are_none(self):
        data = leak_event_data(LeakTransition.OPENED, _row())

        assert data['members_exposed'] is None
        assert data['cause_sha'] is None
        assert data['last_green_sha'] is None
        assert data['first_red_sha'] is None

    @pytest.mark.parametrize('detected_by', list(DetectedBy))
    def test_detected_by_is_carried_from_the_row_as_a_plain_str(self, detected_by):
        data = leak_event_data(LeakTransition.OPENED, _row(detected_by=detected_by))

        assert data['detected_by'] == detected_by.name
        assert type(data['detected_by']) is str

    def test_the_detectors_are_exactly_the_four_arm_sources_each_spelled_as_its_name(self):
        assert [source.name for source in DetectedBy] == ['ROOT_CONTROL', 'SCAN', 'PROBE', 'AUDIT']
        assert all(source.value == source.name for source in DetectedBy)

    def test_a_classified_row_carries_its_class_name_as_a_plain_str_and_its_facts(self):
        row = _row(
            leak_class=LeakClass.SCHEDULE, cause_sha='c' * 40, cause_task_id='101', members_exposed=3,
            last_green_sha='a' * 40, first_red_sha='b' * 40,
        )

        data = leak_event_data(LeakTransition.CLOSED, row)

        assert data['leak_class'] == 'SCHEDULE'
        assert type(data['leak_class']) is str
        assert data == {
            'transition': 'closed', 'episode_id': 'e1', 'file': F, 'leak_class': 'SCHEDULE',
            'cause_sha': 'c' * 40, 'cause_task_id': '101', 'detected_by': 'ROOT_CONTROL', 'members_exposed': 3,
            'last_green_sha': 'a' * 40, 'first_red_sha': 'b' * 40,
        }
        assert type(data['transition']) is str


class TestLeakRow:
    def test_it_is_frozen(self):
        row = _row()
        field = 'file'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(row, field, 'other')

    @pytest.mark.parametrize('field', ['opened_at', 'classified_at', 'closed_at'])
    def test_a_naive_timestamp_is_refused(self, field):
        with pytest.raises(ValueError, match=field):
            _row(**{field: NOW.replace(tzinfo=None)})

    def test_an_aware_row_is_open_until_closed(self):
        assert _row(opened_at=NOW).is_open
        assert not _row(opened_at=NOW, closed_at=NOW).is_open
