"""The resolve callback's event, built from a record and the record that ruled on it.

``escalation.resolution_events.resolution_event`` is the one builder the queue
delivers through and the escalation-side test seam (S2 PRD C3). Records are
plain ``Escalation`` values; no queue is needed.
"""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest

from escalation.models import Escalation, ResolutionEvent, ResolveAction
from escalation.resolution_events import resolution_event

_T = '2026-12-22T08:00:00+00:00'
_P = '2026-12-22T09:30:00+00:00'


def _record(
    esc_id: str = 'esc-7-1', *, status: str = 'resolved', level: int = 1, **fields: Any,
) -> Escalation:
    return Escalation(
        id=esc_id, task_id=esc_id.split('-')[1], agent_role='steward', severity='blocking',
        category='design_concern', summary='s', status=status, level=level, **fields,
    )


def _parent(
    *, status: str = 'resolved', action: str | None = None, recut: bool = False,
    resolved_at: str | None = _P, members: tuple[str, ...] = ('esc-7-1',),
) -> Escalation:
    return _record(
        'esc-L2', status=status, level=2, resolution_action=action, recut=recut,
        resolved_at=resolved_at, resolved_by='interactive:coordinator', members=list(members),
    )


def _member(**fields: Any) -> Escalation:
    fields.setdefault('resolved_by', 'interactive:coordinator')
    fields.setdefault('resolved_at', _P)
    return _record('esc-7-1', cascade_parent_id='esc-L2', **fields)


class TestALoneRecordRulesOnItself:
    def test_a_stated_restart_with_recut(self):
        record = _record(resolution_action='restart', recut=True, resolved_at=_T)

        assert resolution_event(record) == ResolutionEvent(
            record=record, effective_action=ResolveAction.RESTART, action_stated=True,
            kind='resolved', recut=True, ruling_record_id='esc-7-1', ruling_resolved_at=_T,
        )

    def test_a_bare_resolve_defaults_to_resume_unstated(self):
        record = _record(resolved_at=_T)

        assert resolution_event(record) == ResolutionEvent(
            record=record, effective_action=ResolveAction.RESUME, action_stated=False,
            kind='resolved', recut=False, ruling_record_id='esc-7-1', ruling_resolved_at=_T,
        )

    def test_a_bare_dismiss_defaults_to_close_only_unstated(self):
        record = _record(status='dismissed', resolved_at=_T)

        assert resolution_event(record) == ResolutionEvent(
            record=record, effective_action=ResolveAction.CLOSE_ONLY, action_stated=False,
            kind='resolved', recut=False, ruling_record_id='esc-7-1', ruling_resolved_at=_T,
        )


class TestACascadeMemberTakesItsParentsRuling:
    def test_the_parents_restart_recut_and_time(self):
        member = _member()
        parent = _parent(action='restart', recut=True)

        assert resolution_event(member, parent=parent) == ResolutionEvent(
            record=member, effective_action=ResolveAction.RESTART, action_stated=True,
            kind='resolved', recut=True, ruling_record_id='esc-L2', ruling_resolved_at=_P,
        )

    def test_the_parents_action_beats_a_stale_own_action(self):
        member = _member(resolution_action='park')
        parent = _parent(action='resume')

        event = resolution_event(member, parent=parent)

        assert event.effective_action is ResolveAction.RESUME
        assert event.action_stated is True
        assert event.ruling_record_id == 'esc-L2'

    def test_a_bare_parent_close_defaults_for_the_parents_status(self):
        member = _member(status='resolved')
        parent = _parent(status='dismissed')

        event = resolution_event(member, parent=parent)

        assert event.effective_action is ResolveAction.CLOSE_ONLY
        assert event.action_stated is False
        assert event.kind == 'resolved'


class TestAParkIsAParkedEvent:
    def test_the_parked_l2(self):
        l2 = _parent(status='pending', action='park', resolved_at=None)

        assert resolution_event(l2) == ResolutionEvent(
            record=l2, effective_action=ResolveAction.PARK, action_stated=True,
            kind='parked', recut=False, ruling_record_id='esc-L2', ruling_resolved_at=None,
        )

    def test_a_held_member_takes_the_park(self):
        l2 = _parent(status='pending', action='park', resolved_at=None)
        member = _record('esc-7-1', status='pending', cascade_parent_id='esc-L2')

        assert resolution_event(member, parent=l2) == ResolutionEvent(
            record=member, effective_action=ResolveAction.PARK, action_stated=True,
            kind='parked', recut=False, ruling_record_id='esc-L2', ruling_resolved_at=None,
        )


class TestInvariants:
    def test_an_open_record_with_no_stated_action_has_no_effective_action(self):
        record = _record('esc-9-4', status='pending')

        with pytest.raises(ValueError, match=r'no effective action.*esc-9-4'):
            resolution_event(record)

    def test_an_open_member_of_a_parent_with_no_action_names_both(self):
        member = _record('esc-7-1', status='pending', cascade_parent_id='esc-L2')
        parent = _parent(status='pending', resolved_at=None)

        with pytest.raises(ValueError, match=r'no effective action.*esc-7-1.*esc-L2'):
            resolution_event(member, parent=parent)

    def test_a_parent_for_a_record_with_no_cascade_parent(self):
        record = _record('esc-9-5', resolved_at=_T)

        with pytest.raises(ValueError, match=r'cascade_parent_id.*esc-9-5.*esc-L2'):
            resolution_event(record, parent=_parent())

    @pytest.mark.parametrize('status', ['resolved', 'dismissed'])
    def test_a_closed_cascade_member_without_its_parent(self, status: str):
        """A closed member naming a cascade parent never rules on itself: the queue always hands the parent."""
        member = _member(status=status)

        with pytest.raises(ValueError, match=r'esc-7-1.*esc-L2.*no parent'):
            resolution_event(member)

    def test_a_closed_member_handed_another_parent(self):
        """The resolve cascade writes the parent it closes the member with, so they agree."""
        member = _member()
        other = dataclasses.replace(_parent(), id='esc-L3')

        with pytest.raises(ValueError, match=r'esc-7-1.*esc-L2.*esc-L3'):
            resolution_event(member, parent=other)

    def test_a_held_member_may_name_an_earlier_co_parent(self):
        """A park keeps a co-parent already named, so the parking L2 rules a member naming another."""
        l2 = _parent(status='pending', action='park', resolved_at=None)
        member = _record('esc-7-1', status='pending', cascade_parent_id='esc-L0')

        event = resolution_event(member, parent=l2)

        assert event.ruling_record_id == 'esc-L2'
        assert event.record.cascade_parent_id == 'esc-L0'

    def test_a_held_member_on_its_own_rules_on_itself(self):
        """A pending member parked in its own right is its own ruling; the hold names no ruling."""
        member = _record('esc-7-1', status='pending', resolution_action='park', cascade_parent_id='esc-L2')

        assert resolution_event(member).ruling_record_id == 'esc-7-1'


class TestValueSemantics:
    def test_the_events_record_is_a_copy(self):
        source = _record(resolved_at=_T, members=['esc-8-1'])
        event = resolution_event(source)

        event.record.members.append('esc-8-2')
        event.record.status = 'dismissed'

        assert source.members == ['esc-8-1']
        assert source.status == 'resolved'

    def test_a_later_change_to_the_source_does_not_reach_the_event(self):
        source = _record(resolved_at=_T, members=['esc-8-1'])
        event = resolution_event(source)

        source.members.append('esc-8-2')
        source.resolution = 'changed'

        assert event.record.members == ['esc-8-1']
        assert event.record.resolution is None

    @pytest.mark.parametrize(
        'field_name',
        [f.name for f in dataclasses.fields(ResolutionEvent)],
    )
    def test_every_field_is_frozen(self, field_name: str):
        event = resolution_event(_record(resolved_at=_T))

        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(event, field_name, None)
