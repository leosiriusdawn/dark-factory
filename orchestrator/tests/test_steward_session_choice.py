"""The one home of the steward_session_mode policy, shared by TaskSteward and its shadow (task 5820).

``steward_session_mode`` names the axis; ``choose_steward_briefing`` decides,
per handling, whether the session is a fresh one with a full briefing or a
continuation of a carried session, and what history that briefing carries.
"""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.agents.steward_digest import (
    EarlierAttempts,
    HandledL0,
    StewardBriefingChoice,
    choose_steward_briefing,
)
from orchestrator.steward_session_mode import (
    STEWARD_SESSION_MODES,
    carries_session_across_l0s,
    other_session_mode,
    parse_session_mode,
)
from orchestrator.workflow_types import StewardResolved

_HANDLED = (HandledL0('esc-1', 'design_concern', StewardResolved('fixed it')),)
_ATTEMPTS = EarlierAttempts(timed_out=1, left_pending=2, no_output=0)


class TestVocabulary:
    def test_the_modes_are_fresh_per_l0_and_resume(self):
        assert STEWARD_SESSION_MODES == ('fresh_per_l0', 'resume')

    @pytest.mark.parametrize(('mode', 'carries'), [('fresh_per_l0', False), ('resume', True)])
    def test_only_resume_carries_a_session_across_l0s(self, mode, carries):
        assert carries_session_across_l0s(mode) is carries

    @pytest.mark.parametrize(
        ('mode', 'other'), [('fresh_per_l0', 'resume'), ('resume', 'fresh_per_l0')],
    )
    def test_the_other_mode_is_the_opposite_arm(self, mode, other):
        assert other_session_mode(mode) == other

    @pytest.mark.parametrize('mode', ['fresh'])
    def test_the_other_mode_of_a_non_member_is_refused_naming_it(self, mode):
        with pytest.raises(ValueError, match="'fresh'"):
            other_session_mode(mode)

    @pytest.mark.parametrize('mode', STEWARD_SESSION_MODES)
    def test_parsing_a_member_returns_it_unchanged(self, mode):
        assert parse_session_mode(mode) == mode

    @pytest.mark.parametrize('value', ['fresh', '', 'RESUME', None])
    def test_parsing_a_non_member_is_refused_naming_it_and_every_mode(self, value):
        with pytest.raises(ValueError) as refused:
            parse_session_mode(value)
        message = str(refused.value)
        assert repr(value) in message
        for mode in STEWARD_SESSION_MODES:
            assert mode in message


class TestChooseStewardBriefing:
    def test_fresh_per_l0_drops_the_carried_session_and_passes_history_through(self):
        choice = choose_steward_briefing(
            'fresh_per_l0', carried_session_id='sess-1', handled=_HANDLED,
            earlier_attempts=_ATTEMPTS,
        )
        assert choice == StewardBriefingChoice(
            initial=True, resume_session_id=None, handled=_HANDLED, earlier_attempts=_ATTEMPTS,
        )

    def test_fresh_per_l0_without_a_carried_session_is_the_same_full_briefing(self):
        choice = choose_steward_briefing(
            'fresh_per_l0', carried_session_id=None, handled=_HANDLED,
            earlier_attempts=_ATTEMPTS,
        )
        assert choice == StewardBriefingChoice(
            initial=True, resume_session_id=None, handled=_HANDLED, earlier_attempts=_ATTEMPTS,
        )

    def test_resume_without_a_carried_session_briefs_fully_with_no_history(self):
        choice = choose_steward_briefing(
            'resume', carried_session_id=None, handled=_HANDLED, earlier_attempts=_ATTEMPTS,
        )
        assert choice == StewardBriefingChoice(
            initial=True, resume_session_id=None, handled=(),
            earlier_attempts=EarlierAttempts(),
        )

    def test_resume_with_a_carried_session_continues_it(self):
        choice = choose_steward_briefing(
            'resume', carried_session_id='sess-1', handled=_HANDLED, earlier_attempts=_ATTEMPTS,
        )
        assert choice.initial is False
        assert choice.resume_session_id == 'sess-1'

    def test_the_choice_is_frozen(self):
        choice = choose_steward_briefing(
            'resume', carried_session_id=None, handled=(), earlier_attempts=EarlierAttempts(),
        )
        for field in dataclasses.fields(choice):
            with pytest.raises(AttributeError):
                setattr(choice, field.name, getattr(choice, field.name))
