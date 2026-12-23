"""Tests for Table B: escalation/action_effects.py.

Table B is the escalation-resolution-intent authority — PRD
``plans/task-status-authority-prd.md`` contract C5 / decisions D1, D2
(finding 10.0). These tests pin the behaviour-preserving
``(action, level, category) -> TaskEffect`` mapping that
``escalation.server.resolve_issue`` (legality) and the orchestrator harness
(dispatch) both consume.
"""

from __future__ import annotations

import pytest

# TEST-TIME only import: dark-factory-shared is already a declared workspace
# dependency of escalation/pyproject.toml, so this resolves without adding a
# new production dependency. action_effects.py itself does NOT import shared
# (see its module docstring / the plan's reuse notes) — it keeps plain
# lowercase status-string literals.
from shared.task_statuses import TaskStatus

from escalation.action_effects import (
    ACTION_EFFECTS,
    ANY,
    CLOSING_ACTIONS,
    DISMISSING_ACTIONS,
    RESOLVE_ACTIONS,
    WORKFLOW_DISPOSITIONS,
    WORKFLOW_NONE,
    WORKFLOW_PARK,
    WORKFLOW_RESUME,
    ActionPrecondition,
    RecordDisposition,
    TaskEffect,
    actions_whose_rows_all,
    default_action,
    effect_for,
)
from escalation.models import EscalationStatus, ResolveAction

# Table B's expected target statuses, written out independently of
# ACTION_EFFECTS so that an edit to the table must also edit this pin.
_EXPECTED_TARGET_STATUS: dict[str, str | None] = {
    'resume': 'pending',
    'restart': 'pending',
    'park': 'blocked',
    'abandon': 'cancelled',
    'close_only': None,
}

_VALID_ACTIONS = tuple(_EXPECTED_TARGET_STATUS)

# Table B's record side (PRD C2), written out independently of ACTION_EFFECTS
# so that an edit to the table's record column must also edit this pin.
_EXPECTED_RECORD_DISPOSITION: dict[str, RecordDisposition] = {
    'resume': RecordDisposition.ARCHIVE_RESOLVED,
    'restart': RecordDisposition.ARCHIVE_RESOLVED,
    'park': RecordDisposition.KEEP_OPEN_AT_L2,
    'abandon': RecordDisposition.ARCHIVE_DISMISSED,
    'close_only': RecordDisposition.ARCHIVE_DISMISSED,
}

# Categories outside the original agent set (G6 archive check found these —
# and more — occurring live).
_NOVEL_CATEGORIES = ('milestone_gate', 'ticket_failure', 'preexisting_main_break')
_KNOWN_CATEGORIES = ('scope_violation', 'design_concern')


class TestEffectForKnownActions:
    """(a) effect_for returns the correct TaskEffect per action."""

    @pytest.mark.parametrize('action', _VALID_ACTIONS)
    def test_effect_for_returns_expected_target_status(self, action: str) -> None:
        effect = effect_for(action, 0, 'scope_violation')
        assert effect is not None, f'{action!r} must be a legal action'
        assert effect.target_status == _EXPECTED_TARGET_STATUS[action]

    @pytest.mark.parametrize('action', _VALID_ACTIONS)
    def test_effect_for_workflow_disposition_is_known(self, action: str) -> None:
        effect = effect_for(action, 0, 'scope_violation')
        assert effect is not None
        assert effect.workflow_disposition in WORKFLOW_DISPOSITIONS

    def test_actions_have_distinct_dispositions(self) -> None:
        """Each of the five actions maps to its own, distinct workflow disposition."""
        dispositions = {}
        for action in _VALID_ACTIONS:
            effect = effect_for(action, 0, 'scope_violation')
            assert effect is not None
            dispositions[action] = effect.workflow_disposition
        assert len(set(dispositions.values())) == len(dispositions), dispositions


class TestTaskStatusParity:
    """(b) every non-None TaskEffect.target_status is a real TaskStatus value."""

    def test_all_target_statuses_are_valid_task_statuses(self) -> None:
        valid = {s.value for s in TaskStatus}
        checked = 0
        for key, effect in ACTION_EFFECTS.items():
            if effect.target_status is None:
                continue
            assert effect.target_status in valid, (
                f'{key}: target_status {effect.target_status!r} is not a TaskStatus value'
            )
            checked += 1
        assert checked > 0, 'expected at least one non-None target_status to check'


class TestEffectForUnknownAction:
    """(c) effect_for returns None for unknown / illegal actions."""

    @pytest.mark.parametrize('level', [0, 1, 2])
    @pytest.mark.parametrize('category', [*_KNOWN_CATEGORIES, *_NOVEL_CATEGORIES])
    def test_bogus_action_is_illegal(self, level: int, category: str) -> None:
        assert effect_for('bogus', level, category) is None


class TestBehaviourPreservationWildcard:
    """(d) legality is not narrowed by level or category for any valid action."""

    @pytest.mark.parametrize('action', _VALID_ACTIONS)
    @pytest.mark.parametrize('level', [0, 1, 2])
    @pytest.mark.parametrize('category', [*_KNOWN_CATEGORIES, *_NOVEL_CATEGORIES])
    def test_every_exotic_combo_is_legal_for_valid_actions(
        self, action: str, level: int, category: str
    ) -> None:
        assert effect_for(action, level, category) is not None


class TestActionEffectsTableShape:
    """ACTION_EFFECTS is keyed wildcarded (action, ANY, ANY) today — see module docstring."""

    def test_action_effects_keys_are_wildcarded(self) -> None:
        for action in _VALID_ACTIONS:
            assert (action, ANY, ANY) in ACTION_EFFECTS, (
                f'{action!r} must be keyed as (action, ANY, ANY) — narrowing by '
                'level/category is out of scope for this task'
            )

    def test_action_effects_has_exactly_five_entries(self) -> None:
        assert len(ACTION_EFFECTS) == 5

    def test_action_effects_values_are_task_effects(self) -> None:
        for effect in ACTION_EFFECTS.values():
            assert isinstance(effect, TaskEffect)


class TestTypedActionVocabulary:
    """ACTION_EFFECTS is keyed by ResolveAction and carries the record side (PRD C2)."""

    def test_every_key_action_is_a_resolve_action_member(self) -> None:
        for action, _, _ in ACTION_EFFECTS:
            assert type(action) is ResolveAction, f'{action!r} is not a ResolveAction member'
        assert {action for action, _, _ in ACTION_EFFECTS} == set(ResolveAction)

    def test_resolve_actions_is_the_enum_in_order(self) -> None:
        assert tuple(ResolveAction) == RESOLVE_ACTIONS

    @pytest.mark.parametrize('action', _VALID_ACTIONS)
    def test_record_disposition_per_row(self, action: str) -> None:
        effect = ACTION_EFFECTS[(ResolveAction(action), ANY, ANY)]
        assert effect.record_disposition is _EXPECTED_RECORD_DISPOSITION[action]

    def test_only_park_keeps_the_record_open(self) -> None:
        open_rows = [
            action for (action, _, _), effect in ACTION_EFFECTS.items()
            if effect.record_disposition is RecordDisposition.KEEP_OPEN_AT_L2
        ]
        assert open_rows == [ResolveAction.PARK]

    @pytest.mark.parametrize('action', list(ResolveAction))
    def test_preconditions_per_row(self, action: ResolveAction) -> None:
        effect = ACTION_EFFECTS[(action, ANY, ANY)]
        if action is ResolveAction.PARK:
            assert effect.preconditions == frozenset({ActionPrecondition.NOT_INFO_SEVERITY})
        else:
            assert effect.preconditions == frozenset()


# Which record dispositions archive the record, written out independently of
# RecordDisposition.archives so that an edit to the predicate must edit this pin.
_EXPECTED_ARCHIVES: dict[RecordDisposition, bool] = {
    RecordDisposition.KEEP_OPEN_AT_L2: False,
    RecordDisposition.ARCHIVE_RESOLVED: True,
    RecordDisposition.ARCHIVE_DISMISSED: True,
}

# Which record dispositions dismiss the record, written out independently of
# RecordDisposition.dismisses so that an edit to the predicate must edit this pin.
_EXPECTED_DISMISSES: dict[RecordDisposition, bool] = {
    RecordDisposition.KEEP_OPEN_AT_L2: False,
    RecordDisposition.ARCHIVE_RESOLVED: False,
    RecordDisposition.ARCHIVE_DISMISSED: True,
}


class TestClosingActions:
    """The table's archiving actions are derived from its record column (PRD C2)."""

    def test_the_pin_covers_every_disposition(self) -> None:
        assert set(_EXPECTED_ARCHIVES) == set(RecordDisposition)

    @pytest.mark.parametrize('disposition', list(RecordDisposition))
    def test_archives_per_disposition(self, disposition: RecordDisposition) -> None:
        assert disposition.archives is _EXPECTED_ARCHIVES[disposition]

    def test_closing_actions_are_the_archiving_rows_in_declaration_order(self) -> None:
        assert CLOSING_ACTIONS == (
            ResolveAction.RESUME,
            ResolveAction.RESTART,
            ResolveAction.ABANDON,
            ResolveAction.CLOSE_ONLY,
        )

    def test_closing_actions_are_resolve_action_members(self) -> None:
        for action in CLOSING_ACTIONS:
            assert type(action) is ResolveAction, f'{action!r} is not a ResolveAction member'

    def test_park_is_not_a_closing_action(self) -> None:
        assert ResolveAction.PARK not in CLOSING_ACTIONS


class TestDismissingActions:
    """The actions that dismiss the record, the only ones that may name a duplicate_of survivor (S2 C5)."""

    def test_the_pin_covers_every_disposition(self) -> None:
        assert set(_EXPECTED_DISMISSES) == set(RecordDisposition)

    @pytest.mark.parametrize('disposition', list(RecordDisposition))
    def test_dismisses_per_disposition(self, disposition: RecordDisposition) -> None:
        assert disposition.dismisses is _EXPECTED_DISMISSES[disposition]

    def test_dismissing_actions_are_the_dismissing_rows_in_declaration_order(self) -> None:
        assert DISMISSING_ACTIONS == (ResolveAction.ABANDON, ResolveAction.CLOSE_ONLY)


_ARCHIVES_RESOLVED = TaskEffect('pending', WORKFLOW_RESUME, RecordDisposition.ARCHIVE_RESOLVED)
_DISMISSES = TaskEffect(None, WORKFLOW_NONE, RecordDisposition.ARCHIVE_DISMISSED)
_KEEPS_OPEN = TaskEffect('blocked', WORKFLOW_PARK, RecordDisposition.KEEP_OPEN_AT_L2)


# The key type ACTION_EFFECTS declares; a literal table states it, or its slots infer narrower.
_Effects = dict[tuple[ResolveAction, object, object], TaskEffect]


def _archives(disposition: RecordDisposition) -> bool:
    return disposition.archives


class TestActionsWhoseRowsAll:
    """An action is classified by every row it has, not by its wildcard row alone."""

    def test_an_action_with_only_a_specific_row_is_classified_by_it(self) -> None:
        effects: _Effects = {(ResolveAction.CLOSE_ONLY, 2, 'design_concern'): _DISMISSES}
        assert actions_whose_rows_all(_archives, effects) == (ResolveAction.CLOSE_ONLY,)

    def test_a_specific_row_that_keeps_the_record_open_excludes_the_action(self) -> None:
        effects: _Effects = {
            (ResolveAction.CLOSE_ONLY, ANY, ANY): _DISMISSES,
            (ResolveAction.CLOSE_ONLY, 2, 'design_concern'): _KEEPS_OPEN,
            (ResolveAction.RESUME, ANY, ANY): _ARCHIVES_RESOLVED,
        }
        assert actions_whose_rows_all(_archives, effects) == (ResolveAction.RESUME,)

    def test_an_action_with_no_row_is_excluded(self) -> None:
        effects: _Effects = {(ResolveAction.RESUME, ANY, ANY): _ARCHIVES_RESOLVED}
        assert actions_whose_rows_all(_archives, effects) == (ResolveAction.RESUME,)

    def test_the_answer_follows_declaration_order_not_table_order(self) -> None:
        effects: _Effects = {
            (ResolveAction.CLOSE_ONLY, ANY, ANY): _DISMISSES,
            (ResolveAction.RESUME, ANY, ANY): _ARCHIVES_RESOLVED,
        }
        assert actions_whose_rows_all(_archives, effects) == (
            ResolveAction.RESUME, ResolveAction.CLOSE_ONLY,
        )

    def test_the_default_table_is_action_effects(self) -> None:
        assert actions_whose_rows_all(_archives) == CLOSING_ACTIONS


class TestDefaultAction:
    """default_action maps a terminal status to the action a bare close implies."""

    @pytest.mark.parametrize(
        ('status', 'expected'),
        [
            (EscalationStatus.RESOLVED, ResolveAction.RESUME),
            (EscalationStatus.DISMISSED, ResolveAction.CLOSE_ONLY),
            ('resolved', ResolveAction.RESUME),
            ('dismissed', ResolveAction.CLOSE_ONLY),
        ],
    )
    def test_terminal_status_default(self, status: str, expected: ResolveAction) -> None:
        assert default_action(status) is expected

    def test_open_status_has_no_default(self) -> None:
        with pytest.raises(ValueError, match='pending'):
            default_action(EscalationStatus.PENDING)


class TestPlainStrLookup:
    """effect_for keeps answering a plain-str action (it hashes equal to its member)."""

    def test_plain_str_resume_answers_the_resume_row(self) -> None:
        assert effect_for('resume', 1, 'design_concern') is ACTION_EFFECTS[
            (ResolveAction.RESUME, ANY, ANY)
        ]

    def test_plain_str_bogus_is_none(self) -> None:
        assert effect_for('bogus', 1, 'design_concern') is None
