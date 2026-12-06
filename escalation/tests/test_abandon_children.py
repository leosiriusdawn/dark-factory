"""escalation.abandon_children: the cancel-with-children arguments of an abandon, as pure functions.

Contract: plans/cancel-with-children-prd.md §4.12. Shape validation reuses
shared/src/shared/cancel_dispositions.py, so the reason codes asserted here are α's.
"""

from __future__ import annotations

from typing import Any

import pytest

from escalation.abandon_children import AbandonDispositions, parse_abandon_dispositions
from shared.cancel_dispositions import (
    CancelChildrenInvalidReason,
    CancelChildrenRefusalCode,
    ExternalChild,
    RepointDisposition,
    children_to_json,
)

HEAD = '5869'


def _parse(
    *,
    children: Any = None,
    superseded_by: Any = None,
    action: str = 'abandon',
    head_task_id: str = HEAD,
    project_id: str | None = 'dark_factory',
) -> AbandonDispositions | dict[str, Any]:
    return parse_abandon_dispositions(
        children=children,
        superseded_by=superseded_by,
        action=action,
        head_task_id=head_task_id,
        project_id=project_id,
    )


def _refusal(result: AbandonDispositions | dict[str, Any]) -> dict[str, Any]:
    assert isinstance(result, dict), result
    assert result['success'] is False
    assert result['error'] == CancelChildrenRefusalCode.INVALID.value
    assert result['error_type'] == CancelChildrenRefusalCode.INVALID.error_type
    return result


class TestParsedDispositions:
    def test_a_valid_map_and_superseders_parse(self) -> None:
        raw = {'12': {'action': 'repoint', 'onto': [30]}, '13': {'action': 'keep'}}

        parsed = _parse(children=raw, superseded_by=[30])

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is True
        assert parsed.children_json() == children_to_json(parsed.children)
        assert parsed.children_json() == {
            '12': {'action': 'repoint', 'onto': [30], 'reason': None},
            '13': {'action': 'keep', 'reason': None},
        }
        assert parsed.superseded_by == (30,)
        assert parsed.superseded_by_json() == [30]

    def test_nothing_carried_is_empty(self) -> None:
        parsed = _parse()

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False
        assert parsed.children_json() is None
        assert parsed.superseded_by_json() is None

    def test_nothing_carried_on_another_action_is_empty(self) -> None:
        parsed = _parse(action='close_only')

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False


class TestRefusals:
    @pytest.mark.parametrize(
        ('children', 'superseded_by'),
        [({'12': {'action': 'keep'}}, None), (None, [30])],
        ids=['children', 'superseded_by'],
    )
    def test_carried_on_a_non_abandon_action(self, children: Any, superseded_by: Any) -> None:
        refusal = _refusal(_parse(children=children, superseded_by=superseded_by, action='resume'))

        assert refusal['field'] == 'action'
        assert refusal['reason_code'] == CancelChildrenInvalidReason.INVALID_VALUE.value
        assert refusal['value'] == 'resume'
        assert refusal['task_id'] == HEAD

    @pytest.mark.parametrize(
        ('children', 'superseded_by', 'reason'),
        [
            ({'12': {'action': 'shelve'}}, None, CancelChildrenInvalidReason.UNKNOWN_ACTION),
            (
                {'12': {'action': 'repoint', 'onto': [int(HEAD)]}},
                None,
                CancelChildrenInvalidReason.TARGET_IS_PARENT,
            ),
            ({HEAD: {'action': 'keep'}}, None, CancelChildrenInvalidReason.CHILD_IS_PARENT),
            (None, [int(HEAD)], CancelChildrenInvalidReason.TARGET_IS_PARENT),
            (
                {'12': {'action': 'co_cancelled'}},
                None,
                CancelChildrenInvalidReason.ENTRY_ONLY_ACTION,
            ),
        ],
        ids=['unknown_action', 'onto_head', 'key_head', 'superseded_by_head', 'entry_only'],
    )
    def test_alpha_reason_codes_pass_through(
        self, children: Any, superseded_by: Any, reason: CancelChildrenInvalidReason
    ) -> None:
        refusal = _refusal(_parse(children=children, superseded_by=superseded_by))

        assert refusal['reason_code'] == reason.value
        assert refusal['task_id'] == HEAD

    def test_a_non_decimal_head_carrying_children(self) -> None:
        refusal = _refusal(_parse(children={'12': {'action': 'keep'}}, head_task_id='orphan-1'))

        assert refusal['field'] == 'task_id'
        assert refusal['value'] == 'orphan-1'

    def test_a_non_decimal_head_carrying_nothing_parses(self) -> None:
        parsed = _parse(head_task_id='orphan-1')

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False


class TestExternalKeys:
    def test_no_project_reads_every_qualified_key_as_external(self) -> None:
        parsed = _parse(
            children={'reify:12': {'action': 'repoint', 'onto': [30]}}, project_id=None
        )

        assert isinstance(parsed, AbandonDispositions)
        assert list(parsed.children) == [ExternalChild(project_id='reify', task_id=12)]
        assert isinstance(parsed.children[ExternalChild('reify', 12)], RepointDisposition)

    def test_an_external_key_still_admits_only_repoint(self) -> None:
        refusal = _refusal(_parse(children={'reify:12': {'action': 'keep'}}, project_id=None))

        assert refusal['reason_code'] == CancelChildrenInvalidReason.EXTERNAL_NOT_REPOINT.value

    def test_a_key_qualified_by_the_own_project_is_refused(self) -> None:
        refusal = _refusal(
            _parse(children={'dark_factory:12': {'action': 'keep'}}, project_id='dark_factory')
        )

        assert refusal['reason_code'] == CancelChildrenInvalidReason.INVALID_CHILD_KEY.value
