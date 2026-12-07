"""skills/cancel-with-children/SKILL.md step 5's L2 abandon example runs as written, end to end.

Task 13031, INV-10 tier 1 (docs/legibility/design-invariants.md). The example is sent
through a fastmcp Client to a real escalation server whose harness is a real Harness
(orchestrator/tests/_abandon_rig.py). Only escalation_id is substituted, and the fixture
family comes from the example's own ids.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest
from _abandon_rig import AbandonRig, ViewAnswer, build_abandon_harness, wire_abandon_rig
from _orch_helpers import wait_responsive
from escalation.abandon_children import (
    AbandonDispositions,
    UnverifiedCause,
    ViewUnavailable,
    parse_abandon_dispositions,
)
from escalation.models import Escalation
from shared.cancel_dispositions import CancelChildrenRefusalCode
from shared.task_statuses import TaskStatus
from shared.testing_cancel_children import PROJECT, child_row, family_view
from shared.testing_skill_fences import FencedBlock, fenced_blocks

from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

SKILL = Path(__file__).resolve().parents[2] / 'skills' / 'cancel-with-children' / 'SKILL.md'
_CALL_NAME = 'mcp__escalation__resolve_issue'
P = 7700


def _is_abandon_call(block: FencedBlock) -> bool:
    try:
        tree = ast.parse(block.source(), mode='eval')
    except SyntaxError:
        return False
    call = tree.body
    return (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == _CALL_NAME
        and any(
            keyword.arg == 'action'
            and isinstance(keyword.value, ast.Constant)
            and keyword.value.value == 'abandon'
            for keyword in call.keywords
        )
    )


def _example() -> dict[str, Any]:
    """The one fenced abandon example's literal keyword arguments."""
    blocks = [block for block in fenced_blocks(SKILL) if _is_abandon_call(block)]
    assert len(blocks) == 1, (
        f'{SKILL.name}: expected one fenced {_CALL_NAME}(action="abandon") example, found {len(blocks)} '
        f'at lines {[block.first_body_line for block in blocks]}'
    )
    [block] = blocks
    where = f'{block.heading} (SKILL.md line {block.first_body_line})'
    call = ast.parse(block.source(), mode='eval').body
    assert isinstance(call, ast.Call)
    assert not call.args, f'{where}: positional arguments; every argument must be a keyword'
    kwargs: dict[str, Any] = {}
    for keyword in call.keywords:
        assert keyword.arg is not None, f'{where}: a **mapping splat; every argument must be a literal keyword'
        ellipses = [n for n in ast.walk(keyword.value) if isinstance(n, ast.Constant) and n.value is Ellipsis]
        assert not ellipses, f'{where}: {keyword.arg}= contains a bare ... (an Ellipsis, not a placeholder string)'
        try:
            kwargs[keyword.arg] = ast.literal_eval(keyword.value)
        except ValueError as exc:
            raise AssertionError(f'{where}: {keyword.arg}= is not a literal: {exc}') from exc
    return kwargs


def _named_ids(example: dict[str, Any]) -> set[int]:
    """Every task id the example names: children keys, superseders, repoint and fold targets."""
    ids = {int(key) for key in example.get('children', {})}
    ids |= set(example.get('superseded_by', []))
    for entry in example.get('children', {}).values():
        ids |= set(entry.get('onto', []))
        if 'into' in entry:
            ids.add(int(entry['into']))
    return ids


def _child_rows(example: dict[str, Any]) -> list:
    return [child_row(int(key)) for key in example['children']]


def _normalised_children(example: dict[str, Any]) -> dict[str, dict[str, Any]] | None:
    parsed = parse_abandon_dispositions(
        children=example['children'],
        superseded_by=example['superseded_by'],
        action='abandon',
        head_task_id=str(P),
        project_id=PROJECT,
    )
    assert isinstance(parsed, AbandonDispositions), parsed
    return parsed.children_json()


@pytest.fixture
def harness(mock_orch_config) -> Harness:
    return build_abandon_harness(mock_orch_config)


async def _run(
    harness: Harness, tmp_path: Path, view: ViewAnswer, example: dict[str, Any],
) -> tuple[AbandonRig, Escalation, dict[str, Any]]:
    """Seed an L1 member and an L2 head over it on P, then send the example for the head."""
    assert P not in _named_ids(example), f'P={P} collides with an id the example names'
    rig = wire_abandon_rig(harness, tmp_path, {P: view})
    member = rig.submit(P, level=1)
    head = rig.submit(P, level=2, members=[member.id])
    arguments = {key: value for key, value in example.items() if key != 'escalation_id'}
    result = await rig.resolve(head.id, **arguments)
    return rig, head, result


@pytest.mark.asyncio
async def test_the_example_is_accepted_and_every_argument_lands(harness, tmp_path):
    example = _example()

    rig, head, result = await _run(harness, tmp_path, family_view(P, *_child_rows(example)), example)

    assert 'error' not in result, result
    assert 'code' not in result, result
    assert rig.status(head.id) == 'dismissed'
    record = rig.queue.get(head.id)
    assert record is not None
    children = _normalised_children(example)
    round_trips = {
        'resolution': (record.resolution, example.get('resolution')),
        'action': (record.resolution_action, example.get('action')),
        'resolution_class': (record.resolution_class, example.get('resolution_class')),
        'ruled_by_human': (record.ruled_by_human, example.get('ruled_by_human')),
        'superseded_by': (record.superseded_by, example.get('superseded_by')),
        'children': (record.children, children),
    }
    for keyword in example:
        if keyword == 'escalation_id':
            continue
        assert keyword in round_trips, f'example keyword {keyword}= has no round-trip check'
        archived, expected = round_trips[keyword]
        assert archived == expected, f'{keyword}: archived {archived!r}, example {expected!r}'

    await wait_responsive(rig.written.wait(), label="the example abandon's cancel")
    rig.set_task_status.assert_awaited_once_with(
        str(P), 'cancelled', children=children, superseded_by=example['superseded_by'],
    )


@pytest.mark.asyncio
async def test_the_example_on_an_already_cancelled_task_is_refused_parent_terminal(harness, tmp_path):
    example = _example()
    view = family_view(P, *_child_rows(example), status=TaskStatus.CANCELLED)

    rig, head, result = await _run(harness, tmp_path, view, example)

    assert result['code'] == CancelChildrenRefusalCode.PARENT_TERMINAL.value, result
    assert rig.status(head.id) == 'pending'
    rig.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_example_with_unreadable_children_is_refused_unverified(harness, tmp_path):
    example = _example()

    rig, head, result = await _run(harness, tmp_path, ViewUnavailable(P, 'fused-memory down'), example)

    assert result['code'] == CancelChildrenRefusalCode.UNVERIFIED.value, result
    assert result['cause'] == UnverifiedCause.VIEW_UNAVAILABLE.value
    assert rig.status(head.id) == 'pending'
    rig.set_task_status.assert_not_awaited()
