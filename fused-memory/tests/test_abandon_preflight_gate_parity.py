"""The abandon pre-flight and the cancel gate refuse an undispositioned family with one payload.

escalation/src/escalation/abandon_children.py::preflight_verdict judges a family's
get_cancel_children view before resolve_issue writes anything; the gate
(fused-memory/src/fused_memory/middleware/cancel_children_gate.py) judges the same cancel when
the harness writes it. plans/cancel-with-children-prd.md §4.12 has both enforcement points
agree, so the refusal a human or the steward reads must not depend on which one refused.
Both run here over one real store; the pre-flight reads the view the tool serves.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory
from escalation.abandon_children import (
    AbandonDispositions,
    Refused,
    parse_abandon_dispositions,
    preflight_verdict,
)
from shared.cancel_dispositions import CancelChildrenView

pytestmark = pytest.mark.medium


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


async def _preflight_refusal(
    stack: Stack, parent: str, children: dict[str, Any],
) -> dict[str, Any]:
    view = CancelChildrenView.model_validate(await stack.call('get_cancel_children', id=parent))
    dispositions = parse_abandon_dispositions(
        children=children or None,
        superseded_by=None,
        action='abandon',
        head_task_id=parent,
        project_id=stack.project_id,
    )
    assert isinstance(dispositions, AbandonDispositions), dispositions
    verdict = preflight_verdict(
        {int(parent): view},
        head=int(parent),
        cascade=frozenset({int(parent)}),
        dispositions=dispositions,
    )
    assert isinstance(verdict, Refused), verdict
    return dict(verdict.payload)


@pytest.mark.asyncio
@pytest.mark.parametrize('keeps_spawned', [False, True], ids=['bare', 'partial_map'])
async def test_both_enforcement_points_return_the_same_undispositioned_refusal(
    build_stack: StackBuilder, keeps_spawned: bool,
) -> None:
    stack = await build_stack()
    parent = await stack.seed('pending', 'P')
    spawned = await stack.seed('pending', 'C1', {'spawned_from': int(parent)})
    await stack.seed('pending', 'C2', dependencies=[parent])
    await stack.seed('done', 'C3', dependencies=[parent])
    children = {spawned: {'action': 'keep'}} if keeps_spawned else {}

    preflight = await _preflight_refusal(stack, parent, children)
    gate = await stack.call(
        'set_task_status', id=parent, status='cancelled',
        **({'children': children} if children else {}),
    )

    assert preflight['error'] == 'cancel_children_undispositioned'
    assert preflight == gate
