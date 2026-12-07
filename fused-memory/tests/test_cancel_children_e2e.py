"""The cancel-children gate and its backstop under production wiring (task 8147, ζ).

Rows of plans/cancel-with-children-prd.md §6 run integrated. server/main.py wires the
TargetedReconciler into the TaskInterceptor and the interceptor back into the reconciler, so a
cancel's own post-write reconcile runs the backstop sweep and the sweep's late moot re-enters
the gate. Every stack here is built that way (StackFactory's ``backstop=True``), every act goes
through the MCP tool, and nothing is reconciled by hand. Orchestrator liveness is a real
orchestrator.lock naming this process.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import (
    ScriptedBackend,
    Stack,
    StackBuilder,
    StackFactory,
    scripted,
)
from escalation.models import Escalation
from reconciliation.orchestrator_lock_fixtures import write_orchestrator_lock
from shared.cancel_dispositions import (
    CancelDispositionEntryVariant,
    ChildRow,
    DispositionSource,
    InvalidEntries,
    MootEntry,
    RepointEntry,
    parse_entries,
)

from fused_memory.config.reload import apply_reload
from fused_memory.config.schema import FusedMemoryConfig

pytestmark = pytest.mark.medium

_CANCELLER = 'canceller-agent'
_RUN_PAGE = 100


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """StackFactory.build; every stack built is closed at teardown."""
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


def _orchestrator_live(stack: Stack) -> None:
    write_orchestrator_lock(
        Path(stack.root), f'PID {os.getpid()} started 2026-12-07T00:00:00+00:00',
    )


async def _cancel(stack: Stack, task_id: str, **args: Any) -> dict[str, Any]:
    return await stack.call('set_task_status', id=task_id, status='cancelled', **args)


def _entries(task: dict[str, Any]) -> tuple[CancelDispositionEntryVariant, ...]:
    parsed = parse_entries((task.get('metadata') or {}).get('cancel_dispositions'))
    assert not isinstance(parsed, InvalidEntries), parsed
    return parsed


def _only_entry(task: dict[str, Any]) -> CancelDispositionEntryVariant:
    [entry] = _entries(task)
    return entry


def _rows(record: Escalation) -> list[ChildRow]:
    return [ChildRow.model_validate(row) for row in record.cancel_children or []]


async def _runs(stack: Stack) -> list[str]:
    """The trigger_reason of every reconcile run the stack's reconciler recorded."""
    assert stack.reconciler is not None
    runs = await stack.reconciler.journal.get_recent_runs(stack.project_id, limit=_RUN_PAGE)
    return [run.trigger_reason for run in runs]


async def _run_details(stack: Stack) -> list[dict[str, Any]]:
    """The detail of every action row of every reconcile run, with its operation."""
    assert stack.reconciler is not None
    journal = stack.reconciler.journal
    return [
        {**row['detail'], 'operation': row['operation']}
        for run in await journal.get_recent_runs(stack.project_id, limit=_RUN_PAGE)
        for row in await journal.get_run_actions(run.id)
    ]


# Rows 2, 15 and 32: a compliant map through the tool, then the cancel's own reconcile.


@pytest.mark.asyncio
async def test_a_compliant_cancel_through_the_tool_leaves_nothing_for_the_backstop(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backstop=True)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    keep = await stack.seed('pending', 'C_keep', dependencies=[parent])
    repoint = await stack.seed('pending', 'C_rep', {'spawned_from': int(parent)})
    moot = await stack.seed('pending', 'C_moot', {'spawned_from': parent})
    fold = await stack.seed('pending', 'C_fold', {'spawned_from': parent})

    result = await _cancel(
        stack, parent,
        children={
            keep: {'action': 'keep'},
            repoint: {'action': 'repoint', 'onto': [int(superseder)]},
            moot: {'action': 'moot'},
            fold: {'action': 'fold', 'into': int(superseder)},
        },
        superseded_by=[int(superseder)],
        agent_id=_CANCELLER,
    )
    await stack.settle()

    assert 'error' not in result, result
    cancelled = await stack.read(parent)
    assert cancelled['status'] == 'cancelled'
    assert cancelled['metadata']['superseded_by'] == [int(superseder)]
    assert sorted(row['child'] for row in result['executed']) == sorted([keep, repoint, moot, fold])
    parent_ref = stack.ref(parent)
    for child, action in ((moot, 'moot'), (fold, 'fold')):
        gone = await stack.read(child)
        assert gone['status'] == 'cancelled', child
        assert (_only_entry(gone).action, _only_entry(gone).parent) == (action, parent_ref)
    edges = await stack.backend.get_dependency_edges(stack.root)
    assert edges[int(repoint)] == [int(superseder)]
    repointed = _only_entry(await stack.read(repoint))
    assert isinstance(repointed, RepointEntry)
    assert (repointed.parent, repointed.onto) == (parent_ref, (int(superseder),))
    kept = await stack.read(keep)
    assert kept['status'] == 'pending'
    assert int(parent) in edges[int(keep)]
    assert (_only_entry(kept).action, _only_entry(kept).parent) == ('keep', parent_ref)

    details = await _run_details(stack)
    assert sorted(
        (detail['type'], detail['task_id'], detail['action'])
        for detail in details
        if detail['operation'] == 'cancel_backstop' and detail.get('parent_id') == parent
    ) == sorted([
        ('descendant_skipped_dispositioned', keep, 'keep'),
        ('descendant_skipped_dispositioned', repoint, 'repoint'),
    ])
    reconciled = await _runs(stack)
    for child in (moot, fold):
        assert f'task_cancelled:{child}' in reconciled, reconciled
    assert [detail for detail in details if detail.get('parent_id') in {moot, fold}] == []
    assert stack.pending_escalations() == []


# Rows 1 and 27: a bare cancel under enforcement is refused, so there is nothing to sweep.


@pytest.mark.asyncio
async def test_a_bare_cancel_under_enforcement_is_refused_and_nothing_is_swept(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backstop=True)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(stack, parent, agent_id=_CANCELLER)
    await stack.settle()

    assert (result['success'], result['error']) == (False, 'cancel_children_undispositioned')
    assert result['undispositioned'] == [dependent]
    assert (await stack.read(parent))['status'] == 'pending'
    assert await _runs(stack) == []
    assert stack.pending_escalations() == []


# Row 35: a co-cancelled child whose own cancel does not land is named once, by the backstop.


@pytest.mark.asyncio
async def test_a_co_cancelled_child_whose_cancel_is_lost_is_one_residue_record(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(backstop=True, backend_factory=ScriptedBackend)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', dependencies=[parent])
    scripted(stack).lose_status_for = {child}

    await _cancel(stack, f'{parent},{child}', agent_id=_CANCELLER)
    await stack.settle()

    assert (await stack.read(parent))['status'] == 'cancelled'
    live = await stack.read(child)
    assert live['status'] == 'pending'
    assert (_only_entry(live).action, _only_entry(live).parent) == (
        'co_cancelled', stack.ref(parent),
    )
    [record] = stack.pending_escalations()
    assert record.task_id == parent
    [row] = _rows(record)
    assert row.existing_disposition is not None
    assert (str(row.id), row.existing_disposition.action) == (child, 'co_cancelled')


# Rows 31 and 17 in observe mode.


@pytest.mark.asyncio
async def test_observe_mode_hands_an_undispositioned_cancel_to_the_backstop(
    build_stack: StackBuilder,
) -> None:
    """Observe mode lets the bare cancel through and the backstop settles its family.

    Task 8148 (η) deletes the observe branch, and this test with it."""
    stack = await build_stack(enforce=False, backstop=True)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    review = await stack.seed('pending', 'C_review', {
        'spawned_from': parent, 'escalation_id': 'esc-1-1', 'files': ['gone/never.py'],
    })
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(stack, parent, agent_id=_CANCELLER)
    await stack.settle()

    assert 'error' not in result, result
    assert (await stack.read(parent))['status'] == 'cancelled'
    [would_refuse] = await stack.journal_rows('cancel_children_would_refuse')
    payload = json.loads(would_refuse['params'])
    assert sorted(payload['undispositioned']) == sorted([review, dependent])
    mooted = await stack.read(review)
    assert mooted['status'] == 'cancelled'
    moot = _only_entry(mooted)
    assert isinstance(moot, MootEntry)
    assert (moot.parent, moot.source) == (stack.ref(parent), DispositionSource.BACKSTOP)
    [record] = stack.pending_escalations()
    assert record.task_id == parent
    assert [str(row.id) for row in _rows(record)] == [dependent]


# Row 27 after the flip: the shipped config, reloaded into a server still in observe mode.


@pytest.mark.asyncio
async def test_reloading_the_shipped_config_enforces_the_gate(build_stack: StackBuilder) -> None:
    """An operator's reload_config turns a running observe-mode server into an enforcing one.

    ``FusedMemoryConfig()`` re-reads the tracked fused-memory/config/config.yaml, which
    tests/conftest.py pins CONFIG_PATH at: the file reload_config re-reads."""
    stack = await build_stack(enforce=False, backstop=True)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])

    report = apply_reload(stack.config, FusedMemoryConfig())
    result = await _cancel(stack, parent, agent_id=_CANCELLER)
    await stack.settle()

    assert report['applied'] == {'cancel_children.enforce': {'old': False, 'new': True}}
    assert (result['success'], result['error']) == (False, 'cancel_children_undispositioned')
    assert result['undispositioned'] == [dependent]
    assert (await stack.read(parent))['status'] == 'pending'
    assert await stack.journal_rows('cancel_children_would_refuse') == []
