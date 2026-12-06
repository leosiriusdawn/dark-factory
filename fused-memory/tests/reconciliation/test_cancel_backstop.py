"""Rows 15-19, 32 and 35 of plans/cancel-with-children-prd.md §6: the backstop sweep a cancelled
parent's targeted reconciliation runs (task 8144).

Set-up drives the real stack _fm_cancel_children_stack builds, a bypassed cancel writes its
store directly, and the sweep runs through TargetedReconciler.reconcile_task. Orchestrator
liveness is a real orchestrator.lock under the stack root naming this process, absent for a
dead orchestrator; nothing private is patched.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import AsyncIterator, Collection
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import (
    CHECKOUT_FILE,
    ScriptedBackend,
    Stack,
    StackBuilder,
    StackFactory,
    canceller_entry,
    scripted,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cancel_dispositions import (
    CancelDispositionEntryVariant,
    ChildRow,
    DispositionSource,
    InvalidEntries,
    MootEntry,
    parse_entries,
)
from shared.project_layout import escalation_queue_dir

from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.reconciliation.reconciler_escalation import EscalationQueueFactory
from fused_memory.reconciliation.targeted import TargetedReconciler
from reconciliation.escalation_queue_fixtures import (
    assert_store_io_off_the_loop,
    raising_escalation_queue_factory,
    thread_recording_factory,
)
from reconciliation.orchestrator_lock_fixtures import write_orchestrator_lock

pytestmark = pytest.mark.medium

_CANCELLER = 'canceller-agent'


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
        Path(stack.root), f'PID {os.getpid()} started 2026-12-05T00:00:00+00:00',
    )


async def _sweeping_reconciler(
    stack: Stack,
    tmp_path: Path,
    *,
    escalation_queue_factory: EscalationQueueFactory = EscalationQueue,
) -> TargetedReconciler:
    journal = ReconciliationJournal(tmp_path / f'recon-{stack.project_id}-{id(stack)}')
    await journal.initialize()
    reconciler = TargetedReconciler(
        AsyncMock(), stack.backend, journal, stack.config, event_buffer=stack.event_buffer,
        escalation_queue_factory=escalation_queue_factory, usage_gate=None,
    )
    reconciler.task_interceptor = stack.interceptor
    return reconciler


async def _reconcile_cancel(
    reconciler: TargetedReconciler,
    stack: Stack,
    task_id: str,
    cancel_cause: CancelDispositionEntryVariant | None = None,
) -> dict[str, Any]:
    return await reconciler.reconcile_task(
        task_id=task_id,
        transition='cancelled',
        project_id=stack.project_id,
        task_before=await stack.read(task_id),
        project_root=stack.root,
        cancel_cause=cancel_cause,
    )


def _sweep_actions(result: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        action for action in result['actions']
        if str(action.get('type', '')).startswith('descendant_')
    ]


def _of_type(result: dict[str, Any], action_type: str) -> list[dict[str, Any]]:
    return [action for action in result['actions'] if action.get('type') == action_type]


async def _run_rows(reconciler: TargetedReconciler, stack: Stack) -> list[dict[str, Any]]:
    """Every journal row of the one reconcile run."""
    runs = await reconciler.journal.get_recent_runs(stack.project_id, limit=5)
    assert len(runs) == 1, runs
    return await reconciler.journal.get_run_actions(runs[0].id)


async def _journal_details(
    reconciler: TargetedReconciler, stack: Stack, action_type: str, target: str, operation: str,
) -> list[dict[str, Any]]:
    """The details of the one reconcile run's journal rows for one (verb, target, operation)."""
    return [
        row['detail'] for row in await _run_rows(reconciler, stack)
        if (row['action_type'], row['target'], row['operation']) == (action_type, target, operation)
    ]


def _residue(stack: Stack) -> list[Escalation]:
    return EscalationQueue(escalation_queue_dir(stack.root)).get_pending()


def _rows(record: Escalation) -> list[ChildRow]:
    return [ChildRow.model_validate(row) for row in record.cancel_children or []]


async def _bypass_cancel(stack: Stack, parent: str, superseded_by: Collection[str] = ()) -> None:
    """Cancel *parent* straight in the store, as a writer that skips the gate would."""
    if superseded_by:
        await stack.backend.update_task(
            parent, stack.root,
            metadata=json.dumps({'superseded_by': [int(task) for task in superseded_by]}),
            metadata_mode='merge',
        )
    await stack.backend.set_task_status(parent, 'cancelled', stack.root)


async def _statuses(stack: Stack, *tasks: str) -> dict[str, str]:
    return {task: (await stack.read(task))['status'] for task in tasks}


def _only_entry(task: dict[str, Any]) -> CancelDispositionEntryVariant:
    parsed = parse_entries((task.get('metadata') or {}).get('cancel_dispositions'))
    assert not isinstance(parsed, InvalidEntries), parsed
    [entry] = parsed
    return entry


# Row 15: a cancel that dispositioned every child leaves nothing for the backstop.


@pytest.mark.asyncio
async def test_a_compliant_cancel_files_no_residue(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    keep = await stack.seed('pending', 'C_keep', dependencies=[parent])
    repoint = await stack.seed('pending', 'C_rep', {'spawned_from': parent})
    moot = await stack.seed('pending', 'C_moot', {'spawned_from': parent})
    cancelled = await stack.interceptor.set_task_status(
        parent, 'cancelled', stack.root,
        children={
            keep: {'action': 'keep'},
            repoint: {'action': 'repoint', 'onto': [int(superseder)]},
            moot: {'action': 'moot'},
        },
        superseded_by=[int(superseder)],
        agent_id=_CANCELLER,
    )
    assert 'error' not in cancelled, cancelled
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    assert sorted(
        (action['type'], action['task_id'], action.get('action'))
        for action in _sweep_actions(result)
    ) == sorted([
        ('descendant_skipped_dispositioned', keep, 'keep'),
        ('descendant_skipped_dispositioned', repoint, 'repoint'),
    ])
    assert _residue(stack) == []


@pytest.mark.asyncio
async def test_a_superseder_and_a_task_already_depending_on_it_are_skipped(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S', {'spawned_from': parent})
    dependent = await stack.seed('pending', 'D', dependencies=[parent, superseder])
    await _bypass_cancel(stack, parent, superseded_by=[superseder])
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    expected = sorted([
        ('descendant_skipped_superseder', superseder),
        ('descendant_skipped_already_repointed', dependent),
    ])
    assert sorted(
        (action['type'], action['task_id']) for action in _sweep_actions(result)
    ) == expected
    skips = await _journal_details(reconciler, stack, 'skip', 'taskmaster', 'cancel_backstop')
    assert sorted((skip['type'], skip['task_id']) for skip in skips) == expected
    assert _residue(stack) == []


# Rows 16 and 18: a bypassed cancel's live children are named in ONE record on the parent.


@pytest.mark.asyncio
async def test_a_bypassed_cancel_files_one_residue_record(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    spawned = await stack.seed('pending', 'C1', {'spawned_from': parent})
    dependent = await stack.seed('pending', 'C2', dependencies=[parent])
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    [record] = _residue(stack)
    assert (record.task_id, record.level, record.severity, record.category, record.agent_role) == (
        parent, 1, 'blocking', 'scope_violation', 'reconciler',
    )
    assert record.suggested_action == f'/cancel-with-children {parent} --late'
    assert {str(row.id) for row in _rows(record)} == {spawned, dependent}
    assert [entry['ref'] for entry in record.evidence] == [
        f'task:{stack.project_id}:{task}' for task in (spawned, dependent)
    ]
    [escalated] = _sweep_actions(result)
    assert escalated['type'] == 'descendant_escalated'
    assert (escalated['task_ids'], escalated['escalation_id']) == ([spawned, dependent], record.id)
    [filed] = await _journal_details(reconciler, stack, 'write', 'escalation', 'submit')
    assert filed['type'] == 'descendant_escalated'
    assert (filed['parent_id'], filed['task_ids'], filed['escalation_id']) == (
        parent, [spawned, dependent], record.id,
    )
    assert await _statuses(stack, spawned, dependent) == {spawned: 'pending', dependent: 'pending'}


@pytest.mark.asyncio
async def test_an_int_spawned_from_child_is_enumerated(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', {'spawned_from': int(parent)})
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    await _reconcile_cancel(reconciler, stack, parent)

    [record] = _residue(stack)
    assert [str(row.id) for row in _rows(record)] == [child]


# Row 17: a review follow-up with nothing of its scope on main is mooted late, by the backstop.

_BACKSTOP = 'reconciliation-sweep'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'files', [['gone/never.py'], None], ids=['declared-files-absent', 'no-declared-files'],
)
async def test_a_review_followup_with_nothing_on_main_is_mooted_late(
    build_stack: StackBuilder, tmp_path: Path, files: list[str] | None,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    metadata: dict[str, Any] = {'spawned_from': parent, 'escalation_id': 'esc-P-1'}
    if files is not None:
        metadata['files'] = files
    child = await stack.seed('pending', 'C1', metadata)
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    mooted = await stack.read(child)
    assert mooted['status'] == 'cancelled'
    entry = _only_entry(mooted)
    assert isinstance(entry, MootEntry)
    assert (entry.parent, entry.source, entry.stamped_by) == (
        stack.ref(parent), DispositionSource.BACKSTOP, _BACKSTOP,
    )
    [cancelled] = _sweep_actions(result)
    assert (cancelled['type'], cancelled['task_id']) == ('descendant_cancelled', child)
    [written] = await _journal_details(reconciler, stack, 'write', 'taskmaster', 'set_task_status')
    assert (written['type'], written['task_id']) == ('descendant_cancelled', child)
    assert _residue(stack) == []
    assert all('reopen_reason' not in action for action in result['actions'])
    assert all('reopen_reason' not in row['detail'] for row in await _run_rows(reconciler, stack))
    assert 'reopen_reason' not in (mooted.get('metadata') or {})


@pytest.mark.asyncio
async def test_a_followup_with_scope_on_main_no_review_or_live_children_is_residue(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    on_main = await stack.seed('pending', 'C_main', {
        'spawned_from': parent, 'escalation_id': 'esc-P-1', 'files': [CHECKOUT_FILE],
    })
    unreviewed = await stack.seed('pending', 'C_plain', {
        'spawned_from': parent, 'files': ['gone/never.py'],
    })
    with_children = await stack.seed('pending', 'C_parent', {
        'spawned_from': parent, 'escalation_id': 'esc-P-2',
    })
    await stack.seed('pending', 'G', dependencies=[with_children])
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    assert _of_type(result, 'descendant_cancelled') == []
    assert set((await _statuses(stack, on_main, unreviewed, with_children)).values()) == {
        'pending',
    }
    [record] = _residue(stack)
    assert [str(row.id) for row in _rows(record)] == [on_main, unreviewed, with_children]


@pytest.mark.asyncio
async def test_a_moot_whose_late_cancel_does_not_land_is_residue(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack(backend_factory=ScriptedBackend)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', {'spawned_from': parent, 'escalation_id': 'esc-P-1'})
    scripted(stack).lose_status_for = {child}
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    assert (await stack.read(child))['status'] == 'pending'
    assert _of_type(result, 'descendant_cancelled') == []
    [record] = _residue(stack)
    assert [str(row.id) for row in _rows(record)] == [child]


# Row 19: with no live orchestrator, dependents are also blocked in-band; the record is filed.

_BLOCK_KEYS = ('parent_cancelled', 'needs_recheck_against_main', 'parent_cancelled_relation')


def _block_stamp(task: dict[str, Any]) -> dict[str, Any]:
    metadata = task.get('metadata') or {}
    return {key: metadata[key] for key in _BLOCK_KEYS if key in metadata}


@dataclass(frozen=True)
class DeadFamily:
    parent: str
    dependent: str
    both: str
    spawned: str


async def _dead_family(stack: Stack) -> DeadFamily:
    parent = await stack.seed('pending', 'P')
    return DeadFamily(
        parent=parent,
        dependent=await stack.seed('pending', 'C_dep', dependencies=[parent]),
        both=await stack.seed('pending', 'C_both', {'spawned_from': parent}, [parent]),
        spawned=await stack.seed('pending', 'C_spawn', {'spawned_from': parent}),
    )


@pytest.mark.asyncio
async def test_a_dead_orchestrator_blocks_dependents_and_still_files_the_record(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    family = await _dead_family(stack)
    await _bypass_cancel(stack, family.parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, family.parent)

    assert await _statuses(stack, family.dependent, family.both, family.spawned) == {
        family.dependent: 'blocked', family.both: 'blocked', family.spawned: 'pending',
    }
    assert _block_stamp(await stack.read(family.dependent)) == {
        'parent_cancelled': family.parent,
        'needs_recheck_against_main': True,
        'parent_cancelled_relation': 'dependent',
    }
    assert _block_stamp(await stack.read(family.both))['parent_cancelled_relation'] == 'both'
    assert _block_stamp(await stack.read(family.spawned)) == {}
    [record] = _residue(stack)
    assert [str(row.id) for row in _rows(record)] == [
        family.dependent, family.both, family.spawned,
    ]
    blocked = _of_type(result, 'descendant_blocked')
    assert [action['task_id'] for action in blocked] == [family.dependent, family.both]
    assert all('metadata_stamp' not in action for action in blocked)
    for operation, row_type in (
        ('set_task_status', 'descendant_blocked'), ('update_task', 'block_metadata_stamp'),
    ):
        written = await _journal_details(reconciler, stack, 'write', 'taskmaster', operation)
        assert [(row['type'], row['task_id']) for row in written] == [
            (row_type, family.dependent), (row_type, family.both),
        ]


@pytest.mark.asyncio
async def test_a_block_whose_status_write_does_not_land_leaves_the_child_unstamped(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack(backend_factory=ScriptedBackend)
    family = await _dead_family(stack)
    scripted(stack).lose_status_for = {family.dependent}
    await _bypass_cancel(stack, family.parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, family.parent)

    refused = await stack.read(family.dependent)
    assert (refused['status'], _block_stamp(refused)) == ('pending', {})
    assert [action['task_id'] for action in _of_type(result, 'descendant_blocked')] == [family.both]
    [skipped] = await _journal_details(reconciler, stack, 'skip', 'taskmaster', 'set_task_status')
    assert (skipped['type'], skipped['task_id']) == ('descendant_blocked', family.dependent)
    assert skipped['error']
    assert len(_residue(stack)) == 1


@pytest.mark.asyncio
async def test_a_failed_block_stamp_keeps_the_status_flip_and_says_so(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack(backend_factory=ScriptedBackend)
    family = await _dead_family(stack)
    scripted(stack).fail_update_for = {family.dependent}
    await _bypass_cancel(stack, family.parent)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, family.parent)

    unstamped = await stack.read(family.dependent)
    assert (unstamped['status'], _block_stamp(unstamped)) == ('blocked', {})
    by_task = {action['task_id']: action for action in _of_type(result, 'descendant_blocked')}
    assert by_task[family.dependent]['metadata_stamp'] == 'failed'
    assert 'metadata_stamp' not in by_task[family.both]
    [skipped] = await _journal_details(reconciler, stack, 'skip', 'taskmaster', 'update_task')
    assert (skipped['type'], skipped['task_id']) == ('block_metadata_stamp', family.dependent)
    assert 'injected update_task failure' in skipped['error']


# Row 35: a co_cancelled child whose own cancel did not land is residue, and says so.


@pytest.mark.asyncio
async def test_a_co_cancelled_child_whose_cancel_failed_is_residue(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack(backend_factory=ScriptedBackend)
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', dependencies=[parent])
    scripted(stack).lose_status_for = {child}
    await stack.interceptor.set_task_status(
        f'{parent},{child}', 'cancelled', stack.root, agent_id=_CANCELLER,
    )
    assert await _statuses(stack, parent, child) == {parent: 'cancelled', child: 'pending'}
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(reconciler, stack, parent)

    [record] = _residue(stack)
    [row] = _rows(record)
    assert row.existing_disposition is not None
    assert (str(row.id), row.existing_disposition.action) == (child, 'co_cancelled')
    [escalated] = _of_type(result, 'descendant_escalated')
    assert escalated['co_cancel_failed'] == [child]
    [filed] = await _journal_details(reconciler, stack, 'write', 'escalation', 'submit')
    assert filed['co_cancel_failed'] == [child]


# Row 32: a child the gate itself cancelled by fold or moot is not swept again.


async def _cancelled_child_with_a_live_grandchild(stack: Stack) -> tuple[str, str, str, str]:
    parent = await stack.seed('cancelled', 'P')
    superseder = await stack.seed('pending', 'S')
    child = await stack.seed('cancelled', 'C', dependencies=[parent])
    grandchild = await stack.seed('pending', 'D', dependencies=[child])
    return parent, superseder, child, grandchild


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['moot', 'fold'])
async def test_a_fold_or_moot_cause_does_not_re_enter_the_sweep(
    build_stack: StackBuilder, tmp_path: Path, action: str,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent, superseder, child, grandchild = await _cancelled_child_with_a_live_grandchild(stack)
    disposition = {'action': 'fold', 'into': int(superseder)} if action == 'fold' else {
        'action': 'moot',
    }
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    result = await _reconcile_cancel(
        reconciler, stack, child, canceller_entry(disposition, stack.ref(parent)),
    )

    assert _sweep_actions(result) == []
    assert _residue(stack) == []
    assert (await stack.read(grandchild))['status'] == 'pending'


@pytest.mark.asyncio
@pytest.mark.parametrize('cause', [None, 'keep'])
async def test_any_other_cause_sweeps_the_cancelled_child(
    build_stack: StackBuilder, tmp_path: Path, cause: str | None,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent, _, child, grandchild = await _cancelled_child_with_a_live_grandchild(stack)
    reconciler = await _sweeping_reconciler(stack, tmp_path)

    await _reconcile_cancel(
        reconciler, stack, child,
        None if cause is None else canceller_entry({'action': cause}, stack.ref(parent)),
    )

    [record] = _residue(stack)
    assert record.task_id == child
    assert [str(row.id) for row in _rows(record)] == [grandchild]


# Failure containment and INV-8.


@pytest.mark.asyncio
async def test_a_failed_filing_is_journalled_and_contained(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C', dependencies=[parent])
    await _bypass_cancel(stack, parent)
    reconciler = await _sweeping_reconciler(
        stack, tmp_path, escalation_queue_factory=raising_escalation_queue_factory('submit'),
    )

    result = await _reconcile_cancel(reconciler, stack, parent)

    assert 'error' not in result, result
    assert _of_type(result, 'descendant_escalated') == []
    assert _residue(stack) == []
    [skipped] = await _journal_details(reconciler, stack, 'skip', 'escalation', 'submit')
    assert (skipped['type'], skipped['task_ids']) == ('descendant_escalated', [child])
    assert 'disk full' in skipped['error']


@pytest.mark.asyncio
async def test_the_residue_record_is_filed_off_the_event_loop(
    build_stack: StackBuilder, tmp_path: Path,
) -> None:
    stack = await build_stack()
    _orchestrator_live(stack)
    parent = await stack.seed('pending', 'P')
    await stack.seed('pending', 'C', dependencies=[parent])
    await _bypass_cancel(stack, parent)
    threads: list[int] = []
    reconciler = await _sweeping_reconciler(
        stack, tmp_path, escalation_queue_factory=thread_recording_factory(threads),
    )
    loop_thread = threading.get_ident()

    await _reconcile_cancel(reconciler, stack, parent)

    assert_store_io_off_the_loop(threads, loop_thread)
    assert len(_residue(stack)) == 1
