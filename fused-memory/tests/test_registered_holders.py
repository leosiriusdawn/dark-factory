"""Holder tasks as a class: every registered holder gets the follow-up holder's protection (task 11766).

A holder is a task whose metadata carries a registered marker. ``followup_holder`` is built in;
others are registered in fused-memory config ``holders.markers``. See docs/task-authoring.md §3.4.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _submit_stack import Stack, built_stack
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from pydantic import ValidationError
from shared.followup_hold_records import FOLLOWUP_HOLDER_METADATA_KEY

from fused_memory.config.holders import HoldersConfig
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.middleware.curator_types import PreparedCandidate
from fused_memory.middleware.followup_hold import (
    HolderProtectedError,
    HolderProtection,
    HolderVerdict,
    holder_marker,
    holder_status_verdict,
    holder_update_verdict,
    protected_status,
    protected_update,
    registered_markers,
)
from fused_memory.models.reconciliation import EventType

pytestmark = pytest.mark.medium

_OLD_CORE = 'old_core_holder'
_OLD_CORE_MARKER = {'project_id': 'reify', 'decided_by': 'Leo', 'decided_at': '2026-11-24'}
_WATCH = 'The old evaluation core holder never dispatches.'
_STORED_HOLDER: dict[str, Any] = {
    _OLD_CORE: _OLD_CORE_MARKER, 'deferred_watch': _WATCH, 'task_kind': 'deterministic',
}
_FOLLOWUP_MARKER = {'project_id': 'dark_factory', 'minted_at': '2026-11-08T00:00:00+00:00'}
M = registered_markers([_OLD_CORE])
_HOLDER_ROW = {'id': 9, 'status': 'pending', 'metadata': _STORED_HOLDER}


def test_the_follow_up_marker_is_always_registered() -> None:
    assert registered_markers([]) == {FOLLOWUP_HOLDER_METADATA_KEY}
    assert registered_markers([_OLD_CORE]) == {FOLLOWUP_HOLDER_METADATA_KEY, _OLD_CORE}


@pytest.mark.parametrize('metadata', [_STORED_HOLDER, json.dumps(_STORED_HOLDER)], ids=['dict', 'json-string'])
def test_a_registered_marker_names_the_holder_kind(metadata: Any) -> None:
    assert holder_marker(metadata, M) == _OLD_CORE


def test_the_follow_up_marker_names_the_follow_up_kind() -> None:
    assert holder_marker({FOLLOWUP_HOLDER_METADATA_KEY: _FOLLOWUP_MARKER}, M) == FOLLOWUP_HOLDER_METADATA_KEY


@pytest.mark.parametrize(('metadata', 'markers'), [
    (_STORED_HOLDER, registered_markers([])),
    ({_OLD_CORE: None, 'deferred_watch': _WATCH}, M),
    ({'files': ['a.py']}, M),
    (None, M),
], ids=['marker-not-registered', 'marker-null', 'plain-metadata', 'metadata-none'])
def test_a_row_without_a_registered_marker_names_no_kind(metadata: Any, markers: frozenset[str]) -> None:
    assert holder_marker(metadata, markers) is None


@pytest.mark.parametrize('status', ['done', 'cancelled', 'deferred'])
def test_a_registered_holder_refuses_a_protected_status(status: str) -> None:
    assert protected_status(_HOLDER_ROW, status, release_holder=False, markers=M) is HolderProtection.STATUS


@pytest.mark.parametrize('status', ['done', 'cancelled', 'deferred'])
def test_an_explicit_release_lifts_a_registered_holders_protection(status: str) -> None:
    assert protected_status(_HOLDER_ROW, status, release_holder=True, markers=M) is None


@pytest.mark.parametrize('status', ['pending', 'in-progress'])
def test_a_registered_holders_unprotected_status_is_not_judged(status: str) -> None:
    assert protected_status(_HOLDER_ROW, status, release_holder=False, markers=M) is None


@pytest.mark.parametrize('status', ['done', 'cancelled', 'deferred'])
def test_an_unregistered_marker_is_not_protected(status: str) -> None:
    assert protected_status(_HOLDER_ROW, status, release_holder=False, markers=registered_markers([])) is None


@pytest.mark.parametrize(('payload', 'replace', 'expected'), [
    ({'deferred_watch': None}, False, 'DEFERRED_WATCH'),
    ({'trigger_met': True}, False, 'TRIGGER_MET'),
    ({_OLD_CORE: None}, False, 'MARKER'),
    ({key: value for key, value in _STORED_HOLDER.items() if key != _OLD_CORE}, True, 'MARKER'),
], ids=['merge-strips-watch', 'merge-sets-trigger-met', 'merge-strips-marker', 'replace-drops-marker'])
def test_an_update_that_would_ungate_a_registered_holder_is_refused(
    payload: Any, replace: bool, expected: str,
) -> None:
    assert protected_update(_STORED_HOLDER, payload, replace=replace, markers=M) is HolderProtection[expected]


def test_a_status_verdict_names_the_holders_marker() -> None:
    verdict = holder_status_verdict(_HOLDER_ROW, 'done', release_holder=False, markers=M)

    assert verdict == HolderVerdict(protection=HolderProtection.STATUS, marker=_OLD_CORE)


def test_an_update_verdict_on_a_row_carrying_both_markers_names_the_follow_up_kind() -> None:
    stored = {**_STORED_HOLDER, FOLLOWUP_HOLDER_METADATA_KEY: _FOLLOWUP_MARKER}

    verdict = holder_update_verdict(stored, {_OLD_CORE: None}, replace=False, markers=M)

    assert verdict == HolderVerdict(protection=HolderProtection.MARKER, marker=FOLLOWUP_HOLDER_METADATA_KEY)


@pytest.mark.parametrize(('payload', 'replace'), [
    ({'x_note': 'kept'}, False),
    ({**_STORED_HOLDER, 'x_note': 'kept'}, True),
], ids=['merge-unrelated', 'replace-echo-plus-x-key'])
def test_an_update_that_keeps_a_registered_holder_gated_is_allowed(payload: Any, replace: bool) -> None:
    assert protected_update(_STORED_HOLDER, payload, replace=replace, markers=M) is None


def test_the_general_refusal_names_the_marker() -> None:
    error = HolderProtectedError(
        holder_id='9', marker=_OLD_CORE, protection=HolderProtection.STATUS, attempted_status='done', held_count=3,
    )

    wire = error.to_error_dict()

    assert {key: wire[key] for key in wire if key != 'hint'} == {
        'success': False,
        'error': 'holder_protected',
        'error_type': 'HolderProtectedError',
        'holder_id': '9',
        'marker': _OLD_CORE,
        'protection': 'protected_status',
        'attempted_status': 'done',
        'held_count': 3,
    }
    assert 'release_holder=True' in wire['hint']
    assert error.event_payload() == {
        'holder_id': '9', 'marker': _OLD_CORE, 'attempted_status': 'done', 'protection': 'protected_status',
        'held_count': 3,
    }


def test_no_marker_is_registered_by_default() -> None:
    # The model default; FusedMemoryConfig() would read the deployed config.yaml, which registers one.
    assert HoldersConfig().markers == []
    assert HoldersConfig().path_holds == {}


def test_a_registered_marker_is_kept() -> None:
    config = FusedMemoryConfig.model_validate({'holders': {'markers': [_OLD_CORE]}})

    assert config.holders.markers == [_OLD_CORE]
    assert HoldersConfig(markers=[_OLD_CORE]).markers == [_OLD_CORE]


@pytest.mark.parametrize('marker', ['followup_hold', 'deferred_watch', 'trigger_met', '', 'bad key!'])
def test_a_reserved_or_malformed_marker_is_refused(marker: str) -> None:
    with pytest.raises(ValidationError) as caught:
        FusedMemoryConfig.model_validate({'holders': {'markers': [marker]}})

    assert repr(marker) in str(caught.value)


@pytest.mark.parametrize('marker', ['files', 'task_kind', 'prd_path', 'merge_retry_pending'], ids=[
    'typed-field', 'typed-field-task-kind', 'blessed-key', 'registered-submodel',
])
def test_a_known_task_metadata_key_is_refused_as_a_marker(marker: str) -> None:
    with pytest.raises(ValidationError) as caught:
        HoldersConfig(markers=[marker])

    assert repr(marker) in str(caught.value)
    assert 'known task-metadata key' in str(caught.value)


def test_listing_the_built_in_follow_up_marker_is_harmless() -> None:
    config = HoldersConfig(markers=[FOLLOWUP_HOLDER_METADATA_KEY, _OLD_CORE])

    assert registered_markers(config.markers) == {FOLLOWUP_HOLDER_METADATA_KEY, _OLD_CORE}


def test_an_unknown_holders_key_is_refused() -> None:
    with pytest.raises(ValidationError):
        FusedMemoryConfig.model_validate({'holders': {'marker': [_OLD_CORE]}})


# Through the real submit stack: a registered holder and the tasks held behind it by a bare edge.

_SEEDED_HOLDER: dict[str, Any] = {
    _OLD_CORE: _OLD_CORE_MARKER, 'task_kind': 'deterministic', 'always_escalates': True,
    'execution_class': 'decision', 'deferred_watch': 'never dispatches',
}


async def _seed_holder(stack: Stack, metadata: dict[str, Any] | None = None) -> str:
    return await stack.seed('Old evaluation core holder', _SEEDED_HOLDER if metadata is None else metadata)


async def _depend_on(stack: Stack, task_id: str, holder: str) -> None:
    added = await stack.call('add_dependency', id=task_id, depends_on=holder)
    assert 'error' not in added, added


@pytest_asyncio.fixture
async def stack(tmp_path: Path) -> AsyncIterator[Stack]:
    """The submit stack, built with ``old_core_holder`` registered, as the deployed config registers it."""
    async with built_stack(tmp_path, holders=HoldersConfig(markers=[_OLD_CORE])) as built:
        yield built


@pytest_asyncio.fixture
async def unregistered_stack(tmp_path: Path) -> AsyncIterator[Stack]:
    """The submit stack, built with no holder marker registered besides the built-in one."""
    async with built_stack(tmp_path, holders=HoldersConfig()) as built:
        yield built


async def _arrange_registered(stack: Stack) -> tuple[str, list[str]]:
    """A holder carrying ``old_core_holder`` and its two live dependents; a third dependent is cancelled."""
    holder = await _seed_holder(stack)
    held = [await stack.seed('Rework the engine', {}), await stack.seed('Port the evaluator', {})]
    dropped = await stack.seed('Retire the shim', {})
    for task_id in (*held, dropped):
        await _depend_on(stack, task_id, holder)
    cancelled = await stack.call('set_task_status', id=dropped, status='cancelled', cancel_reason={'kind': 'moot'})
    assert 'error' not in cancelled, cancelled
    return holder, held


def _keep(held: list[str]) -> dict[str, dict[str, str]]:
    return {task_id: {'action': 'keep'} for task_id in held}


def _assert_holder_refused(
    answer: dict[str, Any], holder: str, *, protection: str, attempted_status: str | None,
) -> None:
    assert answer.get('error') == 'holder_protected', answer
    assert answer['error_type'] == 'HolderProtectedError'
    assert answer['holder_id'] == holder
    assert answer['marker'] == _OLD_CORE
    assert answer['protection'] == protection
    assert answer['attempted_status'] == attempted_status
    assert answer['held_count'] == 2


@pytest.mark.asyncio
async def test_a_registered_holder_refuses_done(stack: Stack, curator_creates: list[PreparedCandidate]) -> None:
    holder, _held = await _arrange_registered(stack)

    answer = await stack.call('set_task_status', id=holder, status='done')

    _assert_holder_refused(answer, holder, protection='protected_status', attempted_status='done')
    assert (await stack.row(holder))['status'] == 'pending'
    assert await stack.events(EventType.holder_protected) == [{
        'holder_id': holder, 'marker': _OLD_CORE, 'attempted_status': 'done', 'protection': 'protected_status',
        'held_count': 2,
    }]
    assert await stack.events(EventType.followup_holder_protected) == []


@pytest.mark.asyncio
async def test_a_registered_holder_refuses_deferred(stack: Stack, curator_creates: list[PreparedCandidate]) -> None:
    holder, _held = await _arrange_registered(stack)

    answer = await stack.call(
        'set_task_status', id=holder, status='deferred', deferral={'kind': 'until_condition', 'condition': 'x'},
    )

    _assert_holder_refused(answer, holder, protection='protected_status', attempted_status='deferred')
    assert (await stack.row(holder))['status'] == 'pending'


@pytest.mark.asyncio
async def test_a_registered_holders_cancel_meets_the_cancel_children_gate_first(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder, held = await _arrange_registered(stack)

    bare = await stack.call('set_task_status', id=holder, status='cancelled', cancel_reason={'kind': 'moot'})

    assert bare.get('error') == 'cancel_children_undispositioned', bare
    assert sorted(bare['undispositioned']) == sorted(held)

    mapped = await stack.call('set_task_status', id=holder, status='cancelled', cancel_reason={'kind': 'moot'}, children=_keep(held))

    _assert_holder_refused(mapped, holder, protection='protected_status', attempted_status='cancelled')
    assert (await stack.row(holder))['status'] == 'pending'


@pytest.mark.asyncio
@pytest.mark.parametrize(('metadata', 'mode', 'protection'), [
    ({'deferred_watch': None}, None, 'deferred_watch_stripped'),
    ({'trigger_met': True}, None, 'trigger_met_set'),
    ({_OLD_CORE: None}, None, 'marker_stripped'),
    ({key: value for key, value in _SEEDED_HOLDER.items() if key != _OLD_CORE}, 'replace', 'marker_stripped'),
], ids=['strip-watch', 'set-trigger-met', 'strip-marker', 'replace-without-marker'])
async def test_an_update_that_would_ungate_a_registered_holder_is_refused_in_the_store(
    stack: Stack, curator_creates: list[PreparedCandidate],
    metadata: dict[str, Any], mode: str | None, protection: str,
) -> None:
    holder, _held = await _arrange_registered(stack)
    stored = await stack.metadata(holder)
    mode_args = {'metadata_mode': 'merge' if mode is None else mode}

    answer = await stack.call('update_task', id=holder, metadata=metadata, **mode_args)

    _assert_holder_refused(answer, holder, protection=protection, attempted_status=None)
    assert await stack.metadata(holder) == stored


@pytest.mark.asyncio
async def test_an_update_that_keeps_a_registered_holder_gated_is_written(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder, _held = await _arrange_registered(stack)

    answer = await stack.call('update_task', id=holder, metadata={'x_note': 'kept'}, metadata_mode='merge')

    assert 'error' not in answer, answer
    assert (await stack.metadata(holder))['x_note'] == 'kept'


@pytest.mark.asyncio
async def test_a_released_registered_holder_settles_its_edges_without_promotion(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder, held = await _arrange_registered(stack)

    answer = await stack.call(
        'set_task_status', id=holder, status='cancelled', cancel_reason={'kind': 'moot'}, release_holder=True, children=_keep(held),
    )

    assert 'error' not in answer, answer
    assert (await stack.row(holder))['status'] == 'cancelled'
    for task_id in held:
        assert holder in await stack.dependencies(task_id)
        assert await stack.dependencies_satisfied(task_id), task_id
    assert await stack.events(EventType.followup_promoted) == []


@pytest.mark.asyncio
async def test_an_unregistered_marker_protects_nothing(
    unregistered_stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    stack = unregistered_stack
    holder, _held = await _arrange_registered(stack)
    gate = stack.file_resolved_gate(holder, 'the old core is retired')

    answer = await stack.call(
        'set_task_status', id=holder, status='done', agent_id='orchestrator',
        done_provenance={'kind': 'deterministic-gate', 'escalation_id': gate},
    )

    assert answer.get('error') != 'holder_protected', answer
    assert (await stack.row(holder))['status'] == 'done'


# The edge-strip refusal is judged on the edge alone: these held tasks carry no followup_hold record.


@pytest.mark.asyncio
@pytest.mark.parametrize('agent_id', ['orchestrator', 'steward-1'])
async def test_a_machine_replacement_dropping_a_registered_holder_edge_is_refused(
    stack: Stack, curator_creates: list[PreparedCandidate], agent_id: str,
) -> None:
    holder, held = await _arrange_registered(stack)
    before = await stack.row(held[0])

    answer = await stack.call('update_task', id=held[0], dependencies=[], title='Renamed', agent_id=agent_id)

    assert answer.get('error') == 'holder_edge_strip_refused', answer
    assert answer['error_type'] == 'HolderEdgeStripRefusedError'
    assert answer['task_id'] == held[0]
    assert answer['holder_id'] == holder
    assert answer['marker'] == _OLD_CORE
    assert (await stack.row(held[0]))['title'] == before['title']
    assert await stack.dependencies(held[0]) == [holder]


@pytest.mark.asyncio
async def test_a_machine_replacement_keeping_a_registered_holder_edge_is_written(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder, held = await _arrange_registered(stack)
    upstream = await stack.seed('Ship the new evaluator', {})

    answer = await stack.call('update_task', id=held[0], dependencies=[holder, upstream], agent_id='orchestrator')

    assert 'error' not in answer, answer
    assert sorted(await stack.dependencies(held[0])) == sorted([holder, upstream])


@pytest.mark.asyncio
async def test_a_human_replacement_may_drop_a_registered_holder_edge(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    _holder, held = await _arrange_registered(stack)
    upstream = await stack.seed('Ship the new evaluator', {})

    answer = await stack.call('update_task', id=held[0], dependencies=[upstream])

    assert 'error' not in answer, answer
    assert await stack.dependencies(held[0]) == [upstream]
    assert await stack.events(EventType.followup_promoted) == []


@pytest.mark.asyncio
async def test_a_released_registered_holders_edge_may_be_dropped_by_a_machine(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder, held = await _arrange_registered(stack)
    released = await stack.call(
        'set_task_status', id=holder, status='cancelled', cancel_reason={'kind': 'moot'}, release_holder=True, children=_keep(held),
    )
    assert 'error' not in released, released

    answer = await stack.call('update_task', id=held[0], dependencies=[], agent_id='orchestrator')

    assert 'error' not in answer, answer
    assert await stack.dependencies(held[0]) == []


@pytest.mark.asyncio
async def test_a_bare_edge_onto_the_follow_up_holder_keeps_the_follow_up_token(
    stack: Stack, curator_creates: list[PreparedCandidate],
) -> None:
    holder = await _seed_holder(stack, {
        FOLLOWUP_HOLDER_METADATA_KEY: {'project_id': 'proj', 'minted_at': '2026-11-08T00:00:00+00:00'},
        'deferred_watch': 'never dispatches',
    })
    held = await stack.seed('Rework the engine', {})
    await _depend_on(stack, held, holder)

    answer = await stack.call('update_task', id=held, dependencies=[], agent_id='orchestrator')

    assert answer.get('error') == 'followup_holder_edge_strip_refused', answer
    assert answer['error_type'] == 'HolderEdgeStripRefusedError'
    assert answer['holder_id'] == holder
    assert answer['marker'] == FOLLOWUP_HOLDER_METADATA_KEY
    assert await stack.dependencies(held) == [holder]
