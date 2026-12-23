"""Tests for the reconciliation run-request value types (task 9757).

``fused_memory.reconciliation.run_context`` holds the request ``drive`` takes
and the per-stage context it derives, so these pin their shapes, their
refusals and the module's leaf imports.
"""

from __future__ import annotations

import dataclasses
import pathlib
from datetime import UTC, datetime

import pytest
from _ast_guard import parse_python_module
from _leaf_import_guard import imported_modules, stdlib_or_allowed

from fused_memory.models.reconciliation import (
    AssembledPayload,
    EventType,
    ReconciliationEvent,
    RunType,
    StageId,
)
from fused_memory.models.reconciliation import EventSource as EventOrigin
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation import run_context
from fused_memory.reconciliation.run_context import (
    EventIntake,
    EventSource,
    RunContext,
    RunKind,
    RunRequest,
    TierConfig,
    TreeSnapshot,
)
from fused_memory.reconciliation.task_filter import FilteredTaskTree

PROJECT_ID = 'test_project'
RUN_CONTEXT = pathlib.Path(run_context.__file__)
ALLOWED_FIRST_PARTY = frozenset({
    'fused_memory.models.reconciliation',
    'fused_memory.models.scope',
    'fused_memory.reconciliation.task_filter',
})


def _event(event_id: str) -> ReconciliationEvent:
    return ReconciliationEvent(
        id=event_id,
        type=EventType.memory_added,
        source=EventOrigin.agent,
        project_id=PROJECT_ID,
        timestamp=datetime(2026, 12, 23, tzinfo=UTC),
    )


def _context() -> RunContext:
    instant = datetime(2026, 12, 23, 6, 0, tzinfo=UTC)
    return RunContext(
        run_id='run-1',
        kind=RunKind.FULL,
        scope=ProjectScope(ProjectId(PROJECT_ID), ProjectRoot('/tmp/test-project')),
        stage=StageId.memory_consolidator,
        model='sonnet',
        window_start=instant,
        cycle_fence=instant,
        tree_read_at=instant,
    )


# --- (a) RunKind ------------------------------------------------------------


def test_run_kind_values_and_run_types():
    assert [kind.value for kind in RunKind] == ['full', 'backlog_chunk', 'remediation']
    assert RunKind.FULL.run_type is RunType.full
    assert RunKind.BACKLOG_CHUNK.run_type is RunType.full
    assert RunKind.REMEDIATION.run_type is RunType.remediation


# --- (b) EventSource --------------------------------------------------------


def test_drain_and_none_carry_no_events():
    assert EventSource.drain().events == ()
    assert EventSource.drain().ids == ()
    assert EventSource.none().events == ()
    assert EventSource.none().ids == ()


def test_by_ids_keeps_the_events_and_their_ids_in_order():
    events = [_event('e-2'), _event('e-1'), _event('e-3')]

    source = EventSource.by_ids(events)

    assert source.events == tuple(events)
    assert source.ids == ('e-2', 'e-1', 'e-3')


@pytest.mark.parametrize('shape', ['drain', 'none'])
def test_events_on_a_shape_that_takes_none_are_refused(shape):
    with pytest.raises(ValueError, match=shape):
        EventSource(intake=EventIntake(shape), events=(_event('e-1'),))


# --- (c) RunRequest.full ----------------------------------------------------


def test_full_request_defaults():
    first = RunRequest.full(PROJECT_ID, 'unit-test')
    second = RunRequest.full(PROJECT_ID, 'unit-test')

    assert first.kind is RunKind.FULL
    assert first.project_id == PROJECT_ID
    assert first.trigger_reason == 'unit-test'
    assert first.events == EventSource.drain()
    assert first.tier == TierConfig()
    assert first.assembled_payload is None
    assert first.run_id
    assert first.run_id != second.run_id


def test_full_request_keeps_a_given_run_id_and_tier():
    tier = TierConfig(model='opus', episode_limit=1, memory_limit=2)

    request = RunRequest.full(PROJECT_ID, 'unit-test', tier=tier, run_id='run-given')

    assert request.run_id == 'run-given'
    assert request.tier == tier


# --- (d) RunRequest.backlog_chunk -------------------------------------------


def test_backlog_chunk_request_carries_its_events_and_payload():
    events = [_event('e-1'), _event('e-2')]
    payload = AssembledPayload(events=list(events))

    request = RunRequest.backlog_chunk(
        PROJECT_ID, 'backlog_chunk:1:2', events=events, assembled_payload=payload,
    )

    assert request.kind is RunKind.BACKLOG_CHUNK
    assert request.events == EventSource.by_ids(events)
    assert request.assembled_payload is payload
    assert request.tier == TierConfig()
    assert request.run_id


# --- (e) RunRequest refusals ------------------------------------------------


@pytest.mark.parametrize(
    ('kind', 'source'),
    [
        (RunKind.FULL, EventSource.by_ids([_event('e-1')])),
        (RunKind.BACKLOG_CHUNK, EventSource.drain()),
    ],
)
def test_a_kind_source_mismatch_is_refused(kind, source):
    with pytest.raises(ValueError, match=kind.value) as excinfo:
        RunRequest(
            kind=kind,
            project_id=PROJECT_ID,
            trigger_reason='unit-test',
            tier=TierConfig(),
            events=source,
            run_id='run-1',
        )
    assert 'events' in str(excinfo.value)


def test_an_assembled_payload_off_a_chunk_is_refused():
    with pytest.raises(ValueError, match='full') as excinfo:
        RunRequest(
            kind=RunKind.FULL,
            project_id=PROJECT_ID,
            trigger_reason='unit-test',
            tier=TierConfig(),
            events=EventSource.drain(),
            run_id='run-1',
            assembled_payload=AssembledPayload(events=[]),
        )
    assert 'assembled_payload' in str(excinfo.value)


# --- (f) TreeSnapshot and RunContext ----------------------------------------


def test_tree_snapshot_is_frozen():
    snapshot = TreeSnapshot(tree=FilteredTaskTree(), read_at=datetime.now(UTC))

    for field in dataclasses.fields(snapshot):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(snapshot, field.name, None)


def test_run_context_is_frozen():
    context = _context()

    for field in dataclasses.fields(context):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(context, field.name, None)


def test_for_stage_returns_a_new_context_differing_only_in_stage():
    context = _context()

    staged = context.for_stage(StageId.task_knowledge_sync)

    assert staged.stage is StageId.task_knowledge_sync
    assert staged == dataclasses.replace(context, stage=StageId.task_knowledge_sync)
    assert context.stage is StageId.memory_consolidator


# --- (g) leaf imports -------------------------------------------------------


def test_run_context_imports_only_the_stdlib_and_three_first_party_modules():
    imported = imported_modules(parse_python_module(RUN_CONTEXT))
    assert imported, 'no import scanned; this guard has lost its subject.'
    disallowed = sorted(
        module for module in imported if not stdlib_or_allowed(module, ALLOWED_FIRST_PARTY)
    )
    assert not disallowed, (
        f'run_context.py imports {disallowed}; it may import only the stdlib and '
        f'{sorted(ALLOWED_FIRST_PARTY)}, so never the harness.'
    )
