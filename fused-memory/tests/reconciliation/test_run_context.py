"""Tests for the reconciliation run-request value types (tasks 9757, 9762).

``fused_memory.reconciliation.run_context`` holds the request ``drive`` takes,
the per-kind policy row ``drive`` reads every kind-dependent choice from, and
the per-stage context it derives, so these pin their shapes, their refusals
and the module's leaf imports.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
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
    PayloadResult,
    ReconReportSink,
    RunContext,
    RunKind,
    RunPolicy,
    RunPreparation,
    RunRequest,
    RunTail,
    TierConfig,
    TreeSnapshot,
)
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from fused_memory.server.recon_report import ReconReportState

PROJECT_ID = 'test_project'
SCOPE = ProjectScope(ProjectId(PROJECT_ID), ProjectRoot('/tmp/test-project'))
RUN_CONTEXT = pathlib.Path(run_context.__file__)
ALLOWED_FIRST_PARTY = frozenset({
    'fused_memory.models.reconciliation',
    'fused_memory.models.scope',
    'fused_memory.reconciliation.task_filter',
    'fused_memory.utils.validation',
})


def _event(event_id: str) -> ReconciliationEvent:
    return ReconciliationEvent(
        id=event_id,
        type=EventType.memory_added,
        source=EventOrigin.agent,
        project_id=PROJECT_ID,
        timestamp=datetime(2026, 12, 23, tzinfo=UTC),
    )


def _remediation(**overrides) -> RunRequest:
    """A valid remediation request, with *overrides* applied via ``dataclasses.replace``."""
    request = RunRequest.remediation(
        SCOPE, parent_run_id='parent-1', findings=[{'description': 'stale'}],
    )
    return dataclasses.replace(request, **overrides) if overrides else request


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


def test_every_kind_has_a_policy_row_whose_run_type_it_answers():
    for kind in RunKind:
        assert isinstance(kind.policy, RunPolicy)
        assert kind.run_type is kind.policy.run_type


def test_remediation_policy_row():
    policy = RunKind.REMEDIATION.policy

    assert policy.run_type is RunType.remediation
    assert policy.intake is EventIntake.none
    assert policy.preparation is RunPreparation.scope_freshness
    assert policy.remediation_mode is True
    assert policy.advances_watermark is False
    assert policy.shows_overreach_flags is False
    assert policy.failure_category == 'recon_integrity_issue'
    assert policy.tail is RunTail.escalate_persistent_findings


@pytest.mark.parametrize(
    ('kind', 'intake'),
    [(RunKind.FULL, EventIntake.drain), (RunKind.BACKLOG_CHUNK, EventIntake.by_ids)],
)
def test_pipeline_policy_rows(kind, intake):
    policy = kind.policy

    assert policy.run_type is RunType.full
    assert policy.intake is intake
    assert policy.preparation is RunPreparation.prologue
    assert policy.remediation_mode is False
    assert policy.advances_watermark is True
    assert policy.shows_overreach_flags is True
    assert policy.failure_category == 'recon_failure'
    assert policy.tail is RunTail.remediate


def test_a_policy_row_is_frozen():
    policy = RunKind.REMEDIATION.policy

    for field in dataclasses.fields(policy):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(policy, field.name, None)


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


# --- (d2) RunRequest.remediation --------------------------------------------


def test_remediation_request_defaults():
    findings = [{'description': 'first'}, {'description': 'second'}]
    tree = TreeSnapshot(tree=FilteredTaskTree(), read_at=datetime.now(UTC))

    first = RunRequest.remediation(
        SCOPE, parent_run_id='parent-1', findings=findings, tree=tree,
    )
    second = RunRequest.remediation(SCOPE, parent_run_id='parent-1', findings=findings)

    assert first.kind is RunKind.REMEDIATION
    assert first.project_id == SCOPE.project_id
    assert first.events == EventSource.none()
    assert first.trigger_reason == 'integrity_findings:2'
    assert first.parent_run_id == 'parent-1'
    assert first.findings == tuple(findings)
    assert first.scope == SCOPE
    assert first.tree is tree
    assert first.tier == TierConfig()
    assert first.assembled_payload is None
    assert first.run_id
    assert first.run_id != second.run_id
    assert second.tree is None


def test_remediation_request_keeps_a_given_run_id_and_tier():
    tier = TierConfig(model='opus', episode_limit=1, memory_limit=2)

    request = RunRequest.remediation(
        SCOPE, parent_run_id='parent-1', findings=[], tier=tier, run_id='run-given',
    )

    assert request.run_id == 'run-given'
    assert request.tier == tier
    assert request.trigger_reason == 'integrity_findings:0'


def test_pipeline_requests_carry_no_remediation_fields():
    request = RunRequest.full(PROJECT_ID, 'unit-test')

    assert request.parent_run_id is None
    assert request.findings == ()
    assert request.scope is None
    assert request.tree is None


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


_REMEDIATION_ONLY_FIELDS = {
    'parent_run_id': 'parent-1',
    'findings': ({'description': 'stale'},),
    'scope': SCOPE,
    'tree': TreeSnapshot(tree=FilteredTaskTree(), read_at=datetime(2026, 12, 23, tzinfo=UTC)),
}


@pytest.mark.parametrize('field', sorted(_REMEDIATION_ONLY_FIELDS))
@pytest.mark.parametrize(
    'request_for_kind',
    [
        pytest.param(lambda: RunRequest.full(PROJECT_ID, 'unit-test'), id='full'),
        pytest.param(
            lambda: RunRequest.backlog_chunk(PROJECT_ID, 'chunk', events=[_event('e-1')]),
            id='backlog_chunk',
        ),
    ],
)
def test_a_remediation_field_on_a_pipeline_request_is_refused(request_for_kind, field):
    request = request_for_kind()

    with pytest.raises(ValueError, match=field) as excinfo:
        dataclasses.replace(request, **{field: _REMEDIATION_ONLY_FIELDS[field]})
    assert request.kind.value in str(excinfo.value)


@pytest.mark.parametrize('field', ['parent_run_id', 'scope'])
def test_a_remediation_request_without_its_required_field_is_refused(field):
    with pytest.raises(ValueError, match=field) as excinfo:
        _remediation(**{field: None})
    assert RunKind.REMEDIATION.value in str(excinfo.value)


def test_a_remediation_scope_naming_another_project_is_refused():
    with pytest.raises(ValueError, match='project_id') as excinfo:
        _remediation(project_id='other_project')
    assert RunKind.REMEDIATION.value in str(excinfo.value)
    assert 'scope' in str(excinfo.value)


# --- (f) TreeSnapshot and RunContext ----------------------------------------


def test_a_tree_snapshot_with_a_naive_read_at_is_refused():
    with pytest.raises(ValueError, match='read_at'):
        TreeSnapshot(tree=FilteredTaskTree(), read_at=datetime(2026, 12, 23, 6, 0))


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


@pytest.mark.parametrize('run_id', ['', 'a b', 'x\n'])
def test_run_context_refuses_an_empty_or_unsafe_run_id(run_id):
    with pytest.raises(ValueError, match='run_id'):
        dataclasses.replace(_context(), run_id=run_id)


# --- (g) leaf imports -------------------------------------------------------


def _split_type_checking_imports(tree: ast.Module) -> tuple[ast.Module, ast.Module]:
    """The module's runtime statements, and the bodies of its ``if TYPE_CHECKING:`` blocks."""
    runtime: list[ast.stmt] = []
    type_only: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.If) and ast.unparse(node.test) == 'TYPE_CHECKING':
            type_only.extend(node.body)
        else:
            runtime.append(node)
    return ast.Module(body=runtime, type_ignores=[]), ast.Module(body=type_only, type_ignores=[])


def test_run_context_imports_only_the_stdlib_and_its_allowed_first_party_modules():
    runtime, _ = _split_type_checking_imports(parse_python_module(RUN_CONTEXT))
    imported = imported_modules(runtime)
    assert imported, 'no import scanned; this guard has lost its subject.'
    disallowed = sorted(
        module for module in imported if not stdlib_or_allowed(module, ALLOWED_FIRST_PARTY)
    )
    assert not disallowed, (
        f'run_context.py imports {disallowed}; it may import only the stdlib and '
        f'{sorted(ALLOWED_FIRST_PARTY)}, so never the harness.'
    )


def test_run_context_type_only_imports_never_name_a_stage_or_the_harness():
    _, type_only = _split_type_checking_imports(parse_python_module(RUN_CONTEXT))
    imported = imported_modules(type_only)
    assert imported, 'no TYPE_CHECKING import scanned; this guard has lost its subject.'
    forbidden = sorted(
        module for module in imported
        if module.startswith('fused_memory.reconciliation.stages')
        or module == 'fused_memory.reconciliation.harness'
        or module.startswith('fused_memory.server')
    )
    assert not forbidden, f'run_context.py names {forbidden} even for type checking.'


def _as_sink(state: ReconReportState) -> ReconReportSink:
    """Type-checks only while ReconReportState structurally satisfies ReconReportSink."""
    return state


def test_the_recon_report_state_has_every_sink_method_with_its_signature():
    members = [name for name in vars(ReconReportSink) if not name.startswith('_')]
    assert members, 'ReconReportSink declares no method; this check has lost its subject.'
    for name in members:
        declared = inspect.signature(getattr(ReconReportSink, name), eval_str=True)
        actual = inspect.signature(getattr(ReconReportState, name), eval_str=True)
        assert actual == declared, f'ReconReportState.{name}{actual} drifted from ReconReportSink.{name}{declared}'


# --- (h) PayloadResult ------------------------------------------------------


def test_payload_result_defaults_carry_to_none():
    result = PayloadResult(text='t', stats={'a': 1})

    assert (result.text, dict(result.stats), result.carry) == ('t', {'a': 1}, None)


def test_payload_result_is_frozen():
    result = PayloadResult(text='t', stats={'a': 1})

    for field in dataclasses.fields(result):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(result, field.name, None)


def test_payload_result_stats_are_a_copy():
    """Mutating the dict handed in leaves the result's stats unchanged; the static Mapping type forbids writes."""
    given = {'a': 1}
    result = PayloadResult(text='t', stats=given)

    given['b'] = 2

    assert dict(result.stats) == {'a': 1}


def test_payload_result_keeps_the_carry_by_identity():
    carried = object()

    assert PayloadResult(text='', stats={}, carry=carried).carry is carried
