"""The one place tests construct, configure and run a reconciliation stage.

Why one place: plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md γ0.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from types import CoroutineType, MappingProxyType
from typing import Any, Protocol, TypeVar, overload
from unittest.mock import AsyncMock

from shared.streak import KeyedStreaks

from fused_memory.config.schema import ReconciliationConfig, ServerConfig
from fused_memory.models.reconciliation import ReconciliationEvent, StageId, StageReport, Watermark
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation.degenerate_task_node_sweep import (
    DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD,
)
from fused_memory.reconciliation.harness import build_pipeline_stages
from fused_memory.reconciliation.run_context import (
    STAGE_INPUTS_TYPES,
    EscalationEndpoint,
    PayloadResult,
    PipelineInputs,
    ReconReportEndpoint,
    RunContext,
    RunKind,
    StageCollaborators,
    StageInputs,
)
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.memory_consolidator import MemoryConsolidator
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync

__all__ = [
    'PIPELINE_STAGES',
    'PinnedStages',
    'StageBuild',
    'StageSlot',
    'assemble',
    'assemble_result',
    'build_stage',
    'finish_stage',
    'mock_stage_deps',
    'rebuild_stage',
    'run_context',
    'run_stage',
    'stage_input_names',
]

S = TypeVar('S', bound=BaseStage)


PIPELINE_STAGES: Mapping[type[BaseStage], StageId] = MappingProxyType({
    MemoryConsolidator: StageId.memory_consolidator,
    TaskKnowledgeSync: StageId.task_knowledge_sync,
    IntegrityCheck: StageId.integrity_check,
})

_RECON_REPORT_PORT_DEFAULT: int = ServerConfig.model_fields['recon_report_port'].default
_CYCLE_FENCE = datetime(2026, 1, 1, tzinfo=UTC)
_REQUIRED_COLLABORATOR_KEYWORDS = frozenset({'memory_service', 'taskmaster', 'journal', 'config'})
_COLLABORATOR_KEYWORDS = _REQUIRED_COLLABORATOR_KEYWORDS | {
    'usage_gate', 'cost_store', 'known_projects', 'recon_report_port', 'recon_report_state',
    'escalation_url', 'escalation_queue', 'degenerate_lock_busy_streaks',
}


def stage_input_names(stage_id: StageId) -> frozenset[str]:
    """The input keywords a stage *stage_id* takes: its inputs dataclass's fields."""
    return frozenset(field.name for field in dataclasses.fields(STAGE_INPUTS_TYPES[stage_id]))


def _stage_id(stage_cls: type[BaseStage], keywords: dict[str, Any]) -> StageId:
    if 'stage_id' in keywords:
        return keywords.pop('stage_id')
    stage_id = next((PIPELINE_STAGES[cls] for cls in stage_cls.__mro__ if cls in PIPELINE_STAGES), None)
    if stage_id is None:
        raise TypeError(f'{stage_cls.__name__} has no PIPELINE_STAGES entry; pass stage_id=')
    return stage_id


def _stage_inputs(stage_cls: type[BaseStage], stage_id: StageId, keywords: dict[str, Any]) -> StageInputs:
    """Pop the input keywords out of *keywords* into the inputs value *stage_id* takes, or pop a ready ``inputs=``."""
    accepted = stage_input_names(stage_id)
    given = sorted(keywords.keys() & accepted)
    if 'inputs' in keywords:
        if given:
            raise TypeError(f'{stage_cls.__name__}: pass inputs= or input keywords {given}, not both')
        return keywords.pop('inputs')
    return STAGE_INPUTS_TYPES[stage_id](**{name: keywords.pop(name) for name in given})


def _collaborators(stage_cls: type[BaseStage], keywords: dict[str, Any]) -> StageCollaborators:
    """Pop the collaborator keywords out of *keywords* into one StageCollaborators, or pop a ready ``collaborators=``."""
    if 'collaborators' in keywords:
        given = sorted(keywords.keys() & _COLLABORATOR_KEYWORDS)
        if given:
            raise TypeError(f'{stage_cls.__name__}: pass collaborators= or collaborator keywords {given}, not both')
        return keywords.pop('collaborators')
    missing = sorted(_REQUIRED_COLLABORATOR_KEYWORDS - keywords.keys())
    if missing:
        raise TypeError(f'{stage_cls.__name__} needs collaborator keywords {missing}')
    escalation_url = keywords.pop('escalation_url', None)
    escalation_queue = keywords.pop('escalation_queue', None)
    if escalation_url is not None and escalation_queue is None:
        raise TypeError('escalation_url= needs escalation_queue=: an endpoint is a queue first')
    streaks = keywords.pop('degenerate_lock_busy_streaks', None)
    return StageCollaborators(
        memory=keywords.pop('memory_service'),
        tasks=keywords.pop('taskmaster'),
        journal=keywords.pop('journal'),
        config=keywords.pop('config'),
        usage_gate=keywords.pop('usage_gate', None),
        cost_store=keywords.pop('cost_store', None),
        known_projects=MappingProxyType(dict(keywords.pop('known_projects', None) or {})),
        recon_report=ReconReportEndpoint(
            port=keywords.pop('recon_report_port', _RECON_REPORT_PORT_DEFAULT),
            state=keywords.pop('recon_report_state', None),
        ),
        escalation=None if escalation_queue is None else EscalationEndpoint(escalation_queue, escalation_url),
        degenerate_lock_busy_streaks=(
            KeyedStreaks(threshold=DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD) if streaks is None else streaks
        ),
    )


def mock_stage_deps() -> dict:
    """Keyword deps for constructing any stage subclass in a unit test.

    The plain default case: bare mocks, no ``tmp_path`` root, and the
    ``test_project`` / ``/tmp/test`` scope, so a change to BaseStage's
    constructor lands in one place. A suite that needs stubbed
    ``memory_service`` returns, a ``tmp_path`` ``explore_codebase_root`` or a
    non-default scope builds its own dict rather than bending this one.
    """
    return {
        'memory_service': AsyncMock(),
        'taskmaster': AsyncMock(),
        'journal': AsyncMock(),
        'config': ReconciliationConfig(enabled=True, explore_codebase_root='/tmp/test'),
        'scope': ProjectScope(ProjectId('test_project'), ProjectRoot('/tmp/test')),
    }


def build_stage(stage_cls: type[S], deps: Mapping[str, Any] = MappingProxyType({}), /, **keywords: Any) -> S:
    """Construct *stage_cls* from *deps* overlaid with *keywords*.

    The collaborator keywords (memory_service, taskmaster, journal, config,
    usage_gate, cost_store, known_projects, recon_report_port/state,
    escalation_url/queue, degenerate_lock_busy_streaks) become the stage's one
    StageCollaborators, unless a ready ``collaborators=`` is given (to build a
    second stage over the first one's, sharing its harness-owned state). The
    input keywords become the inputs value its stage id takes, unless a ready
    ``inputs=`` is given. ``stage_id`` defaults to the class's PIPELINE_STAGES
    entry. Nothing else is defaulted, so the constructor's own errors (a missing
    ``scope``) still surface.
    """
    merged = {**deps, **keywords}
    stage_id = _stage_id(stage_cls, merged)
    inputs = _stage_inputs(stage_cls, stage_id, merged)
    collaborators = _collaborators(stage_cls, merged)
    stray = sorted(merged.keys() - {'scope'})
    if stray:
        raise TypeError(
            f'{stage_cls.__name__} takes no stage input {stray[0]!r}; it takes {sorted(stage_input_names(stage_id))}'
        )
    return stage_cls(stage_id, collaborators, inputs, **merged)


def rebuild_stage(stage: S, **input_changes: Any) -> S:
    """A fresh stage of *stage*'s class, id, scope and collaborators, its inputs changed by *input_changes*.

    The collaborators carry over whole, so harness-owned state (the degenerate
    lock-busy streak) and the memory/task doubles are shared with *stage*.
    """
    current = {field.name: getattr(stage.inputs, field.name) for field in dataclasses.fields(stage.inputs)}
    return build_stage(
        type(stage),
        stage_id=stage.stage_id,
        scope=stage.scope,
        collaborators=stage.collaborators,
        **{**current, **input_changes},
    )


def run_context(
    stage: BaseStage,
    *,
    run_id: str = 'test-run',
    model: str | None = None,
    kind: RunKind = RunKind.FULL,
    stage_id: StageId | None = None,
    scope: ProjectScope | None = None,
) -> RunContext:
    """A RunContext for *stage*: its own scope and stage id unless overridden, a fixed cycle fence."""
    return RunContext(
        run_id=run_id,
        kind=kind,
        scope=stage.scope if scope is None else scope,
        stage=stage.stage_id if stage_id is None else stage_id,
        model=model,
        window_start=None,
        cycle_fence=_CYCLE_FENCE,
        tree_read_at=None,
    )


def _context_for(stage: BaseStage, run_id: str | None, model: str | None, run: RunContext | None) -> RunContext:
    if (run_id is None) == (run is None):
        raise TypeError('pass exactly one of run_id= or run=')
    if run is not None:
        if model is not None:
            raise TypeError('model= comes from the run context; pass it to run_context()')
        return run
    assert run_id is not None
    return run_context(stage, run_id=run_id, model=model)


async def run_stage(
    stage: BaseStage,
    events: list[ReconciliationEvent],
    watermark: Watermark,
    prior_reports: list[StageReport],
    *,
    run_id: str | None = None,
    model: str | None = None,
    run: RunContext | None = None,
) -> StageReport:
    """Run *stage* with the production harness's call shape, under *run* or a context built from *run_id*/*model*."""
    return await stage.run(events, watermark, prior_reports, _context_for(stage, run_id, model, run))


async def finish_stage(
    stage: BaseStage,
    report: StageReport,
    events: Iterable[ReconciliationEvent] = (),
    prior_reports: Iterable[StageReport] = (),
    *,
    run_id: str = 'test-run',
    model: str | None = None,
    payload: PayloadResult[Any] | None = None,
) -> StageReport:
    """Run *stage*'s handling of an agent *report* (everything after the agent turn) and return the report.

    *payload* is what the run assembled; it defaults to an empty one.
    """
    await stage.after_report(
        report,
        payload or PayloadResult(text='', stats={}),
        run_context(stage, run_id=run_id, model=model),
        events=list(events),
        prior_reports=list(prior_reports),
    )
    return report


async def assemble_result(
    stage: BaseStage,
    events: list[ReconciliationEvent],
    watermark: Watermark,
    prior_reports: list[StageReport],
    *,
    run_id: str | None = None,
    run: RunContext | None = None,
) -> PayloadResult[Any]:
    """Assemble *stage*'s payload under *run*, or a context built from *run_id* ('test-run' when neither is given).

    Passing both is refused, as :func:`run_stage` refuses it.
    """
    if run_id is None and run is None:
        run_id = 'test-run'
    return await stage.assemble_payload(
        events, watermark, prior_reports, _context_for(stage, run_id, None, run),
    )


async def assemble(
    stage: BaseStage,
    events: list[ReconciliationEvent],
    watermark: Watermark,
    prior_reports: list[StageReport],
    *,
    run_id: str | None = None,
    run: RunContext | None = None,
) -> str:
    """Assemble *stage*'s payload text; *run_id* and *run* as for :func:`assemble_result`."""
    return (await assemble_result(stage, events, watermark, prior_reports, run_id=run_id, run=run)).text


class StageRun(Protocol):
    """A run double: BaseStage.run's call shape, without the stage."""

    def __call__(
        self,
        events: list[ReconciliationEvent],
        watermark: Watermark,
        prior_reports: list[StageReport],
        run: RunContext,
    ) -> CoroutineType[Any, Any, StageReport]: ...


@dataclass(eq=False)
class StageSlot:
    """One pipeline position of a :class:`PinnedStages`: its run double, and the stage the latest build put here."""

    stage_id: StageId
    run: StageRun | None = None
    built: BaseStage | None = None


@dataclass(frozen=True)
class StageBuild:
    """One call of a :class:`PinnedStages` factory: what the harness handed it, and the stages it returned."""

    collaborators: StageCollaborators
    scope: ProjectScope
    inputs: PipelineInputs
    stages: tuple[BaseStage, ...]


class PinnedStages(Sequence[StageSlot]):
    """A harness ``stage_factory`` that builds each run's real stages and installs each slot's run double.

    A double set on a slot applies to every run the harness drives (a full run
    and its remediation pass alike); a slot with no double keeps the stage's own run.
    """

    def __init__(self) -> None:
        self._slots = tuple(
            StageSlot(stage_id)
            for stage_id in (StageId.memory_consolidator, StageId.task_knowledge_sync, StageId.integrity_check)
        )
        self.builds: list[StageBuild] = []

    @overload
    def __getitem__(self, index: int) -> StageSlot: ...

    @overload
    def __getitem__(self, index: slice) -> Sequence[StageSlot]: ...

    def __getitem__(self, index: int | slice) -> StageSlot | Sequence[StageSlot]:
        return self._slots[index]

    def __len__(self) -> int:
        return len(self._slots)

    def __iter__(self) -> Iterator[StageSlot]:
        return iter(self._slots)

    def __call__(
        self, collaborators: StageCollaborators, scope: ProjectScope, inputs: PipelineInputs,
    ) -> Sequence[BaseStage]:
        stages = tuple(build_pipeline_stages(collaborators, scope, inputs))
        for slot, stage in zip(self._slots, stages, strict=True):
            slot.built = stage
            if slot.run is not None:
                stage.run = slot.run
        self.builds.append(StageBuild(collaborators, scope, inputs, stages))
        return stages
