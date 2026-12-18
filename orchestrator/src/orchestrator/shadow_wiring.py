"""Builds one run's shadow coordinator from production's own effect boundaries.

The shadow policy lives in ``shadow_open_policy.py``,
``shadow_storm_policy.py`` and ``shadow_scoring.py``, and the coordinator that
applies it in ``shadow_eval.py``. This module only binds the coordinator's
dependencies to the run it lives in:
- the run's stores;
- one runner per shape behind ``ShadowRunnerByShape``: the implementer
  shape, consequence leg 1 (the architect shape), consequence leg 2 and the
  end-to-end shape, all writing results to one store;
- the steward shape's lineage runner, bound only when the run has an
  escalation queue, with the steward deps the coordinator drives it through;
- the scheduler's live task read;
- the harness's own usage gate, borrowed so a cell waits out a cap exactly as
  production does;
- production's plan on disk, read without being touched, by the coordinator
  at the PLAN -> EXECUTE edge;
- the isolation probe, the host pressure sample and the escalation queue;
- the daily budget's plan-basis pricer, which reads the price sheet the
  environment names (``evals/shadow_budget_pricing.py::budget_spend_pricer``).

Imports point downward only; nothing here imports the harness.
Design: ``plans/live-shadow-eval-prd.md`` (tasks 5388, 5390, 5391 and 5820).
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from escalation.categories import EscalationCategory
from shared.psi import read_psi_sample
from shared.task_read import TaskRead

from orchestrator.agents.roles import STEWARD, STEWARD_ROUTE_DEFAULTS
from orchestrator.artifacts import TaskArtifacts
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.results import ResultStore
from orchestrator.evals.shadow_architect_runner import ArchitectShadowRunner
from orchestrator.evals.shadow_budget_pricing import budget_spend_pricer
from orchestrator.evals.shadow_cell import ShapeNotWired
from orchestrator.evals.shadow_isolation import shadow_isolation_available
from orchestrator.evals.shadow_runner import (
    ConsequenceShadowRunner,
    EndToEndShadowRunner,
    ImplementerShadowRunner,
)
from orchestrator.evals.snapshots import read_worktree_head
from orchestrator.evals.steward_shadow_runner import StewardShadowRunner
from orchestrator.routing import RoutingDecision, resolve_route
from orchestrator.routing_dispatch import route_inputs_for
from orchestrator.sentinel_l1 import SENTINEL_L1_ROLE, SentinelL1, file_sentinel_l1
from orchestrator.shadow_eval import ShadowCoordinator, ShadowCoordinatorDeps, StewardShapeDeps
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, ShadowRunner
from orchestrator.shadow_steward import steward_arm_config
from orchestrator.shadow_storm_policy import StormTrip
from orchestrator.shadow_types import ShadowShape
from orchestrator.steward_session_mode import StewardSessionMode

if TYPE_CHECKING:
    from escalation.models import Escalation
    from escalation.queue import EscalationQueue
    from shared.cost_store import CostStore
    from shared.usage_gate import UsageGate

    from orchestrator.config import OrchestratorConfig
    from orchestrator.event_store import EventStore
    from orchestrator.git_ops import GitOps
    from orchestrator.run_store import RunStore, ShadowStormRecord

logger = logging.getLogger(__name__)

__all__ = [
    'SHADOW_RESULTS_DIR',
    'SHADOW_SETTLE_INTERVAL_SECS',
    'STORM_LIFT_ACT',
    'StormAnswer',
    'StormAnswerOutcome',
    'answer_storm_resolution',
    'ShadowRunnerByShape',
    'TaskRecordSource',
    'build_shadow_coordinator',
    'incumbent_names',
    'is_storm_record',
    'production_plan_reader',
    'steward_shape_deps',
    'storm_escalator',
    'storm_sentinel',
]

SHADOW_SETTLE_INTERVAL_SECS = 600.0
"""How often the harness settles every awaiting cell whose reference is observable, then expires overdue ones."""

SHADOW_RESULTS_DIR = Path('data') / 'orchestrator' / 'shadow_results'
"""Where each cell's eval result is written, relative to the project root."""


class TaskRecordSource(Protocol):
    """The scheduler's read of a task's live record."""

    async def read_task(self, task_id: str, /) -> TaskRead: ...


@dataclass(frozen=True)
class ShadowRunnerByShape:
    """The coordinator's one runner: each cell is prepared, run and released by its shape's runner."""

    runners: Mapping[ShadowShape, ShadowRunner]

    def _for(self, request: CellRequest) -> ShadowRunner:
        runner = self.runners.get(request.cell.shape)
        if runner is None:
            raise ShapeNotWired(type(self).__name__, self.runners.keys(), request.cell.shape)
        return runner

    async def prepare(self, request: CellRequest) -> Path:
        return await self._for(request).prepare(request)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        return await self._for(request).run(request, worktree)

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await self._for(request).release(request, worktree)


def _shape_runners(
    config: OrchestratorConfig, usage_gate: UsageGate | None, steward: _StewardWiring | None,
) -> ShadowRunnerByShape:
    results = ResultStore(Path(config.project_root) / SHADOW_RESULTS_DIR)
    runners: dict[ShadowShape, ShadowRunner] = {
        ShadowShape.IMPLEMENTER: ImplementerShadowRunner(config, usage_gate=usage_gate, results=results),
        ShadowShape.ARCHITECT: ArchitectShadowRunner(config, usage_gate=usage_gate, results=results),
        ShadowShape.ARCHITECT_CONSEQUENCE: ConsequenceShadowRunner(
            config, usage_gate=usage_gate, results=results,
        ),
        ShadowShape.END_TO_END: EndToEndShadowRunner(config, usage_gate=usage_gate, results=results),
    }
    if steward is not None:
        runners[ShadowShape.STEWARD] = steward.runner
    return ShadowRunnerByShape(runners)


@dataclass(frozen=True)
class _StewardWiring:
    """The steward runner as the by-shape runner holds it, and the deps holding the same instance."""

    runner: StewardShadowRunner
    deps: StewardShapeDeps


def _steward_wiring(
    config: OrchestratorConfig,
    escalation_queue: EscalationQueue | None,
    usage_gate: UsageGate | None,
) -> _StewardWiring | None:
    if escalation_queue is None:
        logger.info('shadow eval: no escalation queue this run, so the steward shape is not wired')
        return None
    runner = StewardShadowRunner(
        config,
        usage_gate=usage_gate,
        results_dir=Path(config.project_root) / SHADOW_RESULTS_DIR / 'steward',
    )
    return _StewardWiring(runner, StewardShapeDeps(
        runner=runner,
        read_head=read_worktree_head,
        read_escalation=escalation_queue.get,
        arm_config=functools.partial(_steward_arm_config, config),
    ))


def steward_shape_deps(
    config: OrchestratorConfig,
    *,
    escalation_queue: EscalationQueue | None,
    usage_gate: UsageGate | None,
) -> StewardShapeDeps | None:
    """The steward shape's effect boundaries, or None (logged) when the run has no escalation queue.

    A steward cell settles on production's escalation record, so without the
    queue there is nothing to pair against and the shape stays unwired.
    """
    wiring = _steward_wiring(config, escalation_queue, usage_gate)
    return None if wiring is None else wiring.deps


def _steward_arm_config(
    config: OrchestratorConfig, arm: StewardSessionMode, task: Mapping,
) -> EvalConfig:
    """The candidate *arm* runs as for *task*: production's steward route, named by the arm."""
    decision = _steward_route(config, task)
    return steward_arm_config(
        arm, model=decision.model, effort=decision.effort, max_turns=decision.max_turns,
    )


def _steward_route(config: OrchestratorConfig, task: Mapping) -> RoutingDecision:
    """The route production's steward resolves for *task*, before its ceiling-spend check."""
    return resolve_route(route_inputs_for(
        role_name=STEWARD.name,
        role_defaults=STEWARD_ROUTE_DEFAULTS,
        task_id=str(task.get('id', '')),
        task_metadata=task.get('metadata') or {},
    ), config)


def incumbent_names(config: OrchestratorConfig) -> dict[ShadowShape, str]:
    """The production model each shape's candidate is scored against."""
    models = config.models
    return {
        ShadowShape.IMPLEMENTER: models.implementer,
        ShadowShape.ARCHITECT: models.architect,
        ShadowShape.ARCHITECT_CONSEQUENCE: models.architect,
        ShadowShape.END_TO_END: f'{models.architect}+{models.implementer}',
    }


def production_plan_reader(git_ops: GitOps) -> Callable[[str], dict | None]:
    """Production's plan for a task as stored, or None when there is none.

    Read as raw JSON, never through ``TaskArtifacts.read_plan``, which can
    repair the file on disk: reading must not change the live task's plan.
    """

    def read(task_id: str) -> dict | None:
        path = TaskArtifacts.task_root_for(git_ops.worktree_base, task_id) / 'plan.json'
        try:
            return json.loads(path.read_text())
        except FileNotFoundError:
            return None

    return read


STORM_RESUME_ACTION = 'resume'
"""The one resolution_action that lifts a storm pause."""

STORM_LIFT_ACT = (
    "To lift this pause, resolve this escalation with action='resume' (resolve_issue): "
    'that lifts the pause and restarts every storm window. Any other action leaves shadow '
    'eval paused. Nothing resumes it automatically, and if the condition still holds after '
    'a resume, shadow eval pauses again and files a new escalation.'
)
"""The act that lifts a storm pause, appended to every storm escalation's detail."""


def storm_sentinel(project_id: str) -> str:
    """The task_id every storm escalation for *project_id* is filed under."""
    return f'shadow-eval-storm-{project_id}'


def is_storm_record(record: Escalation) -> bool:
    """Whether *record* is an L1 :func:`storm_escalator` filed; one queue serves one project."""
    return (
        record.category == EscalationCategory.SHADOW_EVAL_STORM
        and record.agent_role == SENTINEL_L1_ROLE
    )


def storm_escalator(
    queue: EscalationQueue | None, project_id: str,
) -> Callable[[StormTrip], Awaitable[None]]:
    """The coordinator's storm sink: one open L1 per project until it is resolved."""
    sentinel = storm_sentinel(project_id)

    async def escalate(trip: StormTrip) -> None:
        await asyncio.to_thread(file_sentinel_l1, queue, _storm_l1(sentinel, trip))

    return escalate


def _storm_l1(sentinel: str, trip: StormTrip) -> SentinelL1:
    return SentinelL1(
        sentinel=sentinel,
        category=EscalationCategory.SHADOW_EVAL_STORM,
        summary=f'Shadow eval paused: the {trip.cause.value} guard tripped',
        detail=f'{trip.detail}\n\n{STORM_LIFT_ACT}',
        suggested_action='investigate_shadow_storm',
    )


class StormAnswerOutcome(StrEnum):
    """What answering a storm escalation's resolution did to the pause."""

    LIFTED = 'lifted'
    NO_PAUSE = 'no_pause'
    PAUSE_KEPT = 'pause_kept'
    NO_COORDINATOR = 'no_coordinator'
    STILL_OPEN = 'still_open'


@dataclass(frozen=True)
class StormAnswer:
    outcome: StormAnswerOutcome
    note: str


_UNATTRIBUTED = 'unattributed'
"""Who a lift is attributed to when the resolved record names nobody."""


async def answer_storm_resolution(
    record: Escalation,
    parent: Escalation | None,
    *,
    coordinator: ShadowCoordinator | None,
    queue: EscalationQueue | None,
) -> StormAnswer:
    """Answer a closed storm escalation: only an explicit action 'resume' lifts the pause.

    The explicit action is the record's own, or for a cascade member its parent
    L2's. A close with no recorded action never lifts, so an in-process sweep
    cannot resume shadow eval. The outcome is appended to the record's
    resolution; a record still open is left untouched.
    """
    if record.status == 'pending':
        answer = StormAnswer(StormAnswerOutcome.STILL_OPEN, '')
        logger.info('shadow storm: %s is still open; nothing to answer', record.id)
        return answer
    action = record.resolution_action or (parent.resolution_action if parent else None)
    if action != STORM_RESUME_ACTION:
        answer = StormAnswer(StormAnswerOutcome.PAUSE_KEPT, _pause_kept_note(action))
    elif coordinator is None:
        answer = StormAnswer(StormAnswerOutcome.NO_COORDINATOR, _NO_COORDINATOR_NOTE)
    else:
        lifted_by = record.resolved_by or _UNATTRIBUTED
        cleared = await coordinator.resume(lifted_by=lifted_by, escalation_id=record.id)
        answer = (
            StormAnswer(StormAnswerOutcome.NO_PAUSE, _NO_PAUSE_NOTE)
            if cleared is None
            else StormAnswer(StormAnswerOutcome.LIFTED, _lifted_note(lifted_by, cleared))
        )
    logger.info('shadow storm: answered %s: %s', record.id, answer.outcome.value)
    await _append_note(queue, record.id, answer.note)
    return answer


_NO_PAUSE_NOTE = (
    f"Shadow eval storm: action {STORM_RESUME_ACTION!r} found no pause standing; nothing was lifted."
)
_NO_COORDINATOR_NOTE = (
    f"Shadow eval storm: action {STORM_RESUME_ACTION!r} was not applied, because no shadow "
    'coordinator is running; the pause stands.'
)


def _pause_kept_note(action: str | None) -> str:
    how = 'with no recorded action' if action is None else f'with action {action!r}'
    return (
        f'Shadow eval storm: resolved {how}, so the pause stands; '
        f'only action {STORM_RESUME_ACTION!r} lifts it.'
    )


def _lifted_note(lifted_by: str, cleared: ShadowStormRecord) -> str:
    cause = cleared.cause.value if cleared.cause is not None else 'unknown'
    paused_at = cleared.paused_at.isoformat() if cleared.paused_at is not None else 'unknown'
    return (
        f'Shadow eval storm pause lifted by {lifted_by}: cleared the {cause} pause from '
        f'{paused_at}; every storm window restarts now. Cleared detail: {cleared.detail}'
    )


async def _append_note(queue: EscalationQueue | None, escalation_id: str, note: str) -> None:
    """Append *note* to the closed record's resolution; best-effort, never raises."""
    if queue is None:
        return
    try:
        await asyncio.to_thread(
            queue.patch_resolution_metadata, escalation_id, append_to_resolution=note,
        )
    except Exception:
        logger.warning(
            'shadow storm: could not note the answer on %s', escalation_id, exc_info=True,
        )


def _utc_now() -> datetime:
    return datetime.now(UTC)


def build_shadow_coordinator(
    config: OrchestratorConfig,
    *,
    run_store: RunStore | None,
    event_store: EventStore | None,
    cost_store: CostStore | None,
    escalation_queue: EscalationQueue | None,
    scheduler: TaskRecordSource,
    git_ops: GitOps,
    usage_gate: UsageGate | None,
    run_id: str,
) -> ShadowCoordinator | None:
    """The run's coordinator, or None (logged) when this run cannot host one.

    It is built while ``shadow_eval.enabled`` is false too, holding the live
    ``shadow_eval`` and ``psi_admission`` submodels, so a hot-reloaded
    enable takes effect without a restart.
    """
    if run_store is None or event_store is None or cost_store is None:
        stores = (('run_store', run_store), ('event_store', event_store), ('cost_store', cost_store))
        missing = ', '.join(name for name, store in stores if store is None)
        logger.warning('shadow eval: no coordinator this run, missing %s', missing)
        return None
    project_id = config.fused_memory.project_id
    steward = _steward_wiring(config, escalation_queue, usage_gate)
    deps = ShadowCoordinatorDeps(
        store=run_store,
        events=event_store,
        costs=cost_store,
        runner=_shape_runners(config, usage_gate, steward),
        escalate=storm_escalator(escalation_queue, project_id),
        clock=_utc_now,
        isolation=functools.partial(shadow_isolation_available, config),
        read_host_sample=functools.partial(read_psi_sample, project_id=project_id),
        psi_config=config.psi_admission,
        read_task=scheduler.read_task,
        read_production_plan=production_plan_reader(git_ops),
        budget_spend=budget_spend_pricer(config, os.environ),
        steward=None if steward is None else steward.deps,
    )
    try:
        return ShadowCoordinator(
            config.shadow_eval, deps,
            project_id=project_id, run_id=run_id, incumbents=incumbent_names(config),
        )
    except ValueError as exc:
        logger.warning('shadow eval: no coordinator for project %r: %s', project_id, exc)
        return None
