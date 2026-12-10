"""Builds one run's shadow coordinator from production's own effect boundaries.

``shadow_eval.py`` owns every shadow policy. This module only binds the
coordinator's dependencies to the run it lives in:
- the run's stores;
- one runner per shape behind ``ShadowRunnerByShape``: the implementer
  shape, consequence leg 1 (the architect shape), consequence leg 2 and the
  end-to-end shape, all writing results to one store;
- the scheduler's live task read;
- the harness's own usage gate, borrowed so a cell waits out a cap exactly as
  production does;
- production's plan on disk, read without being touched, by the coordinator
  at the PLAN -> EXECUTE edge;
- the isolation probe, the host pressure sample and the escalation queue.

Imports point downward only; nothing here imports the harness.
Design: ``plans/live-shadow-eval-prd.md`` (tasks 5388, 5390 and 5391).
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from escalation.categories import EscalationCategory
from shared.psi import read_psi_sample
from shared.task_read import TaskRead

from orchestrator.artifacts import TaskArtifacts
from orchestrator.evals.results import ResultStore
from orchestrator.evals.shadow_architect_runner import ArchitectShadowRunner
from orchestrator.evals.shadow_cell import ShapeNotWired
from orchestrator.evals.shadow_isolation import shadow_isolation_available
from orchestrator.evals.shadow_runner import (
    ConsequenceShadowRunner,
    EndToEndShadowRunner,
    ImplementerShadowRunner,
)
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1
from orchestrator.shadow_eval import (
    CellRequest,
    CellRunOutcome,
    ShadowCoordinator,
    ShadowCoordinatorDeps,
    ShadowRunner,
    StormTrip,
)
from orchestrator.shadow_types import ShadowShape

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue
    from shared.cost_store import CostStore
    from shared.usage_gate import UsageGate

    from orchestrator.config import OrchestratorConfig
    from orchestrator.event_store import EventStore
    from orchestrator.git_ops import GitOps
    from orchestrator.run_store import RunStore

logger = logging.getLogger(__name__)

__all__ = [
    'SHADOW_RESULTS_DIR',
    'SHADOW_SETTLE_INTERVAL_SECS',
    'ShadowRunnerByShape',
    'TaskRecordSource',
    'build_shadow_coordinator',
    'incumbent_names',
    'production_plan_reader',
    'storm_escalator',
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


def _shape_runners(config: OrchestratorConfig, usage_gate: UsageGate | None) -> ShadowRunnerByShape:
    results = ResultStore(Path(config.project_root) / SHADOW_RESULTS_DIR)
    return ShadowRunnerByShape({
        ShadowShape.IMPLEMENTER: ImplementerShadowRunner(config, usage_gate=usage_gate, results=results),
        ShadowShape.ARCHITECT: ArchitectShadowRunner(config, usage_gate=usage_gate, results=results),
        ShadowShape.ARCHITECT_CONSEQUENCE: ConsequenceShadowRunner(
            config, usage_gate=usage_gate, results=results,
        ),
        ShadowShape.END_TO_END: EndToEndShadowRunner(config, usage_gate=usage_gate, results=results),
    })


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


def storm_escalator(
    queue: EscalationQueue | None, project_id: str,
) -> Callable[[StormTrip], Awaitable[None]]:
    """The coordinator's storm sink: one open L1 per project until it is resolved."""
    sentinel = f'shadow-eval-storm-{project_id}'

    async def escalate(trip: StormTrip) -> None:
        await asyncio.to_thread(file_sentinel_l1, queue, _storm_l1(sentinel, trip))

    return escalate


def _storm_l1(sentinel: str, trip: StormTrip) -> SentinelL1:
    return SentinelL1(
        sentinel=sentinel,
        category=EscalationCategory.SHADOW_EVAL_STORM,
        summary=f'Shadow eval paused: the {trip.cause.value} guard tripped',
        detail=trip.detail,
        suggested_action='investigate_shadow_storm',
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
    deps = ShadowCoordinatorDeps(
        store=run_store,
        events=event_store,
        costs=cost_store,
        runner=_shape_runners(config, usage_gate),
        escalate=storm_escalator(escalation_queue, project_id),
        clock=_utc_now,
        isolation=functools.partial(shadow_isolation_available, config),
        read_host_sample=functools.partial(read_psi_sample, project_id=project_id),
        psi_config=config.psi_admission,
        read_task=scheduler.read_task,
        read_production_plan=production_plan_reader(git_ops),
    )
    try:
        return ShadowCoordinator(
            config.shadow_eval, deps,
            project_id=project_id, run_id=run_id, incumbents=incumbent_names(config),
        )
    except ValueError as exc:
        logger.warning('shadow eval: no coordinator for project %r: %s', project_id, exc)
        return None
