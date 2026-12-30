"""Which path a dispatch takes: the full pipeline, the SIMPLE_TASK session or the LEAF_OWNER session.

:func:`select_execution_path` is the one decision point, a pure function of
the task dict and three config values; ``workflow.py`` only adapts its
``TaskWorkflow`` state to it, emits the selection and runs the chosen session.

Precedence, first match wins:

1. A task with no single-session declaration in force runs the pipeline.
   The declarations are the leaf-owner one
   (``shared.execution_path.declares_leaf_owner``) while
   ``leaf_owner_path.enabled``, which outranks the simple one
   (``orchestrator.simple_task_gate.is_declared_simple_task``) while
   ``simple_task_enabled``.
2. Runtime vetoes send a declarant to the pipeline whatever it declares: an
   initial plan (eval mode), ``metadata.force_full_path``,
   ``metadata.auto_eval_redo``, and the enforce-mode open-defect veto
   (:func:`orchestrator.defect_tests.vetoes_single_session_path`), because a
   single-session plan check cannot repair a plan and the architect's can. A
   vetoed declarant has no trial arm.
3. Under ``trial_arms='task_id_parity'`` a leaf-owner declarant with an odd
   integer id is the control arm and runs the pipeline, even when the task
   also declares ``complexity='simple'``.
4. A saturated declarant runs the pipeline (see below).
5. A declarant whose worktree already holds a finished STAMPED plan
   (:func:`is_finished_session_plan`) runs the pipeline: an earlier dispatch
   planned and implemented the task, and a re-dispatch (a lock-conflict
   requeue, a resumed escalation, a timeout) resumes that plan through
   ``_plan()``'s revalidation rather than paying for a fresh session, whose
   ``create_plan`` would overwrite the plan.
6. Otherwise the declared path.

A leaf-owner declarant keeps its arm on every path after rule 2, so the trial
analyses by intention to treat.

Saturation is a runtime veto read from ``metadata.routing``
(``RoutingState.simple_saturated`` / ``leaf_owner_saturated``), not part of
either declaration predicate, which stay pure statements of what the author
declared. Once a single-session dispatch has demonstrably exhausted its cap,
the workflow stamps the path's flag and the declaration is retired: every
later dispatch takes the full architect path.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from shared.execution_path import ExecutionPath, declares_leaf_owner
from shared.session_trigger import SpawnSite
from shared.task_metadata import RoutingState

from orchestrator.agents import roles
from orchestrator.agents.roles import AgentRole
from orchestrator.artifacts import Plan, PlanState
from orchestrator.defect_tests import PlanCheckSite, declared_defects, vetoes_single_session_path
from orchestrator.defect_tests_config import DefectTestsMode
from orchestrator.leaf_owner_path_config import LeafOwnerPathConfig, TrialArms
from orchestrator.plan_step_vocabulary import StepStatus
from orchestrator.simple_task_gate import is_declared_simple_task

__all__ = [
    'PathSelection',
    'SelectionReason',
    'SingleSessionSpec',
    'is_finished_session_plan',
    'select_execution_path',
    'single_session_spec',
]


class SelectionReason(StrEnum):
    """Why a dispatch took its path; each member IS the ``execution_path_selected`` event value."""

    # No single-session declaration is in force, whatever else holds.
    UNDECLARED = 'undeclared'
    # A runtime veto overrode a single-session declaration.
    RUNTIME_VETO = 'runtime_veto'
    # A leaf-owner declarant in the trial's control arm.
    TRIAL_CONTROL = 'trial_control'
    # An earlier dispatch on the declared path exhausted its cap.
    SATURATED = 'saturated'
    # An earlier dispatch left a finished plan, which this one resumes.
    PLAN_FINISHED = 'plan_finished'
    # The declared single-session path runs.
    DECLARED = 'declared'


@dataclass(frozen=True)
class PathSelection:
    """One dispatch's path, why it was taken, and its trial arm (None when the task is in no arm)."""

    path: ExecutionPath
    reason: SelectionReason
    trial_arm: ExecutionPath | None = None


@dataclass(frozen=True)
class SingleSessionSpec:
    """The role a single-session path dispatches, the plan-check site its plan is checked at, and the spawn site its session records."""

    role: AgentRole
    plan_check_site: PlanCheckSite
    spawn_site: SpawnSite


_SINGLE_SESSION_SPECS: MappingProxyType[ExecutionPath, SingleSessionSpec] = MappingProxyType({
    ExecutionPath.SIMPLE_TASK: SingleSessionSpec(
        roles.SIMPLE_TASK, PlanCheckSite.SIMPLE_TASK, SpawnSite.SIMPLE_TASK,
    ),
    ExecutionPath.LEAF_OWNER: SingleSessionSpec(
        roles.LEAF_OWNER, PlanCheckSite.LEAF_OWNER, SpawnSite.LEAF_OWNER,
    ),
})


def single_session_spec(path: ExecutionPath) -> SingleSessionSpec:
    """The session spec of a single-session *path*; the pipeline has none and raises ValueError."""
    spec = _SINGLE_SESSION_SPECS.get(path)
    if spec is None:
        raise ValueError(f'execution path {path.value!r} is not a single-session path')
    return spec


def _integer_task_id(task_id: object) -> int | None:
    if isinstance(task_id, bool):
        return None
    if isinstance(task_id, int):
        return task_id
    if isinstance(task_id, str) and task_id.strip().isdecimal():
        return int(task_id.strip())
    return None


def _trial_arm(task_id: object, trial_arms: TrialArms) -> ExecutionPath | None:
    """The arm of a leaf-owner declarant: even ids treated, odd ids control; None when off or the id is not an integer."""
    if trial_arms is TrialArms.OFF:
        return None
    number = _integer_task_id(task_id)
    if number is None:
        return None
    return ExecutionPath.LEAF_OWNER if number % 2 == 0 else ExecutionPath.PIPELINE


def is_finished_session_plan(plan: Mapping[str, object]) -> bool:
    """True iff *plan* is an accepted plan from an earlier dispatch with every step done.

    Accepted means STAMPED: confirmed and stamped by the session that ran
    it. Every plan a dispatch went on to execute is STAMPED, the
    single-session ones included once ``_run_single_session`` confirms them
    INJECTED and stamps them, so it is exactly the state ``_plan()``
    revalidates.
    """
    model = Plan.from_json(plan)
    if model.state is not PlanState.STAMPED:
        return False
    # STAMPED has steps, so this is never vacuously true.
    prerequisites = model.body.get('prerequisites')
    return all(
        step.get('status') == StepStatus.DONE
        for column in (prerequisites if isinstance(prerequisites, tuple) else (), model.steps)
        for step in column
        if isinstance(step, Mapping)
    )


def _declared_single_session_path(
    task: dict[str, Any], metadata: dict[str, Any], *,
    simple_task_enabled: bool, leaf_owner_path: LeafOwnerPathConfig,
) -> ExecutionPath | None:
    if leaf_owner_path.enabled and declares_leaf_owner(metadata):
        return ExecutionPath.LEAF_OWNER
    if simple_task_enabled and is_declared_simple_task({**task, 'metadata': metadata}):
        return ExecutionPath.SIMPLE_TASK
    return None


def _has_runtime_veto(
    metadata: dict[str, Any], *, has_initial_plan: bool, defect_tests_mode: DefectTestsMode,
) -> bool:
    return (
        has_initial_plan
        or bool(metadata.get('force_full_path'))
        or bool(metadata.get('auto_eval_redo'))
        or vetoes_single_session_path(defect_tests_mode, declared_defects(metadata))
    )


def select_execution_path(
    task: dict[str, Any],
    *,
    task_id: str | int,
    has_initial_plan: bool,
    has_finished_plan: bool,
    simple_task_enabled: bool,
    leaf_owner_path: LeafOwnerPathConfig,
    defect_tests_mode: DefectTestsMode,
) -> PathSelection:
    """The path this dispatch of *task* takes; see the module docstring for the precedence.

    *task_id* is the dispatched task's id, the one the trial arm is computed
    from; the task dict's own ``id`` is not read. *has_finished_plan* is
    :func:`is_finished_session_plan` of the worktree's plan.
    """
    raw_metadata = task.get('metadata')
    metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
    declared = _declared_single_session_path(
        task, metadata, simple_task_enabled=simple_task_enabled, leaf_owner_path=leaf_owner_path,
    )
    if declared is None:
        return PathSelection(ExecutionPath.PIPELINE, SelectionReason.UNDECLARED)
    if _has_runtime_veto(metadata, has_initial_plan=has_initial_plan, defect_tests_mode=defect_tests_mode):
        return PathSelection(ExecutionPath.PIPELINE, SelectionReason.RUNTIME_VETO)

    routing = RoutingState.from_metadata(metadata)
    arm: ExecutionPath | None = None
    if declared is ExecutionPath.LEAF_OWNER:
        arm = _trial_arm(task_id, leaf_owner_path.trial_arms)
        if arm is ExecutionPath.PIPELINE:
            return PathSelection(ExecutionPath.PIPELINE, SelectionReason.TRIAL_CONTROL, arm)
        saturated = routing.leaf_owner_saturated
    else:
        saturated = routing.simple_saturated
    if saturated:
        return PathSelection(ExecutionPath.PIPELINE, SelectionReason.SATURATED, arm)
    if has_finished_plan:
        return PathSelection(ExecutionPath.PIPELINE, SelectionReason.PLAN_FINISHED, arm)
    return PathSelection(declared, SelectionReason.DECLARED, arm)
