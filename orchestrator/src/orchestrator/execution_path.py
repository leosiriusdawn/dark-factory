"""Which path a dispatch takes: the full pipeline, the SIMPLE_TASK session or the LEAF_OWNER session.

:func:`select_execution_path` is the one decision point, a pure function of
the task dict and three config values; ``workflow.py`` only adapts its
``TaskWorkflow`` state to it, emits the selection and runs the chosen session.

Precedence, first match wins:

1. Runtime vetoes send every dispatch to the pipeline whatever its task
   declares: an initial plan (eval mode), ``metadata.force_full_path``,
   ``metadata.auto_eval_redo``, and the enforce-mode open-defect veto
   (:func:`orchestrator.defect_tests.vetoes_single_session_path`), because a
   single-session plan check cannot repair a plan and the architect's can.
2. The leaf-owner declaration (``shared.execution_path.declares_leaf_owner``)
   while ``leaf_owner_path.enabled``. Under ``trial_arms='task_id_parity'``
   an odd integer id is the control arm and runs the pipeline, even when the
   task also declares ``complexity='simple'``. A saturated leaf owner runs the
   pipeline but keeps its arm, so the trial analyses by intention to treat.
3. The simple declaration (``orchestrator.simple_task_gate.is_declared_simple_task``)
   while ``simple_task_enabled``.
4. Otherwise the pipeline.

Saturation is a runtime veto read from ``metadata.routing``
(``RoutingState.simple_saturated`` / ``leaf_owner_saturated``), not part of
either declaration predicate, which stay pure statements of what the author
declared. Once a single-session dispatch has demonstrably exhausted its cap,
the workflow stamps the path's flag and the declaration is retired: every
later dispatch takes the full architect path.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from shared.execution_path import ExecutionPath, declares_leaf_owner
from shared.task_metadata import RoutingState

from orchestrator.agents import roles
from orchestrator.agents.roles import AgentRole
from orchestrator.defect_tests import PlanCheckSite, declared_defects, vetoes_single_session_path
from orchestrator.defect_tests_config import DefectTestsMode
from orchestrator.leaf_owner_path_config import LeafOwnerPathConfig, TrialArms
from orchestrator.simple_task_gate import is_declared_simple_task

__all__ = [
    'PathSelection',
    'SelectionReason',
    'SingleSessionSpec',
    'select_execution_path',
    'single_session_spec',
]


class SelectionReason(StrEnum):
    """Why a dispatch took its path; each member IS the ``execution_path_selected`` event value."""

    RUNTIME_VETO = 'runtime_veto'
    DECLARED = 'declared'
    SATURATED = 'saturated'
    TRIAL_CONTROL = 'trial_control'
    UNDECLARED = 'undeclared'


@dataclass(frozen=True)
class PathSelection:
    """One dispatch's path, why it was taken, and its trial arm (None when the task is in no arm)."""

    path: ExecutionPath
    reason: SelectionReason
    trial_arm: ExecutionPath | None = None


@dataclass(frozen=True)
class SingleSessionSpec:
    """The role a single-session path dispatches and the plan-check site its plan is checked at."""

    role: AgentRole
    plan_check_site: PlanCheckSite


_SINGLE_SESSION_SPECS: MappingProxyType[ExecutionPath, SingleSessionSpec] = MappingProxyType({
    ExecutionPath.SIMPLE_TASK: SingleSessionSpec(roles.SIMPLE_TASK, PlanCheckSite.SIMPLE_TASK),
    ExecutionPath.LEAF_OWNER: SingleSessionSpec(roles.LEAF_OWNER, PlanCheckSite.LEAF_OWNER),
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
    has_initial_plan: bool,
    simple_task_enabled: bool,
    leaf_owner_path: LeafOwnerPathConfig,
    defect_tests_mode: DefectTestsMode,
) -> PathSelection:
    """The path this dispatch of *task* takes; see the module docstring for the precedence."""
    raw_metadata = task.get('metadata')
    metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
    if _has_runtime_veto(metadata, has_initial_plan=has_initial_plan, defect_tests_mode=defect_tests_mode):
        return PathSelection(ExecutionPath.PIPELINE, SelectionReason.RUNTIME_VETO)

    routing = RoutingState.from_metadata(metadata)
    if leaf_owner_path.enabled and declares_leaf_owner(metadata):
        arm = _trial_arm(task.get('id'), leaf_owner_path.trial_arms)
        if arm is ExecutionPath.PIPELINE:
            return PathSelection(ExecutionPath.PIPELINE, SelectionReason.TRIAL_CONTROL, arm)
        if routing.leaf_owner_saturated:
            return PathSelection(ExecutionPath.PIPELINE, SelectionReason.SATURATED, arm)
        return PathSelection(ExecutionPath.LEAF_OWNER, SelectionReason.DECLARED, arm)

    if simple_task_enabled and is_declared_simple_task({**task, 'metadata': metadata}):
        if routing.simple_saturated:
            return PathSelection(ExecutionPath.PIPELINE, SelectionReason.SATURATED)
        return PathSelection(ExecutionPath.SIMPLE_TASK, SelectionReason.DECLARED)

    return PathSelection(ExecutionPath.PIPELINE, SelectionReason.UNDECLARED)
