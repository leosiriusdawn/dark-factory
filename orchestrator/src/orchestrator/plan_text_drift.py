"""Where a plan's task-text stamp is compared with a task's text, and the finding a mismatch yields (plans/task-amendment-delivery-prd.md §9 C1–C3; tasks 4031, 7119)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from shared.task_text_fingerprint import TaskTextDrift, task_text_drift, task_text_fingerprint

from orchestrator.artifacts import plan_task_text_fp
from orchestrator.workflow_types import WorkflowState

__all__ = ['PlanTextDriftFinding', 'PlanTextDriftSite', 'find_plan_text_drift']


class PlanTextDriftSite(StrEnum):
    REVALIDATION = 'revalidation'
    RECOVERED_PLAN = 'recovered_plan'
    MERGE_SUBMISSION = 'merge_submission'

    @property
    def phase(self) -> str:
        """The workflow phase a drift found at this site is filed under."""
        if self is PlanTextDriftSite.MERGE_SUBMISSION:
            return WorkflowState.MERGE.value
        return WorkflowState.PLAN.value


@dataclass(frozen=True)
class PlanTextDriftFinding:
    site: PlanTextDriftSite
    drift: TaskTextDrift
    plan_text_fp: str | None
    task_text_fp: str
    plan_session_id: str

    def event_data(self) -> dict[str, str | None]:
        """The ``EventType.plan_text_drift`` payload."""
        return {
            'site': self.site.value,
            'drift': self.drift.value,
            'plan_text_fp': self.plan_text_fp,
            'task_text_fp': self.task_text_fp,
            'plan_session_id': self.plan_session_id,
        }


def find_plan_text_drift(
    plan: Mapping[str, object], task: Mapping[str, object], *, site: PlanTextDriftSite,
) -> PlanTextDriftFinding | None:
    """How *plan*'s stamp differs from *task*'s description and details; None when it is current."""
    task_fp = task_text_fingerprint(_text(task, 'description'), _text(task, 'details'))
    plan_fp = plan_task_text_fp(plan)
    drift = task_text_drift(plan_fp, task_fp)
    if drift is TaskTextDrift.CURRENT:
        return None
    return PlanTextDriftFinding(
        site=site,
        drift=drift,
        plan_text_fp=plan_fp,
        task_text_fp=task_fp,
        plan_session_id=str(plan.get('_session_id') or ''),
    )


def _text(task: Mapping[str, object], key: str) -> str | None:
    value = task.get(key)
    return value if isinstance(value, str) else None
