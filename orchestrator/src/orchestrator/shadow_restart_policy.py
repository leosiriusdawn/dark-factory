"""What becomes of a shadow cell an orchestrator restart interrupted (task 11773).

A held cell of a gone run either re-runs from scratch, re-opened in place
(``run_store.py::RunStore.reopen_shadow_cell``), or ends ``failed`` with
reason ``lost_to_restarts`` and the refusal that says why. The rules are pure
and applied in order by :func:`restart_end`; the coordinator
(``shadow_eval.py::ShadowCoordinator.reconcile_on_start``) gathers the inputs
and records the outcome. Design: plans/live-shadow-eval-prd.md C1/C2.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from orchestrator.event_store import ShadowSkipReason
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_open_policy import ReopenInputs, decide_reopen
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import ShadowSubject

__all__ = [
    'RESTART_ATTEMPT_LIMIT',
    'RerunRefusal',
    'RestartEnd',
    'restart_end',
]

# A cell interrupted by this many restarts is lost to restarts.
RESTART_ATTEMPT_LIMIT = 3


class RerunRefusal(StrEnum):
    """Why an interrupted cell may not re-run, beyond a reopen gate's skip reason."""

    SHAPE_NOT_RERUN = 'shape_not_rerun'
    ATTEMPTS_SPENT = 'attempts_spent'
    UNKNOWN_CANDIDATE = 'unknown_candidate'
    PLAN_NOT_KEPT = 'plan_not_kept'
    TASK_UNREADABLE = 'task_unreadable'


@dataclass(frozen=True)
class RestartEnd:
    """An interrupted cell ends lost to restarts; ``refusal`` names why."""

    refusal: RerunRefusal | ShadowSkipReason

    @property
    def reason(self) -> CellEndReason:
        return CellEndReason.LOST_TO_RESTARTS


def restart_end(cell: ShadowCell, inputs: ReopenInputs) -> RestartEnd | None:
    """How an interrupted *cell* ends, or ``None`` when it may re-run.

    A steward cell's lineage dies with its process, so it never re-runs.
    Attempts are read before the gates, so a cell out of attempts is named
    so even while a gate also refuses.
    """
    if cell.shape.subject is ShadowSubject.L0:
        return RestartEnd(refusal=RerunRefusal.SHAPE_NOT_RERUN)
    if cell.attempts >= RESTART_ATTEMPT_LIMIT:
        return RestartEnd(refusal=RerunRefusal.ATTEMPTS_SPENT)
    decision = decide_reopen(inputs)
    if decision.reason is not None:
        return RestartEnd(refusal=decision.reason)
    return None
