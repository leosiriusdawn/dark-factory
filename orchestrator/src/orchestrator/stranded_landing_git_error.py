"""One blocking L1 for a stranded task whose landing sha git cannot judge.

A ``git_error`` landing verdict is no claim either way, so the stranded sweep
neither marks the task done nor reverts it.  Once the sweep's landing check
answers ``git_error`` :data:`CONSECUTIVE_GIT_ERRORS_TO_ESCALATE` times in a row
since the task was last dispatched, this files one deduplicated L1 on the task,
which hands the repo repair to a human.  The caller is
``orchestrator/src/orchestrator/harness.py::Harness._reconcile_one_stranded``;
``Harness._launch_slot`` releases a task's count at dispatch.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Protocol

from escalation.categories import EscalationCategory
from escalation.models import Escalation

from orchestrator.merge_lane.landing_evidence import LandingReason

if TYPE_CHECKING:
    from collections.abc import Mapping

    from orchestrator.merge_lane.landing_evidence import LandingVerdict

logger = logging.getLogger(__name__)

CONSECUTIVE_GIT_ERRORS_TO_ESCALATE = 3
STRANDED_LANDING_GIT_ERROR_ROLE = 'harness-stranded-landing-git-error'


class StrandedGitErrorQueue(Protocol):
    """The escalation-queue calls StrandedLandingGitErrorEscalator makes."""

    def has_open_l1(self, task_id: str, *, category: str) -> bool: ...

    def make_id(self, key: str) -> str: ...

    def submit(self, escalation: Escalation) -> object: ...


class StrandedLandingGitErrorEscalator:
    """Counts each stranded task's consecutive ``git_error`` verdicts and escalates a persistent run."""

    def __init__(self, *, main_branch: str) -> None:
        self._main_branch = main_branch
        self._consecutive: dict[str, int] = {}

    def observe(
        self,
        verdict: LandingVerdict,
        *,
        task_id: str,
        task_status: str,
        escalation_queue: StrandedGitErrorQueue | None,
    ) -> str | None:
        """Record the sweep's *verdict* for *task_id*; the filed escalation id, else None."""
        if verdict.reason != LandingReason.git_error:
            self._consecutive.pop(task_id, None)
            return None
        count = self._consecutive.get(task_id, 0) + 1
        self._consecutive[task_id] = count
        if count < CONSECUTIVE_GIT_ERRORS_TO_ESCALATE:
            return None
        filed = _file(
            verdict.probe, task_id=task_id, task_status=task_status, count=count,
            main_branch=self._main_branch, escalation_queue=escalation_queue,
        )
        if filed is not None:
            self._consecutive.pop(task_id, None)
        return filed

    def release(self, task_id: str) -> None:
        """Forget *task_id*'s count: dispatch ends the stranding it was kept for."""
        self._consecutive.pop(task_id, None)


def _file(
    probe: Mapping[str, Any],
    *,
    task_id: str,
    task_status: str,
    count: int,
    main_branch: str,
    escalation_queue: StrandedGitErrorQueue | None,
) -> str | None:
    if escalation_queue is None:
        return None
    try:
        if escalation_queue.has_open_l1(
            task_id, category=EscalationCategory.STRANDED_LANDING_GIT_ERROR,
        ):
            return None
        esc = _build_escalation(
            probe, escalation_id=escalation_queue.make_id(task_id),
            task_id=task_id, task_status=task_status, count=count,
            main_branch=main_branch,
        )
        escalation_queue.submit(esc)
    except Exception:
        logger.warning(
            'Failed to file %s escalation for stranded task %s — continuing without it',
            EscalationCategory.STRANDED_LANDING_GIT_ERROR, task_id, exc_info=True,
        )
        return None
    logger.warning(
        'Stranded task %s: landing check answered git_error %d times in a row '
        'for sha %s; filed %s',
        task_id, count, _judged_sha(probe), esc.id,
    )
    return esc.id


def _build_escalation(
    probe: Mapping[str, Any],
    *,
    escalation_id: str,
    task_id: str,
    task_status: str,
    count: int,
    main_branch: str,
) -> Escalation:
    return Escalation(
        id=escalation_id,
        task_id=task_id,
        agent_role=STRANDED_LANDING_GIT_ERROR_ROLE,
        severity='blocking',
        level=1,
        category=EscalationCategory.STRANDED_LANDING_GIT_ERROR,
        summary=(
            f'Stranded task {task_id}: git could not judge its landing sha '
            f'{_judged_sha(probe)} on {count} landing checks in a row'
        ),
        detail=_render_detail(
            probe, task_id=task_id, task_status=task_status, count=count,
            main_branch=main_branch,
        ),
        suggested_action=(
            'Repair git in project_root so the sha and its first parent resolve, '
            'then resolve this L1; the next stranded sweep re-judges the landing.'
        ),
    )


def _judged_sha(probe: Mapping[str, Any]) -> str | None:
    return probe.get('effect_check_sha') or probe.get('citation')


def _render_detail(
    probe: Mapping[str, Any], *, task_id: str, task_status: str, count: int,
    main_branch: str,
) -> str:
    sha = _judged_sha(probe)
    lines = [
        f'Task: {task_id} (status {task_status})',
        f'Judged sha: {sha}',
        f"git_error stage: {probe.get('git_error_stage')}",
    ]
    if 'exception' in probe:
        lines.append(f"Exception: {probe['exception']}")
    lines += [
        f'git_error landing checks in a row since the last dispatch: {count}',
        '',
        'The sweep neither marked the task done nor reverted it: git_error is no '
        'claim either way.  A revert would re-dispatch work that may already be on '
        f'{main_branch}, and a mark would be unverified.',
        '',
        f'CHECK in project_root: that {sha} and its first parent resolve '
        f'(git rev-parse {sha}^{{commit}} {sha}^1), and that it is an ancestor of '
        f'{main_branch} (git merge-base --is-ancestor {sha} {main_branch}).',
        '',
        'Resolving this L1 makes the next sweep re-judge the sha, and it marks the '
        'task done if the check now verifies.  If the work is genuinely not on '
        f'{main_branch}, re-pend or cancel the task by hand.',
    ]
    return '\n'.join(lines)
