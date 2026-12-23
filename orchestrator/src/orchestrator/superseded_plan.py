"""A replan ruling retires the plan it supersedes, and the fresh architect is briefed with it as reference (task 7708).

``orchestrator/escalation_rulings.py::superseding_replan_ruling`` decides
whether a ruling supersedes the current plan; this module moves that plan
aside under the task root's ``superseded-plans/`` archive, never deleting or
overwriting, and renders the reference-only briefing section. Built on
``orchestrator.artifacts`` and ``orchestrator.escalation_rulings``; the
workflow and the briefing import this module, never the other way round.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from orchestrator.artifacts import SUPERSEDED_PLANS_DIR, Plan, TaskArtifacts
from orchestrator.escalation_rulings import Ruling, one_line

SUPERSEDED_PLAN_HEADING = '## Superseded Plan (reference only)'


@dataclass(frozen=True)
class SupersededPlan:
    """The plan *ruling* superseded, as archived at *archived_as*."""

    ruling: Ruling
    archived_as: Path
    plan: Plan

    def __deepcopy__(self, memo: dict[int, Any]) -> SupersededPlan:
        """Itself: every field is immutable, and Plan's read-only proxies cannot be deep-copied."""
        return self


def archive_superseded_plan(
    artifacts: TaskArtifacts, ruling: Ruling, *, at: datetime,
) -> SupersededPlan | None:
    """Move plan.json into the superseded-plans archive; None when there is no plan.

    Raises:
        FileExistsError: the archive name is taken; nothing moves.
    """
    with artifacts.plan_mutex():
        plan = artifacts.peek_plan_model()
        if plan is None:
            return None
        target = artifacts.artifact_path(
            f'{SUPERSEDED_PLANS_DIR}/plan.{ruling.escalation_id}.{at:%Y%m%dT%H%M%SZ}.json',
        )
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            raise FileExistsError(f'superseded plan archive {target} already exists')
        artifacts.artifact_path('plan.json').rename(target)
    return SupersededPlan(ruling=ruling, archived_as=target, plan=plan)


def render_superseded_plan_section(superseded: SupersededPlan | None) -> str:
    """The architect's reference-only view of the plan a replan ruling retired; '' for none."""
    if superseded is None:
        return ''
    ruling = superseded.ruling
    files = '\n'.join(f'- `{path}`' for path in _plan_files(superseded.plan)) or '- (none)'
    steps = '\n'.join(_step_line(step) for step in superseded.plan.steps) or '- (none)'
    return (
        f'{SUPERSEDED_PLAN_HEADING}\n\n'
        f'Ruling `{ruling.escalation_id}` changed this task\'s approach and retired its '
        f'previous plan: {one_line(ruling.summary)}\n\n'
        f'- Archived as: `{superseded.archived_as}`\n\n'
        f'Files it declared:\n\n{files}\n\n'
        f'Steps it held:\n\n{steps}\n\n'
        'Plan to the ruling, not to this plan. Never restore these steps wholesale; '
        'reuse a step only where it still fits the ruling. Commits this branch already '
        'carries are listed under Already-Committed Work, for `mark_step_committed`.\n\n'
    )


def _plan_files(plan: Plan) -> tuple[str, ...]:
    files = plan.body.get('files')
    if not isinstance(files, (list, tuple)):
        return ()
    return tuple(str(path) for path in files)


def _step_line(step: Mapping[str, Any]) -> str:
    description = str(step.get('description') or '')
    first_line = one_line(description.splitlines()[0]) if description else ''
    return (
        f"- `{step.get('id', '?')}` {step.get('type', '?')} "
        f"{step.get('status', '?')}: {first_line}"
    )
