"""The per-iteration re-stamp of a plan an agent may have edited by hand (PRD S9 D3, boundary rows 5c and 5d).

plans/review-all-s9-workflow-phase-spine-and-recovery-ledger-prd.md D3: the
implementer edits plan.json through plan-tools, which keeps its lifecycle,
but a model that rewrites the file itself can strip that lifecycle. The
lifecycle captured before the iteration is put back onto what the iteration
left, never the other way round, and a plan that is not confirmed is never
stamped.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from enum import StrEnum

from orchestrator.artifacts import Plan, PlanLifecycle, PlanState, TaskArtifacts

_STAMPABLE_STATES = frozenset({PlanState.CONFIRMED, PlanState.STAMPED})


class PlanRestamp(StrEnum):
    """What :func:`restamp_after_agent_edit` did to plan.json."""

    STAMPED = 'stamped'
    """The lifecycle survived the iteration; the plan is stamped by the current session."""
    RESTORED = 'restored'
    """A raw edit stripped the lifecycle; the captured one was put back, then stamped."""
    UNCONFIRMED = 'unconfirmed'
    """A raw edit kept lifecycle markers but dropped the confirmation; left unwritten for the architect."""
    NOT_STAMPED = 'not_stamped'
    """Nothing confirmable: no plan, no steps, or no confirmed lifecycle to put back; left unwritten."""


def lifecycle_stripped(lifecycle: PlanLifecycle) -> bool:
    """Whether no lifecycle field but ``schema_version`` is set.

    Every plan write and read-repair stamps the schema version, so its
    presence carries no provenance: a raw edit that kept or regained it
    still lost the lifecycle.
    """
    return replace(lifecycle, schema_version=None) == PlanLifecycle()


def restamp_after_agent_edit(artifacts: TaskArtifacts, pre: Plan | None, *, session_id: str) -> PlanRestamp:
    """Stamp the plan an agent iteration left as *session_id*'s, restoring *pre*'s lifecycle if a raw edit stripped it.

    *pre* is the plan read before the iteration. Only its lifecycle is ever
    written back: the steps and body are always the ones on disk now. A plan
    that does not read CONFIRMED or STAMPED is never stamped, so this never
    raises PlanNotConfirmed.
    """
    with artifacts.plan_mutex():
        post = artifacts.read_plan_model()
        if post is None or post.state is PlanState.SHELL:
            return PlanRestamp.NOT_STAMPED
        if lifecycle_stripped(post.lifecycle):
            if pre is None:
                return PlanRestamp.NOT_STAMPED
            candidate, outcome = post.with_lifecycle(pre.lifecycle), PlanRestamp.RESTORED
            if candidate.state not in _STAMPABLE_STATES:
                return PlanRestamp.NOT_STAMPED
        elif post.state is PlanState.PARTIAL:
            return PlanRestamp.UNCONFIRMED
        else:
            candidate, outcome = post, PlanRestamp.STAMPED
        artifacts.write_plan_model(
            candidate.stamped(
                session_id=session_id, at=datetime.now(UTC).isoformat(), task_text_fp=None, base_commit=None,
            ),
            mutex_held=True,
        )
        return outcome
