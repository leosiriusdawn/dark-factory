"""C4's settle and scoring rules for a shadow cell (plans/live-shadow-eval-prd.md C4).

One purpose: which production outcome a phase cell settles against (a landing
read from ``merge_finalized`` or ``train_merged``, or a cancellation read from
the task), and,
given a cell's persisted ``EvalMetrics`` and that reference, what the cell
scores. The coordinator consumes it for the
consequence leg-2 gate, and theta1's report applies the same rules to the
persisted metrics and the row's reference, so a score is always derived and
never stored as a copy (INV-9). A caller picks the rule by the cell's shape:
only an architect cell is scored as a plan, and only its rule reads one.

``EvalMetrics.composite_score`` as ``collect_metrics`` computed it is NOT the
shadow score of a ``reference_kind=none`` cell: C4 leaves that cell's composite
``None``, never ``0.0``, which only :class:`ImplementerScore` can carry.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.task_read import TaskFound, TaskRead
from shared.task_statuses import TaskStatus

from orchestrator.evals.judge import score_plan_structure
from orchestrator.evals.metrics import EvalMetrics, ReviewRoundRecord, compute_composite
from orchestrator.shadow_types import ReferenceKind

__all__ = [
    'ArchitectScore',
    'CellVerdict',
    'ImplementerScore',
    'MergeFinalized',
    'ShadowReference',
    'consequence_leg_warranted',
    'implementer_verdict',
    'score_architect_cell',
    'score_implementer_cell',
    'task_is_cancelled',
]

_PLANNED = 'planned'


@dataclass(frozen=True)
class ShadowReference:
    """What production outcome a cell is scored against; it names a sha iff its kind carries one."""

    kind: ReferenceKind
    sha: str | None = None

    def __post_init__(self) -> None:
        if self.kind.carries_sha and (self.sha is None or not self.sha.strip()):
            raise ValueError(f'a {self.kind.value} reference requires a non-blank sha (got {self.sha!r})')
        if not self.kind.carries_sha and self.sha is not None:
            raise ValueError(f'a {self.kind.value} reference carries no sha (got {self.sha!r})')

    @classmethod
    def landed(cls, sha: str) -> ShadowReference:
        return cls(ReferenceKind.LANDED, sha)

    @classmethod
    def none(cls) -> ShadowReference:
        return cls(ReferenceKind.NONE)


# Only these advance main with a merge_sha. 'superseded' is replaced by a later
# request and 'conflict'/'blocked' may be retried, so none of them is final.
_LANDING_STATES = frozenset({'done', 'done_wip_recovery'})


def task_is_cancelled(read: TaskRead) -> bool:
    """Whether a live task read says the task was cancelled, so it will not land.

    A run that ends blocked or cancelled says nothing of the kind: such a task
    is routinely re-dispatched and lands. An absent or unreadable record, and
    a missing or unknown status, are False.
    """
    if not isinstance(read, TaskFound):
        return False
    try:
        return TaskStatus(read.task.get('status')) is TaskStatus.CANCELLED
    except ValueError:
        return False


def _required_text(payload: Mapping[str, Any], name: str) -> str:
    value = payload.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'merge_finalized payload: {name} must be a non-blank str (got {value!r})')
    return value


@dataclass(frozen=True)
class MergeFinalized:
    """The fields of a ``merge_finalized`` payload that a settle reads, parsed once."""

    task_id: str
    state: str
    merge_sha: str | None

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> MergeFinalized:
        sha = payload.get('merge_sha')
        return cls(
            task_id=_required_text(payload, 'task_id'),
            state=_required_text(payload, 'state'),
            merge_sha=sha if isinstance(sha, str) and sha.strip() else None,
        )

    def reference(self) -> ShadowReference | None:
        """The landed reference, or ``None`` when this outcome landed nothing."""
        if self.state in _LANDING_STATES and self.merge_sha is not None:
            return ShadowReference.landed(self.merge_sha)
        return None


class CellVerdict(StrEnum):
    """Whether an implementer-shaped cell's work is usable, as C4 decides it."""

    USABLE = 'usable'
    """Green gates, and the last review passed on the final tree."""
    NOT_USABLE = 'not_usable'
    """A red or unmeasured gate, or a last review with blocking issues."""
    UNREVIEWED = 'unreviewed'
    """Green gates, but no review passed on the final tree: nothing vouches for it."""


@dataclass(frozen=True)
class ImplementerScore:
    """C4's implementer row: gates, review and verdict always, a composite only against a landing."""

    reference_kind: ReferenceKind
    tests_pass: bool | None
    lint_clean: bool | None
    typecheck_clean: bool | None
    review_blocking_issues: int
    composite_score: float | None
    verdict: CellVerdict


@dataclass(frozen=True)
class ArchitectScore:
    """C4's architect row: the reference-judged quality if landed, else plan structure."""

    reference_kind: ReferenceKind
    terminal_kind: str | None
    plan_quality: float | None
    plan_structure: float | None


def score_implementer_cell(metrics: EvalMetrics, reference: ShadowReference) -> ImplementerScore:
    """Score an ``implementer``, ``end-to-end`` or consequence leg-2 cell."""
    landed = reference.kind is ReferenceKind.LANDED
    return ImplementerScore(
        reference_kind=reference.kind,
        tests_pass=metrics.tests_pass,
        lint_clean=metrics.lint_clean,
        typecheck_clean=metrics.typecheck_clean,
        review_blocking_issues=metrics.review_blocking_issues,
        composite_score=compute_composite(metrics) if landed else None,
        verdict=implementer_verdict(metrics),
    )


def implementer_verdict(metrics: EvalMetrics) -> CellVerdict:
    """The cell's verdict: its gates first, then its last decided review round."""
    if not all(gate is True for gate in (metrics.tests_pass, metrics.lint_clean, metrics.typecheck_clean)):
        return CellVerdict.NOT_USABLE
    last_round = _last_review_round(metrics)
    if last_round is None:
        return CellVerdict.UNREVIEWED
    if last_round['blocking'] > 0:
        return CellVerdict.NOT_USABLE
    reviewed_tree = last_round.get('tree')
    if reviewed_tree is None or reviewed_tree != metrics.final_tree:
        return CellVerdict.UNREVIEWED
    return CellVerdict.USABLE


def _last_review_round(metrics: EvalMetrics) -> ReviewRoundRecord | None:
    return metrics.review_rounds[-1] if metrics.review_rounds else None


def score_architect_cell(
    metrics: EvalMetrics, reference: ShadowReference, plan: dict | None,
) -> ArchitectScore:
    """Score an ``architect`` cell; *plan* is the plan it produced, ``None`` for a decline."""
    if reference.kind is ReferenceKind.LANDED:
        judged = None if metrics.judged_without_reference else metrics.plan_quality
        return ArchitectScore(reference.kind, metrics.terminal_kind, judged, None)
    return ArchitectScore(reference.kind, metrics.terminal_kind, None, score_plan_structure(plan))


def consequence_leg_warranted(metrics: EvalMetrics) -> bool:
    """Whether a leg-1 architect cell produced a plan that leg 2 can implement.

    The last terminal call wins, so a plan followed by a decline is a decline.
    """
    return metrics.terminal_kind == _PLANNED and metrics.plan_steps > 0
