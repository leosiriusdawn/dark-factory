"""C4's settle and scoring rules for a shadow cell (plans/live-shadow-eval-prd.md C4).

One purpose: given a cell's persisted ``EvalMetrics`` and the reference its row
settled against, say what the cell scores. The coordinator consumes it for the
consequence leg-2 gate, and theta1's report applies the same rules to the
persisted metrics and the row's reference, so a score is always derived and
never stored as a copy (INV-9). A caller picks the rule by the cell's shape:
only an architect cell is scored as a plan, and only its rule reads one.

``EvalMetrics.composite_score`` as ``collect_metrics`` computed it is NOT the
shadow score of a ``reference_kind=none`` cell: C4 leaves that cell's composite
``None``, never ``0.0``, which only :class:`ImplementerScore` can carry.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from orchestrator.evals.judge import score_plan_structure
from orchestrator.evals.metrics import EvalMetrics, ReviewRoundRecord, compute_composite
from orchestrator.shadow_types import ReferenceKind

__all__ = [
    'ArchitectScore',
    'CellVerdict',
    'ImplementerScore',
    'ShadowReference',
    'consequence_leg_warranted',
    'implementer_verdict',
    'score_architect_cell',
    'score_implementer_cell',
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
