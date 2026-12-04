"""The plan side of the defect-test contract, PRD plans/defect-tests-prd.md leaf ε."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from shared.defects import (
    DefectDeclaration,
    DefectStatus,
    MalformedDefectRef,
    PlanCheck,
    PlanCheckOutcome,
    parse_ref,
)

#: The plan.json step key listing the refs of the declared defects a test step reproduces.
STEP_REPRODUCES_KEY = 'reproduces'
#: The plan.json step key holding when the step was added or last replaced, UTC ISO-8601.
STEP_ADDED_AT_KEY = 'added_at'

_TEST_STEP = 'test'
_IMPL_STEP = 'impl'
_PENDING_STEP = 'pending'

#: Most fundamental omission first: a PlanCheck carries one outcome.
_OUTCOME_PRECEDENCE = (
    PlanCheckOutcome.MISSING,
    PlanCheckOutcome.REPRODUCES_AFTER_FIX,
    PlanCheckOutcome.UNKNOWN_REF,
)


@dataclass(frozen=True)
class _StepView:
    """What the plan predicate reads of one plan.json step."""

    is_test: bool
    is_pending_impl: bool
    reproduces: frozenset[str]
    added_at: datetime | None

    def in_scope_for(self, defect: DefectDeclaration) -> bool:
        """Added since *defect* was declared; a step with no readable time is out of scope."""
        return self.added_at is not None and self.added_at >= defect.declared_at

    def reproduces_ref(self, ref: str) -> bool:
        return self.is_test and ref in self.reproduces


def _aware_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.utcoffset() is not None else None


def _refs(value: object) -> frozenset[str]:
    if not isinstance(value, (list, tuple)):
        return frozenset()
    refs: set[str] = set()
    for entry in value:
        try:
            refs.add(parse_ref(entry).ref)
        except MalformedDefectRef:
            continue
    return frozenset(refs)


def _step_view(step: Mapping[str, object]) -> _StepView:
    step_type = step.get('type')
    return _StepView(
        is_test=step_type == _TEST_STEP,
        is_pending_impl=step_type == _IMPL_STEP and step.get('status') == _PENDING_STEP,
        reproduces=_refs(step.get(STEP_REPRODUCES_KEY)),
        added_at=_aware_time(step.get(STEP_ADDED_AT_KEY)),
    )


def _step_views(plan: Mapping[str, object]) -> tuple[_StepView, ...]:
    steps = plan.get('steps')
    if not isinstance(steps, (list, tuple)):
        return ()
    return tuple(_step_view(step) for step in steps if isinstance(step, Mapping))


def _open_defect_outcome(views: Sequence[_StepView], defect: DefectDeclaration) -> PlanCheckOutcome:
    scoped = [view for view in views if view.in_scope_for(defect)]
    reproductions = [index for index, view in enumerate(scoped) if view.reproduces_ref(defect.ref)]
    if not reproductions:
        return PlanCheckOutcome.MISSING
    first_fix = next((index for index, view in enumerate(scoped) if view.is_pending_impl), None)
    if first_fix is not None and reproductions[0] > first_fix:
        return PlanCheckOutcome.REPRODUCES_AFTER_FIX
    return PlanCheckOutcome.OK


def plan_reproduces_declared_defects(
    plan: Mapping[str, object], defects: Iterable[DefectDeclaration],
) -> PlanCheck:
    """Whether *plan* reproduces each open defect of *defects* before its first pending fix.

    For each open defect, only steps added since its declaration count. One of
    them must be a test step whose ``reproduces`` holds the ref (done or not),
    and it must precede the first pending impl step among them; done impl
    steps are never out of order. A step naming a ref the task does not
    declare is an unknown ref. Of several outcomes the plan earns, the
    report is the first of missing, reproduces_after_fix, unknown_ref, with
    the sorted refs that earned it.
    """
    views = _step_views(plan)
    declared = tuple(defects)
    refs_by_outcome: dict[PlanCheckOutcome, set[str]] = {outcome: set() for outcome in PlanCheckOutcome}
    for defect in declared:
        if defect.status is DefectStatus.OPEN:
            refs_by_outcome[_open_defect_outcome(views, defect)].add(defect.ref)
    declared_refs = {defect.ref for defect in declared}
    refs_by_outcome[PlanCheckOutcome.UNKNOWN_REF].update(
        ref for view in views for ref in view.reproduces if ref not in declared_refs
    )
    for outcome in _OUTCOME_PRECEDENCE:
        if refs_by_outcome[outcome]:
            return PlanCheck(outcome=outcome, defect_refs=tuple(sorted(refs_by_outcome[outcome])))
    return PlanCheck(outcome=PlanCheckOutcome.OK)
