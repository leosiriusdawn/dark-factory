"""The plan side of the defect-test contract, PRD plans/defect-tests-prd.md leaf ε."""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import ValidationError
from shared.defects import (
    DEFECT_TEST_RETIREMENTS_METADATA_KEY,
    DEFECTS_METADATA_KEY,
    DeclareClosure,
    DeclareRetirement,
    DefectDeclaration,
    DefectEventKind,
    DefectStatus,
    MalformedDefectRef,
    PlanCheck,
    PlanCheckOutcome,
    Retirement,
    RetirementState,
    parse_declare_event,
    parse_ref,
)

from orchestrator.defect_records import readable_records
from orchestrator.defect_tests_config import DefectTestsMode
from orchestrator.plan_step_vocabulary import StepStatus, StepType

#: The plan.json step key listing the refs of the declared defects a test step reproduces.
STEP_REPRODUCES_KEY = 'reproduces'
#: The plan.json step key holding when the step was added or last replaced, UTC ISO-8601.
STEP_ADDED_AT_KEY = 'added_at'
#: The plan.json key holding the plan's closure and retirement declarations, as event wire dicts.
PLAN_DEFECT_DECLARATIONS_KEY = 'defect_declarations'

PlanDeclaration = DeclareClosure | DeclareRetirement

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
    is_done: bool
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
        is_test=step_type == StepType.TEST,
        is_pending_impl=step_type == StepType.IMPL and step.get('status') == StepStatus.PENDING,
        is_done=step.get('status') == StepStatus.DONE,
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
    steps are never out of order. A step not yet done naming a ref the task
    does not declare is an unknown ref; a done step's refs are not, because
    no plan tool can change that step any more. Of several outcomes the
    plan earns, the report is the first of missing, reproduces_after_fix,
    unknown_ref, with the sorted refs that earned it.
    """
    views = _step_views(plan)
    declared = tuple(defects)
    refs_by_outcome: dict[PlanCheckOutcome, set[str]] = {outcome: set() for outcome in PlanCheckOutcome}
    for defect in declared:
        if defect.status is DefectStatus.OPEN:
            refs_by_outcome[_open_defect_outcome(views, defect)].add(defect.ref)
    declared_refs = {defect.ref for defect in declared}
    refs_by_outcome[PlanCheckOutcome.UNKNOWN_REF].update(
        ref for view in views if not view.is_done for ref in view.reproduces if ref not in declared_refs
    )
    for outcome in _OUTCOME_PRECEDENCE:
        if refs_by_outcome[outcome]:
            return PlanCheck(outcome=outcome, defect_refs=tuple(sorted(refs_by_outcome[outcome])))
    return PlanCheck(outcome=PlanCheckOutcome.OK)


def declared_defects(metadata: Mapping[str, Any]) -> tuple[DefectDeclaration, ...]:
    """The readable ``metadata.defects`` entries of a task."""
    return readable_records(DefectDeclaration, metadata.get(DEFECTS_METADATA_KEY))


def recorded_retirements(metadata: Mapping[str, Any]) -> tuple[Retirement, ...]:
    """The readable ``metadata.defect_test_retirements`` records of a task."""
    return readable_records(Retirement, metadata.get(DEFECT_TEST_RETIREMENTS_METADATA_KEY))


def plan_check_applies(plan: Mapping[str, object], defects: Iterable[DefectDeclaration]) -> bool:
    """Whether a plan check has anything to say: the task declares a defect, or a step names a ref."""
    return bool(tuple(defects)) or any(view.reproduces for view in _step_views(plan))


# --- Plan declarations ---------------------------------------------------------


def _plan_declaration(entry: object) -> PlanDeclaration | None:
    try:
        event = parse_declare_event(entry)
    except ValidationError:
        return None
    return event if isinstance(event, (DeclareClosure, DeclareRetirement)) else None


def _declaration_key(event: PlanDeclaration) -> tuple[DefectEventKind, str]:
    return event.event, event.ref


def plan_defect_declarations(plan: Mapping[str, object]) -> tuple[PlanDeclaration, ...]:
    """The closures and retirements *plan* declares, in order; an unreadable entry is skipped."""
    raw = plan.get(PLAN_DEFECT_DECLARATIONS_KEY)
    if not isinstance(raw, (list, tuple)):
        return ()
    parsed = (_plan_declaration(entry) for entry in raw)
    return tuple(event for event in parsed if event is not None)


def with_plan_declaration(existing: Sequence[object], event: PlanDeclaration) -> list[object]:
    """*existing* with *event*'s wire dict appended in place of any earlier one of its kind and ref."""
    key = _declaration_key(event)
    kept = [
        copy.deepcopy(entry)
        for entry in existing
        if (parsed := _plan_declaration(entry)) is None or _declaration_key(parsed) != key
    ]
    return [*kept, event.model_dump(mode='json')]


def _closure_undelivered(event: DeclareClosure, defects_by_ref: Mapping[str, DefectDeclaration]) -> bool:
    entry = defects_by_ref.get(event.ref)
    if entry is None:
        return True
    return entry.status is DefectStatus.OPEN and entry.closure != event.closure


def _retirement_undelivered(event: DeclareRetirement, retirements: Sequence[Retirement]) -> bool:
    return all(
        recorded.state is RetirementState.REJECTED and recorded.reason != event.retirement.reason
        for recorded in retirements
        if recorded.ref == event.ref
    )


def undelivered_plan_declarations(
    declarations: Sequence[PlanDeclaration],
    defects: Sequence[DefectDeclaration],
    retirements: Sequence[Retirement],
) -> tuple[PlanDeclaration, ...]:
    """The plan declarations the task's records do not hold yet, in plan order.

    A closure goes to a ref the task lacks, or to an open entry whose recorded
    closure differs; an unchanged closure the reviewer rejected stays put. A
    retirement goes when every recorded retirement of its ref was rejected
    for another reason (or there is none).
    """
    defects_by_ref = {defect.ref: defect for defect in defects}
    return tuple(
        event
        for event in declarations
        if (
            _closure_undelivered(event, defects_by_ref)
            if isinstance(event, DeclareClosure)
            else _retirement_undelivered(event, retirements)
        )
    )


# --- The plan gate (PRD I5) ----------------------------------------------------


class PlanCheckSite(StrEnum):
    """Where a plan was produced and checked."""

    PLAN = 'plan'
    REPLAN = 'replan'
    REVALIDATION_SKIP = 'revalidation_skip'
    SIMPLE_TASK = 'simple_task'
    LEAF_OWNER = 'leaf_owner'


class PlanCheckAction(StrEnum):
    """What the workflow does with a checked plan."""

    PROCEED = 'proceed'
    REPAIR = 'repair'
    BLOCK = 'block'
    FALL_THROUGH = 'fall_through'


#: Enforce's answer per site for a failed check; None means repair while the budget allows, else block.
_ENFORCED_ACTION_BY_SITE: Mapping[PlanCheckSite, PlanCheckAction | None] = {
    PlanCheckSite.PLAN: None,
    PlanCheckSite.REPLAN: None,
    PlanCheckSite.REVALIDATION_SKIP: PlanCheckAction.FALL_THROUGH,
    PlanCheckSite.SIMPLE_TASK: PlanCheckAction.PROCEED,
    PlanCheckSite.LEAF_OWNER: PlanCheckAction.PROCEED,
}


def plan_check_action(
    check: PlanCheck,
    *,
    mode: DefectTestsMode,
    site: PlanCheckSite,
    repairs_total: int,
    max_repairs: int,
    repaired: bool,
    live_records: bool,
) -> PlanCheckAction:
    """The I5 plan-gate policy: what *site* does with *check* under *mode* and the repair budget.

    Only enforce acts on a failed check, and only on one made against the
    task's live defect records: a check against the dispatch snapshot
    (*live_records* False) may miss a defect declared since dispatch, so it
    proceeds and is only recorded. A plan or replan is repaired at most
    once per gate call (*repaired*) and while the task-lifetime
    *repairs_total* is under *max_repairs*, else blocked. The revalidation
    skip falls through to the architect path; both single-session paths
    (simple task and leaf owner) are vetoed up front
    (:func:`vetoes_single_session_path`) and here only recorded.
    """
    if check.outcome is PlanCheckOutcome.OK or mode is not DefectTestsMode.ENFORCE or not live_records:
        return PlanCheckAction.PROCEED
    enforced = _ENFORCED_ACTION_BY_SITE[site]
    if enforced is not None:
        return enforced
    if not repaired and repairs_total < max_repairs:
        return PlanCheckAction.REPAIR
    return PlanCheckAction.BLOCK


def vetoes_single_session_path(mode: DefectTestsMode, defects: Iterable[DefectDeclaration]) -> bool:
    """Whether enforce keeps a task with an open defect off both single-session paths.

    The simple-task and leaf-owner sessions plan and implement in one go, so
    their plan check cannot repair a plan; the architect path's can.
    """
    return mode is DefectTestsMode.ENFORCE and any(
        defect.status is DefectStatus.OPEN for defect in defects
    )


@dataclass(frozen=True)
class PlanCheckRecord:
    """One plan check as the ``defect_plan_check`` event records it; *live_records* False means it read the dispatch snapshot."""

    site: PlanCheckSite
    mode: DefectTestsMode
    check: PlanCheck
    action: PlanCheckAction
    repairs_total: int
    live_records: bool

    def event_data(self) -> dict[str, object]:
        return {
            'site': self.site.value,
            'mode': self.mode.value,
            'outcome': self.check.outcome.value,
            'defect_refs': list(self.check.defect_refs),
            'action': self.action.value,
            'defect_plan_repairs_total': self.repairs_total,
            'live_records': self.live_records,
        }
