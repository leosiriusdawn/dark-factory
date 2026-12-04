"""The plan side of the defect-test contract (task 7052, defect-tests ε)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from shared.defects import (
    DefectDeclaration,
    DefectOrigin,
    DefectProof,
    DefectStatus,
    Exemption,
    ExemptionReason,
    NodeId,
    PlanCheck,
    PlanCheckOutcome,
    ProofOutcome,
    RuledBy,
    Ruling,
    RulingSubject,
    SideOutcome,
    SideResult,
    Withdrawal,
    WithdrawalCode,
    WithdrawalReason,
    mint_human_ref,
)

from orchestrator.defect_tests import plan_reproduces_declared_defects

DECLARED_AT = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
AFTER = (DECLARED_AT + timedelta(hours=1)).isoformat()
BEFORE = (DECLARED_AT - timedelta(hours=1)).isoformat()
REF = mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes')
SECOND_REF = mint_human_ref(datetime(2026, 12, 1, 11, 30, tzinfo=UTC), 'greeting drops a comma')
UNDECLARED_REF = mint_human_ref(datetime(2026, 12, 1, 11, 45, tzinfo=UTC), 'never declared')

_OMITTED = object()


def _accepted_closure_ruling() -> Ruling:
    return Ruling(
        subject=RulingSubject.CLOSURE, accepted=True, ruled_by=RuledBy.REVIEWER, verdict_cycle=1,
    )


def _exemption() -> Exemption:
    return Exemption(reason=ExemptionReason.NEEDS_EXTERNAL_SYSTEM, owner={'type': 'task', 'id': 7052})


def _withdrawal() -> Withdrawal:
    return Withdrawal(reason=WithdrawalReason(reason=WithdrawalCode.TEST_WAS_WRONG))


def _proof(ref: str) -> DefectProof:
    node = NodeId(module_root='orchestrator', path='tests/test_lib.py', name='test_farewell')
    return DefectProof(
        ref=ref,
        outcome=ProofOutcome.PROVEN,
        base_sha='a' * 40,
        tip_sha='b' * 40,
        measured_at=DECLARED_AT,
        node_ids=(node,),
        base=(SideResult(node_id=node, outcome=SideOutcome.FAILED),),
        tip=(SideResult(node_id=node, outcome=SideOutcome.PASSED),),
        duration_s=1.0,
    )


def defect(
    ref: str = REF, status: DefectStatus = DefectStatus.OPEN, *, declared_at: datetime = DECLARED_AT,
) -> DefectDeclaration:
    """A human-origin declaration of *ref* in *status*, with whatever that status needs to cohere."""
    standing: dict[str, object] = {
        DefectStatus.OPEN: {},
        DefectStatus.PENDING: {'closure': _exemption()},
        DefectStatus.PROVEN: {'proof': _proof(ref)},
        DefectStatus.EXEMPTED: {'closure': _exemption(), 'ruling': _accepted_closure_ruling()},
        DefectStatus.WITHDRAWN: {'closure': _withdrawal(), 'ruling': _accepted_closure_ruling()},
    }[status]
    return DefectDeclaration(
        ref=ref,
        origin=DefectOrigin.HUMAN,
        summary=f'the defect {ref} names',
        declared_at=declared_at,
        declared_by='leo',
        status=status,
        **standing,
    )


def step(
    step_type: str,
    *,
    status: str = 'pending',
    reproduces: tuple[str, ...] = (),
    added_at: object = AFTER,
) -> dict[str, object]:
    """A plan.json step; ``added_at=_OMITTED`` leaves the key out."""
    entry: dict[str, object] = {
        'type': step_type, 'description': f'a {step_type} step', 'status': status,
        'commit': None, 'reproduces': list(reproduces),
    }
    if added_at is not _OMITTED:
        entry['added_at'] = added_at
    return entry


def plan(*steps: dict[str, object]) -> dict[str, object]:
    return {
        'task_id': '7052',
        'steps': [{'id': f'step-{n}', **entry} for n, entry in enumerate(steps, start=1)],
    }


def check(plan_doc: dict[str, object], *defects: DefectDeclaration) -> PlanCheck:
    return plan_reproduces_declared_defects(plan_doc, defects)


def ok() -> PlanCheck:
    return PlanCheck(outcome=PlanCheckOutcome.OK)


class TestPlanReproducesDeclaredDefects:
    def test_no_declared_defects_is_ok(self):
        assert check(plan(step('test'), step('impl'))) == ok()

    def test_a_pending_reproducing_test_before_the_first_pending_impl_is_ok(self):
        assert check(plan(step('test', reproduces=(REF,)), step('impl')), defect()) == ok()

    def test_no_step_reproducing_an_open_defect_is_missing(self):
        assert check(plan(step('test'), step('impl')), defect()) == PlanCheck(
            outcome=PlanCheckOutcome.MISSING, defect_refs=(REF,),
        )

    def test_an_impl_step_naming_the_ref_is_not_a_reproduction(self):
        assert check(plan(step('impl', reproduces=(REF,))), defect()).outcome is PlanCheckOutcome.MISSING

    def test_a_plan_with_no_pending_impl_still_needs_a_reproducing_test(self):
        done_plan = plan(step('test', status='done'), step('impl', status='done'))

        assert check(done_plan, defect()).outcome is PlanCheckOutcome.MISSING

    def test_a_reproducing_test_after_the_first_pending_impl_reproduces_after_the_fix(self):
        assert check(plan(step('impl'), step('test', reproduces=(REF,))), defect()) == PlanCheck(
            outcome=PlanCheckOutcome.REPRODUCES_AFTER_FIX, defect_refs=(REF,),
        )

    def test_a_done_reproducing_test_ahead_of_the_pending_impl_counts(self):
        replanned = plan(step('test', status='done', reproduces=(REF,)), step('impl'))

        assert check(replanned, defect()) == ok()

    def test_a_done_impl_step_before_the_reproducing_test_is_no_order_violation(self):
        replanned = plan(step('impl', status='done'), step('test', reproduces=(REF,)), step('impl'))

        assert check(replanned, defect()) == ok()

    @pytest.mark.parametrize(
        'added_at', [BEFORE, _OMITTED, 'not a time', '2026-12-01T13:00:00'],
        ids=['before-declaration', 'missing', 'unparseable', 'naive'],
    )
    def test_an_out_of_scope_pending_impl_ahead_of_the_reproduction_is_ignored(self, added_at):
        replanned = plan(step('impl', added_at=added_at), step('test', reproduces=(REF,)), step('impl'))

        assert check(replanned, defect()) == ok()

    @pytest.mark.parametrize(
        'added_at', [BEFORE, _OMITTED, 'not a time', '2026-12-01T13:00:00'],
        ids=['before-declaration', 'missing', 'unparseable', 'naive'],
    )
    def test_an_out_of_scope_reproducing_test_does_not_count(self, added_at):
        replanned = plan(step('test', reproduces=(REF,), added_at=added_at), step('impl'))

        assert check(replanned, defect()) == PlanCheck(
            outcome=PlanCheckOutcome.MISSING, defect_refs=(REF,),
        )

    def test_a_step_added_at_the_declaration_instant_is_in_scope(self):
        at_declaration = plan(
            step('test', reproduces=(REF,), added_at=DECLARED_AT.isoformat()), step('impl'),
        )

        assert check(at_declaration, defect()) == ok()

    @pytest.mark.parametrize(
        'status',
        [DefectStatus.PENDING, DefectStatus.PROVEN, DefectStatus.EXEMPTED, DefectStatus.WITHDRAWN],
        ids=str,
    )
    def test_a_defect_that_is_not_open_is_not_checked(self, status):
        assert check(plan(step('impl')), defect(status=status)) == ok()

    def test_a_step_reproducing_an_undeclared_ref_is_an_unknown_ref(self):
        unknown = plan(step('test', reproduces=(UNDECLARED_REF,)), step('impl'))

        assert check(unknown) == PlanCheck(
            outcome=PlanCheckOutcome.UNKNOWN_REF, defect_refs=(UNDECLARED_REF,),
        )

    def test_a_step_reproducing_a_declared_closed_ref_is_not_unknown(self):
        closed = plan(step('test', reproduces=(REF,)), step('impl'))

        assert check(closed, defect(status=DefectStatus.WITHDRAWN)) == ok()

    def test_missing_outranks_reproduces_after_fix(self):
        both = plan(step('impl'), step('test', reproduces=(SECOND_REF,)))

        assert check(both, defect(REF), defect(SECOND_REF)) == PlanCheck(
            outcome=PlanCheckOutcome.MISSING, defect_refs=(REF,),
        )

    def test_reproduces_after_fix_outranks_unknown_ref(self):
        both = plan(step('impl'), step('test', reproduces=(REF, UNDECLARED_REF)))

        assert check(both, defect(REF)) == PlanCheck(
            outcome=PlanCheckOutcome.REPRODUCES_AFTER_FIX, defect_refs=(REF,),
        )

    def test_the_refs_carrying_the_reported_outcome_are_sorted(self):
        refs = sorted((REF, SECOND_REF))

        result = check(plan(step('impl')), defect(refs[1]), defect(refs[0]))

        assert result == PlanCheck(outcome=PlanCheckOutcome.MISSING, defect_refs=tuple(refs))
