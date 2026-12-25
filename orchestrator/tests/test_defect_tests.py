"""The plan side of the defect-test contract (task 7052, defect-tests ε)."""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from shared.defects import (
    DEFECT_TEST_RETIREMENTS_METADATA_KEY,
    DEFECTS_METADATA_KEY,
    Declare,
    DeclareClosure,
    DeclareRetirement,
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
    Retirement,
    RetirementCode,
    RetirementReason,
    RuledBy,
    Ruling,
    RulingSubject,
    SideOutcome,
    SideResult,
    Sighting,
    Withdrawal,
    WithdrawalCode,
    WithdrawalReason,
    mint_human_ref,
)
from shared.governed_exceptions import Debt, TaskRef, TicketRef

from orchestrator.defect_tests import (
    PLAN_DEFECT_DECLARATIONS_KEY,
    PlanCheckAction,
    PlanCheckRecord,
    PlanCheckSite,
    declared_defects,
    plan_check_action,
    plan_check_applies,
    plan_defect_declarations,
    plan_reproduces_declared_defects,
    recorded_retirements,
    undelivered_plan_declarations,
    vetoes_single_session_path,
    with_plan_declaration,
)
from orchestrator.defect_tests_config import DefectTestsMode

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
    return Exemption(reason=ExemptionReason.NEEDS_EXTERNAL_SYSTEM, owner=Debt(TaskRef(7052)))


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
    standing: dict[str, Any] = {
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

    def test_a_done_step_reproducing_an_undeclared_ref_is_not_unknown(self):
        done = plan(step('test', status='done', reproduces=(UNDECLARED_REF,)), step('impl'))

        assert check(done) == ok()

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


def _ticket_exemption(reason: ExemptionReason = ExemptionReason.NEEDS_EXTERNAL_SYSTEM) -> Exemption:
    return Exemption(reason=reason, owner=Debt(TicketRef('tkt_01ABC')))


def closure(ref: str = REF, *, exemption: Exemption | None = None) -> DeclareClosure:
    return DeclareClosure(ref=ref, closure=exemption or _ticket_exemption())


def withdrawn(ref: str = REF) -> DeclareClosure:
    return DeclareClosure(ref=ref, closure=_withdrawal())


def retirement(
    ref: str = REF, code: RetirementCode = RetirementCode.FEATURE_REMOVED, *, accepted: bool | None = None,
) -> Retirement:
    ruling = None if accepted is None else Ruling(
        subject=RulingSubject.RETIREMENT, accepted=accepted, ruled_by=RuledBy.REVIEWER, verdict_cycle=1,
    )
    return Retirement(ref=ref, reason=RetirementReason(reason=code), ruling=ruling)


def declare_retirement(ref: str = REF, code: RetirementCode = RetirementCode.FEATURE_REMOVED) -> DeclareRetirement:
    return DeclareRetirement(retirement=retirement(ref, code))


def plan_with_declarations(*entries: object) -> dict[str, object]:
    return {**plan(step('test')), PLAN_DEFECT_DECLARATIONS_KEY: list(entries)}


def _wire(event) -> dict[str, object]:
    return event.model_dump(mode='json')


class TestPlanDefectDeclarations:
    def test_the_key_is_defect_declarations(self):
        assert PLAN_DEFECT_DECLARATIONS_KEY == 'defect_declarations'

    def test_closures_and_retirements_come_back_in_order(self):
        entries = (closure(), declare_retirement(SECOND_REF), withdrawn(SECOND_REF))

        stored = plan_with_declarations(*(_wire(entry) for entry in entries))

        assert plan_defect_declarations(stored) == entries

    def test_an_entry_that_does_not_parse_is_skipped(self):
        stored = plan_with_declarations({'event': 'declare_closure', 'ref': 'not-a-ref'}, 'text', _wire(closure()))

        assert plan_defect_declarations(stored) == (closure(),)

    def test_a_declare_or_sighting_entry_is_skipped(self):
        declare = Declare(declaration=defect())

        stored = plan_with_declarations(_wire(declare), _wire(Sighting(ref=REF)), _wire(closure()))

        assert plan_defect_declarations(stored) == (closure(),)

    @pytest.mark.parametrize(
        'value', [_OMITTED, None, {'ref': REF}, 'not a list'], ids=['absent', 'none', 'dict', 'str'],
    )
    def test_no_readable_list_is_no_declarations(self, value):
        stored = plan(step('test'))
        if value is not _OMITTED:
            stored[PLAN_DEFECT_DECLARATIONS_KEY] = value

        assert plan_defect_declarations(stored) == ()


class TestWithPlanDeclaration:
    def test_the_event_is_appended_as_its_wire_dict(self):
        assert with_plan_declaration([], closure()) == [_wire(closure())]

    def test_an_earlier_entry_of_the_same_kind_and_ref_is_replaced(self):
        earlier = _wire(closure())
        other_ref = _wire(closure(SECOND_REF))
        replacement = withdrawn()

        assert with_plan_declaration([earlier, other_ref], replacement) == [other_ref, _wire(replacement)]

    def test_a_closure_and_a_retirement_for_one_ref_coexist(self):
        existing = [_wire(closure())]

        assert with_plan_declaration(existing, declare_retirement()) == [
            _wire(closure()), _wire(declare_retirement()),
        ]

    def test_a_second_retirement_for_a_ref_replaces_the_first(self):
        first = _wire(declare_retirement())
        second = declare_retirement(code=RetirementCode.TEST_RELOCATED)

        assert with_plan_declaration([first], second) == [_wire(second)]

    def test_the_input_is_not_mutated(self):
        existing = [_wire(closure())]
        before = copy.deepcopy(existing)

        with_plan_declaration(existing, withdrawn())

        assert existing == before


def undelivered(declarations, defects=(), retirements=()):
    return undelivered_plan_declarations(tuple(declarations), tuple(defects), tuple(retirements))


def _rejected(entry: DefectDeclaration, closure_record) -> DefectDeclaration:
    return entry.model_copy(update={
        'closure': closure_record,
        'ruling': Ruling(
            subject=RulingSubject.CLOSURE, accepted=False, ruled_by=RuledBy.REVIEWER, verdict_cycle=1,
        ),
    })


class TestUndeliveredPlanDeclarations:
    def test_a_closure_for_an_absent_entry_is_delivered(self):
        assert undelivered([closure()]) == (closure(),)

    def test_a_closure_for_an_open_entry_without_one_is_delivered(self):
        assert undelivered([closure()], [defect()]) == (closure(),)

    def test_an_unchanged_closure_the_reviewer_rejected_is_not_resent(self):
        rejected = _rejected(defect(), _ticket_exemption())

        assert undelivered([closure()], [rejected]) == ()

    def test_a_changed_closure_after_a_rejection_is_delivered(self):
        rejected = _rejected(defect(), _ticket_exemption())
        changed = closure(exemption=_ticket_exemption(ExemptionReason.NO_RUNNABLE_HARNESS))

        assert undelivered([changed], [rejected]) == (changed,)

    @pytest.mark.parametrize(
        'status',
        [DefectStatus.PENDING, DefectStatus.PROVEN, DefectStatus.EXEMPTED, DefectStatus.WITHDRAWN],
        ids=str,
    )
    def test_a_closure_for_an_entry_that_is_not_open_is_not_delivered(self, status):
        assert undelivered([closure()], [defect(status=status)]) == ()

    def test_a_retirement_with_none_recorded_is_delivered(self):
        assert undelivered([declare_retirement()], [defect()]) == (declare_retirement(),)

    @pytest.mark.parametrize('accepted', [None, True], ids=['pending', 'accepted'])
    def test_a_retirement_already_pending_or_accepted_is_not_delivered(self, accepted):
        assert undelivered([declare_retirement()], retirements=[retirement(accepted=accepted)]) == ()

    def test_a_rejected_retirement_with_the_same_reason_is_not_resent(self):
        assert undelivered([declare_retirement()], retirements=[retirement(accepted=False)]) == ()

    def test_a_rejected_retirement_with_a_different_reason_is_delivered(self):
        relocated = declare_retirement(code=RetirementCode.TEST_RELOCATED)

        assert undelivered([relocated], retirements=[retirement(accepted=False)]) == (relocated,)

    def test_a_retirement_of_another_ref_does_not_hold_one_back(self):
        assert undelivered(
            [declare_retirement()], retirements=[retirement(SECOND_REF)],
        ) == (declare_retirement(),)

    def test_declarations_keep_their_plan_order(self):
        events = (declare_retirement(SECOND_REF), closure(), withdrawn(SECOND_REF))

        assert undelivered(events) == events


class TestTaskRecords:
    def test_readable_defects_and_retirements_come_from_their_metadata_keys(self):
        metadata = {
            DEFECTS_METADATA_KEY: [_wire(defect()), {'ref': 'not a record'}],
            DEFECT_TEST_RETIREMENTS_METADATA_KEY: ['not a record', _wire(retirement())],
        }

        assert declared_defects(metadata) == (defect(),)
        assert recorded_retirements(metadata) == (retirement(),)

    def test_absent_keys_hold_no_records(self):
        assert declared_defects({}) == ()
        assert recorded_retirements({}) == ()


class TestPlanCheckApplies:
    def test_no_defect_and_no_reproduces_does_not_apply(self):
        assert plan_check_applies(plan(step('test'), step('impl')), ()) is False

    def test_a_declared_defect_applies_even_when_not_open(self):
        assert plan_check_applies(plan(step('impl')), (defect(status=DefectStatus.PROVEN),)) is True

    def test_a_step_naming_a_ref_applies_without_a_declared_defect(self):
        assert plan_check_applies(plan(step('test', reproduces=(UNDECLARED_REF,))), ()) is True


def _check(outcome: PlanCheckOutcome) -> PlanCheck:
    refs = () if outcome is PlanCheckOutcome.OK else (REF,)
    return PlanCheck(outcome=outcome, defect_refs=refs)


MISS = _check(PlanCheckOutcome.MISSING)


def action(
    check_result: PlanCheck = MISS,
    *,
    mode: DefectTestsMode = DefectTestsMode.ENFORCE,
    site: PlanCheckSite = PlanCheckSite.PLAN,
    repairs_total: int = 0,
    max_repairs: int = 1,
    repaired: bool = False,
    live_records: bool = True,
) -> PlanCheckAction:
    return plan_check_action(
        check_result, mode=mode, site=site, repairs_total=repairs_total,
        max_repairs=max_repairs, repaired=repaired, live_records=live_records,
    )


class TestPlanCheckAction:
    def test_the_vocabularies(self):
        assert {site.value for site in PlanCheckSite} == {
            'plan', 'replan', 'revalidation_skip', 'simple_task', 'leaf_owner',
        }
        assert {member.value for member in PlanCheckAction} == {
            'proceed', 'repair', 'block', 'fall_through',
        }

    @pytest.mark.parametrize('site', list(PlanCheckSite), ids=str)
    @pytest.mark.parametrize('mode', list(DefectTestsMode), ids=str)
    def test_an_ok_check_proceeds_everywhere(self, site, mode):
        assert action(_check(PlanCheckOutcome.OK), mode=mode, site=site) is PlanCheckAction.PROCEED

    @pytest.mark.parametrize('site', list(PlanCheckSite), ids=str)
    @pytest.mark.parametrize(
        'outcome', [o for o in PlanCheckOutcome if o is not PlanCheckOutcome.OK], ids=str,
    )
    def test_shadow_records_and_proceeds(self, site, outcome):
        assert action(_check(outcome), mode=DefectTestsMode.SHADOW, site=site) is PlanCheckAction.PROCEED

    def test_the_simple_task_site_proceeds_in_enforce(self):
        assert action(site=PlanCheckSite.SIMPLE_TASK) is PlanCheckAction.PROCEED

    def test_the_leaf_owner_site_proceeds_in_enforce(self):
        assert action(site=PlanCheckSite.LEAF_OWNER) is PlanCheckAction.PROCEED

    def test_the_revalidation_skip_falls_through_in_enforce(self):
        assert action(site=PlanCheckSite.REVALIDATION_SKIP) is PlanCheckAction.FALL_THROUGH

    @pytest.mark.parametrize('site', [PlanCheckSite.PLAN, PlanCheckSite.REPLAN], ids=str)
    def test_enforce_repairs_once_within_the_budget(self, site):
        assert action(site=site) is PlanCheckAction.REPAIR

    @pytest.mark.parametrize('site', [PlanCheckSite.PLAN, PlanCheckSite.REPLAN], ids=str)
    def test_enforce_blocks_after_this_gates_repair(self, site):
        assert action(site=site, repaired=True) is PlanCheckAction.BLOCK

    @pytest.mark.parametrize('site', [PlanCheckSite.PLAN, PlanCheckSite.REPLAN], ids=str)
    def test_enforce_blocks_once_the_task_lifetime_budget_is_spent(self, site):
        assert action(site=site, repairs_total=1, max_repairs=1) is PlanCheckAction.BLOCK

    def test_a_zero_budget_blocks_at_once(self):
        assert action(max_repairs=0) is PlanCheckAction.BLOCK

    @pytest.mark.parametrize('site', list(PlanCheckSite), ids=str)
    def test_enforce_does_not_act_on_a_check_against_the_dispatch_snapshot(self, site):
        assert action(site=site, live_records=False) is PlanCheckAction.PROCEED


class TestVetoesSingleSessionPath:
    def test_enforce_with_an_open_defect_vetoes(self):
        assert vetoes_single_session_path(DefectTestsMode.ENFORCE, (defect(),)) is True

    @pytest.mark.parametrize(
        'status',
        [DefectStatus.PENDING, DefectStatus.PROVEN, DefectStatus.EXEMPTED, DefectStatus.WITHDRAWN],
        ids=str,
    )
    def test_enforce_without_an_open_defect_does_not_veto(self, status):
        assert vetoes_single_session_path(DefectTestsMode.ENFORCE, (defect(status=status),)) is False

    @pytest.mark.parametrize('mode', [DefectTestsMode.SHADOW, DefectTestsMode.OFF], ids=str)
    def test_other_modes_never_veto(self, mode):
        assert vetoes_single_session_path(mode, (defect(),)) is False


class TestPlanCheckRecord:
    def test_event_data_is_a_json_dict_of_enum_values(self):
        record = PlanCheckRecord(
            site=PlanCheckSite.REPLAN,
            mode=DefectTestsMode.ENFORCE,
            check=PlanCheck(outcome=PlanCheckOutcome.MISSING, defect_refs=(REF, SECOND_REF)),
            action=PlanCheckAction.REPAIR,
            repairs_total=1,
            live_records=True,
        )

        data = record.event_data()

        assert data == {
            'site': 'replan',
            'mode': 'enforce',
            'outcome': 'missing',
            'defect_refs': [REF, SECOND_REF],
            'action': 'repair',
            'defect_plan_repairs_total': 1,
            'live_records': True,
        }
        assert json.loads(json.dumps(data)) == data
