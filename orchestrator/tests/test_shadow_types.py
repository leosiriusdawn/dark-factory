"""Tests for orchestrator.shadow_types — the closed shadow-cell column vocabularies."""

from __future__ import annotations

import json
from enum import StrEnum

import pytest

from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES
from orchestrator.evals.live_fixture import build_live_fixture
from orchestrator.evals.task_sampler import default_verify_commands
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowStormCause,
    ShadowSubject,
    StewardAction,
)


class TestShadowShape:
    """The closed cell-shape vocabulary (PRD C1) and the shape→plan rule."""

    def test_exactly_the_c1_values_with_steward_appended_last(self):
        assert [s.value for s in ShadowShape] == [
            'implementer',
            'architect',
            'architect-consequence',
            'end-to-end',
            'steward',
        ]

    def test_member_is_a_plain_str_and_json_round_trips(self):
        # C3 types `shape: str`; a StrEnum member satisfies that verbatim and
        # serialises as the bare value (no 'ShadowShape.IMPLEMENTER' leaking
        # into the shadow_cells.shape TEXT column or a persisted result).
        assert isinstance(ShadowShape.IMPLEMENTER, str)
        assert json.dumps(ShadowShape.IMPLEMENTER) == '"implementer"'
        assert json.loads(json.dumps(ShadowShape.IMPLEMENTER)) == 'implementer'

    @pytest.mark.parametrize(
        'raw,member',
        [
            ('implementer', ShadowShape.IMPLEMENTER),
            ('architect', ShadowShape.ARCHITECT),
            ('architect-consequence', ShadowShape.ARCHITECT_CONSEQUENCE),
            ('end-to-end', ShadowShape.END_TO_END),
            ('steward', ShadowShape.STEWARD),
        ],
    )
    def test_string_coercion_recovers_the_member(self, raw, member):
        # A caller holding a value read back from the shadow_cells TEXT column
        # coerces it without a lookup table of its own.
        assert ShadowShape(raw) is member

    @pytest.mark.parametrize(
        'shape,requires_plan',
        [
            (ShadowShape.IMPLEMENTER, True),
            (ShadowShape.ARCHITECT_CONSEQUENCE, True),
            (ShadowShape.ARCHITECT, False),
            (ShadowShape.END_TO_END, False),
            (ShadowShape.STEWARD, False),
        ],
    )
    def test_requires_plan_is_total_over_the_vocabulary(self, shape, requires_plan):
        assert shape.requires_plan is requires_plan

    @pytest.mark.parametrize(
        'shape,subject',
        [
            (ShadowShape.IMPLEMENTER, ShadowSubject.PHASE),
            (ShadowShape.ARCHITECT, ShadowSubject.PHASE),
            (ShadowShape.ARCHITECT_CONSEQUENCE, ShadowSubject.PHASE),
            (ShadowShape.END_TO_END, ShadowSubject.PHASE),
            (ShadowShape.STEWARD, ShadowSubject.L0),
        ],
    )
    def test_subject_is_total_over_the_vocabulary(self, shape, subject):
        assert shape.subject is subject


class TestShadowSubject:
    """What a cell shadows: a workflow phase, or one production L0."""

    def test_values(self):
        assert [s.value for s in ShadowSubject] == ['phase', 'l0']

    def test_phase_settles_against_a_landing_or_nothing(self):
        assert ShadowSubject.PHASE.reference_kinds == frozenset({
            ReferenceKind.LANDED,
            ReferenceKind.NONE,
        })

    def test_l0_settles_against_the_four_l0_dispositions(self):
        assert ShadowSubject.L0.reference_kinds == frozenset({
            ReferenceKind.L0_RESOLVED,
            ReferenceKind.L0_DISMISSED,
            ReferenceKind.L0_ESCALATED,
            ReferenceKind.L0_ABANDONED,
        })

    def test_the_two_reference_vocabularies_partition_reference_kind(self):
        phase = ShadowSubject.PHASE.reference_kinds
        l0 = ShadowSubject.L0.reference_kinds
        assert not (phase & l0)
        assert phase | l0 == frozenset(ReferenceKind)

    @pytest.mark.parametrize(
        'subject,guarded', [(ShadowSubject.PHASE, True), (ShadowSubject.L0, False)],
    )
    def test_only_a_phase_subject_is_cost_ratio_guarded(self, subject, guarded):
        assert subject.cost_ratio_guarded is guarded


def test_cost_basis_values():
    assert issubclass(CostBasis, StrEnum)
    assert [b.value for b in CostBasis] == ['metered', 'subscription']


@pytest.mark.parametrize(
    ('basis', 'imputes'), [(CostBasis.METERED, False), (CostBasis.SUBSCRIPTION, True)],
)
def test_only_a_subscription_arm_imputes_its_dollars(basis, imputes):
    assert basis.imputes_dollars is imputes


class TestShadowCellState:
    """C1's cell lifecycle and the two predicates its invariants hang on."""

    def test_values_are_the_c1_lifecycle_in_order(self):
        assert [s.value for s in ShadowCellState] == [
            'sampled',
            'opened',
            'running',
            'awaiting_reference',
            'settled',
            'cap_excluded',
            'expired',
            'failed',
        ]

    def test_is_terminal(self):
        assert {s for s in ShadowCellState if s.is_terminal} == {
            ShadowCellState.SETTLED,
            ShadowCellState.CAP_EXCLUDED,
            ShadowCellState.EXPIRED,
            ShadowCellState.FAILED,
        }

    def test_requires_reason_is_every_non_settled_terminal_state(self):
        assert {s for s in ShadowCellState if s.requires_reason} == {
            ShadowCellState.CAP_EXCLUDED,
            ShadowCellState.EXPIRED,
            ShadowCellState.FAILED,
        }


_S = ShadowCellState

_LEGAL_SUCCESSORS: dict[ShadowCellState, set[ShadowCellState]] = {
    _S.SAMPLED: {_S.OPENED, _S.FAILED},
    _S.OPENED: {_S.RUNNING, _S.FAILED},
    _S.RUNNING: {_S.AWAITING_REFERENCE, _S.CAP_EXCLUDED, _S.FAILED},
    _S.AWAITING_REFERENCE: {_S.SETTLED, _S.EXPIRED},
    _S.SETTLED: set(),
    _S.CAP_EXCLUDED: set(),
    _S.EXPIRED: set(),
    _S.FAILED: set(),
}


class TestShadowCellLifecycleRules:
    """The successor table and the two state groups the store and coordinator key on."""

    @pytest.mark.parametrize(
        'source,target',
        [(a, b) for a in ShadowCellState for b in ShadowCellState],
        ids=lambda s: s.value,
    )
    def test_may_become_is_exactly_the_successor_table(self, source, target):
        assert source.may_become(target) is (target in _LEGAL_SUCCESSORS[source])

    def test_table_is_monotone_in_declaration_order(self):
        order = list(ShadowCellState)
        allowed = [(a, b) for a in order for b in order if a.may_become(b)]
        assert allowed
        assert all(order.index(b) > order.index(a) for a, b in allowed)

    def test_no_state_may_become_itself(self):
        assert not any(s.may_become(s) for s in ShadowCellState)

    def test_terminal_states_have_no_successor(self):
        for state in ShadowCellState:
            if state.is_terminal:
                assert not any(state.may_become(t) for t in ShadowCellState)

    def test_held_by_run_is_the_three_pre_run_end_states(self):
        assert {s for s in ShadowCellState if s.held_by_run} == {
            _S.SAMPLED,
            _S.OPENED,
            _S.RUNNING,
        }

    def test_stamps_settled_at_is_settled_and_expired(self):
        assert {s for s in ShadowCellState if s.stamps_settled_at} == {
            _S.SETTLED,
            _S.EXPIRED,
        }

    def test_stamps_run_ended_at_is_every_state_a_held_state_leaves_into(self):
        assert {s for s in ShadowCellState if s.stamps_run_ended_at} == {
            _S.AWAITING_REFERENCE,
            _S.CAP_EXCLUDED,
            _S.FAILED,
        }


def test_storm_cause_values():
    assert issubclass(ShadowStormCause, StrEnum)
    assert {c.value for c in ShadowStormCause} == {
        'daily_budget',
        'failure_streak',
        'cost_ratio',
        'cost_unreadable',
    }


def test_reference_kind_values():
    assert [k.value for k in ReferenceKind] == [
        'landed',
        'none',
        'l0_resolved',
        'l0_dismissed',
        'l0_escalated',
        'l0_abandoned',
    ]


def test_only_landed_carries_a_sha():
    assert {k for k in ReferenceKind if k.carries_sha} == {ReferenceKind.LANDED}


def test_steward_action_values():
    assert [a.value for a in StewardAction] == ['resolve', 'dismiss', 'escalate', 'none']


@pytest.mark.parametrize(
    'kind,action',
    [
        (ReferenceKind.LANDED, None),
        (ReferenceKind.NONE, None),
        (ReferenceKind.L0_RESOLVED, StewardAction.RESOLVE),
        (ReferenceKind.L0_DISMISSED, StewardAction.DISMISS),
        (ReferenceKind.L0_ESCALATED, StewardAction.ESCALATE),
        (ReferenceKind.L0_ABANDONED, StewardAction.NONE),
    ],
)
def test_steward_action_is_total_over_reference_kind(kind, action):
    assert kind.steward_action is action


def test_plan_source_values():
    assert [p.value for p in PlanSource] == ['production', 'candidate']


_ALL_MEMBERS: list[StrEnum] = [
    member
    for enum_cls in (
        ShadowShape,
        ShadowSubject,
        CostBasis,
        ShadowCellState,
        ReferenceKind,
        StewardAction,
        PlanSource,
        ShadowStormCause,
    )
    for member in enum_cls
]


@pytest.mark.parametrize('member', _ALL_MEMBERS, ids=lambda m: f'{type(m).__name__}.{m.name}')
def test_every_member_is_a_bare_str_that_round_trips(member: StrEnum):
    assert isinstance(member, str)
    assert json.dumps(member) == json.dumps(member.value)
    assert type(member)(member.value) is member


class TestSingleCopy:
    """The sibling modules consume these exact enums, never a second copy."""

    @pytest.mark.parametrize(
        'model', ['glm-5.3', 'glm-5.3-flash', 'mimo-v2.6-pro', 'mimo-v2.6-flash'],
    )
    def test_candidate_prices_use_the_shadow_types_cost_basis(self, model):
        assert CANDIDATE_ENDPOINT_PRICES[model].cost_basis is CostBasis.SUBSCRIPTION

    @pytest.mark.parametrize('model', sorted(CANDIDATE_ENDPOINT_PRICES))
    def test_a_price_entry_and_its_basis_agree_on_imputed_dollars(self, model):
        price = CANDIDATE_ENDPOINT_PRICES[model]
        assert price.imputed is price.cost_basis.imputes_dollars

    def test_build_live_fixture_accepts_a_shadow_types_shape(self, tmp_path):
        fixture = build_live_fixture(
            {'id': '5382', 'title': 't', 'metadata': {}},
            base_sha='a' * 40,
            project_root=tmp_path,
            plan=None,
            verify_commands=default_verify_commands('df'),
            shape=ShadowShape.ARCHITECT,
            cell_id='01JCELL',
            max_architect_turns=180,
        )
        assert fixture['id'] == 'shadow_5382_01JCELL'
