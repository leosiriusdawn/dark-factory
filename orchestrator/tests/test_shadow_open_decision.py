"""The pure open policy, ``shadow_open_policy.py`` (plans/live-shadow-eval-prd.md C2).

Which phase moves open which shadow shapes, which candidate roles a shape
admits, whether a block opens, and which of its arms a candidate fact drops.

Sampling is a pure function of (task_id, seed, rate), one draw per task, so
both projects' coordinators cut identically (PRD decision 8). The block walk
is one ordered precedence, sampling first among the resource gates; the arm
walk then drops only the arm whose own candidate facts refuse it.
"""

from __future__ import annotations

import dataclasses
import random

import pytest
from shared.psi import PsiSample

from orchestrator.config import PsiAdmissionConfig, ShadowEvalConfig
from orchestrator.evals.configs import EvalConfig, codex_pi_candidates, get_config_by_name
from orchestrator.evals.metrics import CANDIDATE_ROLES, RoleUnderTest
from orchestrator.event_store import ShadowSkipReason
from orchestrator.shadow_open_policy import (
    ARM_SKIP_REASONS,
    ArmInputs,
    BlockInputs,
    HostVerdict,
    OpenDecision,
    ReopenInputs,
    budget_exhausted,
    candidate_has_credentials,
    cost_basis_of,
    decide_arm,
    decide_block,
    decide_reopen,
    enabled_shapes_opened,
    host_verdict,
    phase_edges,
    sample_point,
    sampled_in,
    shape_admits,
    shapes_triggered_by,
)
from orchestrator.shadow_types import CostBasis, ShadowShape
from orchestrator.workflow_types import WorkflowState

_R = ShadowSkipReason
_W = WorkflowState


def _block_inputs(**overrides) -> BlockInputs:
    """Block inputs that pass every gate; each test fails exactly the gates it names."""
    fields = {
        'task_id': '5387',
        'shape': ShadowShape.IMPLEMENTER,
        'base_sha': 'a' * 40,
        'seed': 0,
        'sample_rate': 1.0,
        'enabled': True,
        'enabled_shapes': frozenset({ShadowShape.IMPLEMENTER}),
        'paused': False,
        'already_open': False,
        'isolation_available': True,
        'spent_usd': 0.0,
        'daily_budget_usd': 50.0,
        'host': HostVerdict.CLEAR,
    }
    fields.update(overrides)
    return BlockInputs(**fields)


def _arm_inputs(**overrides) -> ArmInputs:
    """Arm inputs that pass every arm gate."""
    fields = {
        'candidate': 'glm-5.3-endpoint',
        'has_credentials': True,
        'credits_exhausted_recently': False,
    }
    fields.update(overrides)
    return ArmInputs(**fields)


def _random_block_inputs(rng: random.Random) -> BlockInputs:
    shapes = list(ShadowShape)
    return _block_inputs(
        task_id=str(rng.randrange(10_000)),
        shape=rng.choice(shapes),
        base_sha=rng.choice(['a' * 40, None]),
        seed=rng.randrange(100),
        sample_rate=rng.random(),
        enabled=rng.random() < 0.9,
        enabled_shapes=frozenset(rng.sample(shapes, rng.randrange(len(shapes) + 1))),
        paused=rng.random() < 0.1,
        already_open=rng.random() < 0.1,
        isolation_available=rng.random() < 0.9,
        spent_usd=rng.uniform(0, 60),
        daily_budget_usd=50.0,
        host=rng.choice(list(HostVerdict)),
        parent_cell_id=rng.choice([None, 'leg-one']),
    )


class TestSamplePoint:
    def test_points_are_unit_interval_and_repeatable(self):
        rng = random.Random(5387)
        for _ in range(300):
            args = (str(rng.randrange(10_000)), rng.randrange(100))
            point = sample_point(*args)
            assert 0.0 <= point < 1.0
            assert sample_point(*args) == point

    def test_decide_block_is_a_pure_function_of_its_inputs(self):
        rng = random.Random(5387)
        for _ in range(300):
            inputs = _random_block_inputs(rng)
            assert decide_block(inputs) == decide_block(dataclasses.replace(inputs))

    def test_the_golden_point_pins_cross_process_reproducibility(self):
        # sha256 over the canonical json ["5387",0], first 8 bytes / 2**64. A
        # salted hash() would differ per process and so per project's coordinator.
        point = sample_point('5387', 0)
        assert point == 0.31958401639491785

    def test_raising_the_rate_only_ever_adds_tasks(self):
        rates = [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0]
        for task in range(200):
            point = sample_point(str(task), 3)
            admitted = [sampled_in(point, rate) for rate in rates]
            first_in = admitted.index(True)
            assert all(admitted[first_in:])
            assert admitted[0] is False
            assert admitted[-1] is True

    def test_half_rate_selects_about_half_and_the_seed_changes_the_set(self):
        def selected(seed: int) -> set[int]:
            return {
                task
                for task in range(400)
                if sampled_in(sample_point(str(task), seed), 0.5)
            }

        assert 0.35 <= len(selected(0)) / 400 <= 0.65
        assert selected(0) != selected(1)


def _sampled_out_task() -> str:
    """A task id whose point is at least 0.5 at seed 0, so rate 0.5 samples it out."""
    return next(str(task) for task in range(1000) if sample_point(str(task), 0) >= 0.5)


# Each block gate alone, failed, in the precedence order of decide_block.
_BLOCK_GATE_FAILURES: list[tuple[ShadowSkipReason, dict]] = [
    (_R.SHAPE_DISABLED, {'enabled': False}),
    (_R.SHAPE_DISABLED, {'enabled_shapes': frozenset({ShadowShape.ARCHITECT})}),
    (_R.PAUSED, {'paused': True}),
    (_R.ALREADY_OPEN, {'already_open': True}),
    (_R.SAMPLED_OUT, {'sample_rate': 0.0}),
    (_R.NO_BASE_SHA, {'base_sha': None}),
    (_R.NO_BASE_SHA, {'base_sha': '  '}),
    (_R.ISOLATION_UNAVAILABLE, {'isolation_available': False}),
    (_R.BUDGET_EXHAUSTED, {'spent_usd': 50.0}),
    (_R.HOST_SATURATED, {'host': HostVerdict.SATURATED}),
]

_BLOCK_PRECEDENCE = [
    _R.SHAPE_DISABLED,
    _R.PAUSED,
    _R.ALREADY_OPEN,
    _R.SAMPLED_OUT,
    _R.NO_BASE_SHA,
    _R.ISOLATION_UNAVAILABLE,
    _R.BUDGET_EXHAUSTED,
    _R.HOST_SATURATED,
]

# Each arm gate alone, failed, in the precedence order of decide_arm.
_ARM_GATE_FAILURES: list[tuple[ShadowSkipReason, dict]] = [
    (_R.NO_CREDENTIALS, {'has_credentials': False}),
    (_R.CREDITS_EXHAUSTED, {'credits_exhausted_recently': True}),
]


class TestBlockGatePrecedence:
    def test_all_gates_passing_opens(self):
        assert decide_block(_block_inputs()) == OpenDecision(open=True, reason=None, host=HostVerdict.CLEAR)

    @pytest.mark.parametrize(
        'reason,failure',
        _BLOCK_GATE_FAILURES,
        ids=[f'{reason.value}-{i}' for i, (reason, _) in enumerate(_BLOCK_GATE_FAILURES)],
    )
    def test_each_gate_alone_reports_its_reason(self, reason, failure):
        decision = decide_block(_block_inputs(**failure))

        assert decision.open is False
        assert decision.reason is reason

    def test_a_sampled_out_task_never_reports_a_load_reason(self):
        decision = decide_block(
            _block_inputs(
                task_id=_sampled_out_task(),
                sample_rate=0.5,
                spent_usd=99.0,
                host=HostVerdict.SATURATED,
            ),
        )
        assert decision.reason is _R.SAMPLED_OUT

    @pytest.mark.parametrize(
        'earlier,later',
        [(a, b) for i, a in enumerate(_BLOCK_PRECEDENCE) for b in _BLOCK_PRECEDENCE[i + 1:]],
        ids=lambda r: r.value,
    )
    def test_two_failing_gates_report_the_earlier(self, earlier, later):
        failures = {reason: failure for reason, failure in reversed(_BLOCK_GATE_FAILURES)}
        decision = decide_block(_block_inputs(**{**failures[later], **failures[earlier]}))

        assert decision.reason is earlier

    def test_the_budget_gate_is_the_shared_budget_rule(self):
        assert budget_exhausted(50.0, 50.0) is True
        assert budget_exhausted(49.99, 50.0) is False
        assert decide_block(_block_inputs(spent_usd=49.99)).open is True


class TestArmGatePrecedence:
    def test_an_arm_with_both_facts_clear_is_kept(self):
        assert decide_arm(_arm_inputs()) is None

    @pytest.mark.parametrize(
        'reason,failure',
        _ARM_GATE_FAILURES,
        ids=[reason.value for reason, _ in _ARM_GATE_FAILURES],
    )
    def test_each_arm_gate_alone_reports_its_reason(self, reason, failure):
        assert decide_arm(_arm_inputs(**failure)) is reason

    def test_no_credentials_is_reported_before_credits_exhausted(self):
        decision = decide_arm(_arm_inputs(has_credentials=False, credits_exhausted_recently=True))

        assert decision is _R.NO_CREDENTIALS

    def test_a_role_the_shape_does_not_admit_is_no_arm_gate_reason(self):
        """A mis-roled name is no arm of the block, so the report never counts it as a missed block."""
        assert ShadowSkipReason.ROLE_NOT_ADMITTED not in ARM_SKIP_REASONS


def _consequence_inputs(**overrides) -> BlockInputs:
    return _block_inputs(**{
        'task_id': _sampled_out_task(),
        'shape': ShadowShape.ARCHITECT_CONSEQUENCE,
        'enabled_shapes': frozenset({ShadowShape.ARCHITECT_CONSEQUENCE}),
        'sample_rate': 0.5,
        **overrides,
    })


# Every block gate but sampling, each failed alone, as a consequence leg-2 block meets it.
_CHILD_GATE_FAILURES = [
    (reason, failure) for reason, failure in _BLOCK_GATE_FAILURES if reason is not _R.SAMPLED_OUT
]


class TestConsequenceLegInheritsSampling:
    def test_a_parentless_block_outside_the_rate_is_sampled_out(self):
        assert decide_block(_consequence_inputs()).reason is _R.SAMPLED_OUT

    def test_a_child_block_was_sampled_with_its_parent(self):
        decision = decide_block(_consequence_inputs(parent_cell_id='leg-one'))

        assert decision == OpenDecision(open=True, reason=None, host=HostVerdict.CLEAR)

    @pytest.mark.parametrize(
        'reason,failure',
        _CHILD_GATE_FAILURES,
        ids=[f'{reason.value}-{i}' for i, (reason, _) in enumerate(_CHILD_GATE_FAILURES)],
    )
    def test_every_other_gate_still_refuses_a_child_block(self, reason, failure):
        decision = decide_block(_consequence_inputs(parent_cell_id='leg-one', **failure))

        assert decision.reason is reason


class TestShapeTriggers:
    def test_architect_is_enabled_by_the_consequence_shape_alone(self):
        decision = decide_block(
            _block_inputs(
                shape=ShadowShape.ARCHITECT,
                enabled_shapes=frozenset({ShadowShape.ARCHITECT_CONSEQUENCE}),
            ),
        )
        assert decision.open is True

    def test_plan_entry_triggers_the_live_architect_shapes(self):
        assert shapes_triggered_by(WorkflowState.PLAN, entering=True) == {
            ShadowShape.ARCHITECT,
            ShadowShape.END_TO_END,
        }

    def test_plan_exit_triggers_the_implementer(self):
        assert shapes_triggered_by(WorkflowState.PLAN, entering=False) == {ShadowShape.IMPLEMENTER}

    def test_the_consequence_leg_is_never_phase_triggered(self):
        for phase in WorkflowState:
            for entering in (True, False):
                assert ShadowShape.ARCHITECT_CONSEQUENCE not in shapes_triggered_by(phase, entering)

    def test_other_phases_trigger_nothing(self):
        assert shapes_triggered_by(WorkflowState.EXECUTE, entering=True) == frozenset()


class TestOpenDecision:
    def test_an_open_decision_carries_no_reason(self):
        with pytest.raises(ValueError, match='reason'):
            OpenDecision(open=True, reason=_R.PAUSED, host=HostVerdict.CLEAR)

    def test_a_skip_names_its_reason(self):
        with pytest.raises(ValueError, match='reason'):
            OpenDecision(open=False, reason=None, host=HostVerdict.CLEAR)


def _sample(*, read_ok: bool, pressure: float) -> PsiSample:
    return PsiSample(
        cpu_some10=pressure,
        mem_some10=pressure,
        mem_full10=pressure,
        io_some10=pressure,
        read_ok=read_ok,
    )


class TestHostVerdict:
    def test_an_unreadable_sample_is_its_own_fail_open_arm(self):
        cfg = PsiAdmissionConfig()
        assert host_verdict(_sample(read_ok=False, pressure=99.0), cfg) is HostVerdict.UNREADABLE

    def test_a_saturated_readable_sample(self):
        cfg = PsiAdmissionConfig()
        assert host_verdict(_sample(read_ok=True, pressure=99.0), cfg) is HostVerdict.SATURATED

    def test_a_calm_readable_sample(self):
        cfg = PsiAdmissionConfig()
        assert host_verdict(_sample(read_ok=True, pressure=0.0), cfg) is HostVerdict.CLEAR

    def test_a_disabled_gate_is_clear(self):
        cfg = PsiAdmissionConfig(enabled=False)
        assert host_verdict(_sample(read_ok=True, pressure=99.0), cfg) is HostVerdict.CLEAR

    def test_an_unreadable_host_opens_and_the_decision_says_so(self):
        decision = decide_block(_block_inputs(host=HostVerdict.UNREADABLE))

        assert decision.open is True
        assert decision.host is HostVerdict.UNREADABLE


_MIMO_CANDIDATES = ['mimo-v2.6-pro-endpoint', 'mimo-v2.6-flash-endpoint']
_MIMO_BASE_URL = 'https://token-plan-sgp.xiaomimimo.com/anthropic'
_CODEX_CANDIDATES = [config for config in codex_pi_candidates() if config.backend == 'codex']


class TestCandidateFacts:
    def test_a_blank_endpoint_token_is_no_credentials(self, monkeypatch):
        monkeypatch.setenv('ZAI_API_KEY', '')
        config = get_config_by_name('glm-5.4-endpoint')
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is False

    def test_a_populated_endpoint_token_is_credentials(self, monkeypatch):
        monkeypatch.setenv('ZAI_API_KEY', 'zai-test-key')
        config = get_config_by_name('glm-5.4-endpoint')
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is True

    def test_a_blank_api_key_is_no_credentials(self):
        config = EvalConfig('x', 'claude', 'm', 'high', env_overrides={'ANTHROPIC_API_KEY': ' '})
        assert candidate_has_credentials(config, chatgpt_login=True) is False

    @pytest.mark.parametrize('name', ['claude-sonnet-max', 'claude-opus-high'])
    def test_a_native_config_with_no_credential_key_has_credentials(self, name):
        config = get_config_by_name(name)
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is True

    @pytest.mark.parametrize('candidate', _CODEX_CANDIDATES, ids=lambda config: config.name)
    def test_a_codex_candidate_without_the_chatgpt_login_has_no_credentials(self, candidate):
        assert candidate_has_credentials(candidate, chatgpt_login=False) is False

    @pytest.mark.parametrize('candidate', _CODEX_CANDIDATES, ids=lambda config: config.name)
    def test_a_codex_candidate_with_the_chatgpt_login_has_credentials(self, candidate):
        assert candidate_has_credentials(candidate, chatgpt_login=True) is True

    @pytest.mark.parametrize('name', ['pi-sonnet-control', 'claude-sonnet-max'])
    def test_a_non_codex_candidate_ignores_the_chatgpt_login(self, name):
        config = get_config_by_name(name)
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=False) is True

    @pytest.mark.parametrize('name', ['glm-5.4-endpoint', 'glm-5.3-flash-endpoint'])
    def test_glm_endpoint_candidates_are_subscription(self, name):
        config = get_config_by_name(name)
        assert config is not None
        assert cost_basis_of(config) is CostBasis.SUBSCRIPTION

    @pytest.mark.parametrize('name', _MIMO_CANDIDATES)
    def test_a_blank_mimo_key_is_no_credentials(self, monkeypatch, name):
        monkeypatch.setenv('MIMO_ANTHROPIC_BASE_URL', _MIMO_BASE_URL)
        monkeypatch.setenv('MIMO_API_KEY', '')
        config = get_config_by_name(name)
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is False

    @pytest.mark.parametrize('name', _MIMO_CANDIDATES)
    def test_an_unset_mimo_base_url_is_no_credentials(self, monkeypatch, name):
        monkeypatch.delenv('MIMO_ANTHROPIC_BASE_URL', raising=False)
        monkeypatch.setenv('MIMO_API_KEY', 'tp-test')
        config = get_config_by_name(name)
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is False

    @pytest.mark.parametrize('name', _MIMO_CANDIDATES)
    def test_a_mimo_base_url_and_key_are_credentials(self, monkeypatch, name):
        monkeypatch.setenv('MIMO_ANTHROPIC_BASE_URL', _MIMO_BASE_URL)
        monkeypatch.setenv('MIMO_API_KEY', 'tp-test')
        config = get_config_by_name(name)
        assert config is not None
        assert candidate_has_credentials(config, chatgpt_login=True) is True

    @pytest.mark.parametrize('name', _MIMO_CANDIDATES)
    def test_mimo_endpoint_candidates_are_subscription(self, name):
        config = get_config_by_name(name)
        assert config is not None
        assert cost_basis_of(config) is CostBasis.SUBSCRIPTION

    @pytest.mark.parametrize('name', ['minimax-m3.1-flash-endpoint', 'claude-sonnet-max'])
    def test_minimax_and_native_configs_are_metered(self, name):
        config = get_config_by_name(name)
        assert config is not None
        assert cost_basis_of(config) is CostBasis.METERED


class TestPhaseEdges:
    def test_re_entering_planning_starts_it_again_and_ends_nothing(self):
        assert phase_edges(_W.PLAN, _W.PLAN) == ((_W.PLAN, True),)

    def test_moving_on_to_work_ends_planning_and_enters_execute(self):
        assert phase_edges(_W.PLAN, _W.EXECUTE) == ((_W.PLAN, False), (_W.EXECUTE, True))

    @pytest.mark.parametrize('stop', [_W.BLOCKED, _W.CANCELLED, _W.ESCALATED, _W.DONE])
    def test_leaving_planning_for_a_stop_is_no_completion(self, stop):
        assert phase_edges(_W.PLAN, stop) == ((stop, True),)

    @pytest.mark.parametrize('settled', [_W.DONE, _W.BLOCKED])
    @pytest.mark.parametrize('new', [_W.PLAN, _W.EXECUTE, _W.MERGE])
    def test_a_move_out_of_done_or_blocked_exits_nothing(self, settled, new):
        assert phase_edges(settled, new) == ((new, True),)


_ADMITTED_ROLES = {
    ShadowShape.IMPLEMENTER: {RoleUnderTest.IMPLEMENTER},
    ShadowShape.ARCHITECT: {RoleUnderTest.ARCHITECT},
    ShadowShape.ARCHITECT_CONSEQUENCE: {RoleUnderTest.ARCHITECT},
    ShadowShape.END_TO_END: {RoleUnderTest.IMPLEMENTER, RoleUnderTest.ARCHITECT},
    ShadowShape.STEWARD: {RoleUnderTest.STEWARD},
}


_CANDIDATE_ROLES = sorted(CANDIDATE_ROLES, key=lambda role: role.value)


@pytest.mark.parametrize('shape', list(ShadowShape), ids=[shape.value for shape in ShadowShape])
@pytest.mark.parametrize('role', _CANDIDATE_ROLES, ids=[role.value for role in _CANDIDATE_ROLES])
def test_every_shape_admits_exactly_its_candidate_roles(shape: ShadowShape, role: RoleUnderTest):
    assert shape_admits(shape, role) is (role in _ADMITTED_ROLES[shape])


_EVERY_EDGE = [(phase, entering) for phase in WorkflowState for entering in (True, False)]


class TestEnabledShapesOpened:
    """The enabled shapes a phase edge opens under one config: the notify door's gate."""

    @pytest.mark.parametrize(('phase', 'entering'), _EVERY_EDGE)
    def test_nothing_opens_while_shadow_eval_is_off(self, phase, entering):
        config = ShadowEvalConfig(enabled=False, shapes=list(ShadowShape), candidates=['glm-5.3-endpoint'])

        assert enabled_shapes_opened(config, phase, entering) == ()

    def test_leaving_planning_opens_the_listed_implementer_shape_and_entering_it_does_not(self):
        config = ShadowEvalConfig(enabled=True, shapes=[ShadowShape.IMPLEMENTER])

        assert enabled_shapes_opened(config, WorkflowState.PLAN, False) == (ShadowShape.IMPLEMENTER,)
        assert enabled_shapes_opened(config, WorkflowState.PLAN, True) == ()

    def test_the_consequence_shape_enables_its_architect_leg(self):
        config = ShadowEvalConfig(enabled=True, shapes=[ShadowShape.ARCHITECT_CONSEQUENCE])

        assert enabled_shapes_opened(config, WorkflowState.PLAN, True) == (ShadowShape.ARCHITECT,)

    @pytest.mark.parametrize('end_to_end_candidates', [[], ['glm-5.3-endpoint']], ids=['none', 'one'])
    def test_the_end_to_end_shape_opens_whatever_candidates_it_lists(self, end_to_end_candidates):
        config = ShadowEvalConfig(
            enabled=True,
            shapes=[ShadowShape.END_TO_END],
            candidates=['glm-5.3-endpoint'],
            end_to_end_candidates=end_to_end_candidates,
        )

        assert enabled_shapes_opened(config, WorkflowState.PLAN, True) == (ShadowShape.END_TO_END,)

    @pytest.mark.parametrize(('phase', 'entering'), _EVERY_EDGE)
    def test_the_shapes_come_in_shadow_shape_order(self, phase, entering):
        config = ShadowEvalConfig(enabled=True, shapes=list(reversed(ShadowShape)))

        opened = enabled_shapes_opened(config, phase, entering)

        assert list(opened) == [shape for shape in ShadowShape if shape in opened]
        assert set(opened) <= set(shapes_triggered_by(phase, entering))


# --------------------------------------------------------------------------- #
# The reopen walk (task 11773): the block walk minus its per-task gates        #
# --------------------------------------------------------------------------- #


def _reopen_inputs(**overrides) -> ReopenInputs:
    """Reopen inputs that pass every gate; each test fails exactly the gates it names."""
    fields = {
        'shape': ShadowShape.IMPLEMENTER,
        'enabled': True,
        'enabled_shapes': frozenset({ShadowShape.IMPLEMENTER}),
        'paused': False,
        'isolation_available': True,
        'spent_usd': 0.0,
        'daily_budget_usd': 50.0,
        'host': HostVerdict.CLEAR,
    }
    fields.update(overrides)
    return ReopenInputs(**fields)


# Each case: the shared facts it fails, and the reason the walk gives.
_REOPEN_REFUSALS = [
    ({'enabled': False}, _R.SHAPE_DISABLED),
    ({'enabled_shapes': frozenset({ShadowShape.ARCHITECT})}, _R.SHAPE_DISABLED),
    ({'paused': True}, _R.PAUSED),
    ({'isolation_available': False}, _R.ISOLATION_UNAVAILABLE),
    ({'spent_usd': 50.0}, _R.BUDGET_EXHAUSTED),
    ({'host': HostVerdict.SATURATED}, _R.HOST_SATURATED),
    ({'paused': True, 'host': HostVerdict.SATURATED}, _R.PAUSED),
    ({'isolation_available': False, 'spent_usd': 99.0}, _R.ISOLATION_UNAVAILABLE),
    ({'enabled': False, 'paused': True}, _R.SHAPE_DISABLED),
    ({'spent_usd': 99.0, 'host': HostVerdict.SATURATED}, _R.BUDGET_EXHAUSTED),
]


def _facts_id(case) -> str:
    return ','.join(f'{key}={value!r}' for key, value in case.items())


class TestDecideReopen:
    @pytest.mark.parametrize('host', [HostVerdict.CLEAR, HostVerdict.UNREADABLE])
    def test_all_clear_opens_recording_the_host(self, host):
        decision = decide_reopen(_reopen_inputs(host=host))
        assert decision == OpenDecision(open=True, reason=None, host=host)

    @pytest.mark.parametrize(
        'facts,reason', _REOPEN_REFUSALS, ids=[_facts_id(f) for f, _ in _REOPEN_REFUSALS],
    )
    def test_the_first_refusing_gate_names_the_reason(self, facts, reason):
        decision = decide_reopen(_reopen_inputs(**facts))
        assert decision.open is False
        assert decision.reason is reason

    def test_an_architect_reopen_is_enabled_by_the_consequence_shape(self):
        decision = decide_reopen(_reopen_inputs(
            shape=ShadowShape.ARCHITECT,
            enabled_shapes=frozenset({ShadowShape.ARCHITECT_CONSEQUENCE}),
        ))
        assert decision.open is True

    @pytest.mark.parametrize(
        'facts', [{}, *(f for f, _ in _REOPEN_REFUSALS)],
        ids=['clear', *(_facts_id(f) for f, _ in _REOPEN_REFUSALS)],
    )
    def test_the_reopen_walk_is_the_block_walk_minus_its_per_task_gates(self, facts):
        reopen = decide_reopen(_reopen_inputs(**facts))
        block = decide_block(_block_inputs(**facts))
        assert (reopen.open, reopen.reason, reopen.host) == (block.open, block.reason, block.host)
