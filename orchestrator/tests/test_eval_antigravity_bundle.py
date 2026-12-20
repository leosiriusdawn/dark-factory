"""The 'gemini-4-neon-high-antigravity' eval candidate: Gemini 4 Neon on the Antigravity plan.

Leo's gate-5393 ruling admits Gemini 4 Neon only through the Antigravity CLI
(agy) on the plan sign-in, never the metered key
(plans/antigravity-harness-probe-2026-12.md). Every pin below is a LITERAL and
never reads the constant it protects (plans/live-shadow-eval-prd.md
correction S7): a pin that reads what it protects guards nothing.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from _agy_signin_fixture import provision_agy_signin

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import load_config
from orchestrator.evals import configs
from orchestrator.evals.configs import (
    CANDIDATE_ENDPOINT_PRICES,
    EVAL_CONFIGS,
    CandidateEndpointPrice,
    EvalConfig,
    get_config_by_name,
    ofat_candidates,
    registered_configs,
)
from orchestrator.evals.credits import NoCreditTariff
from orchestrator.evals.metrics import EndpointKind, RoleUnderTest
from orchestrator.evals.runner import build_eval_orch_config
from orchestrator.evals.shadow_cell import charged_credits
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_open_policy import candidate_has_credentials, cost_basis_of
from orchestrator.shadow_run_contract import CellRequest
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape

ARM = 'gemini-4-neon-high-antigravity'
NEON = 'gemini-4-neon'
_OPENED_AT = datetime(2026, 12, 18, 12, tzinfo=UTC)


def _arm() -> EvalConfig:
    cfg = get_config_by_name(ARM)
    assert cfg is not None, f'{ARM} did not resolve via get_config_by_name'
    return cfg


def _base_config(tmp_path):
    cfg_path = tmp_path / 'orchestrator.yaml'
    cfg_path.write_text(f'project_root: {tmp_path}\n')
    return load_config(cfg_path)


class TestTheArm:
    def test_it_runs_neon_high_on_the_gemini_backend_as_the_implementer(self):
        arm = _arm()
        assert arm.backend == 'gemini'
        assert arm.model == 'gemini-4-neon'
        assert arm.effort == 'high'
        assert arm.role is RoleUnderTest.IMPLEMENTER
        assert arm.endpoint_kind is EndpointKind.VENDOR_CLOUD
        assert arm.env_overrides == {}

    def test_it_is_registered_by_name(self):
        assert ARM in [c.name for c in registered_configs()]

    def test_it_is_opt_in_by_name_only(self):
        assert ARM not in {c.name for c in EVAL_CONFIGS}
        assert ARM not in {c.name for c in ofat_candidates()}

    def test_the_antigravity_plan_models_are_neon_alone(self):
        assert configs.antigravity_plan_models() == frozenset({'gemini-4-neon'})


class TestItsPrice:
    def test_the_list_price_is_neon_on_a_subscription_basis(self):
        assert CANDIDATE_ENDPOINT_PRICES['gemini-4-neon'] == CandidateEndpointPrice(
            3.00, 15.00, CostBasis.SUBSCRIPTION, cached_input_per_1m=0.15,
        )
        assert CANDIDATE_ENDPOINT_PRICES['gemini-4-neon'].cache_write_per_1m is None

    def test_the_open_policy_reads_a_subscription_basis(self):
        assert cost_basis_of(_arm()) is CostBasis.SUBSCRIPTION

    def test_the_unproxied_cell_is_seeded_with_the_neon_list_price(self, tmp_path):
        orch_config = build_eval_orch_config(_arm(), {}, _base_config(tmp_path))

        entry = orch_config.prices['gemini-4-neon']
        assert entry.input_per_1m == 3.0
        assert entry.cached_input_per_1m == 0.15
        assert entry.output_per_1m == 15.0

    def test_a_claude_candidate_keeps_the_base_price_table(self, tmp_path):
        base = _base_config(tmp_path)
        claude = get_config_by_name('implementer-opus-xhigh-control')
        assert claude is not None

        orch_config = build_eval_orch_config(claude, {}, base)

        assert orch_config.prices == base.prices
        assert 'gemini-4-neon' not in orch_config.prices


class TestItsCredentialGate:
    def test_an_empty_signin_home_has_no_credentials(self, tmp_path, monkeypatch):
        monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(tmp_path))
        assert candidate_has_credentials(_arm(), chatgpt_login=True) is False

    def test_a_provisioned_signin_file_is_credentials(self, tmp_path, monkeypatch):
        provision_agy_signin(monkeypatch, tmp_path)
        assert candidate_has_credentials(_arm(), chatgpt_login=True) is True

    def test_the_signin_leaves_every_other_candidates_verdict_alone(self, tmp_path, monkeypatch):
        others = [c for c in registered_configs() if c.backend != 'gemini']
        assert others

        monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(tmp_path / 'unprovisioned'))
        without = {c.name: candidate_has_credentials(c, chatgpt_login=True) for c in others}
        provision_agy_signin(monkeypatch, tmp_path / 'provisioned')
        with_signin = {c.name: candidate_has_credentials(c, chatgpt_login=True) for c in others}

        assert with_signin == without

    @pytest.mark.parametrize('provisioned', [False, True])
    def test_the_claude_control_has_credentials_either_way(self, tmp_path, monkeypatch, provisioned):
        if provisioned:
            provision_agy_signin(monkeypatch, tmp_path)
        else:
            monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(tmp_path))
        control = get_config_by_name('implementer-opus-xhigh-control')
        assert control is not None
        assert candidate_has_credentials(control, chatgpt_login=True) is True


def _subscription_request(candidate: EvalConfig) -> CellRequest:
    cell = ShadowCell(
        cell_id=uuid4().hex,
        project_id='dark_factory',
        task_id='4242',
        shape=ShadowShape.IMPLEMENTER,
        candidate=candidate.name,
        incumbent='incumbent',
        stratum=('df', 'small', 'feature'),
        base_sha='0' * 40,
        state=ShadowCellState.OPENED,
        cost_basis=CostBasis.SUBSCRIPTION,
        configured_model=candidate.model,
        opened_at=_OPENED_AT,
        settle_deadline=_OPENED_AT + timedelta(hours=48),
    )
    return CellRequest(cell=cell, task={'id': '4242'}, candidate=candidate)


class TestItsCredits:
    _TOKENS = TokenUsage(input_tokens=86_486, output_tokens=13_838, cache_read_tokens=849_584)

    def test_an_antigravity_cell_charges_no_credits(self):
        charged = charged_credits(
            _subscription_request(_arm()), self._TOKENS, _OPENED_AT, _OPENED_AT + timedelta(minutes=4),
        )
        assert charged == 0.0

    def test_a_plan_model_with_neither_tariff_nor_antigravity_plan_still_raises(self):
        stray = EvalConfig('stray-plan-arm', 'claude', 'no-such-plan-model', 'high')
        with pytest.raises(NoCreditTariff, match='no-such-plan-model'):
            charged_credits(
                _subscription_request(stray), self._TOKENS, _OPENED_AT, _OPENED_AT + timedelta(minutes=4),
            )
