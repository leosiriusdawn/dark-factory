"""Tests for ν's Claude-format-endpoint candidate bundles (task 2479).

Non-incumbent (MiniMax M3.1 Flash, GLM-5.4, GLM-5.3-Flash, DeepSeek V4.1 Flash,
MiMo V2.6 Pro, MiMo V2.6 Flash) +
native-cloud incumbent (Opus/Sonnet) bundles, each a (harness, model) ``EvalConfig``
dispatched via Claude Code against a provider's official Anthropic-format
endpoint (PRD C5: per-role ``ANTHROPIC_BASE_URL``/``ANTHROPIC_AUTH_TOKEN``).

Runtime-behaviour tests only: roster/shape, endpoint+auth env contract,
price-table coverage + λ's ``resolve_cost_usd`` -> ``'price_table'``,
``get_config_by_name`` resolution + ``build_eval_orch_config`` endpoint
propagation, and a literal pin of the dated slate (task 5384). The
env-forwarding wiring itself is already covered by task 2460's
``test_workflow_e2e.py``, and the μ OFAT/matrix driver by task 2478's
``test_eval_driver*.py`` — this module does not re-test either.

Per-test local imports (the ``test_eval_driver_configs.py`` convention) so an
absent symbol fails the one test that needs it, not collection of the file.
"""

from __future__ import annotations

import pytest

# The endpoint slate as LITERALS, pinned by task 5384, extended by task 7991,
# moved to the 2026-11-01 frontier by task 8086, refreshed by task 11726
# and moved to the 2026-12-17 frontier by task 14532, deliberately not read from the ``*_MODEL`` constants: a pin that reads what
# it protects guards nothing (INV-10).
_SLATE_MODELS_BY_NAME = {
    'minimax-m3.1-flash-endpoint': 'MiniMax-M3.1-Flash',
    'glm-5.4-endpoint': 'glm-5.4',
    'glm-5.3-flash-endpoint': 'glm-5.3-flash',
    'deepseek-v4.1-flash-endpoint': 'deepseek-flash',
    'mimo-v2.6-pro-endpoint': 'mimo-v2.6-pro',
    'mimo-v2.6-flash-endpoint': 'mimo-v2.6-flash',
}
# (model, input_per_1m, output_per_1m, cached_input_per_1m, cache_write_per_1m)
# list prices, USD per 1M tokens. None: the provider published no such rate.
_SLATE_LIST_PRICES = [
    ('MiniMax-M3.1-Flash', 0.15, 0.60, None, None),
    ('glm-5.4', 1.40, 4.40, 0.26, 1.40),
    ('glm-5.3-flash', 0.15, 0.50, 0.03, 0.15),
    ('deepseek-flash', 0.30, 1.20, 0.006, 0.30),
    ('mimo-v2.6-pro', 0.435, 0.87, None, None),
    ('mimo-v2.6-flash', 0.14, 0.28, None, None),
]


class TestClaudeEndpointCandidatesRoster:
    """Shape of ``claude_endpoint_candidates()``: incumbents + non-incumbents."""

    def test_returns_non_empty_list_with_unique_names(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        candidates = claude_endpoint_candidates()
        assert candidates
        names = [c.name for c in candidates]
        assert len(names) == len(set(names))

    def test_returns_only_recognized_roles(self):
        """Every candidate's ``role`` is a recognized value.

        Renamed from the former ``test_each_candidate_varies_exactly_one_role``,
        whose name/docstring claimed the "exactly one role varies" invariant
        but whose body only checked role membership — that stronger claim is
        a structural property of ``EvalConfig`` (it carries a single ``role``
        field, so it cannot vary more than one by construction), not
        something a membership check exercises. See
        ``test_non_incumbent_bundles_all_target_the_implementer_role`` below
        for the concrete, testable role invariant ν's bundles actually hold.
        """
        from orchestrator.evals.configs import claude_endpoint_candidates

        candidates = claude_endpoint_candidates()
        assert all(c.role in ('implementer', 'architect') for c in candidates)

    def test_non_incumbent_bundles_all_target_the_implementer_role(self):
        """ν's non-incumbent bundles vary the implementer role only (design
        decision: "Non-incumbent bundles default to role='implementer'") —
        an architect-role ν bundle, and the both-proxied architect×implementer
        matrix, are explicitly out of scope for this task."""
        from orchestrator.evals.configs import (
            DEEPSEEK_MODEL,
            GLM_FLASH_MODEL,
            GLM_MODEL,
            MINIMAX_MODEL,
            claude_endpoint_candidates,
        )

        non_incumbent_models = {
            MINIMAX_MODEL, GLM_MODEL, GLM_FLASH_MODEL, DEEPSEEK_MODEL,
        }
        non_incumbents = [
            c for c in claude_endpoint_candidates() if c.model in non_incumbent_models
        ]
        assert non_incumbents
        assert all(c.role == 'implementer' for c in non_incumbents)

    def test_includes_the_minimax_glm_and_deepseek_models(self):
        """The exact roster, MiMo included, is pinned by
        ``TestEndpointSlatePin::test_roster_is_exactly_the_incumbents_plus_the_pinned_slate``."""
        from orchestrator.evals.configs import (
            DEEPSEEK_MODEL,
            GLM_FLASH_MODEL,
            GLM_MODEL,
            MINIMAX_MODEL,
            claude_endpoint_candidates,
        )

        models = {c.model for c in claude_endpoint_candidates()}
        assert MINIMAX_MODEL in models
        assert GLM_MODEL in models
        assert GLM_FLASH_MODEL in models
        assert DEEPSEEK_MODEL in models

    def test_includes_at_least_two_native_incumbents_opus_and_sonnet(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        # A native incumbent carries no proxy env_overrides — that is what
        # distinguishes it from a proxied non-incumbent bundle (mirrors
        # _cloud_implementer_incumbents' own criterion).
        incumbents = [c for c in claude_endpoint_candidates() if not c.env_overrides]
        assert len(incumbents) >= 2
        models = {c.model for c in incumbents}
        assert 'opus' in models
        assert 'sonnet' in models


class TestEndpointAuthEnvContract:
    """Non-incumbent bundles carry a real endpoint+auth env contract;
    incumbent bundles stay proxy-free (native cloud, no proxy)."""

    def _non_incumbents(self):
        from orchestrator.evals.configs import (
            DEEPSEEK_MODEL,
            GLM_FLASH_MODEL,
            GLM_MODEL,
            MINIMAX_MODEL,
            claude_endpoint_candidates,
        )

        non_incumbent_models = {
            MINIMAX_MODEL, GLM_MODEL, GLM_FLASH_MODEL, DEEPSEEK_MODEL,
        }
        return [c for c in claude_endpoint_candidates() if c.model in non_incumbent_models]

    def test_non_incumbents_carry_claude_backend_and_env_contract(self):
        non_incumbents = self._non_incumbents()
        assert non_incumbents
        for c in non_incumbents:
            assert c.backend == 'claude'
            assert c.env_overrides.get('ANTHROPIC_BASE_URL', '').startswith('https://')
            assert 'ANTHROPIC_AUTH_TOKEN' in c.env_overrides

    def test_non_incumbent_base_urls_carry_the_provider_domain(self):
        from orchestrator.evals.configs import (
            DEEPSEEK_MODEL,
            GLM_FLASH_MODEL,
            GLM_MODEL,
            MINIMAX_MODEL,
        )

        expected_domain = {
            MINIMAX_MODEL: 'minimax',
            GLM_MODEL: 'z.ai',
            GLM_FLASH_MODEL: 'z.ai',
            DEEPSEEK_MODEL: 'deepseek',
        }
        for c in self._non_incumbents():
            assert expected_domain[c.model] in c.env_overrides['ANTHROPIC_BASE_URL']

    def test_monkeypatched_auth_token_env_flows_into_env_overrides(self, monkeypatch):
        from orchestrator.evals.configs import (
            DEEPSEEK_AUTH_TOKEN_ENV,
            DEEPSEEK_MODEL,
            claude_endpoint_candidates,
        )

        monkeypatch.setenv(DEEPSEEK_AUTH_TOKEN_ENV, 'patched-token-xyz')
        candidates = claude_endpoint_candidates()
        bundle = next(c for c in candidates if c.model == DEEPSEEK_MODEL)
        assert bundle.env_overrides['ANTHROPIC_AUTH_TOKEN'] == 'patched-token-xyz'

    def test_missing_auth_token_env_yields_empty_token_and_logs_a_warning(
        self, monkeypatch, caplog,
    ):
        """An operator who forgot to export the provider's token env var gets
        a loud build-time WARNING, not a silent well-formed-looking bundle
        that only fails as an opaque 401 mid-run (loud-over-silent-degradation).
        """
        import logging

        from orchestrator.evals.configs import (
            DEEPSEEK_AUTH_TOKEN_ENV,
            DEEPSEEK_MODEL,
            claude_endpoint_candidates,
        )

        monkeypatch.delenv(DEEPSEEK_AUTH_TOKEN_ENV, raising=False)
        with caplog.at_level(logging.WARNING, logger='orchestrator.evals.configs'):
            candidates = claude_endpoint_candidates()
        bundle = next(c for c in candidates if c.model == DEEPSEEK_MODEL)

        assert bundle.env_overrides['ANTHROPIC_AUTH_TOKEN'] == ''
        assert any(
            record.levelno == logging.WARNING
            and DEEPSEEK_AUTH_TOKEN_ENV in record.getMessage()
            for record in caplog.records
        )

    def test_incumbents_have_no_env_overrides(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        incumbents = [c for c in claude_endpoint_candidates() if c.model in ('opus', 'sonnet')]
        assert incumbents
        assert all(c.backend == 'claude' for c in incumbents)
        assert all(not c.env_overrides for c in incumbents)


_MIMO_BUNDLE_NAMES = ('mimo-v2.6-pro-endpoint', 'mimo-v2.6-flash-endpoint')


class TestMimoEndpointEnvContract:
    """The MiMo base URL and key are both operator env vars (task 7992's contract).

    A Token Plan key answers only on its region's cluster, so the base URL is
    not a literal; with no base URL the key is withheld, which the shadow
    credential gate reads as no_credentials rather than a run that 401s.
    """

    def _mimo_bundles(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        by_name = {c.name: c for c in claude_endpoint_candidates()}
        return [by_name[name] for name in _MIMO_BUNDLE_NAMES]

    def test_a_set_base_url_and_key_flow_through_verbatim(self, monkeypatch):
        base_url = 'https://token-plan-sgp.xiaomimimo.com/anthropic'
        monkeypatch.setenv('MIMO_ANTHROPIC_BASE_URL', base_url)
        monkeypatch.setenv('MIMO_API_KEY', 'tp-test')

        for bundle in self._mimo_bundles():
            assert bundle.backend == 'claude'
            assert bundle.env_overrides['ANTHROPIC_BASE_URL'] == base_url
            assert bundle.env_overrides['ANTHROPIC_AUTH_TOKEN'] == 'tp-test'

    @pytest.mark.parametrize('base_url', [None, '   '], ids=['unset', 'whitespace'])
    def test_a_blank_base_url_withholds_the_key(self, monkeypatch, base_url):
        if base_url is None:
            monkeypatch.delenv('MIMO_ANTHROPIC_BASE_URL', raising=False)
        else:
            monkeypatch.setenv('MIMO_ANTHROPIC_BASE_URL', base_url)
        monkeypatch.setenv('MIMO_API_KEY', 'tp-test')

        for bundle in self._mimo_bundles():
            assert bundle.env_overrides['ANTHROPIC_AUTH_TOKEN'] == ''

    @pytest.mark.parametrize('api_key', ['tp-test', None], ids=['key-set', 'key-unset'])
    def test_a_blank_base_url_warning_blames_the_base_url_not_the_key(
        self, monkeypatch, caplog, api_key,
    ):
        import logging

        monkeypatch.delenv('MIMO_ANTHROPIC_BASE_URL', raising=False)
        if api_key is None:
            monkeypatch.delenv('MIMO_API_KEY', raising=False)
        else:
            monkeypatch.setenv('MIMO_API_KEY', api_key)

        with caplog.at_level(logging.WARNING, logger='orchestrator.evals.configs'):
            self._mimo_bundles()

        warnings = [
            record.getMessage() for record in caplog.records
            if record.levelno == logging.WARNING
        ]
        for name in _MIMO_BUNDLE_NAMES:
            naming_this_bundle = [message for message in warnings if repr(name) in message]
            assert naming_this_bundle, warnings
            for message in naming_this_bundle:
                assert 'no base URL' in message, message
                assert 'MIMO_API_KEY' not in message, message

    def test_resolving_a_static_config_builds_no_endpoint_bundle(self, monkeypatch, caplog):
        import logging

        from orchestrator.evals.configs import get_config_by_name

        monkeypatch.delenv('MIMO_ANTHROPIC_BASE_URL', raising=False)

        with caplog.at_level(logging.WARNING, logger='orchestrator.evals.configs'):
            config = get_config_by_name('claude-opus-high')

        assert config is not None and config.name == 'claude-opus-high'
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING], caplog.text


class TestClaudeEndpointPriceTable:
    """claude_endpoint_price_table(): default seeds + candidate-model prices,
    proven to resolve via λ's resolve_cost_usd (cost_source='price_table')."""

    def test_contains_every_default_price_table_key(self):
        from orchestrator.config import default_price_table
        from orchestrator.evals.configs import claude_endpoint_price_table

        table = claude_endpoint_price_table()
        for key in default_price_table():
            assert key in table

    def test_has_a_valid_entry_for_every_non_incumbent_candidate_model(self):
        from orchestrator.evals.configs import (
            DEEPSEEK_MODEL,
            GLM_FLASH_MODEL,
            GLM_MODEL,
            MINIMAX_MODEL,
            claude_endpoint_candidates,
            claude_endpoint_price_table,
        )

        non_incumbent_models = {
            MINIMAX_MODEL, GLM_MODEL, GLM_FLASH_MODEL, DEEPSEEK_MODEL,
        }
        candidate_models = {
            c.model for c in claude_endpoint_candidates() if c.model in non_incumbent_models
        }
        # Sanity: cross-checks model-key alignment — every non-incumbent
        # candidate model is accounted for (none silently missing).
        assert candidate_models == non_incumbent_models

        table = claude_endpoint_price_table()
        for model in candidate_models:
            entry = table[model]
            assert entry['input_per_1m'] > 0
            assert entry['output_per_1m'] > 0

    def test_resolve_cost_usd_resolves_price_table_for_a_candidate_model(self):
        from orchestrator.agents.token_pricing import TokenUsage
        from orchestrator.evals.configs import DEEPSEEK_MODEL, claude_endpoint_price_table
        from orchestrator.evals.metrics import resolve_cost_usd

        table = claude_endpoint_price_table()
        entry = table[DEEPSEEK_MODEL]
        input_tokens, output_tokens = 10_000, 2_000
        expected_cost = (
            input_tokens * entry['input_per_1m'] + output_tokens * entry['output_per_1m']
        ) / 1_000_000

        cost, cost_source = resolve_cost_usd(
            TokenUsage(input_tokens=input_tokens, output_tokens=output_tokens),
            model=DEEPSEEK_MODEL,
            prices=table,
            cli_cost_usd=99999.0,  # deliberately wrong — must NOT be used
            cli_cost_untrusted=True,
        )

        assert cost_source == 'price_table'
        assert cost == expected_cost


class TestGetConfigByNameAndPropagation:
    """Selection + endpoint propagation — the dispatch-reaches-endpoint signal:
    an OFAT eval run resolves a ν bundle by name and dispatches the
    implementer to its non-incumbent endpoint."""

    def test_get_config_by_name_resolves_a_non_incumbent_bundle(self):
        from orchestrator.evals.configs import GLM_MODEL, get_config_by_name

        cfg = get_config_by_name('glm-5.4-endpoint')
        assert cfg is not None
        assert cfg.model == GLM_MODEL

    def test_build_eval_orch_config_propagates_endpoint_and_model(self, tmp_path):
        # Mirrors test_eval_driver.py::_base_config's load_config() pattern:
        # a minimal YAML setting only project_root, layered over the packaged
        # defaults.yaml through the real production config-load entry point.
        from orchestrator.config import load_config
        from orchestrator.evals.configs import GLM_BASE_URL, get_config_by_name
        from orchestrator.evals.runner import build_eval_orch_config

        cfg_path = tmp_path / 'orchestrator.yaml'
        cfg_path.write_text(f'project_root: {tmp_path}\n')
        base = load_config(cfg_path)

        bundle = get_config_by_name('glm-5.4-endpoint')
        assert bundle is not None

        orch_config = build_eval_orch_config(bundle, {}, base)

        assert orch_config.env_overrides.get('ANTHROPIC_BASE_URL') == GLM_BASE_URL
        assert orch_config.models.implementer == bundle.model



class TestCacheAwareCandidatePricing:
    """A candidate's cache reads and writes reach its eval cost_usd.

    The usage is the measured endpoint__46074e01 glm-5.3 cell, whose recorded
    cost_usd of 0.056833 priced only its uncached input and output. It is
    priced here at GLM_MODEL's rates: glm-5.4 lists the same 1.40/0.26/4.40.
    """

    @staticmethod
    def _measured_usage():
        from orchestrator.agents.token_pricing import TokenUsage

        return TokenUsage(
            input_tokens=1_193,
            output_tokens=12_537,
            cache_read_tokens=1_370_402,
            cache_create_tokens=13_702,
        )

    def test_glm_cell_prices_its_cache_tokens(self):
        from orchestrator.evals.configs import GLM_MODEL, claude_endpoint_price_table
        from orchestrator.evals.metrics import resolve_cost_usd

        resolved = resolve_cost_usd(
            self._measured_usage(),
            model=GLM_MODEL,
            prices=claude_endpoint_price_table(),
            cli_cost_usd=0.0,
            cli_cost_untrusted=True,
        )

        assert resolved == (pytest.approx(0.43232032), 'price_table')

    def test_mimo_cell_without_a_cached_rate_is_labelled(self):
        from orchestrator.evals.configs import MIMO_PRO_MODEL, claude_endpoint_price_table
        from orchestrator.evals.metrics import resolve_cost_usd

        _, cost_source = resolve_cost_usd(
            self._measured_usage(),
            model=MIMO_PRO_MODEL,
            prices=claude_endpoint_price_table(),
            cli_cost_usd=0.0,
            cli_cost_untrusted=True,
        )

        assert cost_source == 'price_table_no_cache_rate'

    def test_runner_seeds_glm_cache_rates_into_config_prices(self, tmp_path):
        from orchestrator.config import load_config
        from orchestrator.evals.configs import get_config_by_name
        from orchestrator.evals.runner import build_eval_orch_config

        cfg_path = tmp_path / 'orchestrator.yaml'
        cfg_path.write_text(f'project_root: {tmp_path}\n')
        bundle = get_config_by_name('glm-5.4-endpoint')
        assert bundle is not None

        cfg = build_eval_orch_config(bundle, {}, load_config(cfg_path))

        assert cfg.prices['glm-5.4'].cached_input_per_1m == 0.26
        assert cfg.prices['glm-5.4'].cache_write_per_1m == 1.40


class TestCandidatePriceCostBasis:
    """Every candidate endpoint price declares how its arm is billed.

    Under a GLM Coding Plan, GLM is credit-metered, so its dollar figure is an
    imputed list price rather than a measured cost. An untagged imputed price
    is the ``hardware_time_seconds`` mistake repeated
    (eval-framework-revival-prd.md decision 1; live-shadow-eval-prd.md
    decision 16), so the tag lives in the table itself.
    """

    def test_cost_basis_is_the_prd_decision_16_vocabulary(self):
        from enum import StrEnum

        from orchestrator.shadow_types import CostBasis

        assert issubclass(CostBasis, StrEnum)
        assert {member.value for member in CostBasis} == {'metered', 'subscription'}

    def test_every_entry_is_a_typed_record_with_a_cost_basis(self):
        from orchestrator.evals.configs import (
            CANDIDATE_ENDPOINT_PRICES,
            CandidateEndpointPrice,
        )
        from orchestrator.shadow_types import CostBasis

        assert CANDIDATE_ENDPOINT_PRICES
        for price in CANDIDATE_ENDPOINT_PRICES.values():
            assert isinstance(price, CandidateEndpointPrice)
            assert isinstance(price.cost_basis, CostBasis)

    @pytest.mark.parametrize(('model', 'basis', 'imputed'), [
        ('glm-5.4', 'subscription', True),
        ('glm-5.3-flash', 'subscription', True),
        ('MiniMax-M3.1-Flash', 'metered', False),
        ('deepseek-flash', 'metered', False),
        ('mimo-v2.6-pro', 'subscription', True),
        ('mimo-v2.6-flash', 'subscription', True),
    ])
    def test_per_model_cost_basis_is_pinned(self, model, basis, imputed):
        from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES
        from orchestrator.shadow_types import CostBasis

        price = CANDIDATE_ENDPOINT_PRICES[model]
        assert price.cost_basis is CostBasis(basis)
        assert price.imputed is imputed

    def test_entries_are_immutable(self):
        import dataclasses

        from orchestrator.evals.configs import CANDIDATE_ENDPOINT_PRICES

        price = CANDIDATE_ENDPOINT_PRICES['glm-5.4']
        with pytest.raises(dataclasses.FrozenInstanceError):
            price.input_per_1m = 0.0  # type: ignore[misc]


class TestEndpointSlatePin:
    """The endpoint slate, pinned by LITERAL ids and list prices.

    Every other test in this module reads the ``*_MODEL`` constants, so it
    stays green whatever those constants hold — a guard that reads the thing
    it protects (INV-10). This class restates the slate as literals so a
    stale or placeholder id, an unnoticed addition or removal, or a drifted
    price fails loudly (task 5384; extended by task 7991).
    """

    def test_roster_is_exactly_the_incumbents_plus_the_pinned_slate(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        by_name = {c.name: c for c in claude_endpoint_candidates()}
        assert set(by_name) == {
            'claude-opus-high',
            'claude-opus-max',
            'claude-sonnet-max',
            *_SLATE_MODELS_BY_NAME,
        }

    def test_bundles_carry_the_literal_provider_model_ids(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        by_name = {c.name: c for c in claude_endpoint_candidates()}
        for name, model in _SLATE_MODELS_BY_NAME.items():
            assert by_name[name].model == model

    @pytest.mark.parametrize(
        ('model', 'input_per_1m', 'output_per_1m', 'cached_input_per_1m', 'cache_write_per_1m'),
        _SLATE_LIST_PRICES,
    )
    def test_list_prices_are_pinned_as_rates_only_and_unset_cache_rates_are_omitted(
        self, model, input_per_1m, output_per_1m, cached_input_per_1m, cache_write_per_1m,
    ):
        """Exact equality also pins that the cost-basis tag stays out of this
        projection, which runner.py unpacks into ``PriceEntry(**rates)``."""
        from orchestrator.evals.configs import claude_endpoint_price_table

        cache_rates = {
            'cached_input_per_1m': cached_input_per_1m,
            'cache_write_per_1m': cache_write_per_1m,
        }
        assert claude_endpoint_price_table()[model] == {
            'input_per_1m': input_per_1m,
            'output_per_1m': output_per_1m,
            **{key: value for key, value in cache_rates.items() if value is not None},
        }

    def test_base_urls_are_pinned(self):
        from orchestrator.evals.configs import claude_endpoint_candidates

        by_name = {c.name: c for c in claude_endpoint_candidates()}
        expected_base_url = {
            'glm-5.4-endpoint': 'https://api.z.ai/api/anthropic',
            'glm-5.3-flash-endpoint': 'https://api.z.ai/api/anthropic',
            'minimax-m3.1-flash-endpoint': 'https://api.minimax.io/anthropic',
            'deepseek-v4.1-flash-endpoint': 'https://api.deepseek.com/anthropic',
        }
        for name, base_url in expected_base_url.items():
            assert by_name[name].env_overrides['ANTHROPIC_BASE_URL'] == base_url

    def test_get_config_by_name_resolves_the_refreshed_bundles(self):
        from orchestrator.evals.configs import get_config_by_name

        for name, model in _SLATE_MODELS_BY_NAME.items():
            cfg = get_config_by_name(name)
            assert cfg is not None
            assert cfg.model == model
            assert cfg.backend == 'claude'

    def test_the_glm_zcode_arm_carries_the_literal_id(self):
        from orchestrator.evals.configs import get_config_by_name

        cfg = get_config_by_name('glm-5.4-zcode')
        assert cfg is not None
        assert cfg.model == 'glm-5.4'
        assert cfg.backend == 'zcode'
        assert cfg.effort == 'high'
        assert cfg.role == 'implementer'
        assert cfg.env_overrides['ANTHROPIC_BASE_URL'] == 'https://api.z.ai/api/anthropic'

    def test_retired_glm_names_resolve_to_none(self):
        """A retired candidate name never resolves to its line's newer model."""
        from orchestrator.evals.configs import get_config_by_name

        assert get_config_by_name('glm-5.3-endpoint') is None
        assert get_config_by_name('glm-5.3-zcode') is None

    def test_retired_kimi_name_resolves_to_none(self):
        """Kimi left the slate entirely: Moonshot deprecated the 'kimi-latest' id."""
        from orchestrator.evals.configs import claude_endpoint_price_table, get_config_by_name

        assert get_config_by_name('kimi-endpoint') is None
        assert 'kimi-latest' not in claude_endpoint_price_table()

    def test_retired_minimax_name_resolves_to_none(self):
        """A retired candidate name never resolves to its line's newer model."""
        from orchestrator.evals.configs import get_config_by_name

        assert get_config_by_name('minimax-m3-endpoint') is None

    def test_retired_deepseek_name_resolves_to_none(self):
        """A retired candidate name never resolves to its line's newer model."""
        from orchestrator.evals.configs import get_config_by_name

        assert get_config_by_name('deepseek-v4-endpoint') is None


class TestEndpointBundlesReachTheVendorDirectly:
    """Every vendor bundle is an official Anthropic-format endpoint, so no vLLM bridge fronts it (task 9969)."""

    @pytest.fixture(autouse=True)
    def _vendor_credentials(self, monkeypatch):
        from orchestrator.evals import configs

        monkeypatch.setenv(configs.MIMO_BASE_URL_ENV, 'https://token-plan-ams.xiaomimimo.com/anthropic')
        for token_env in (
            configs.MIMO_AUTH_TOKEN_ENV,
            configs.GLM_AUTH_TOKEN_ENV,
            configs.DEEPSEEK_AUTH_TOKEN_ENV,
            configs.MINIMAX_AUTH_TOKEN_ENV,
        ):
            monkeypatch.setenv(token_env, 'k')

    @staticmethod
    def _bundle(name):
        from orchestrator.evals.configs import claude_endpoint_candidates

        return {c.name: c for c in claude_endpoint_candidates()}[name]

    @pytest.mark.parametrize('name', list(_SLATE_MODELS_BY_NAME))
    def test_the_bundle_turns_the_bridge_off(self, name):
        from shared.vllm_bridge_route import bridge_upstream

        assert bridge_upstream(self._bundle(name).env_overrides) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', ['glm-5.4-endpoint', 'mimo-v2.6-pro-endpoint'])
    async def test_the_cli_is_spawned_against_the_vendor_url(self, name, tmp_path, monkeypatch):
        from shared.testing_cli_runner import (
            RecordingRunner,
            canned_claude_result,
            pin_claude_binary,
        )

        from orchestrator.agents.invoke import invoke_agent

        bundle = self._bundle(name)
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        result = await invoke_agent(
            prompt='p',
            system_prompt='s',
            cwd=tmp_path,
            model=bundle.model,
            backend='claude',
            sandbox_modules=None,
            env_overrides=bundle.env_overrides,
            runner=runner,
        )

        assert runner.calls
        for spawn in runner.calls:
            assert spawn.env['ANTHROPIC_BASE_URL'] == bundle.env_overrides['ANTHROPIC_BASE_URL']
        assert result.bridge_settings is None


# The vendor architect arms as LITERALS (task 14534), each its implementer
# sibling's (backend, model, effort) at role architect. Not read from the
# ``*_MODEL`` constants, for the INV-10 reason the slate pin above gives.
_VENDOR_ARCHITECT_ARMS = {
    'architect-codex-gpt6.3-astra': ('codex-gpt6.3-astra', 'codex', 'gpt-6.3-astra', 'xhigh'),
    'architect-glm-5.4-endpoint': ('glm-5.4-endpoint', 'claude', 'glm-5.4', 'high'),
    'architect-gemini-4-neon-high-antigravity': (
        'gemini-4-neon-high-antigravity', 'gemini', 'gemini-4-neon', 'high',
    ),
}


class TestVendorArchitectArms:
    """The non-Claude architect arms ruled at gate 5393 (task 14534)."""

    @pytest.fixture(autouse=True)
    def _glm_key(self, monkeypatch):
        from orchestrator.evals import configs

        monkeypatch.setenv(configs.GLM_AUTH_TOKEN_ENV, 'zai-test-key')

    @staticmethod
    def _arm(name):
        from orchestrator.evals.configs import get_config_by_name

        cfg = get_config_by_name(name)
        assert cfg is not None, f'{name!r} does not resolve'
        return cfg

    def test_the_registered_vendor_arms_are_exactly_the_literal_list(self):
        """``_VENDOR_ARCHITECT_ARMS`` is the one reviewed list of admitted vendor architects."""
        from orchestrator.evals.configs import vendor_architect_candidates

        assert {c.name for c in vendor_architect_candidates()} == set(_VENDOR_ARCHITECT_ARMS)

    @pytest.mark.parametrize(('name', 'expected'), list(_VENDOR_ARCHITECT_ARMS.items()))
    def test_each_arm_resolves_to_an_architect_with_its_literal_fields(self, name, expected):
        _, backend, model, effort = expected

        cfg = self._arm(name)

        assert cfg.name == name
        assert cfg.role == 'architect'
        assert (cfg.backend, cfg.model, cfg.effort) == (backend, model, effort)

    def test_the_glm_arm_carries_the_zai_endpoint_and_the_key_read_at_call_time(self):
        cfg = self._arm('architect-glm-5.4-endpoint')

        assert cfg.env_overrides['ANTHROPIC_BASE_URL'] == 'https://api.z.ai/api/anthropic'
        assert cfg.env_overrides['ANTHROPIC_AUTH_TOKEN'] == 'zai-test-key'

    @pytest.mark.parametrize(('name', 'expected'), list(_VENDOR_ARCHITECT_ARMS.items()))
    def test_each_arm_runs_its_implementer_siblings_model_backend_and_effort(self, name, expected):
        sibling_name = expected[0]

        arm = self._arm(name)
        sibling = self._arm(sibling_name)

        assert sibling.role == 'implementer'
        assert (arm.backend, arm.model, arm.effort) == (sibling.backend, sibling.model, sibling.effort)

    @pytest.mark.parametrize('name', list(_VENDOR_ARCHITECT_ARMS))
    def test_both_architect_shapes_admit_each_arm(self, name):
        from orchestrator.shadow_open_policy import shape_admits
        from orchestrator.shadow_types import ShadowShape

        role = self._arm(name).role

        assert shape_admits(ShadowShape.ARCHITECT, role)
        assert shape_admits(ShadowShape.ARCHITECT_CONSEQUENCE, role)

    @pytest.mark.parametrize(
        ('name', 'basis'),
        [
            ('architect-codex-gpt6.3-astra', 'metered'),
            ('architect-glm-5.4-endpoint', 'subscription'),
            ('architect-gemini-4-neon-high-antigravity', 'subscription'),
        ],
    )
    def test_each_arms_cost_basis_is_its_models(self, name, basis):
        from orchestrator.shadow_open_policy import cost_basis_of

        assert cost_basis_of(self._arm(name)) == basis

    def test_no_arm_joins_the_default_matrix(self):
        from orchestrator.evals.configs import ARCHITECT_EVAL_CONFIGS, ofat_candidates

        default_names = {c.name for c in ARCHITECT_EVAL_CONFIGS} | {c.name for c in ofat_candidates()}

        assert default_names.isdisjoint(_VENDOR_ARCHITECT_ARMS)

    def test_no_registered_architect_runs_on_mimo(self):
        """MiMo architects were not ruled at gate 5393."""
        from orchestrator.evals.configs import registered_configs

        assert not [
            c.name for c in registered_configs() if c.role == 'architect' and c.backend == 'mimo'
        ]

    def test_no_registered_architect_runs_on_zcode(self):
        """The ZCode route left no plan.json on 2026-12-20, so it has no arm (plans/live-shadow-eval-prd.md decision 12)."""
        from orchestrator.evals.configs import registered_configs

        assert not [
            c.name for c in registered_configs() if c.role == 'architect' and c.backend == 'zcode'
        ]

    def test_the_unable_zcode_architect_name_resolves_to_none(self):
        """The ZCode architect arm is removed (plans/live-shadow-eval-prd.md decision 12)."""
        from orchestrator.evals.configs import get_config_by_name

        assert get_config_by_name('architect-glm-5.4-zcode') is None
