"""Tests for orchestrator/verify_budget.py: the per-command verify timeout cascade and the merge-verify budget."""

from __future__ import annotations

import inspect

import pytest

from orchestrator import verify, verify_plan
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify_budget import merge_verify_command_budget_secs, resolve_verify_timeout


def _make_config(
    warm: float = 1800.0, cold: float | None = None, merge_cold: float | None = None,
) -> OrchestratorConfig:
    return OrchestratorConfig(
        verify_command_timeout_secs=warm,
        verify_cold_command_timeout_secs=cold,
        merge_verify_cold_command_timeout_secs=merge_cold,
    )


def _make_mc(warm: float | None = None, cold: float | None = None) -> ModuleConfig:
    return ModuleConfig(
        prefix='test',
        verify_command_timeout_secs=warm,
        verify_cold_command_timeout_secs=cold,
    )


class TestResolveVerifyTimeout:
    """resolve_verify_timeout(config, module, *, is_cold, merge_cold): warm track, then the cold cascade."""

    def test_warm_no_module_override_returns_config_warm(self):
        config = _make_config(warm=1800.0, cold=5400.0)
        assert resolve_verify_timeout(config, None, is_cold=False, merge_cold=False) == 1800.0

    def test_cold_config_cold_set_returns_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0)
        assert resolve_verify_timeout(config, None, is_cold=True, merge_cold=False) == 5400.0

    def test_cold_all_none_falls_back_to_warm(self):
        config = _make_config(warm=1800.0, cold=None)
        mc = _make_mc(warm=None, cold=None)
        assert resolve_verify_timeout(config, mc, is_cold=True, merge_cold=False) == 1800.0

    def test_module_cold_wins_over_config_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0)
        mc = _make_mc(cold=7200.0)
        assert resolve_verify_timeout(config, mc, is_cold=True, merge_cold=False) == 7200.0

    def test_module_warm_wins_when_cold_false(self):
        config = _make_config(warm=1800.0, cold=5400.0)
        mc = _make_mc(warm=2000.0)
        assert resolve_verify_timeout(config, mc, is_cold=False, merge_cold=False) == 2000.0

    def test_module_warm_only_cold_fallthrough(self):
        """Cold cascade: module cold (None) → root cold (None) → module warm."""
        config = _make_config(warm=1800.0, cold=None)
        mc = _make_mc(warm=2000.0, cold=None)
        assert resolve_verify_timeout(config, mc, is_cold=True, merge_cold=False) == 2000.0

    def test_merge_cold_wins_when_merge_cold_and_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=7200.0)
        assert resolve_verify_timeout(config, None, is_cold=True, merge_cold=True) == 7200.0

    def test_merge_cold_none_falls_back_to_config_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=None)
        assert resolve_verify_timeout(config, None, is_cold=True, merge_cold=True) == 5400.0

    def test_merge_cold_knob_ignored_when_not_merge_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=7200.0)
        assert resolve_verify_timeout(config, None, is_cold=True, merge_cold=False) == 5400.0

    def test_merge_cold_knob_ignored_when_is_cold_false(self):
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=7200.0)
        assert resolve_verify_timeout(config, None, is_cold=False, merge_cold=True) == 1800.0

    def test_merge_cold_wins_over_module_cold(self):
        """The root merge-cold budget is cascade step 0: it beats a module's own cold knob."""
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=7200.0)
        mc = _make_mc(cold=3000.0)
        assert resolve_verify_timeout(config, mc, is_cold=True, merge_cold=True) == 7200.0

    def test_merge_cold_none_falls_back_to_module_cold(self):
        config = _make_config(warm=1800.0, cold=5400.0, merge_cold=None)
        mc = _make_mc(cold=3000.0)
        assert resolve_verify_timeout(config, mc, is_cold=True, merge_cold=True) == 3000.0

    def test_merge_cold_has_no_default(self):
        merge_cold = inspect.signature(resolve_verify_timeout).parameters['merge_cold']
        assert merge_cold.kind is inspect.Parameter.KEYWORD_ONLY
        assert merge_cold.default is inspect.Parameter.empty


class TestMergeVerifyCommandBudgetSecs:
    """merge_verify_command_budget_secs(config, covered): the max over covered × (warm, merge-cold)."""

    def test_root_only_takes_the_merge_cold_budget(self):
        config = _make_config(warm=1800.0, merge_cold=7200.0)
        assert merge_verify_command_budget_secs(config, [None]) == 7200.0

    def test_a_modules_warm_budget_above_the_roots_wins(self):
        config = _make_config(warm=1800.0, merge_cold=7200.0)
        assert merge_verify_command_budget_secs(config, [None, _make_mc(warm=9000.0)]) == 9000.0

    def test_merge_cold_unset_falls_through_to_the_root_cold_knob(self):
        config = _make_config(warm=1800.0, cold=10800.0, merge_cold=None)
        assert merge_verify_command_budget_secs(config, [None]) == 10800.0


@pytest.mark.parametrize(
    ('warm', 'merge_cold', 'expected'),
    [(7200.0, 10800.0, 10800.0), (9000.0, 3600.0, 9000.0)],
)
def test_the_verify_entry_point_answers_the_restart_drain_contract_through_the_leaf(
    warm: float, merge_cold: float, expected: float,
) -> None:
    config = _make_config(warm=warm, merge_cold=merge_cold)
    covered = [None, *verify_plan.effective_merge_module_configs(config, [])]
    assert verify.merge_verify_command_budget_secs(config, []) == expected
    assert merge_verify_command_budget_secs(config, covered) == expected
