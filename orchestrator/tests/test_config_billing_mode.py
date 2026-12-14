"""The restart-only ``billing_mode`` leaf and its warn-only cross-check against the credential routes."""

from __future__ import annotations

import logging

import pytest
from pydantic import ValidationError
from shared.billing_mode import BillingMode

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, diff_config

# Code defaults only: pydantic-settings deep-merges dict leaves across sources,
# so the operational yaml's env_overrides/role_env_overrides routes would merge
# into the explicit values below.
pytestmark = pytest.mark.usefixtures('code_default_config')

CANARY_KEY = 'sk-canary-test'
_CONFIG_LOGGER = 'orchestrator.config'


def _config(**overrides) -> OrchestratorConfig:
    values = {'env_overrides': {}, 'role_env_overrides': {}, **overrides}
    return OrchestratorConfig(**values)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == _CONFIG_LOGGER and r.levelno == logging.WARNING
    ]


def _billing_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [m for m in _warnings(caplog) if 'billing_mode' in m]


def test_code_default_is_pool():
    assert OrchestratorConfig().billing_mode is BillingMode.POOL


def test_api_value_parses_to_the_enum():
    assert _config(billing_mode='api').billing_mode is BillingMode.API


def test_out_of_vocabulary_value_is_rejected():
    with pytest.raises(ValidationError):
        _config(billing_mode='cash')


def test_billing_mode_is_restart_only():
    assert 'billing_mode' not in RELOADABLE_FIELDS


def test_diff_config_files_a_billing_mode_flip_as_restart_required():
    diff = diff_config(_config(billing_mode='pool'), _config(billing_mode='api'))

    assert 'billing_mode' in diff.restart_required
    assert 'billing_mode' not in diff.applied_candidates


class TestRouteCrossCheck:
    """Warn, never raise, when the declared mode and the key-carrying routes disagree."""

    def test_api_with_no_key_route_warns(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_CONFIG_LOGGER):
            _config(billing_mode='api')

        assert len(_billing_warnings(caplog)) == 1

    def test_api_with_a_role_key_route_is_silent(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_CONFIG_LOGGER):
            _config(
                billing_mode='api',
                role_env_overrides={'implementer': {'ANTHROPIC_API_KEY': CANARY_KEY}},
            )

        assert _billing_warnings(caplog) == []

    def test_pool_with_a_role_key_route_warns_naming_the_route(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_CONFIG_LOGGER):
            _config(
                billing_mode='pool',
                role_env_overrides={'implementer': {'ANTHROPIC_API_KEY': CANARY_KEY}},
            )

        warnings = _billing_warnings(caplog)
        assert len(warnings) == 1
        assert "role_env_overrides['implementer']" in warnings[0]

    def test_pool_with_an_endpoint_redirect_route_is_silent(self, caplog):
        with caplog.at_level(logging.WARNING, logger=_CONFIG_LOGGER):
            _config(
                billing_mode='pool',
                env_overrides={
                    'ANTHROPIC_API_KEY': CANARY_KEY,
                    'ANTHROPIC_BASE_URL': 'http://localhost:4000',
                },
            )

        assert _billing_warnings(caplog) == []

    @pytest.mark.parametrize(
        ('billing_mode', 'env_overrides', 'role_env_overrides'),
        [
            ('api', {}, {}),
            ('api', {}, {'implementer': {'ANTHROPIC_API_KEY': CANARY_KEY}}),
            ('pool', {}, {'implementer': {'ANTHROPIC_API_KEY': CANARY_KEY}}),
            ('pool', {'ANTHROPIC_API_KEY': CANARY_KEY}, {}),
            (
                'pool',
                {'ANTHROPIC_API_KEY': CANARY_KEY, 'ANTHROPIC_BASE_URL': 'http://localhost:4000'},
                {},
            ),
        ],
        ids=['api-no-route', 'api-role-route', 'pool-role-route', 'pool-global-route', 'pool-redirect'],
    )
    def test_no_warning_carries_the_key_value(
        self, caplog, billing_mode, env_overrides, role_env_overrides,
    ):
        with caplog.at_level(logging.DEBUG):
            _config(
                billing_mode=billing_mode,
                env_overrides=env_overrides,
                role_env_overrides=role_env_overrides,
            )

        for record in caplog.records:
            assert CANARY_KEY not in record.getMessage()
