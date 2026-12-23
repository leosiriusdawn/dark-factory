"""apply_reload's report masks secret-named env values, while the live config still gets the real ones."""

from __future__ import annotations

import pytest

from orchestrator.config import OrchestratorConfig, TimeoutsConfig, apply_reload

# Code defaults only: pydantic-settings deep-merges dict leaves across sources,
# so the operational yaml's role_env_overrides/verify_env would merge into the
# explicit values below.
pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.security_invariant]

CANARY_KEY = 'sk-canary-test'
ROLE_ENV_WITH_KEY = {'implementer': {'ANTHROPIC_API_KEY': CANARY_KEY, 'FOO': 'bar'}}
REDACTED_ROLE_ENV = {
    'implementer': {'ANTHROPIC_API_KEY': '<redacted:ANTHROPIC_API_KEY>', 'FOO': 'bar'},
}


def _config(**overrides) -> OrchestratorConfig:
    values = {'env_overrides': {}, 'role_env_overrides': {}, 'verify_env': {}, **overrides}
    return OrchestratorConfig(**values)


def test_restart_required_secret_is_redacted_in_the_report():
    live = _config()
    fresh = _config(role_env_overrides=ROLE_ENV_WITH_KEY)

    report = apply_reload(live, fresh)

    assert report['restart_required']['role_env_overrides'] == {
        'old': {},
        'new': REDACTED_ROLE_ENV,
    }
    assert CANARY_KEY not in repr(report)
    assert live.role_env_overrides == {}


def test_applied_secret_reaches_live_but_is_redacted_in_the_report():
    live = _config()
    fresh = _config(verify_env={'X_TOKEN': 'tok-test', 'PLAIN': 'shown'})

    report = apply_reload(live, fresh)

    assert report['reloaded'] is True
    assert live.verify_env == {'X_TOKEN': 'tok-test', 'PLAIN': 'shown'}
    assert report['applied']['verify_env'] == {
        'old': {},
        'new': {'X_TOKEN': '<redacted:X_TOKEN>', 'PLAIN': 'shown'},
    }
    assert 'tok-test' not in repr(report)


def test_rollback_report_redacts_restart_required_secrets():
    live = _config(
        timeouts=TimeoutsConfig(steward=1800.0),
        steward_completion_timeout=900.0,
    )
    fresh = _config(
        timeouts=TimeoutsConfig(steward=800.0),
        steward_completion_timeout=700.0,
        role_env_overrides=ROLE_ENV_WITH_KEY,
    )

    report = apply_reload(live, fresh, allowlist=frozenset({'timeouts.steward'}))

    assert report['reloaded'] is False
    assert report['error'].startswith('hybrid-invariant')
    assert report['restart_required']['role_env_overrides'] == {
        'old': {},
        'new': REDACTED_ROLE_ENV,
    }
    assert CANARY_KEY not in repr(report)
