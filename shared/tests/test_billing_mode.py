"""Which Anthropic billing an agent invocation runs under: the API key, or the OAuth pool.

The env-var names are the external contract, so each is spelled as a literal
here rather than imported from ``shared.secret_env``.
"""

from __future__ import annotations

import logging

import pytest

from shared.billing_mode import BillingMode, bills_api_key, invocation_billing_mode

CANARY_KEY = 'sk-test-canary-value'


def test_billing_mode_vocabulary_is_api_and_pool():
    assert BillingMode('api') is BillingMode.API
    assert BillingMode('pool') is BillingMode.POOL


def test_billing_mode_rejects_out_of_vocabulary_value():
    with pytest.raises(ValueError):
        BillingMode('cash')


def test_bills_api_key_for_non_blank_key():
    assert bills_api_key({'ANTHROPIC_API_KEY': 'sk-test'}) is True


@pytest.mark.parametrize(
    'env',
    [
        None,
        {},
        {'ANTHROPIC_API_KEY': ''},
        {'ANTHROPIC_API_KEY': '   '},
        {'ANTHROPIC_API_KEY': 'sk-test', 'ANTHROPIC_BASE_URL': 'http://localhost:4000'},
        {'OPENAI_API_KEY': 'sk-test'},
    ],
    ids=['none', 'empty', 'blank', 'whitespace', 'endpoint-redirect', 'other-provider-key'],
)
def test_bills_api_key_false_without_direct_anthropic_key(env):
    assert bills_api_key(env) is False


def test_declared_pool_stays_pool_even_with_key():
    mode = invocation_billing_mode(
        BillingMode.POOL,
        backend='claude',
        child_env={'ANTHROPIC_API_KEY': CANARY_KEY},
        role='implementer',
    )
    assert mode is BillingMode.POOL


def test_declared_api_with_key_bills_api():
    mode = invocation_billing_mode(
        BillingMode.API,
        backend='claude',
        child_env={'ANTHROPIC_API_KEY': CANARY_KEY},
        role='implementer',
    )
    assert mode is BillingMode.API


def test_declared_api_without_key_falls_back_to_pool_and_warns(caplog):
    with caplog.at_level(logging.WARNING):
        mode = invocation_billing_mode(
            BillingMode.API, backend='claude', child_env={'FOO': 'bar'}, role='architect'
        )
    assert mode is BillingMode.POOL
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert 'architect' in warnings[0].getMessage()


@pytest.mark.parametrize('declared', [BillingMode.API, BillingMode.POOL])
@pytest.mark.parametrize('backend', ['codex', 'gemini', 'vllm'])
def test_non_claude_backend_has_no_anthropic_billing(declared, backend):
    mode = invocation_billing_mode(
        declared,
        backend=backend,
        child_env={'ANTHROPIC_API_KEY': CANARY_KEY},
        role='implementer',
    )
    assert mode is None


@pytest.mark.parametrize(
    ('declared', 'backend', 'child_env'),
    [
        (BillingMode.API, 'claude', {'ANTHROPIC_API_KEY': CANARY_KEY}),
        (BillingMode.POOL, 'claude', {'ANTHROPIC_API_KEY': CANARY_KEY}),
        (BillingMode.API, 'codex', {'ANTHROPIC_API_KEY': CANARY_KEY}),
        (
            BillingMode.API,
            'claude',
            {'ANTHROPIC_API_KEY': CANARY_KEY, 'ANTHROPIC_BASE_URL': 'http://localhost:4000'},
        ),
    ],
    ids=['api-key', 'pool-key', 'codex-key', 'api-redirected-key'],
)
def test_no_log_record_carries_the_key_value(caplog, declared, backend, child_env):
    with caplog.at_level(logging.DEBUG):
        invocation_billing_mode(declared, backend=backend, child_env=child_env, role='implementer')
    for record in caplog.records:
        assert CANARY_KEY not in record.getMessage()
        assert CANARY_KEY not in repr(record.args)
