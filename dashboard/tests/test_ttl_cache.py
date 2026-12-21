"""Tests for dashboard.data.ttl_cache: the dashboard's single-flight TTL cache.

Driven only through the module's public seams: CachePolicy, TTLCache's
get_fresh / get_or_refresh / key_state / clear / cancel_live_bypasses, and
reap_detached_refreshes. key_state is the observation seam, so no test reads
a private attribute of the cache or of an asyncio object. A test that needs a
short lock bound or rewarn interval builds a CachePolicy with it.
"""

from __future__ import annotations

import dataclasses

import pytest

from dashboard.data.ttl_cache import (
    DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS,
    DEFAULT_REWARN_EVERY,
    CachePolicy,
    KeyState,
    SlotPhase,
    TTLCache,
)

pytestmark = pytest.mark.medium


# ── the policy contract ─────────────────────────────────────────────────

_POLICY_FIELDS = (
    'ttl_seconds',
    'lock_acquire_timeout_seconds',
    'max_live_bypasses_per_key',
    'rewarn_every',
    'eviction_ttl_multiple',
)


class TestCachePolicy:
    @pytest.mark.parametrize('field', _POLICY_FIELDS)
    @pytest.mark.parametrize('value', [0, -1])
    def test_a_field_that_is_not_positive_is_refused_naming_field_and_value(
        self, field, value,
    ):
        kwargs: dict[str, object] = {'ttl_seconds': 60.0, field: value}
        with pytest.raises(ValueError) as raised:
            CachePolicy(**kwargs)  # type: ignore[arg-type]
        message = str(raised.value)
        assert field in message, f'the refusal must name the field {field!r}: {message!r}'
        assert repr(value) in message, (
            f'the refusal must name the offending value {value!r}: {message!r}'
        )

    def test_boundary_row_6_a_zero_ttl_is_refused(self):
        with pytest.raises(ValueError) as raised:
            CachePolicy(ttl_seconds=0)
        assert 'ttl_seconds' in str(raised.value)
        assert '0' in str(raised.value)

    def test_a_nan_is_refused(self):
        with pytest.raises(ValueError, match='lock_acquire_timeout_seconds'):
            CachePolicy(ttl_seconds=60.0, lock_acquire_timeout_seconds=float('nan'))

    def test_a_policy_from_ttl_alone_takes_the_documented_defaults(self):
        policy = CachePolicy(ttl_seconds=60.0)
        assert DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS == 15.0
        assert DEFAULT_REWARN_EVERY == 100
        assert policy.lock_acquire_timeout_seconds == DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
        assert policy.max_live_bypasses_per_key == 3
        assert policy.rewarn_every == DEFAULT_REWARN_EVERY
        assert policy.eviction_ttl_multiple == 4

    def test_a_policy_is_frozen(self):
        policy = CachePolicy(ttl_seconds=60.0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            policy.ttl_seconds = 1.0  # type: ignore[misc]

    def test_a_callable_ttl_is_accepted_unvalidated_even_at_zero(self):
        calls: list[None] = []

        def zero() -> float:
            calls.append(None)
            return 0.0

        policy = CachePolicy(ttl_seconds=zero)
        assert calls == [], 'a callable TTL must not be called at construction'
        assert policy.resolve_ttl() == 0.0
        assert CachePolicy(ttl_seconds=12.5).resolve_ttl() == 12.5

    def test_a_cache_refuses_anything_but_a_policy(self):
        with pytest.raises(TypeError, match='float'):
            TTLCache(60.0)  # type: ignore[arg-type]

    def test_an_unseen_key_reads_cold(self):
        cache: TTLCache[int] = TTLCache(CachePolicy(ttl_seconds=60.0))
        assert cache.key_state('never-seen') == KeyState(
            phase=SlotPhase.COLD,
            age_seconds=None,
            waiters=0,
            live_bypasses=0,
            bypass_streak=0,
        )
