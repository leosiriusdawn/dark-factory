"""The public seam of ``shared.scope_caps``: the per-scope cap overlay (S20 ε, D10).

Driven with real ``AccountState`` values and no gate.  The account list and
the backoff are handed in on each call; ``ScopeCaps`` keeps only the per-scope
waiters and the last-selected-account map.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from shared.account_state import AccountPhase, AccountState, ScopeCap
from shared.scope_caps import (
    ScopeCaps,
    capacity_snapshot,
    capped_at,
    soonest_reset,
    status,
)

MODEL = 'claude-fable-5'
OTHER = 'claude-other-1'
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
BACKOFF = timedelta(hours=2)


def _account(name: str, phase: AccountPhase = AccountPhase.AVAILABLE) -> AccountState:
    return AccountState(name=name, token=f'fake-token-{name}', phase=phase)


class TestRecordCap:
    def test_a_known_reset_caps_until_the_reset(self) -> None:
        acct = _account('a')
        resets_at = NOW + timedelta(minutes=30)

        ScopeCaps().record_cap(acct, MODEL, resets_at, NOW)

        assert acct.scope_caps[MODEL] == ScopeCap(capped=True, resets_at=resets_at, capped_at=NOW)
        assert capped_at(acct, MODEL, resets_at - timedelta(seconds=1), BACKOFF) is True
        assert capped_at(acct, MODEL, resets_at, BACKOFF) is False

    def test_an_unknown_reset_caps_for_the_backoff(self) -> None:
        acct = _account('a')

        ScopeCaps().record_cap(acct, MODEL, None, NOW)

        assert capped_at(acct, MODEL, NOW + BACKOFF - timedelta(seconds=1), BACKOFF) is True
        assert capped_at(acct, MODEL, NOW + BACKOFF, BACKOFF) is False

    def test_another_scope_and_the_account_phase_are_untouched(self) -> None:
        acct = _account('a')

        ScopeCaps().record_cap(acct, MODEL, None, NOW)

        assert capped_at(acct, OTHER, NOW, BACKOFF) is False
        assert acct.phase is AccountPhase.AVAILABLE


class TestRefresh:
    def test_only_expired_caps_clear_and_the_waiter_is_set(self) -> None:
        caps = ScopeCaps()
        expired, live = _account('a'), _account('b')
        caps.record_cap(expired, MODEL, NOW - timedelta(seconds=1), NOW - timedelta(hours=1))
        caps.record_cap(live, MODEL, NOW + timedelta(hours=1), NOW)

        assert caps.refresh([expired, live], MODEL, NOW, BACKOFF) is True

        assert expired.scope_caps[MODEL].capped is False
        assert live.scope_caps[MODEL].capped is True
        assert caps.waiter(MODEL).is_set()

    def test_a_refresh_that_clears_nothing_leaves_the_waiter_unset(self) -> None:
        caps = ScopeCaps()
        live = _account('b')
        caps.record_cap(live, MODEL, NOW + timedelta(hours=1), NOW)
        caps.waiter(MODEL).clear()

        assert caps.refresh([live], MODEL, NOW, BACKOFF) is False

        assert not caps.waiter(MODEL).is_set()

    def test_the_waiter_is_one_event_per_scope(self) -> None:
        caps = ScopeCaps()

        assert caps.waiter(MODEL) is caps.waiter(MODEL)
        assert caps.waiter(MODEL) is not caps.waiter(OTHER)


class TestSoonestReset:
    def test_the_minimum_deadline_over_capped_accounts(self) -> None:
        caps = ScopeCaps()
        a, b, c = _account('a'), _account('b'), _account('c')
        caps.record_cap(a, MODEL, NOW + timedelta(hours=3), NOW)
        caps.record_cap(b, MODEL, None, NOW)  # deadline NOW + BACKOFF
        caps.record_cap(c, OTHER, NOW + timedelta(minutes=1), NOW)

        assert soonest_reset([a, b, c], MODEL, BACKOFF) == NOW + BACKOFF

    def test_none_when_no_account_is_capped_for_the_scope(self) -> None:
        assert soonest_reset([_account('a')], MODEL, BACKOFF) is None


class TestNoteSelected:
    def test_only_a_change_of_account_names_the_previous_one(self) -> None:
        caps = ScopeCaps()

        assert caps.note_selected(MODEL, 'a') is None
        assert caps.note_selected(MODEL, 'a') is None
        assert caps.note_selected(MODEL, 'b') == 'a'
        assert caps.note_selected(OTHER, 'c') is None


class TestRecordNearCap:
    def test_only_the_scope_entry_is_marked(self) -> None:
        acct = _account('a')

        ScopeCaps().record_near_cap(acct, MODEL)

        assert acct.scope_caps[MODEL].near_cap is True
        assert acct.scope_caps[MODEL].capped is False
        assert acct.near_cap is False


class TestReads:
    def test_capacity_snapshot_needs_one_admissible_account_per_model(self) -> None:
        caps = ScopeCaps()
        capped = _account('capped', AccountPhase.CAPPED)
        auth_failed = _account('auth', AccountPhase.AUTH_FAILED)
        scoped = _account('scoped')
        caps.record_cap(scoped, MODEL, None, NOW)

        snapshot = capacity_snapshot([capped, auth_failed, scoped], [MODEL, OTHER], NOW, BACKOFF)

        assert snapshot == {MODEL: False, OTHER: True}

    def test_capacity_snapshot_is_empty_without_scoped_models(self) -> None:
        assert capacity_snapshot([_account('a')], [], NOW, BACKOFF) == {}

    def test_status_renders_observed_scopes_and_skips_the_rest(self) -> None:
        caps = ScopeCaps()
        a, quiet = _account('a'), _account('quiet')
        resets_at = NOW + timedelta(hours=1)
        caps.record_cap(a, MODEL, resets_at, NOW)
        caps.record_near_cap(a, OTHER)

        assert status([a, quiet]) == {
            'a': {
                MODEL: {
                    'capped': True,
                    'resets_at': resets_at.isoformat(),
                    'near_cap': False,
                    'capped_at': NOW.isoformat(),
                },
                OTHER: {'capped': False, 'resets_at': None, 'near_cap': True, 'capped_at': None},
            },
        }
