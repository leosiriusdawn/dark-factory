"""The usage gate's per-scope cap overlay (S20 ε, PRD D10; tasks 2855, 2857).

A scoped-cap model (``UsageCapConfig.scoped_cap_models``) gets its own cap per
account, recorded in ``AccountState.scope_caps`` and never moving the
account-level phase machine (invariant S5).  This module holds the overlay's
deadline math as pure functions, and :class:`ScopeCaps`, which owns only the
per-scope wake events and the per-scope last-selected-account map.

The account list and the backoff are handed in on every call, never captured:
gates are built through ``UsageGate.__new__`` in some tests
(``orchestrator/tests/_orch_helpers.py::build_usage_gate``), and tests
reassign ``gate._accounts`` after construction.  The gate supplies the backoff
as ``timedelta(seconds=config.max_probe_interval_secs)``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable
from datetime import datetime, timedelta

from shared.account_state import AccountPhase, AccountState, ScopeCap

__all__ = [
    'ScopeCaps',
    'capacity_snapshot',
    'capped_at',
    'soonest_reset',
    'status',
    'uncap_deadline',
]

logger = logging.getLogger(__name__)


def uncap_deadline(sc: ScopeCap, backoff: timedelta) -> datetime | None:
    """The instant a scope cap becomes optimistically uncappable (S6).

    ``resets_at`` when the classifier parsed one, else the conservative fixed
    backoff ``capped_at + backoff`` — the single deadline both the S6 sweep
    and the S3 wait consult (PRD open-Q2).  ``capped_at`` is always stamped by
    :meth:`ScopeCaps.record_cap`, so the deadline is computable whenever a
    scope cap is set; returns None only for a malformed cap carrying neither
    field.
    """
    if sc.resets_at is not None:
        return sc.resets_at
    if sc.capped_at is not None:
        return sc.capped_at + backoff
    return None


def capped_at(acct: AccountState, scope: str, now: datetime, backoff: timedelta) -> bool:
    """True iff *acct* is scope-capped for *scope* with an uncap deadline still
    in the future at *now* — the authoritative admission predicate shared by
    ``UsageGate.before_invoke(scope=)`` selection and :func:`capacity_snapshot`
    (invariant S8).

    A scope cap that is absent, already uncapped, or past its deadline is NOT
    capping (the optimistic-uncap contract): such an account is admitted for
    the scope.  A capped cap with no computable deadline (malformed — never
    produced by :meth:`ScopeCaps.record_cap`) fails safe as still-capped.
    """
    sc = acct.scope_caps.get(scope)
    if sc is None or not sc.capped:
        return False
    deadline = uncap_deadline(sc, backoff)
    if deadline is None:
        return True
    return now < deadline


def soonest_reset(
    accounts: Iterable[AccountState], scope: str, backoff: timedelta,
) -> datetime | None:
    """Earliest scope uncap-deadline across accounts capped for *scope*.

    Mirrors ``UsageGate.soonest_resets_at`` for the scope dimension: the min
    :func:`uncap_deadline` across accounts whose ``scope_caps[scope]`` is
    capped, or None when none is capped (or every capped one has no computable
    deadline).  Consulted by the S3 scope-wait to bound its sleep.
    """
    deadlines: list[datetime] = []
    for acct in accounts:
        sc = acct.scope_caps.get(scope)
        if sc is None or not sc.capped:
            continue
        deadline = uncap_deadline(sc, backoff)
        if deadline is not None:
            deadlines.append(deadline)
    return min(deadlines) if deadlines else None


def capacity_snapshot(
    accounts: Iterable[AccountState],
    models: Iterable[str],
    now: datetime,
    backoff: timedelta,
) -> dict[str, bool]:
    """Advisory per-scoped-model headroom snapshot (task γ, invariant S8).

    For each of *models*, True iff AT LEAST ONE account has headroom for that
    scope, where headroom == neither CAPPED nor AUTH_FAILED, and not
    :func:`capped_at` for the model — the SAME admission
    ``before_invoke(scope=m)`` applies, so the resolver's advisory snapshot
    agrees with the gate's authoritative invoke-time predicate; a stale
    snapshot degrades to a scope-wait/failover rather than a wrong decision.
    Empty when *models* is empty (the kill switch); each model False when no
    account is configured.  Pure read — no sweep, no mutation.
    """
    accounts = list(accounts)
    return {
        m: any(
            acct.phase not in (AccountPhase.CAPPED, AccountPhase.AUTH_FAILED)
            and not capped_at(acct, m, now, backoff)
            for acct in accounts
        )
        for m in models
    }


def status(accounts: Iterable[AccountState]) -> dict[str, dict[str, dict]]:
    """Per-(account × scope) serialized cap state (task γ).

    Emits ``acct.name -> {model: {'capped', 'resets_at', 'near_cap',
    'capped_at'}}`` for every account with a NON-EMPTY ``scope_caps``;
    accounts that have observed no scoped cap/near-cap are skipped, so the map
    reflects only genuinely-observed scope state (the lazy-population
    contract).  Datetimes render as ISO strings (JSON-ready); None passes
    through as None.  Pure read — no sweep, no mutation.
    """
    return {
        acct.name: {
            model: {
                'capped': sc.capped,
                'resets_at': sc.resets_at.isoformat() if sc.resets_at else None,
                'near_cap': sc.near_cap,
                'capped_at': sc.capped_at.isoformat() if sc.capped_at else None,
            }
            for model, sc in acct.scope_caps.items()
        }
        for acct in accounts
        if acct.scope_caps
    }


def _scope_cap_for(acct: AccountState, scope: str) -> ScopeCap:
    """Get-or-create *acct*'s overlay entry for *scope*.

    ``acct.scope_caps`` starts empty and is populated on first scoped
    observation, so the general (unscoped) paths stay byte-identical.
    """
    sc = acct.scope_caps.get(scope)
    if sc is None:
        sc = acct.scope_caps[scope] = ScopeCap()
    return sc


class ScopeCaps:
    """The overlay's gate-side state: per-scope waiters and last-selected accounts.

    Only touched on scope-is-not-None paths, so a scope=None caller never
    allocates anything here (S1 / B6 byte-equivalence).
    """

    def __init__(self) -> None:
        # Per-scope wake Events for the S3 scope-wait (task 2857 / γ).
        self._waiters: dict[str, asyncio.Event] = {}
        # Per-scope last-selected-account tracker (task 2857 / γ), independent
        # of the gate's general last account so scoped failover events carry
        # scope without perturbing the general failover path (S1).
        self._last_account: dict[str, str] = {}

    def waiter(self, scope: str) -> asyncio.Event:
        """Get-or-create the per-scope wake ``asyncio.Event`` (S3 scope-wait)."""
        evt = self._waiters.get(scope)
        if evt is None:
            evt = self._waiters[scope] = asyncio.Event()
        return evt

    def note_selected(self, scope: str, name: str) -> str | None:
        """Record *name* as *scope*'s selected account; the previous one on a change.

        Returns None on the scope's first selection and on a repeat of the same
        account, and the previous account's name when the account changed (a
        scoped failover).
        """
        prev = self._last_account.get(scope)
        self._last_account[scope] = name
        if prev is not None and prev != name:
            return prev
        return None

    def refresh(
        self,
        accounts: Iterable[AccountState],
        scope: str,
        now: datetime,
        backoff: timedelta,
    ) -> bool:
        """Optimistically clear expired *scope* caps at selection time (S6).

        SYNCHRONOUS by design (contains no ``await``): a no-await sweep is
        atomic under asyncio's cooperative scheduler, so it cannot interleave
        with a concurrent scoped cap record and is safe to call outside the
        gate's lock.  Mirrors ``UsageGate._refresh_capped_accounts`` one
        dimension down (per scope, not per account).  Wakes the per-scope
        waiter (S3) whenever it uncaps anything so a concurrent scope-wait
        re-checks its select condition.

        Returns True iff at least one account's scope cap was cleared.
        """
        any_uncapped = False
        for acct in accounts:
            sc = acct.scope_caps.get(scope)
            if sc is None or not sc.capped:
                continue
            deadline = uncap_deadline(sc, backoff)
            if deadline is not None and now >= deadline:
                sc.capped = False
                logger.info(
                    'Account %s: scope %r uncap deadline passed — optimistically uncapping (S6)',
                    acct.name, scope,
                )
                any_uncapped = True
        if any_uncapped:
            self.waiter(scope).set()
        return any_uncapped

    def record_cap(
        self, acct: AccountState, scope: str, resets_at: datetime | None, now: datetime,
    ) -> None:
        """Cap ONLY *acct*'s *scope*, leaving its phase machine untouched (S5).

        *resets_at* is the value the generic classifier already parsed
        (decision 2); an unknown (None) is stored verbatim and the deadline
        falls back to ``capped_at + backoff`` (:func:`uncap_deadline`).
        """
        sc = _scope_cap_for(acct, scope)
        sc.capped = True
        sc.resets_at = resets_at
        sc.capped_at = now

    def record_near_cap(self, acct: AccountState, scope: str) -> None:
        """Annotate a near-cap warning on ONLY *acct*'s *scope* entry (S5)."""
        _scope_cap_for(acct, scope).near_cap = True
