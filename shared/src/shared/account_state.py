"""The usage gate's account vocabulary (S20 ε, PRD D10).

The phase machine's states and legal edges, the per-account record, the lease
a selection hands out, the per-scope cap overlay record, the exceptions the
gate raises, and the set of backends that spend a pool account.  The gate
(``shared.usage_gate``) acts on these; this module only names them, so a
caller that needs a name does not load the gate.

At runtime it imports only the standard library.  ``shared.usage_gate``
re-exports every name here until ο3 (task 9898) repoints the last importer
(D8; ``shared/tests/test_usage_gate_layering.py`` governs the block).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from shared.config_models import UsageCapConfig

__all__ = [
    'AccountPhase',
    'AccountSnapshot',
    'AccountState',
    'IllegalTransitionError',
    'ProbeSpawnError',
    'SessionBudgetExhausted',
]

# The backends that spend the leased Claude OAuth token, so only their caps and
# their auth rejections (401/403) are a Claude account's: claude via
# CLAUDE_CODE_OAUTH_TOKEN, pi via ANTHROPIC_OAUTH_TOKEN
# (orchestrator/src/orchestrator/agents/invoke.py::_invoke_pi). codex, gemini,
# zcode and mimo bill their own credentials (the ChatGPT login, a Google
# account, a Z.ai key, a MiMo key); a cap there is the backend's own window,
# waited out without touching the account pool, and a 401/403 there is
# returned terminally. The backend is necessary but not sufficient:
# shared/src/shared/cli_invoke.py::_spends_leased_account is the single
# attribution test that reads it.
ACCOUNT_POOL_BACKENDS = frozenset({'claude', 'pi'})


class AccountPhase(StrEnum):
    """Explicit lifecycle phase for one account (PRD §7.3, task W4-γ).

    Exactly one phase is active per account at any time — this is the single
    source of truth that replaces the old, independently-mutable
    ``capped``/``probing``/``probe_in_flight``/``auth_failed`` booleans on
    :class:`AccountState` (which could — and did — drift out of sync, e.g.
    ``capped`` and ``auth_failed`` both True simultaneously).
    """

    AVAILABLE = 'available'
    PROBING = 'probing'
    PROBE_IN_FLIGHT = 'probe_in_flight'
    CAPPED = 'capped'
    AUTH_FAILED = 'auth_failed'


class IllegalTransitionError(Exception):
    """Raised by ``shared.usage_gate.UsageGate._transition`` on a phase edge
    :func:`is_legal_edge` rejects. Account state is left unchanged."""


class ProbeSpawnError(Exception):
    """The cap-resume probe could not be SPAWNED at all (task 4512).

    An INFRASTRUCTURE fault — a missing or non-executable ``claude`` binary, a
    broken self-update symlink, an unresolvable PATH — never a usage cap. The
    distinction matters because the two are indistinguishable downstream once
    collapsed: the probe used to swallow the spawn's ``FileNotFoundError``
    and return the same ``False`` it returned for "the probe ran and the
    account is still capped", so
    ``UsageGate._account_resume_probe_loop`` took the cap path, invented a
    reset time an hour out, and reported a synthetic countdown forever. A
    permanent host fault presented as a self-inflicted usage cap.

    INVARIANT: raised ONLY when the spawn itself failed. A non-zero exit, a
    probe timeout, a mid-read ``BrokenPipeError``, or a successfully parsed cap
    message all mean the probe RAN, and all return a verdict
    (``shared.account_probe.run_probe`` raises this from its spawn alone).
    Callers rely on that: a raised ProbeSpawnError is proof that
    nothing was learned about the account's capacity.

    Deliberately derives from ``Exception``, NOT from ``OSError``, even though
    it always wraps one. An ``except OSError`` arm anywhere downstream would
    otherwise reabsorb it and restore exactly the swallow it exists to remove.

    Attributes:
        binary: The command that could not be spawned (``cmd[0]``).
        cause: The originating ``OSError`` from ``create_subprocess_exec``.
    """

    def __init__(self, binary: str, cause: OSError) -> None:
        super().__init__(f'probe binary {binary!r} could not be spawned: {cause}')
        self.binary = binary
        self.cause = cause


# Legal phase edges (PRD §7.3, task W4-γ). Any edge not listed here raises
# IllegalTransitionError from _transition unless called with force=True (the
# escape hatch reserved for _on_sighup_async's operator-driven hard reset).
_LEGAL_TRANSITIONS: dict[AccountPhase, frozenset[AccountPhase]] = {
    AccountPhase.AVAILABLE: frozenset({AccountPhase.CAPPED, AccountPhase.AUTH_FAILED}),
    AccountPhase.PROBING: frozenset(
        {
            AccountPhase.AVAILABLE,
            AccountPhase.PROBE_IN_FLIGHT,
            AccountPhase.CAPPED,
            AccountPhase.AUTH_FAILED,
        }
    ),
    AccountPhase.PROBE_IN_FLIGHT: frozenset(
        {
            AccountPhase.AVAILABLE,
            AccountPhase.CAPPED,
            AccountPhase.AUTH_FAILED,
        }
    ),
    AccountPhase.CAPPED: frozenset({AccountPhase.PROBING}),
    AccountPhase.AUTH_FAILED: frozenset({AccountPhase.AVAILABLE, AccountPhase.CAPPED}),
}


def is_legal_edge(old: AccountPhase, new: AccountPhase) -> bool:
    """Whether ``old -> new`` is an edge of the account phase machine (PRD §7.3)."""
    return new in _LEGAL_TRANSITIONS.get(old, frozenset())


def scope_for(model: str, config: UsageCapConfig) -> str | None:
    """Derive the cap scope a model belongs to.

    Returns the model string itself when ``model`` is a scoped-cap model (it
    gets its own per-account cap scope), else an explicit ``None`` — the general
    scope, i.e. today's exact paths. With ``config.scoped_cap_models`` empty (the
    kill switch) this always returns ``None``, so every model — including a
    formerly-scoped one — falls back to the general scope (boundary B6).
    """
    if model in config.scoped_cap_models:
        return model
    return None


@dataclass
class ScopeCap:
    """Per-(account, model) cap overlay — a flag+timer snapshot, NOT a phase machine.

    A lightweight mirror of the account-level cap flags/timers scoped to a single
    model (see :func:`scope_for`), lazily populated by later tasks when a scoped
    cap is actually observed. The account-level :class:`AccountPhase` machine is
    untouched — this is a pure overlay (PRD decision 1).
    """

    capped: bool = False
    resets_at: datetime | None = None
    near_cap: bool = False
    capped_at: datetime | None = None


@dataclass
class AccountState:
    """Per-account cap tracking."""

    name: str
    token: str | None  # None = default account (no override)
    phase: AccountPhase = AccountPhase.AVAILABLE
    resets_at: datetime | None = None
    pause_started_at: datetime | None = None
    resume_task: asyncio.Task | None = field(default=None, repr=False)
    probe_count: int = 0
    near_cap: bool = False
    auth_failed_at: datetime | None = None
    auth_reprobe_task: asyncio.Task | None = field(default=None, repr=False)
    # Serialises `UsageGate._reprobe_account` per account (task 5946): SIGHUP
    # probes an AUTH_FAILED account while its re-probe loop may be mid-probe,
    # and two overlapping spawn faults would count one host fault twice.
    reprobe_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False, compare=False)
    # CONSECUTIVE probe-spawn failures (task 4512), reset to 0 by any probe
    # that actually RAN — whatever its verdict — and by this account leaving
    # the CAPPED/AUTH_FAILED set, after which it spawns no probes at all and
    # so can never produce that proof itself. Deliberately NOT part of the
    # AccountPhase machine: a spawn fault says nothing about this account's
    # capacity, so it must not move the account off CAPPED/AUTH_FAILED, and
    # inventing a phase for it would need edges into and out of every existing
    # one. It is host state that happens to be observed per account.
    probe_spawn_failures: int = 0
    # Monotonic counter bumped once per successful `_transition` edge (task
    # W4-δ, PRD §7.4). Lets a capturer of an `AccountLease` (see below)
    # detect whether the account has re-transitioned since the lease was
    # taken — see `UsageGate.lease_is_current`.
    generation: int = 0
    # Releases a PROBE_IN_FLIGHT claim whose holder has reported no verdict
    # within UsageCapConfig.probe_slot_hold_secs (task 9327). Armed by
    # `UsageGate._transition` on entering PROBE_IN_FLIGHT, cancelled on
    # leaving it and by `UsageGate.shutdown`.
    probe_hold_timer: asyncio.TimerHandle | None = field(
        default=None, repr=False, compare=False,
    )

    # Per-(account, model) cap overlay (task 2855 / PRD scope substrate).
    # Lazily populated by later tasks when a scoped cap is observed; keys are a
    # subset of UsageCapConfig.scoped_cap_models. Empty by default, so today's
    # general (unscoped) paths stay byte-identical.
    scope_caps: dict[str, ScopeCap] = field(default_factory=dict)

    # --- Legacy-compat boolean shim -----------------------------------
    #
    # capped/probing/probe_in_flight/auth_failed used to be four independent
    # dataclass fields, mutated directly across ~10 sites in ``shared.usage_gate`` and
    # read/written by sibling test files outside this task's edit scope
    # (test_concurrency.py, test_usage_gate_exhaustive.py, test_auth_failed.py,
    # test_probe_loop.py, test_failover_integration.py, and
    # orchestrator/tests/test_usage_gate.py via its re-export shim).
    #
    # Production code (UsageGate._transition) now writes `phase` exclusively.
    # These properties keep the old boolean attribute-access surface working
    # for those out-of-scope callers: getter compares to the matching phase;
    # setter(True) enters that phase, setter(False) reverts to AVAILABLE only
    # if the flag being cleared is the account's *current* phase (clearing a
    # non-current flag is a no-op, matching legacy behavior where the other
    # flags were already False).
    @property
    def capped(self) -> bool:
        return self.phase == AccountPhase.CAPPED

    @capped.setter
    def capped(self, value: bool) -> None:
        if value:
            self.phase = AccountPhase.CAPPED
        elif self.phase == AccountPhase.CAPPED:
            self.phase = AccountPhase.AVAILABLE

    @property
    def probing(self) -> bool:
        return self.phase == AccountPhase.PROBING

    @probing.setter
    def probing(self, value: bool) -> None:
        if value:
            self.phase = AccountPhase.PROBING
        elif self.phase == AccountPhase.PROBING:
            self.phase = AccountPhase.AVAILABLE

    @property
    def probe_in_flight(self) -> bool:
        return self.phase == AccountPhase.PROBE_IN_FLIGHT

    @probe_in_flight.setter
    def probe_in_flight(self, value: bool) -> None:
        if value:
            self.phase = AccountPhase.PROBE_IN_FLIGHT
        elif self.phase == AccountPhase.PROBE_IN_FLIGHT:
            self.phase = AccountPhase.AVAILABLE

    @property
    def auth_failed(self) -> bool:
        return self.phase == AccountPhase.AUTH_FAILED

    @auth_failed.setter
    def auth_failed(self, value: bool) -> None:
        if value:
            self.phase = AccountPhase.AUTH_FAILED
        elif self.phase == AccountPhase.AUTH_FAILED:
            self.phase = AccountPhase.AVAILABLE

    @property
    def is_open(self) -> bool:
        """Neither capped, probe-in-flight nor failing authentication: selection may take it."""
        return self.phase in (AccountPhase.AVAILABLE, AccountPhase.PROBING)


@dataclass(frozen=True)
class AccountSnapshot:
    """One account's state as :meth:`UsageGate.account_snapshot` read it.

    A copy: later edges on the account do not change it, and its *scope_caps*
    is a read-only mapping over copies of the account's :class:`ScopeCap`
    records, which the gate mutates in place.
    """

    name: str
    phase: AccountPhase
    resets_at: datetime | None
    near_cap: bool
    scope_caps: Mapping[str, ScopeCap]

    @classmethod
    def of(cls, acct: AccountState) -> AccountSnapshot:
        """The snapshot of *acct* now."""
        return cls(
            name=acct.name,
            phase=acct.phase,
            resets_at=acct.resets_at,
            near_cap=acct.near_cap,
            scope_caps=MappingProxyType(
                {scope: replace(cap) for scope, cap in acct.scope_caps.items()}
            ),
        )


@dataclass(frozen=True)
class AccountLease:
    """Frozen snapshot of the account :meth:`UsageGate.before_invoke` selected
    (task W4-δ, PRD §7.4).

    Built IN-LOCK at selection time (after any PROBING -> PROBE_IN_FLIGHT
    claim), so ``name`` and ``token`` always identify the SAME account —
    closing a skew where :class:`InvokeSlot` used to re-derive
    ``account_name`` from :attr:`UsageGate.active_account_name` independently
    of the ``token`` ``before_invoke`` returned, which could name a
    different account (finding 3 / boundary test B5).

    ``generation`` is a snapshot of :attr:`AccountState.generation` at
    capture time — compare it against the account's live value (see
    :meth:`UsageGate.lease_is_current`) to detect a lease gone stale from a
    mid-flight re-transition.
    """

    name: str
    token: str | None
    generation: int


class SessionBudgetExhausted(Exception):
    """Raised when the per-run session budget is exceeded."""

    def __init__(self, cumulative_cost: float):
        self.cumulative_cost = cumulative_cost
        super().__init__(f'Session budget exhausted: ${cumulative_cost:.2f} spent')


class PoolFrozen(Exception):
    """No account became admissible within the caller's park allowance.

    Raised by :meth:`UsageGate.before_invoke` once ``max_wait_secs`` is spent,
    the allowance being zero for ``park=False`` (task 6042): every account
    capped and/or AUTH_FAILED, or (for a scoped call) the scope exhausted on
    every account. A nightly oneshot uses it to defer instead of hanging until
    a reset.

    Deliberately NOT an ``AllAccountsCappedException``: a pool that is frozen
    because every account's credentials were rejected will not clear at any
    reset, and a caller must be able to tell the two apart. The structured
    fields say which accounts are in which state, read at the moment of the
    raise; *scope* is the exhausted model scope, or ``None`` for the fleet.
    *reserved_account* and *release_at* are set when the one open account is
    the allowance reserve, refused to this caller until *release_at*
    (plans/allowance-reserve-by-account-prd.md §6.3).
    """

    def __init__(
        self,
        *,
        account_count: int,
        capped_account_names: tuple[str, ...],
        auth_failed_account_names: tuple[str, ...],
        scope: str | None = None,
        reserved_account: str | None = None,
        release_at: datetime | None = None,
    ):
        self.account_count = account_count
        self.capped_account_names = capped_account_names
        self.auth_failed_account_names = auth_failed_account_names
        self.scope = scope
        self.reserved_account = reserved_account
        self.release_at = release_at
        if reserved_account is not None:
            until = release_at.isoformat() if release_at is not None else 'its release'
            what = (
                f'Usage pool refused the reserve {reserved_account!r} until {until}: '
                f'no other account is admissible among'
            )
        elif scope:
            what = f'Usage pool frozen: model scope {scope!r} is exhausted on'
        else:
            what = 'Usage pool frozen: no account admissible among'
        super().__init__(
            f'{what} all {account_count} account(s) — '
            f'capped: {", ".join(capped_account_names) or "none"}; '
            f'auth-failed: {", ".join(auth_failed_account_names) or "none"}'
        )
