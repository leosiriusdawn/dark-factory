"""Test helpers for :mod:`shared.usage_gate`.

``make_gate_mock()`` is the canonical way to build a mock ``UsageGate`` for
tests. Use it anywhere a real gate would be overkill. ``drive_to()`` puts one
account of a REAL gate in a chosen phase through the gate's public calls only;
use it wherever a test needs an account capped, probing, claimed or failing
authentication. ``claim_probe()`` takes an account's probe claim and hands the
test its lease, for a test that must settle the claim itself. ``snapshot_of()``
reads one account's state by name, and ``observe_alone()`` observes one result
on a slot leasing a named account.

The rest settle the event loop a gate test runs on: ``let_tasks_run()`` lets
every runnable task reach its next wait, ``TaskWatch`` names the tasks the gate
started (its resume and re-probe loops, its cost-row writes), and
``pass_a_clock_tick()`` makes two reads of the gate's pause clock differ. They
live here, not in ``shared/tests``, because ``orchestrator/tests`` needs them
too and cannot import ``shared/tests``.

**Why a helper and not bare ``MagicMock(spec=UsageGate)``.**  Since
commit 065e95a4c9, ``shared.cli_invoke.invoke_with_cap_retry`` routes every
invocation through ``async with usage_gate.invoke_slot() as slot:`` and, since
S20 η, asks the slot for one verdict per attempt with ``slot.observe(result)``.
A bare ``MagicMock()`` (or even ``MagicMock(spec=UsageGate)``) leaves
``slot.observe`` auto-wired to a child ``MagicMock`` whose "Decision" carries
no real verdict, so the retry loop cannot tell a cap from a success. This
helper wires the slot correctly: its ``observe`` takes the verdict from the
configurable ``gate.detect_cap_hit`` mock (default: returns ``False``).

``spec=UsageGate`` on the outer mock also catches attribute-name drift
(e.g. typoing ``gate.active_account`` for ``gate.active_account_name``).

**The observe bridge (S20 η, D13).** Production now asks the slot for one
verdict per attempt, ``slot.observe(result) -> Decision``. The double's
``observe`` classifies with the real ``classify_invocation`` and takes its
verdict from the double's configured pre-η behaviour: an AuthFailed outcome
is ``report``-ed, a failed result other than AuthFailed/ModelNotFound is
offered to ``detect_cap_hit`` (a hit is CAPPED), and then ``confirm(cost)``
runs, a no-op after a hit or a report. It therefore mirrors the pre-η
per-arm gate calls, so a suite that configures caps through
``gate.detect_cap_hit`` and asserts those calls keeps both. It deliberately
does NOT mirror production's cost rule (cost added for every verdict); that
is pinned on the real gate. The bridge exists until ο3 (task 9898) deletes it
with ``detect_cap_hit``; ``make_gate_mock(verdicts=[...])``, which states each
observe's verdict directly, is the configuration that survives it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from shared.account_reserve import WorkClass, WorkClassSource, WorkKind
from shared.account_state import (
    ACCOUNT_POOL_BACKENDS,
    AccountLease,
    AccountPhase,
    AccountSnapshot,
    scope_for,
)
from shared.cli_result import AgentResult
from shared.config_models import UsageCapConfig
from shared.invocation_outcome import (
    OK,
    AuthFailed,
    CapHit,
    ModelNotFound,
    NearCap,
    auth_failure_reason,
    classify_invocation,
)
from shared.usage_gate import (
    AccountVerdict,
    Decision,
    InvokeSlot,
    SlotAlreadySettled,
    UsageGate,
)

__all__ = [
    'TaskWatch',
    'claim_probe',
    'drive_to',
    'let_tasks_run',
    'make_gate_mock',
    'observe_alone',
    'pass_a_clock_tick',
    'snapshot_of',
]


def _reachable_verdicts(outcome: object) -> frozenset[AccountVerdict]:
    """The verdicts production ``InvokeSlot.observe`` can give *outcome*
    on a leased slot (``shared/src/shared/usage_gate.py::InvokeSlot._apply``)."""
    if isinstance(outcome, OK):
        return frozenset({AccountVerdict.SERVED})
    if isinstance(outcome, CapHit):
        return frozenset({AccountVerdict.CAPPED, AccountVerdict.UNATTRIBUTED_CAP})
    if isinstance(outcome, AuthFailed):
        return frozenset({AccountVerdict.AUTH_FAILED})
    return frozenset({AccountVerdict.NOT_ACCOUNT})


def _require_reachable(outcome: object, verdict: AccountVerdict, attempt: int) -> None:
    """Refuse a configured verdict production could not reach from *outcome*."""
    reachable = _reachable_verdicts(outcome)
    if verdict not in reachable:
        allowed = ', '.join(sorted(v.name for v in reachable))
        raise AssertionError(
            f'make_gate_mock: attempt {attempt} classified as '
            f'{type(outcome).__name__}, which production observe answers with '
            f'{allowed}, but the configured verdict is {verdict.name}'
        )


def make_gate_mock(**overrides) -> MagicMock:
    """Return a ``MagicMock(spec=UsageGate)`` wired for ``invoke_slot()``.

    Defaults:
      - ``account_count = 1``
      - ``before_invoke`` returns ``'tok'``
      - ``detect_cap_hit`` returns ``False``
      - ``active_account_name = 'acct'``
      - ``on_agent_complete``, ``confirm_account_ok``, ``release_probe_slot``
        are plain ``MagicMock`` instances (assertable).

    Pass any of these (or other ``UsageGate`` attrs) as keyword arguments to
    override. ``before_invoke`` is typically ``AsyncMock(side_effect=[...])``
    when a test needs token rotation across retries.

    The returned mock's ``invoke_slot()`` is a callable that produces a fresh
    async-context-manager per call. ``__aenter__`` yields a slot whose
    ``detect_cap_hit``, ``confirm``, ``settle``, ``report`` methods proxy back
    to the gate — so tests can still assert on ``gate.detect_cap_hit.call_args``,
    ``gate.confirm_account_ok.assert_called_with(...)``, etc.
    ``confirm(...)`` mirrors production :meth:`InvokeSlot.confirm`'s
    one-verdict rule: a no-op on a slot that ``report`` or a positive
    ``detect_cap_hit`` already settled (task 6627).
    ``detect_cap_hit(...)`` mirrors production :meth:`InvokeSlot.detect_cap_hit`:
    it forwards ``scope=slot.scope`` (task 4969) and, on a truthy hit, calls
    ``release_probe_slot`` and then settles (task 4096).
    ``report(outcome)``
    (task W4-ε, PRD §7.4) mirrors production :meth:`InvokeSlot.report`'s
    dispatch-then-settle contract: OK→``confirm_account_ok``,
    CapHit→``_handle_cap_detected`` (forwarding ``scope=slot.scope``, task
    4234)+``release_probe_slot`` (task 4096),
    AuthFailed→``_handle_auth_failure`` (reason rendered by the single-sourced
    ``invocation_outcome.auth_failure_reason``, so it cannot drift from
    production — task 4042),
    NearCap→``_handle_near_cap_warning`` (forwarding ``scope=slot.scope``,
    task 4234)+``release_probe_slot``, everything
    else→``release_probe_slot``; always settling in a ``finally``. Kept in step
    with the sister proxy in ``tests/test_cap_retry.py::_mock_gate``.
    ``__aexit__`` calls ``gate.release_probe_slot(slot.token)`` unless the slot
    was settled, matching the real ``UsageGate.invoke_slot`` behaviour.
    ``invoke_slot(work_class=...)`` forwards the class into ``before_invoke``
    only when given, and mirrors it onto ``slot.work_class`` (``None`` otherwise).
    ``invoke_slot(model=...)`` derives ``slot.scope`` through ``scope_for``
    against the ``scoped_cap_models`` override (default ``[]``, so ``None``).
    ``observe(result)`` is the bridge described in the module docstring.

    ``verdicts=[...]`` (an iterable of ``AccountVerdict``) configures observe
    directly instead: each observe on an account-leasing slot takes the next
    verdict, returns ``Decision(classify_invocation(result), verdict,
    slot.account_name, slot.scope)`` and settles the slot, never consulting
    ``detect_cap_hit`` or ``report``. It makes production
    ``InvokeSlot.observe``'s gate calls: ``confirm_account_ok(token)`` on
    ``SERVED``, ``result.cost_usd`` through ``on_agent_complete`` for every
    verdict, and ``release_probe_slot(token)`` on every leased observe. A
    verdict production could not reach from the classified outcome (OK is
    only ``SERVED``, a CapHit only ``CAPPED`` or ``UNATTRIBUTED_CAP``, an
    AuthFailed only ``AUTH_FAILED``, anything else only ``NOT_ACCOUNT``)
    fails with an ``AssertionError`` naming both. An account-less slot still
    answers ``NOT_ACCOUNT`` without consuming one. An observe past the last
    verdict fails with an ``AssertionError`` naming the attempt, and passing
    ``detect_cap_hit=`` too raises ``ValueError``. Which observe a gate's
    slots get is fixed when the gate is built.
    ``invoke_slot(leases_account=False)`` or a backend outside
    ``ACCOUNT_POOL_BACKENDS`` gives an account-less double, as production
    does: it calls ``check_session_budget()`` instead of awaiting
    ``before_invoke``, carries ``token`` None and ``account_name`` ``''``,
    returns ``NOT_ACCOUNT`` from ``observe``, and its ``confirm(cost)`` is
    ``on_agent_complete(cost)`` only.
    """
    scope_config = UsageCapConfig(scoped_cap_models=overrides.pop('scoped_cap_models', []))
    verdicts = overrides.pop('verdicts', None)
    if verdicts is not None and 'detect_cap_hit' in overrides:
        raise ValueError(
            'make_gate_mock: pass verdicts= or detect_cap_hit=, not both: '
            'each is a source of observe verdicts'
        )
    # Per-gate, not per-slot: one gate serves every attempt of a call.
    configured = None if verdicts is None else list(verdicts)
    verdict_queue = None if configured is None else iter(configured)
    observed = {'attempts': 0}
    gate = MagicMock(spec=UsageGate)
    gate.account_count = overrides.pop('account_count', 1)
    gate.before_invoke = overrides.pop('before_invoke', AsyncMock(return_value='tok'))
    gate.detect_cap_hit = overrides.pop('detect_cap_hit', MagicMock(return_value=False))
    gate.active_account_name = overrides.pop('active_account_name', 'acct')
    gate.on_agent_complete = overrides.pop('on_agent_complete', MagicMock())
    gate.confirm_account_ok = overrides.pop('confirm_account_ok', MagicMock())
    gate.release_probe_slot = overrides.pop('release_probe_slot', MagicMock())
    gate.soonest_resets_at = overrides.pop('soonest_resets_at', None)
    for k, v in overrides.items():
        setattr(gate, k, v)

    def _make_invoke_slot_cm(*_a, **_kw):
        holder: dict = {'slot': None}
        # Prod calls invoke_slot(model=..., backend=...) (S20 D12) and the gate
        # derives the scope. Derived here the same way, against the mock's
        # `scoped_cap_models` (default [], so a mock suite's scope is None),
        # and mirrored onto the slot so a caller can read slot.scope.
        # Forwarded into before_invoke() below for scope-aware account
        # selection (PRD task γ, task 2857) and from the slot into report()'s
        # CapHit/NearCap arms (task 4234) and the detect_cap_hit(...) proxy
        # (task 4969).
        _model = _kw.get('model')
        _backend = _kw.get('backend', 'claude')
        _scope = (
            scope_for(_model, scope_config)
            if _backend == 'claude' and _model is not None else None
        )
        _account_less = (
            not _kw.get('leases_account', True) or _backend not in ACCOUNT_POOL_BACKENDS
        )
        _work_class = _kw.get('work_class')
        _reserve_kwargs = {} if _work_class is None else {'work_class': _work_class}

        async def _aenter_impl(*_args, **_akw):
            if _account_less:
                gate.check_session_budget()
                token = None
            else:
                token = await gate.before_invoke(scope=_scope, **_reserve_kwargs)
            slot = MagicMock(spec=InvokeSlot)
            slot.token = token
            # Mirror InvokeSlot.__init__: None → '' so tests can rely on
            # the same coercion as production code.
            slot.account_name = '' if _account_less else (gate.active_account_name or '')
            slot.scope = _scope
            slot.work_class = _work_class
            slot.backend = _backend
            slot.leases_account = not _account_less
            slot.verdict = None
            slot._settled = False

            def _slot_detect_cap_hit(stderr, output, backend='claude'):
                hit = gate.detect_cap_hit(
                    stderr,
                    output,
                    backend,
                    oauth_token=slot.token,
                    scope=slot.scope,
                )
                if hit:
                    # Mirrors production InvokeSlot.detect_cap_hit (task 4096):
                    # settling suppresses the __aexit__ safety net, so the probe
                    # claim is released here. Real gate makes this a guarded
                    # no-op once the account is already CAPPED.
                    gate.release_probe_slot(slot.token)
                    slot._settled = True
                return hit

            def _slot_confirm(cost_usd=0.0):
                if slot._settled:
                    return
                if not _account_less:
                    gate.confirm_account_ok(slot.token)
                gate.on_agent_complete(cost_usd)
                slot._settled = True

            def _slot_observe_configured(result):
                """``verdicts=`` mode: the next configured verdict, applied
                with production ``InvokeSlot.observe``'s gate calls."""
                assert configured is not None and verdict_queue is not None
                if slot._settled:
                    raise SlotAlreadySettled(slot.account_name, slot.verdict)
                outcome = classify_invocation(result, strict_confirm=True, backend=_backend)
                if _account_less:
                    verdict = AccountVerdict.NOT_ACCOUNT
                else:
                    observed['attempts'] += 1
                    try:
                        verdict = next(verdict_queue)
                    except StopIteration:
                        raise AssertionError(
                            f'make_gate_mock: observe for attempt {observed["attempts"]} '
                            f'but only {len(configured)} verdicts were configured'
                        ) from None
                    _require_reachable(outcome, verdict, observed['attempts'])
                    if verdict is AccountVerdict.SERVED:
                        gate.confirm_account_ok(slot.token)
                gate.on_agent_complete(result.cost_usd)
                if not _account_less:
                    gate.release_probe_slot(slot.token)
                slot.verdict = verdict
                slot._settled = True
                return Decision(outcome, verdict, slot.account_name, slot.scope)

            def _slot_observe_bridge(result):
                """The η bridge: production's one-verdict ``observe`` over the
                double's pre-η per-arm calls (see the module docstring)."""
                if slot._settled:
                    raise SlotAlreadySettled(slot.account_name, slot.verdict)
                outcome = classify_invocation(result, strict_confirm=True, backend=_backend)
                if _account_less:
                    verdict = AccountVerdict.NOT_ACCOUNT
                elif isinstance(outcome, AuthFailed):
                    slot.report(outcome)
                    verdict = AccountVerdict.AUTH_FAILED
                elif (
                    not result.success
                    and not isinstance(outcome, ModelNotFound)
                    and slot.detect_cap_hit(result.stderr, result.output, _backend)
                ):
                    verdict = AccountVerdict.CAPPED
                elif isinstance(outcome, OK):
                    verdict = AccountVerdict.SERVED
                else:
                    verdict = AccountVerdict.NOT_ACCOUNT
                slot.confirm(result.cost_usd)
                slot.verdict = verdict
                return Decision(outcome, verdict, slot.account_name, slot.scope)

            def _slot_settle():
                slot._settled = True

            def _slot_report(outcome):
                """Mirror production ``InvokeSlot.report(outcome)`` (task
                W4-ε, PRD §7.4): dispatch to the gate's existing handlers by
                outcome variant, then settle in a ``finally`` so every path
                leaves the slot settled exactly once. Kept byte-for-byte in
                step with the sister proxy in
                ``tests/test_cap_retry.py::_mock_gate``.

                The AuthFailed reason format is no longer hand-mirrored: it is
                single-sourced in ``invocation_outcome.auth_failure_reason``,
                which production ``InvokeSlot.report`` also calls, so this arm
                cannot drift on the reason string (task 4042)."""
                token = slot.token
                try:
                    if isinstance(outcome, OK):
                        gate.confirm_account_ok(token)
                    elif isinstance(outcome, CapHit):
                        gate._handle_cap_detected(
                            outcome.reason, outcome.resets_at, token, scope=slot.scope,
                        )
                        gate.release_probe_slot(token)
                    elif isinstance(outcome, AuthFailed):
                        gate._handle_auth_failure(auth_failure_reason(outcome), token)
                    elif isinstance(outcome, NearCap):
                        gate._handle_near_cap_warning(
                            outcome.reason, token, scope=slot.scope,
                        )
                        gate.release_probe_slot(token)
                    else:
                        gate.release_probe_slot(token)
                finally:
                    slot._settled = True

            # Plain (sync) MagicMocks — InvokeSlot.detect_cap_hit/confirm/
            # settle/report are plain methods. Using AsyncMock here would
            # break prod's unawaited `if slot.detect_cap_hit(...):` /
            # `slot.report(outcome)` calls.
            slot.detect_cap_hit = MagicMock(side_effect=_slot_detect_cap_hit)
            slot.confirm = MagicMock(side_effect=_slot_confirm)
            slot.settle = MagicMock(side_effect=_slot_settle)
            slot.report = MagicMock(side_effect=_slot_report)
            slot.observe = MagicMock(
                side_effect=_slot_observe_bridge if configured is None
                else _slot_observe_configured,
            )
            holder['slot'] = slot
            return slot

        async def _aexit_impl(*_args, **_kw):
            slot = holder['slot']
            if slot is not None and not slot._settled and not _account_less:
                gate.release_probe_slot(slot.token)
            return None

        cm = MagicMock()
        cm.__aenter__ = AsyncMock(side_effect=_aenter_impl)
        cm.__aexit__ = AsyncMock(side_effect=_aexit_impl)
        return cm

    gate.invoke_slot = MagicMock(side_effect=_make_invoke_slot_cm)
    return gate


# ── drive_to: a real gate's account, put in a phase through public calls ─────

_ESSENTIAL = WorkClass(kind=WorkKind.ESSENTIAL)
_MONTHS = ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec')
_CAP_BANNER = "You've hit your usage limit"


@dataclass(frozen=True)
class _Drive:
    """One drive, as each of its route's steps reads it.

    *resets_at* is the reset the caller asked a cap to carry. *sweep_at* is
    the instant a clock sweep in the route reads, fixed once by
    ``_check_reopen`` before any step runs; None is the wall clock at the sweep.
    """

    gate: UsageGate
    name: str
    resets_at: datetime | None
    sweep_at: datetime | None


_Step = Callable[[_Drive], None]


def drive_to(
    gate: UsageGate,
    name: str,
    phase: AccountPhase,
    *,
    resets_at: datetime | None = None,
) -> AccountSnapshot:
    """Put account *name* of the real *gate* in *phase*; return its snapshot.

    Every move is one of the gate's public calls: ``try_lease`` (with an
    ESSENTIAL work class, so an allowance reserve never refuses the drive),
    ``InvokeSlot.observe`` on a scripted CLI result (a cap banner, an HTTP
    401, a success) and ``reopen_expired_caps`` standing in for the clock.
    ``phase`` is never written. So each edge carries the side effects the real
    one does: the generation bump and ``_open`` recompute, the cap_hit,
    resumed, auth_failed and failover cost events, the failover tracker, and,
    when an event loop is running, the resume-probe task (``wait_for_reset``)
    or the auth re-probe task (``auth_reprobe_enabled``) the gate starts on
    entering CAPPED or AUTH_FAILED. Each observed slot settles as the
    ESSENTIAL class it leased with, so on an allowance reserve inside its
    protected window it writes a ``reserve_served`` row of kind essential.

    Synchronous and never yields, so no parked ``before_invoke`` waiter runs
    in the middle of a drive (``try_lease``'s single-caller contract).

    *resets_at* is allowed only with CAPPED, and must be an aware, whole-minute
    instant in the future: the cap banner carries it in its dated form, which
    the classifier reads to the minute. A test needing any other reset writes
    ``resets_at`` itself after the drive.

    A drive to the current phase takes no edge. Raises ValueError, naming the
    account, its phase and the target, for an unknown account and for every
    route with no public edge: out of AUTH_FAILED (only a re-probe or SIGHUP
    leaves it), out of PROBE_IN_FLIGHT (only the claim's holder settles it),
    CAPPED to AUTH_FAILED, CAPPED to an open phase with no known reset, a
    capped account to another reset, and a clock move that would also reopen
    another capped account.
    """
    _check_reset_request(name, phase, resets_at)
    if name not in gate.account_names:
        raise ValueError(
            f'drive_to: account {name!r} (phase unknown) cannot be driven to {phase.value}: '
            f'the gate has no such account; it has {list(gate.account_names)}'
        )
    current = snapshot_of(gate, name)
    if current.phase is phase:
        if resets_at is not None and resets_at != current.resets_at:
            raise _refused(current, phase, f'it is already capped until {current.resets_at}')
        return current
    route = _ROUTES.get((current.phase, phase))
    if route is None:
        raise _refused(current, phase, _NO_ROUTE_REASONS.get(current.phase, _NO_EDGE))
    sweep_at = _check_reopen(gate, current, phase) if _reopen in route else None
    drive = _Drive(gate, name, resets_at, sweep_at)
    for step in route:
        step(drive)
    reached = snapshot_of(gate, name)
    if reached.phase is not phase or (resets_at is not None and reached.resets_at != resets_at):
        raise ValueError(
            f'drive_to: account {name!r} asked for {phase.value} (resets_at={resets_at}) '
            f'but reached {reached.phase.value} (resets_at={reached.resets_at})'
        )
    return reached


def claim_probe(gate: UsageGate, name: str) -> AccountLease:
    """Take account *name*'s probe claim for the test; return the claim's lease.

    Drives *name* to PROBING with :func:`drive_to`, refusing as it does, then
    takes the PROBING -> PROBE_IN_FLIGHT claim with ``try_lease`` selecting
    *name* alone, as ``before_invoke`` does in production. The test is then
    the claim's holder: it settles the claim by observing a result on
    ``InvokeSlot(gate, lease)``, or releases it with
    ``gate.release_probe_slot(lease.token)``. A claim already taken is
    refused, since only its own holder can settle it.
    """
    drive_to(gate, name, AccountPhase.PROBING)
    lease = _lease(gate, name)
    claimed = snapshot_of(gate, name)
    if claimed.phase is not AccountPhase.PROBE_IN_FLIGHT:
        raise ValueError(
            f'claim_probe: account {name!r} was leased from probing but is '
            f'{claimed.phase.value}, not {AccountPhase.PROBE_IN_FLIGHT.value}'
        )
    return lease


def _check_reset_request(name: str, phase: AccountPhase, resets_at: datetime | None) -> None:
    if resets_at is None:
        return
    problem = (
        'it carries no reset' if phase is not AccountPhase.CAPPED
        else 'it is naive' if resets_at.utcoffset() is None
        else 'it is not a whole minute' if resets_at.second or resets_at.microsecond
        else 'it is not in the future' if resets_at <= datetime.now(UTC)
        else None
    )
    if problem is not None:
        raise ValueError(
            f'drive_to: account {name!r} to {phase.value} cannot take resets_at='
            f'{resets_at.isoformat()}: {problem}; a cap banner carries only an aware, '
            f'whole-minute, future reset, and only on a cap'
        )


def snapshot_of(gate: UsageGate, name: str) -> AccountSnapshot:
    """Return the snapshot of account *name* from ``gate.account_snapshot()``.

    A frozen copy taken now: a later edge on the account does not change it.
    Raises LookupError, naming the account and the gate's roster, for an
    account the gate does not have.
    """
    for snap in gate.account_snapshot():
        if snap.name == name:
            return snap
    raise LookupError(f'the gate has no account {name!r}; it has {list(gate.account_names)}')


def _refused(current: AccountSnapshot, phase: AccountPhase, why: str) -> ValueError:
    return ValueError(
        f'drive_to: account {current.name!r} is {current.phase.value}; no public edge '
        f'reaches {phase.value}: {why}'
    )


def _lease_alone(
    gate: UsageGate, name: str, work_class: WorkClassSource | None,
) -> AccountLease:
    """Select *name* alone; selecting a PROBING account claims its probe slot."""
    others = [other for other in gate.account_names if other != name]
    lease = gate.try_lease(exclude=others, work_class=work_class)
    if lease is None or lease.name != name:
        raise ValueError(f'account {name!r} could not be leased alone (got {lease!r})')
    return lease


def _lease(gate: UsageGate, name: str) -> AccountLease:
    """Select *name* alone as the ESSENTIAL work a drive is, so no reserve refuses it."""
    return _lease_alone(gate, name, _ESSENTIAL)


def observe_alone(
    gate: UsageGate,
    name: str,
    result: AgentResult,
    *,
    scope: str | None = None,
    work_class: WorkClassSource | None = None,
) -> Decision:
    """Lease account *name* alone and return the Decision observing *result* on its slot.

    The lease is ``gate.try_lease`` with every other account excluded, so the
    gate's own selection picks *name*; leasing a PROBING account claims its
    probe slot. The slot is ``InvokeSlot(gate, lease, scope,
    work_class=work_class)``: *scope* is the scope an observed cap or near-cap
    is attributed to, and *work_class* is the class both the lease and the
    slot's settlement carry (None: the gate's default). Raises ValueError,
    naming the lease the gate gave instead, when the gate will not lease
    *name* alone: it is capped, failing authentication or its probe is
    already claimed, or an allowance reserve refuses *work_class*.
    """
    lease = _lease_alone(gate, name, work_class)
    return InvokeSlot(gate, lease, scope, work_class=work_class).observe(result)


def _observe(gate: UsageGate, name: str, result: AgentResult) -> None:
    """Observe *result* on a slot that settles as the ESSENTIAL class the drive leased with."""
    observe_alone(gate, name, result, work_class=_ESSENTIAL)


def _cap_banner(resets_at: datetime | None) -> str:
    if resets_at is None:
        return _CAP_BANNER
    at = resets_at.astimezone(UTC)
    meridiem = 'AM' if at.hour < 12 else 'PM'
    return (
        f'{_CAP_BANNER} · resets {_MONTHS[at.month - 1]} {at.day}, '
        f'{at.hour % 12 or 12}:{at.minute:02d}{meridiem} (UTC)'
    )


def _observe_cap(drive: _Drive) -> None:
    banner = _cap_banner(drive.resets_at)
    _observe(drive.gate, drive.name, AgentResult(success=False, output='', stderr=banner))


def _cap_until_now(drive: _Drive) -> None:
    banner = f'{_CAP_BANNER} · resets in 0m'
    _observe(drive.gate, drive.name, AgentResult(success=False, output='', stderr=banner))


def _observe_auth_failure(drive: _Drive) -> None:
    result = AgentResult(success=False, output='', api_error_status=401)
    _observe(drive.gate, drive.name, result)


def _observe_success(drive: _Drive) -> None:
    _observe(drive.gate, drive.name, AgentResult(success=True, output=''))


def _claim(drive: _Drive) -> None:
    _lease(drive.gate, drive.name)


def _reopen(drive: _Drive) -> None:
    """Stand in for the clock reaching the instant ``_check_reopen`` fixed and vetted."""
    drive.gate.reopen_expired_caps(now=drive.sweep_at)


def _check_reopen(
    gate: UsageGate, current: AccountSnapshot, phase: AccountPhase,
) -> datetime | None:
    """Fix the instant the route's clock sweep reads, refusing it if it reopens another cap.

    The one place that instant is worked out; ``_reopen`` sweeps at exactly
    what this returns. A CAPPED account is swept at its own reset, or at the
    wall clock now if that reset has passed. An account the route caps until
    now is swept at None, the wall clock at the sweep: the cap's
    ``resets in 0m`` banner is stamped with the classifier's own clock read,
    after this check, so no instant fixed here would reach it. That wall
    clock is later than the one checked here only by the drive's own
    duration; a cap whose reset falls inside it has expired, and the gate's
    own sweep at that moment would reopen it too. (An AVAILABLE account's
    stale reset, left from an earlier cap, is overwritten by that cap and
    never read.) Refuses a CAPPED account with no known reset, which no clock
    reopens.
    """
    if current.phase is AccountPhase.CAPPED:
        if current.resets_at is None:
            raise _refused(current, phase, 'the clock reopens only a cap with a known reset')
        sweep_at: datetime | None = max(current.resets_at, datetime.now(UTC))
    else:
        sweep_at = None
    bound = sweep_at or datetime.now(UTC)
    swept = [
        snap.name for snap in gate.account_snapshot()
        if snap.name != current.name and snap.phase is AccountPhase.CAPPED
        and snap.resets_at is not None and snap.resets_at <= bound
    ]
    if swept:
        raise _refused(
            current, phase,
            f'the clock reaching {bound.isoformat()} also reopens {swept}',
        )
    return sweep_at


# Each (current, target) pair the machine offers public edges for, as the steps
# that take them in order. A pair absent here has no public route.
_ROUTES: dict[tuple[AccountPhase, AccountPhase], tuple[_Step, ...]] = {
    (AccountPhase.AVAILABLE, AccountPhase.CAPPED): (_observe_cap,),
    (AccountPhase.PROBING, AccountPhase.CAPPED): (_observe_cap,),
    (AccountPhase.AVAILABLE, AccountPhase.AUTH_FAILED): (_observe_auth_failure,),
    (AccountPhase.PROBING, AccountPhase.AUTH_FAILED): (_observe_auth_failure,),
    (AccountPhase.AVAILABLE, AccountPhase.PROBING): (_cap_until_now, _reopen),
    (AccountPhase.CAPPED, AccountPhase.PROBING): (_reopen,),
    (AccountPhase.AVAILABLE, AccountPhase.PROBE_IN_FLIGHT): (_cap_until_now, _reopen, _claim),
    (AccountPhase.PROBING, AccountPhase.PROBE_IN_FLIGHT): (_claim,),
    (AccountPhase.CAPPED, AccountPhase.PROBE_IN_FLIGHT): (_reopen, _claim),
    (AccountPhase.PROBING, AccountPhase.AVAILABLE): (_observe_success,),
    (AccountPhase.CAPPED, AccountPhase.AVAILABLE): (_reopen, _observe_success),
}

_NO_EDGE = 'the phase machine has no edge between them'
_NO_ROUTE_REASONS: dict[AccountPhase, str] = {
    AccountPhase.AUTH_FAILED: (
        'only a successful auth re-probe or a SIGHUP leaves AUTH_FAILED, and neither '
        'is a public call'
    ),
    AccountPhase.PROBE_IN_FLIGHT: (
        'only the probe claim\'s holder settles it (observe on its slot, or '
        'gate.release_probe_slot(token)); shared.testing.claim_probe takes a claim '
        'whose lease the test holds'
    ),
    AccountPhase.CAPPED: 'CAPPED leaves only for PROBING, when the clock passes its reset',
}


# ── the event loop a gate test runs on ───────────────────────────────────────


async def let_tasks_run() -> None:
    """Yield to the event loop five times, so every runnable task reaches its next wait.

    Five passes carry a task through a chain of up to five awaited hand-offs:
    a ``before_invoke`` waiter parking on the gate, a resume loop reaching its
    sleep, a cost row's write. A test that needs a task to have parked asserts
    it afterwards (``not task.done()``, or :meth:`TaskWatch.live`) rather than
    trusting the count.
    """
    for _ in range(5):
        await asyncio.sleep(0)


def pass_a_clock_tick() -> None:
    """Return once ``datetime.now(UTC)`` reads later than it did on entry.

    The gate's pause clock is ``datetime.now(UTC)`` with no injected clock, and
    two reads of it can fall in one microsecond. A test that checks the pause
    clock stopped (two equal ``total_pause_secs`` reads), or that a pause took
    some time, calls this between the two events so that a clock still running
    always reads differently. It spins for one clock tick, a microsecond: it
    waits for no event and no deadline, so its outcome does not move with host
    load.
    """
    entered = datetime.now(UTC)
    while datetime.now(UTC) <= entered:
        pass


class TaskWatch:
    """The tasks started on the running loop since this watch was made.

    Make it inside the running loop before the edge under test: every task the
    gate then starts (its resume and auth re-probe loops, its cost-row
    writes) is one :meth:`live` reports and :meth:`settle` awaits. Use
    :meth:`settle` only where the loop ends on its own (a served probe, a
    cap that left during the wait); a loop parked on a long sleep ends only
    at ``gate.shutdown()``.
    """

    def __init__(self) -> None:
        self._before = set(asyncio.all_tasks())

    def live(self) -> set[asyncio.Task[Any]]:
        """The unfinished tasks started since the watch was made, other than the caller's."""
        return {
            task for task in asyncio.all_tasks()
            if task not in self._before and task is not asyncio.current_task()
            and not task.done()
        }

    async def settle(self) -> None:
        """Return once every task started since the watch has finished; raise the first failure.

        A task started while waiting is waited for too. A task that raised
        (an ``IllegalTransitionError`` inside a probe loop, say) re-raises
        here rather than vanishing into the loop's exception handler.
        """
        while pending := self.live():
            for outcome in await asyncio.gather(*pending, return_exceptions=True):
                if isinstance(outcome, Exception):
                    raise outcome
