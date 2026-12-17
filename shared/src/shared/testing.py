"""Test helpers for :mod:`shared.usage_gate`.

``make_gate_mock()`` is the canonical way to build a mock ``UsageGate`` for
tests. Use it anywhere a real gate would be overkill.

**Why a helper and not bare ``MagicMock(spec=UsageGate)``.**  Since
commit 065e95a4c9, ``shared.cli_invoke.invoke_with_cap_retry`` routes every
invocation through ``async with usage_gate.invoke_slot() as slot:`` and then
calls ``slot.detect_cap_hit(...)``, ``slot.confirm(...)``, ``slot.settle()``.
A bare ``MagicMock()`` (or even ``MagicMock(spec=UsageGate)``) leaves
``slot.detect_cap_hit`` auto-wired to a child ``MagicMock`` that returns a
truthy ``MagicMock`` on every call. The retry loop therefore believes every
invocation is a cap hit and runs ~19 real ``asyncio.sleep`` calls with
exponential backoff (5→10→20→40→80→160→300, capped) — about 45 minutes
before raising ``AllAccountsCappedException``. This helper wires the slot
correctly so ``detect_cap_hit`` delegates to the configurable
``gate.detect_cap_hit`` mock (default: returns ``False``).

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
with ``detect_cap_hit``.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

from shared.account_state import ACCOUNT_POOL_BACKENDS, scope_for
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

__all__ = ['make_gate_mock']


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
    ``invoke_slot(leases_account=False)`` or a backend outside
    ``ACCOUNT_POOL_BACKENDS`` gives an account-less double, as production
    does: it calls ``check_session_budget()`` instead of awaiting
    ``before_invoke``, carries ``token`` None and ``account_name`` ``''``,
    returns ``NOT_ACCOUNT`` from ``observe``, and its ``confirm(cost)`` is
    ``on_agent_complete(cost)`` only.
    """
    scope_config = UsageCapConfig(scoped_cap_models=overrides.pop('scoped_cap_models', []))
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

            def _slot_observe(result):
                """The η bridge: production's one-verdict ``observe`` over the
                double's pre-η per-arm calls (see the module docstring)."""
                if slot._settled:
                    raise SlotAlreadySettled(slot.account_name, str(slot.verdict))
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
            slot.observe = MagicMock(side_effect=_slot_observe)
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
