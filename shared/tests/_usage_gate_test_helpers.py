"""Shared test kit for the model-scoped usage-cap suites.

Canonical home for the usage-gate test helpers that were previously copied
byte-for-byte across ``test_usage_gate_scope_selection.py`` and
``test_usage_gate_scope_boundary.py`` (make_gate / make_mock_cost_store /
set_scope_cap), plus the full-loop fakes that lived only in the boundary
file (scripted_invoke / cap_result / ok_result). Consumers import these by
bare module name -- ``conftest.py`` prepends ``shared/tests`` to
``sys.path`` (same convention as ``silent_fallthrough_scan.py``). The
leading underscore keeps pytest from collecting this module as a test file.

``make_gate`` here defaults ``wait_for_reset`` to ``False`` (the scope-suite
semantics). ``test_cap_retry.py`` wraps this helper to restore its
historical ``wait_for_reset=True`` default -- see that file.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

from shared.account_state import ProbeSpawnError, ScopeCap
from shared.cli_result import AgentResult
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import CapHit
from shared.usage_gate import Decision, UsageGate

SCOPE = 'claude-fable-5'


def spawn_fault(binary = 'claude'):
    """A ``ProbeSpawnError`` shaped exactly like the observed incident.

    Task 4512. The wrapped cause is the ``FileNotFoundError`` that
    ``asyncio.create_subprocess_exec`` raises for an unresolvable binary --
    reproduced verbatim rather than approximated, because the whole point of
    ``ProbeSpawnError`` is that this specific errno used to be swallowed into
    a ``False`` verdict indistinguishable from "still capped".

    Lives here rather than in each suite: ``test_probe_loop.py`` and
    ``test_auth_failed.py`` both exercise the same
    ``_note_probe_spawn_failure`` / ``probe_infra_fault`` accounting surface,
    and byte-identical copies would drift the moment the ``ProbeSpawnError``
    constructor signature changes (task 4512 review).
    """
    return ProbeSpawnError(
        binary, FileNotFoundError(2, 'No such file or directory', binary),
    )


def make_gate(account_names: list[str], *, cost_store=None, **cfg) -> UsageGate:
    """Create a real UsageGate with fake accounts, probe + reset-wait disabled."""
    acct_cfgs = []
    env_vars: dict[str, str] = {}
    for name in account_names:
        env_key = f'TEST_TOKEN_{name.upper().replace("-", "_")}'
        env_vars[env_key] = f'fake-token-{name}'
        acct_cfgs.append(AccountConfig(name=name, oauth_token_env=env_key))
    cfg.setdefault('wait_for_reset', False)
    config = UsageCapConfig(accounts=acct_cfgs, **cfg)
    with patch.dict(os.environ, env_vars):
        gate = UsageGate(config, cost_store=cost_store)
    # Mock _run_probe to prevent real subprocess spawning.
    gate._run_probe = AsyncMock(return_value=True)
    return gate


def make_mock_cost_store() -> AsyncMock:
    store = AsyncMock()
    store.save_account_event = AsyncMock(return_value=None)
    store.save_invocation = AsyncMock(return_value=None)
    return store


def set_scope_cap(
    acct,
    scope: str = SCOPE,
    *,
    capped: bool = True,
    resets_at: datetime | None = None,
    capped_at: datetime | None = None,
    near_cap: bool = False,
) -> ScopeCap:
    """Directly install a ScopeCap overlay on *acct* (bypassing the β handler)."""
    sc = ScopeCap(
        capped=capped, resets_at=resets_at, near_cap=near_cap, capped_at=capped_at,
    )
    acct.scope_caps[scope] = sc
    return sc


class scripted_invoke:
    """Async fake ``invoke_fn`` yielding each of *results* in call order
    (the last result repeats if called more times than results supplied).

    Tolerates arbitrary ``**kwargs`` (``prompt``/``model``/``oauth_token``/
    ``config_dir``/``backend`` -- everything ``invoke_with_cap_retry``
    forwards to ``invoke_fn``) and records every call's kwargs onto
    ``self.calls`` for assertions (e.g. B8's backend-forwarding check).
    """

    def __init__(self, *results: AgentResult) -> None:
        self._results = list(results)
        self.calls: list[dict] = []

    async def __call__(self, **kwargs) -> AgentResult:
        self.calls.append(kwargs)
        idx = min(len(self.calls) - 1, len(self._results) - 1)
        return self._results[idx]


def cap_result(stderr: str, output: str = 'partial') -> AgentResult:
    """A capped AgentResult carrying a cap-hit stderr pattern.

    ``success=False`` because a genuine cap reaches ``invoke_with_cap_retry`` as
    a failed turn, and the slot's ``observe`` classifies it from there.  Pair it
    with :func:`cap_banner` for a stderr the classifier reads as a cap.
    """
    return AgentResult(success=False, output=output, stderr=stderr, cost_usd=0.5)


_CAP_BANNER = "You've hit your usage limit"


def cap_banner(resets_in: timedelta | None = None) -> str:
    """The CLI's usage-limit banner, which the classifier reads as a cap.

    With no *resets_in* the banner names no reset, so the cap's ``resets_at``
    is None.  Otherwise it says the cap ``resets in {N}m``, which the
    classifier turns into now + N minutes on the wall clock;
    ``timedelta(0)`` spells a cap that is already due.

    The classifier reads a relative reset to the whole minute and in one
    unit only (``2h 30m`` would read as 2h), so the banner always spells
    minutes, and a negative or non-whole-minute *resets_in* is refused
    rather than silently rounded.
    """
    if resets_in is None:
        return _CAP_BANNER
    minutes, remainder = divmod(resets_in, timedelta(minutes=1))
    if resets_in < timedelta(0) or remainder:
        raise ValueError(
            f'cap_banner cannot spell resets_in={resets_in!r}: the classifier '
            'reads a relative reset to the whole minute, in one unit, so it '
            'must be a non-negative whole number of minutes'
        )
    return f'{_CAP_BANNER} · resets in {minutes}m'


def observed_reset(decision: Decision) -> datetime:
    """The reset of the cap *decision* observed, as the gate recorded it.

    A banner's relative reset is read against the classifier's own clock, so a
    test that needs the exact instant (to stand in for the clock reaching it,
    or to compare a snapshot against it) reads it back from the Decision.
    Fails the test unless *decision* observed a cap with a known reset.
    """
    outcome = decision.outcome
    if not isinstance(outcome, CapHit) or outcome.resets_at is None:
        raise AssertionError(f'expected an observed cap with a known reset, got {decision!r}')
    return outcome.resets_at


def ok_result(output: str = 'complete') -> AgentResult:
    """A successful AgentResult (mirrors make_result in test_cap_retry.py)."""
    return AgentResult(success=True, output=output, cost_usd=0.5)


# The logger the gate's park heartbeats are emitted on, and the fully-capped
# park's event name (``shared/usage_gate.py::UsageGate._park_heartbeat``).
GATE_LOGGER = 'shared.usage_gate'
PARK_EVENT = 'all_capped_park'


def park_records(
    caplog, event: str = PARK_EVENT,
) -> list[tuple[logging.LogRecord, dict]]:
    """Every structured *event* record the gate logged, with its decoded payload.

    A park heartbeat is a JSON object naming its ``event``; this reads it as
    one, so a record matches on the decoded ``event`` field, never on a
    substring of the message.  Records from other loggers, and the gate's
    plain-string logs, are skipped.  Pass ``event='scoped_park'`` for the
    scoped park's heartbeat.
    """
    found = []
    for rec in caplog.records:
        if rec.name != GATE_LOGGER:
            continue
        try:
            payload = json.loads(rec.getMessage())
        except (ValueError, TypeError):
            continue  # the gate's co-occurring plain-string logs
        if isinstance(payload, dict) and payload.get('event') == event:
            found.append((rec, payload))
    return found
