"""How a verify scope's liveness is read and how it is stopped, through ``systemctl --user``.

The one home of the ``is-active`` state classifier and of the kill policy, for
both of their users: verify.py's orchestrator-startup sweep and the per-run
scope registry (``verify_scope_registry.py``), which stops scopes through a
:class:`ScopeStopPass`. Stdlib only, so either imports it downward.
"""

from __future__ import annotations

import subprocess
from dataclasses import dataclass
from enum import StrEnum
from typing import assert_never

SCOPE_KILL_ACTIONS: tuple[tuple[str, ...], ...] = (('kill', '--signal=SIGKILL'), ('stop',))
SYSTEMCTL_STDERR_TAIL_CHARS = 300

_SYSTEMCTL_TIMEOUT_SECS = 10.0


class ScopeLiveness(StrEnum):
    GONE = 'gone'
    ACTIVE = 'active'
    UNKNOWN = 'unknown'


_SCOPE_GONE_STATES = frozenset({'inactive', 'failed'})
_SCOPE_ACTIVE_STATES = frozenset({
    'active', 'activating', 'deactivating', 'reloading', 'refreshing', 'maintenance',
})


def classify_is_active(stdout: str) -> ScopeLiveness:
    """Classify ``systemctl --user is-active`` output by the state it printed.

    The token decides, not the rc: is-active exits 3 for an inactive unit and
    4 for a GC'd or unknown one, printing ``inactive`` either way. Output with
    no known state (a failed call, or a state systemd added later) cannot
    confirm anything and is UNKNOWN.
    """
    lines = stdout.splitlines()
    state = lines[0].strip() if lines else ''
    if state in _SCOPE_GONE_STATES:
        return ScopeLiveness.GONE
    if state in _SCOPE_ACTIVE_STATES:
        return ScopeLiveness.ACTIVE
    return ScopeLiveness.UNKNOWN


class StopOutcome(StrEnum):
    ALREADY_GONE = 'already_gone'
    STOPPED = 'stopped'
    SURVIVED = 'survived'
    UNCONFIRMED = 'unconfirmed'


@dataclass(frozen=True)
class ScopeStopResult:
    """One unit's stop; *detail* says why an UNCONFIRMED unit could not be confirmed gone."""

    outcome: StopOutcome
    detail: str = ''


class ScopeStopPass:
    """The ``systemctl --user`` calls of one pass stopping scopes.

    Once a call goes unanswered (it timed out, could not run, or ``is-active``
    printed no state at all, as when the user bus is down), the pass makes no
    further call and every later unit is UNCONFIRMED at once: a hung manager
    costs one bounded call per pass, not four per unit.
    """

    def __init__(self) -> None:
        self._unanswered: str | None = None

    def stop(self, unit: str) -> ScopeStopResult:
        """Kill and stop *unit* unless ``is-active`` already shows it gone."""
        before, detail = self._probe(unit)
        if before is ScopeLiveness.GONE:
            return ScopeStopResult(StopOutcome.ALREADY_GONE)
        if self._unanswered is not None:
            return ScopeStopResult(StopOutcome.UNCONFIRMED, detail)
        for action in SCOPE_KILL_ACTIONS:
            self._call(*action, unit)
        after, detail = self._probe(unit)
        match after:
            case ScopeLiveness.GONE:
                return ScopeStopResult(StopOutcome.STOPPED)
            case ScopeLiveness.ACTIVE:
                return ScopeStopResult(StopOutcome.SURVIVED)
            case ScopeLiveness.UNKNOWN:
                return ScopeStopResult(StopOutcome.UNCONFIRMED, detail)
            case _ as unreachable:
                assert_never(unreachable)

    def _probe(self, unit: str) -> tuple[ScopeLiveness, str]:
        """*unit*'s liveness, and a description of the probe when it is UNKNOWN."""
        done = self._call('is-active', unit)
        if done is None:
            return ScopeLiveness.UNKNOWN, f'no answer from the user manager: {self._unanswered}'
        liveness = classify_is_active(done.stdout)
        if liveness is not ScopeLiveness.UNKNOWN:
            return liveness, ''
        described = (
            f'systemctl --user is-active {unit}: rc={done.returncode} '
            f'stdout={done.stdout.strip()!r} '
            f'stderr={done.stderr.strip()[-SYSTEMCTL_STDERR_TAIL_CHARS:]!r}'
        )
        if not done.stdout.strip():
            self._unanswered = described
        return ScopeLiveness.UNKNOWN, described

    def _call(self, *args: str) -> subprocess.CompletedProcess[str] | None:
        if self._unanswered is not None:
            return None
        try:
            return subprocess.run(
                ['systemctl', '--user', *args],
                capture_output=True, text=True, errors='replace',
                timeout=_SYSTEMCTL_TIMEOUT_SECS, check=False,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            self._unanswered = f'systemctl --user {" ".join(args)}: {exc!r}'
            return None
