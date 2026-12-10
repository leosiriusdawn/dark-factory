"""How a verify scope's liveness is read and how it is stopped, through ``systemctl --user``.

The one home of the ``is-active`` state classifier and of the kill policy, for
both of their users: verify.py's orchestrator-startup sweep and the per-run
scope registry (``verify_scope_registry.py``). Stdlib only, so either imports
it downward.
"""

from __future__ import annotations

from enum import StrEnum

SCOPE_KILL_ACTIONS: tuple[tuple[str, ...], ...] = (('kill', '--signal=SIGKILL'), ('stop',))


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
