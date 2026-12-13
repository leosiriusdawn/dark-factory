"""Shared fixtures for tests that drive the startup verify-scope sweep through
the ``_fake_systemctl`` PATH shim.

``orchestrator/src/orchestrator/verify.py::reap_leftover_verify_scopes`` kills
a same-tag scope only if its ``show`` probe dates its activation before the
incarnation start. The cutoff and the stamps on either side of it live here
together, so a predecessor stamp can never silently drift past the cutoff.
Imported by bare module name, like ``_fake_systemctl``.
"""

from __future__ import annotations

from orchestrator import verify

INCARNATION_START = verify.IncarnationStart(monotonic_usec=5_000_000)
PREDECESSOR_STAMP_USEC = INCARNATION_START.monotonic_usec - 4_000_000
CURRENT_STAMP_USEC = INCARNATION_START.monotonic_usec + 1_000_000


def show_properties_text(stamp: object, load_state: str = 'loaded') -> str:
    """What ``systemctl --user show --property=LoadState,
    ActiveEnterTimestampMonotonic`` prints for a unit with these values."""
    return f'LoadState={load_state}\nActiveEnterTimestampMonotonic={stamp}\n'


def show_reply(stamp: object, load_state: str = 'loaded') -> str:
    """A fake-systemctl shell command printing ``show_properties_text``."""
    return f"printf '%s' '{show_properties_text(stamp, load_state)}'"


def signals_sent_to(unit: str, calls: list[list[str]]) -> list[list[str]]:
    """The recorded ``kill`` / ``stop`` calls that name *unit*."""
    return [c for c in calls if c[1] in ('kill', 'stop') and unit in c]
