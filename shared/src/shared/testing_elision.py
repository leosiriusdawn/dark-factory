"""Test predicates recognising a house-marked clip of a known text, its elided count checked.

Built only from :func:`shared.elision.elision_marker`, so a test asserting a
clip never restates the marker's shape. It is a testing module: no src module
imports it.
"""

from __future__ import annotations

from shared.elision import elision_marker


def ends_in_elided(clipped: str, original: str) -> bool:
    """True when ``clipped`` ends in a head of ``original`` followed by the marker counting the rest of ``original``."""
    for elided in range(1, len(original) + 1):
        marker = elision_marker(elided)
        if clipped.endswith(marker):
            return clipped[:-len(marker)].endswith(original[:len(original) - elided])
    return False


def starts_with_elided(clipped: str, original: str) -> bool:
    """True when ``clipped`` starts with the marker counting a dropped start of ``original``, then the tail of ``original`` left."""
    for elided in range(1, len(original) + 1):
        marker = elision_marker(elided)
        if clipped.startswith(marker):
            return clipped[len(marker):].startswith(original[elided:])
    return False
