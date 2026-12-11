"""The steward_session_mode axis: what one L0's steward session inherits from the last.

``fresh_per_l0`` handles every L0 in a new session; ``resume`` carries one
session across L0s. Stdlib-only, so config, the steward and its shadow all
import it downward.
"""

from __future__ import annotations

from typing import Literal, get_args

__all__ = [
    'STEWARD_SESSION_MODES',
    'StewardSessionMode',
    'carries_session_across_l0s',
    'other_session_mode',
    'parse_session_mode',
]

StewardSessionMode = Literal['fresh_per_l0', 'resume']

STEWARD_SESSION_MODES: tuple[StewardSessionMode, ...] = get_args(StewardSessionMode)


def carries_session_across_l0s(mode: StewardSessionMode) -> bool:
    """The one membership rule of the axis: only ``resume`` keeps a session past its L0."""
    return mode == 'resume'


def other_session_mode(mode: StewardSessionMode) -> StewardSessionMode:
    """The opposite arm of *mode*: the steward shadow runs it beside production."""
    if mode == 'fresh_per_l0':
        return 'resume'
    if mode == 'resume':
        return 'fresh_per_l0'
    raise _refusal(mode)


def parse_session_mode(value: object) -> StewardSessionMode:
    """*value* as a member of the axis, refusing anything that names no mode."""
    for mode in STEWARD_SESSION_MODES:
        if value == mode:
            return mode
    raise _refusal(value)


def _refusal(value: object) -> ValueError:
    return ValueError(f'unknown steward_session_mode {value!r}; expected one of {STEWARD_SESSION_MODES}')
