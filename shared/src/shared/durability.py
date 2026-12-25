"""The one process-wide durability selection, for SQLite stores and durable file writes.

The rule: production never selects, so every store applies the FULL SQLite triad
and every durable file write fsyncs (guard:
``shared/tests/test_durability_production_callers.py``).  A test session selects
:attr:`Durability.SCRATCH` so its throwaway stores and files skip fsync; the one
caller is ``orchestrator/tests/conftest.py::_scratch_durability``.

``shared/src/shared/sqlite_durability.py::active_triad`` reads the selection for
the SQLite pragmas, and :func:`durable_fsync` reads it for Python-level fsync.
This leaf is stdlib-only: escalation imports it, and its tests stub shared modules.
"""

from __future__ import annotations

import contextlib
import enum
import os
from collections.abc import Iterator

__all__ = [
    'Durability',
    'durable_fsync',
    'selected_durability',
    'use_durability',
]


class Durability(enum.Enum):
    FULL = enum.auto()
    """Production: the FULL SQLite triad and real fsync."""
    SCRATCH = enum.auto()
    """A test session's throwaway stores and files: no fsync."""


_selected: Durability = Durability.FULL


def selected_durability() -> Durability:
    """The selected :class:`Durability`; :attr:`Durability.FULL` unless selected otherwise."""
    return _selected


@contextlib.contextmanager
def use_durability(level: Durability) -> Iterator[None]:
    """Select ``level`` for this process until the block exits, then restore the previous selection."""
    global _selected
    previous = _selected
    _selected = level
    try:
        yield
    finally:
        _selected = previous


def durable_fsync(fd: int) -> None:
    """``os.fsync(fd)``, unless :attr:`Durability.SCRATCH` is selected."""
    if _selected is not Durability.SCRATCH:
        os.fsync(fd)
