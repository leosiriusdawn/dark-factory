"""The one home of the SQLite durability policy both ``shared`` pragma helpers apply.

``shared.async_sqlite_base`` and ``shared.sqlite_sync_base`` each apply
:func:`active_triad` and call :func:`require_wal_journal_mode`.  This leaf
is stdlib-only so ``shared.sqlite_sync_base`` loads without aiosqlite.  See
``docs/task-recovery-2026-05-13/`` for the production incident behind it.

Production never calls :func:`use_durability`, so :func:`active_triad` is
:data:`DURABILITY_TRIAD` (guard:
``shared/tests/test_sqlite_durability_production_callers.py``).  A test
session selects :attr:`Durability.SCRATCH` so its throwaway stores skip the
per-commit fsync; the one caller is
``orchestrator/tests/conftest.py::_scratch_sqlite_durability``.
"""

from __future__ import annotations

import contextlib
import enum
from collections.abc import Iterator, Sequence
from typing import NamedTuple

__all__ = [
    'DURABILITY_TRIAD',
    'SCRATCH_TRIAD',
    'Durability',
    'SqlitePragma',
    'active_triad',
    'require_wal_journal_mode',
    'use_durability',
]


class SqlitePragma(NamedTuple):
    """One pragma setting; ``value`` is the value ``PRAGMA <name>`` reads back."""

    name: str
    value: int

    @property
    def statement(self) -> str:
        return f'PRAGMA {self.name}={self.value}'


DURABILITY_TRIAD: tuple[SqlitePragma, ...] = (
    SqlitePragma('synchronous', 2),  # FULL: fsync per commit, ~1-5ms each, no reliance on checkpoint timing
    SqlitePragma('wal_autocheckpoint', 100),  # pages
    SqlitePragma('journal_size_limit', 64 * 1024 * 1024),  # bytes
)

SCRATCH_TRIAD: tuple[SqlitePragma, ...] = tuple(
    p._replace(value=0) if p.name == 'synchronous' else p  # OFF: no fsync
    for p in DURABILITY_TRIAD
)


class Durability(enum.Enum):
    FULL = enum.auto()
    """Production: :data:`DURABILITY_TRIAD`."""
    SCRATCH = enum.auto()
    """A test session's throwaway stores: :data:`SCRATCH_TRIAD`."""


_TRIADS: dict[Durability, tuple[SqlitePragma, ...]] = {
    Durability.FULL: DURABILITY_TRIAD,
    Durability.SCRATCH: SCRATCH_TRIAD,
}

_selected: Durability = Durability.FULL


def active_triad() -> tuple[SqlitePragma, ...]:
    """The triad of the selected :class:`Durability`; :data:`DURABILITY_TRIAD` unless selected otherwise."""
    return _TRIADS[_selected]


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


def require_wal_journal_mode(row: Sequence[object] | None) -> None:
    """Raise unless ``row``, the result of ``PRAGMA journal_mode=WAL``, reads back 'wal'."""
    if row is None or row[0] != 'wal':
        got = row[0] if row is not None else None
        raise RuntimeError(f'Failed to enable WAL journal mode (got {got!r})')
