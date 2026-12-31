"""The vocabulary of an INV-15 register: what an orchestrator restart does to each name a component holds.

A register values every name its component holds restored, rebuilt, dropped or
not scheduling state: INV-15 ``scheduling-state-survives-restart`` in
``docs/legibility/design-invariants.md``.  The registers are
``merge_lane/restart_state.py``, ``scheduler_restart_state.py`` and
``harness_restart_state.py``.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True)
class StateName:
    """One name a component holds: an attribute of class *owner*, or a module-level binding when *owner* is None."""

    path: str
    owner: str | None
    name: str

    @property
    def key(self) -> str:
        symbol = self.name if self.owner is None else f'{self.owner}.{self.name}'
        return f'{self.path}::{symbol}'


@dataclass(frozen=True)
class RestartTest:
    """A test in *path*, named ``TestClass::test_name`` or ``test_name``."""

    path: str
    test: str


@dataclass(frozen=True)
class OwnerTask:
    id: int


@dataclass(frozen=True)
class OwnerTicket:
    id: str


@dataclass(frozen=True)
class RatificationRow:
    """A row id in ``docs/legibility/exception-ratifications.yaml``."""

    id: str


Owner = OwnerTask | OwnerTicket | RatificationRow


@dataclass(frozen=True)
class Restored:
    store: str
    restart_test: RestartTest


@dataclass(frozen=True)
class Rebuilt:
    rows: str
    restart_test: RestartTest


@dataclass(frozen=True)
class Dropped:
    after_restart: str
    owner: Owner


@dataclass(frozen=True)
class NotSchedulingState:
    reason: str


@dataclass(frozen=True)
class ByKind:
    """One attribute holding several kinds of state, each labelled with its own fate."""

    parts: tuple[tuple[str, Restored | Rebuilt | Dropped], ...]


Disposition = Restored | Rebuilt | Dropped | NotSchedulingState | ByKind
Entries = tuple[tuple[StateName, Disposition], ...]

TESTS = 'orchestrator/tests/'

WIRED = NotSchedulingState('a collaborator, port, store handle, path, callback or setting given at construction; each start wires it afresh')
PROCESS = NotSchedulingState("an asyncio task, event or lock handle, or this process's loop bookkeeping, that no decision reads")
OBSERVED = NotSchedulingState('a metric, log or alarm throttle, tally or snapshot-only field that no decision reads')
VALUE = NotSchedulingState('the payload of an exception, result or value object, fixed at construction')
CACHE = NotSchedulingState('a cache of answers that a miss recomputes')
CONSTANT = NotSchedulingState('a table built at import and never written')
COMPONENT = NotSchedulingState("holds a component built at construction whose class this register covers; that class's own entries register its state")


def entries_for(path: str, owner: str | None, names: tuple[str, ...], disposition: Disposition) -> Entries:
    """One entry of *disposition* for each of *names* that *owner* holds in the file at repo-relative *path*."""
    return tuple((StateName(path, owner, name), disposition) for name in names)


def labelled(name: StateName, disposition: Disposition) -> tuple[tuple[str, Disposition], ...]:
    """*disposition* keyed by *name*'s key, or each ByKind part keyed ``key (label)``."""
    if isinstance(disposition, ByKind):
        return tuple((f'{name.key} ({label})', part) for label, part in disposition.parts)
    return ((name.key, disposition),)


def _every_labelled(entries: Entries) -> tuple[tuple[str, Disposition], ...]:
    return tuple(pair for name, disposition in entries for pair in labelled(name, disposition))


def dropped(entries: Entries) -> Mapping[str, Dropped]:
    """Every dropped entry and ByKind part of *entries*, keyed by its StateName key (a part as ``key (label)``)."""
    return MappingProxyType({key: d for key, d in _every_labelled(entries) if isinstance(d, Dropped)})


def restart_tests(entries: Entries) -> Mapping[str, RestartTest]:
    """The restart test of every restored or rebuilt entry and ByKind part of *entries*, keyed as :func:`dropped` keys."""
    return MappingProxyType({
        key: d.restart_test for key, d in _every_labelled(entries) if isinstance(d, Restored | Rebuilt)
    })
