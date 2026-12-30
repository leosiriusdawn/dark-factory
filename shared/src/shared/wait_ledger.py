"""How a cell's wall time divides into waiting and verifying, for the shadow stuck-catcher (plans/live-shadow-eval-prd.md decision 6)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from enum import StrEnum

__all__ = ['WAIT_KINDS', 'SpanKind', 'TimeLedger', 'bound_ledger', 'waiting']


class SpanKind(StrEnum):
    VERIFY_SLOT_WAIT = 'verify_slot_wait'
    LIMIT_WAIT = 'limit_wait'
    VERIFY = 'verify'


WAIT_KINDS = frozenset({SpanKind.VERIFY_SLOT_WAIT, SpanKind.LIMIT_WAIT})


class _SpanUnion:
    """The time covered by at least one open span of a group, so overlapping spans count once."""

    def __init__(self, monotonic: Callable[[], float]) -> None:
        self._monotonic = monotonic
        self._open = 0
        self._opened_at = 0.0
        self._closed_total = 0.0

    def open(self) -> None:
        if self._open == 0:
            self._opened_at = self._monotonic()
        self._open += 1

    def close(self) -> None:
        self._open -= 1
        if self._open == 0:
            self._closed_total += self._monotonic() - self._opened_at

    def total(self) -> float:
        if self._open == 0:
            return self._closed_total
        return self._closed_total + self._monotonic() - self._opened_at


class TimeLedger:
    """Wall time since construction, split into waiting (paused) and active time, with verifying measured apart."""

    def __init__(self, monotonic: Callable[[], float]) -> None:
        self._monotonic = monotonic
        self._started_at = monotonic()
        self._waits = _SpanUnion(monotonic)
        self._verifies = _SpanUnion(monotonic)

    @contextmanager
    def span(self, kind: SpanKind) -> Iterator[None]:
        group = self._waits if kind in WAIT_KINDS else self._verifies
        group.open()
        try:
            yield
        finally:
            group.close()

    def elapsed(self) -> float:
        return self._monotonic() - self._started_at

    def waited(self) -> float:
        return self._waits.total()

    def active(self) -> float:
        return self.elapsed() - self.waited()

    def verifying(self) -> float:
        return self._verifies.total()


_bound: ContextVar[tuple[TimeLedger, ...]] = ContextVar('shared.wait_ledger.bound', default=())


@contextmanager
def bound_ledger(ledger: TimeLedger) -> Iterator[TimeLedger]:
    """Add *ledger* to the ledgers ``waiting`` records on, in this context and the tasks it creates."""
    token = _bound.set((*_bound.get(), ledger))
    try:
        yield ledger
    finally:
        _bound.reset(token)


@contextmanager
def waiting(kind: SpanKind) -> Iterator[None]:
    """A wait span of *kind* on every bound ledger; nothing when no ledger is bound."""
    if kind not in WAIT_KINDS:
        raise ValueError(f'waiting() takes a wait kind {sorted(WAIT_KINDS)}, not {kind!r}')
    with ExitStack() as spans:
        for ledger in _bound.get():
            spans.enter_context(ledger.span(kind))
        yield
