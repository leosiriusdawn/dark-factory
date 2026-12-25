"""The typed port the merge tools and the dedupe gate read the merge lane through.

This module holds the contract only (C1 of
``plans/review-all-s3-escalation-server-and-queue-boundary-prd.md``): the
``MergeLaneQueries`` Protocol, the two frozen records it answers with, and
``QueryUnavailable``. The one implementation and the ``LIVE_STATE_OF`` table
are S6 μ's and will be added here. No adapter over ``snapshot()`` exists.

A lookup returning ``None`` means "not live" or "not known".
``QueryUnavailable`` means the lane could not answer now; it is never a silent
``False``. Each record refuses, at construction, a ``state`` outside its
``shared.merge_state`` partition, so no raw string, empty value or epistemic
state crosses the port.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from types import MappingProxyType
from typing import Literal, Protocol

from shared.merge_state import LIVE_STATES, TERMINAL_STATES, MergeReason, MergeState

__all__ = [
    'LaneQueryName',
    'LiveRequestState',
    'MergeLaneQueries',
    'QueryUnavailable',
    'TerminalRequestState',
]

#: The ``MergeLaneQueries`` method a ``QueryUnavailable`` was raised from.
LaneQueryName = Literal[
    'live_request_state', 'live_states_for', 'owns_merge_worktree', 'terminal_state',
]


def _require_state(
    record: str, state: object, partition: frozenset[MergeState], partition_name: str,
) -> None:
    """Refuse a ``state`` that is not a ``MergeState`` member of ``partition``.

    ``MergeState`` is a ``StrEnum``, so a raw ``'queued'`` equals a member and
    would pass a membership test alone; the ``isinstance`` check refuses it.
    """
    if not (isinstance(state, MergeState) and state in partition):
        raise ValueError(
            f'{record}.state must be a {partition_name} member of MergeState, '
            f'got {state!r}'
        )


@dataclass(frozen=True, kw_only=True)
class LiveRequestState:
    """A merge request the lane still holds, as the port reports it.

    Keyword-only, so the adjacent optional numbers (``position``,
    ``enqueued_at``, ``verify_started_at``) cannot be transposed: ``int`` is
    assignable to ``float``, and the type checker would not catch it.
    """

    request_id: str
    #: The bare queued-branch id.
    branch: str
    task_id: str | None
    #: Always a ``LIVE_STATES`` member, never empty.
    state: MergeState
    position: int | None
    enqueued_at: float | None
    #: ``None`` until the request's verify leg starts.
    verify_started_at: float | None
    waiter_alive: bool

    def __post_init__(self) -> None:
        _require_state('LiveRequestState', self.state, LIVE_STATES, 'LIVE_STATES')


@dataclass(frozen=True, kw_only=True)
class TerminalRequestState:
    """A merge request that reached an outcome, as the port reports it."""

    request_id: str
    #: Always a ``TERMINAL_STATES`` member.
    state: MergeState
    reason: MergeReason | None
    at: float

    def __post_init__(self) -> None:
        _require_state('TerminalRequestState', self.state, TERMINAL_STATES, 'TERMINAL_STATES')
        if self.reason is not None and not isinstance(self.reason, MergeReason):
            raise ValueError(
                f'TerminalRequestState.reason must be None or a MergeReason member, '
                f'got {self.reason!r}'
            )


class QueryUnavailable(RuntimeError):
    """The lane cannot answer ``query`` now.

    Attributes:
        query: The ``MergeLaneQueries`` method that raised.
        arguments: A read-only copy of that call's arguments, so the
            request-scoped queries name their ``request_id``.
        reason: Why the lane could not answer.
    """

    def __init__(
        self, query: LaneQueryName, arguments: Mapping[str, object], *, reason: str,
    ) -> None:
        self.query: LaneQueryName = query
        self.arguments: Mapping[str, object] = MappingProxyType(dict(arguments))
        self.reason = reason
        rendered = ', '.join(f'{name}={value!r}' for name, value in self.arguments.items())
        super().__init__(f'merge lane query {query}({rendered}) is unavailable: {reason}')

    def __reduce__(self) -> tuple[object, ...]:
        """Rebuild from the three facts, so a copy or a pickle round-trips.

        ``BaseException.__reduce__`` re-calls the class with the rendered
        message alone, which this constructor refuses.
        """
        return partial(type(self), reason=self.reason), (self.query, dict(self.arguments))


class MergeLaneQueries(Protocol):
    """One stateless view of the merge lane, taken once per gate or tool call."""

    def live_request_state(self, request_id: str) -> LiveRequestState | None: ...

    def live_states_for(
        self, *, branch: str | None = None, task_id: str | None = None,
    ) -> tuple[LiveRequestState, ...]: ...

    def owns_merge_worktree(self, path: Path) -> bool: ...

    def terminal_state(self, request_id: str) -> TerminalRequestState | None: ...
