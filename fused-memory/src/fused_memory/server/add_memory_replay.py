"""Answer an identical add_memory from its first write's outcome, so a retry does not write twice.

A client that times out gets no reply while the server keeps writing, so its retry
may duplicate a write that already landed. :class:`AddMemoryReplay` keys each call by
everything that decides what gets stored (:func:`write_key`) and runs each key's write
at most once per replay window:

* single flight: the write runs in its own task, registered under its key before any
  await, so a caller that gives up cannot abort it. A same-key call joins a write
  still running and shares its outcome, whatever it is; a finished write is never
  joined;
* durable record: a write that reached a store records its ack in the write journal's
  ``idempotent_ops`` table, so a later identical call is answered from it; a write
  after the window replaces the expired record, so the next window's retries are
  answered from it. A rejected write, or one that reached no store, is not recorded,
  so a retry after it finishes is a fresh attempt;
* response deadline: a write still running at the deadline is answered with
  ``write_outcome='unresolved'`` while it continues, before the client's own deadline.

Residuals, in each of which an identical retry writes a second copy:

* the server restarts after the write lands but before its record commits;
* :meth:`WriteJournal.get_idempotent_result` fails open on a journal read error;
* :meth:`WriteJournal.record_idempotent_result` only logs a journal write error.

Deleting the written memory does not clear its record: an identical call inside the
window after a delete_memory is answered with the deleted ids, and stores nothing.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from fused_memory.config.schema import ServerConfig, WriteJournalConfig
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

WRITE_OUTCOME_KEY = 'write_outcome'
WRITE_KEY_KEY = 'write_key'
REPLAY_SOURCE_KEY = 'replay_source'
JOURNAL_OPERATION = 'add_memory'

_CAUSATION_ID_KEY = '_causation_id'


@dataclass(frozen=True)
class WriteAttempt:
    """What one run of the add_memory body answered, and whether a store now holds its write."""

    ack: dict[str, Any]
    reached_a_store: bool

    @classmethod
    def refused(cls, ack: dict[str, Any]) -> WriteAttempt:
        """A refusal before any store write, so an identical retry runs the gates again."""
        return cls(ack, reached_a_store=False)

    @classmethod
    def written(cls, ack: dict[str, Any], response: AddMemoryResponse) -> WriteAttempt:
        """The ack of a store write, reached as ``response`` reports.

        Only a real AddMemoryResponse can report a store reached: an unspecced test
        double's attributes are all truthy Mocks, and reading one as reached would
        replay writes its test meant to repeat.
        """
        reached = isinstance(response, AddMemoryResponse) and response.reached_a_store
        return cls(ack, reached_a_store=reached)


AddMemoryWrite = Callable[[], Awaitable[WriteAttempt]]


class WriteOutcome(StrEnum):
    """How a non-fresh add_memory ack relates to the write it reports."""

    UNRESOLVED = 'unresolved'
    REPLAYED = 'replayed'


class ReplaySource(StrEnum):
    """Where a replayed ack came from."""

    IN_FLIGHT = 'in_flight'
    RECORDED = 'recorded'


def write_key(
    *,
    project_id: str,
    agent_id: str | None,
    category: str | None,
    dual_write: bool,
    content: str,
    metadata: dict[str, Any] | None,
    entities: Any,
) -> str:
    """The sha256 identity of an add_memory call: every argument that changes what is stored.

    ``_causation_id`` is popped before storage and some callers mint one per call, so it
    is left out. session_id is not an input: a client reconnecting after a timeout gets
    a new one, and that is the very retry this key recognises.
    """
    stored_metadata = (
        None if metadata is None
        else {k: v for k, v in metadata.items() if k != _CAUSATION_ID_KEY}
    )
    canonical = json.dumps(
        {
            'project_id': project_id,
            'agent_id': agent_id,
            'category': category,
            'dual_write': dual_write,
            'content': content,
            'metadata': stored_metadata,
            'entities': entities,
        },
        sort_keys=True,
        default=str,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _FlightOutcome:
    attempt: WriteAttempt
    recorded: bool


class _LoopFatalEscape(Exception):
    """Carries a write's SystemExit or KeyboardInterrupt out of its flight task.

    The event loop re-raises either one out of a task and stops, so uncarried it
    would bypass the server's tool wrapper, which contains every escape a tool
    body raises (server/main.py::_install_safe_tool_wrapper).
    """

    def __init__(self, escaped: BaseException) -> None:
        super().__init__(repr(escaped))
        self.escaped = escaped


class AddMemoryReplay:
    """Runs each add_memory write key at most once per window and reports a slow write's fate."""

    def __init__(
        self,
        journal: WriteJournal | None,
        *,
        window: timedelta,
        deadline_seconds: float,
        clock: Callable[[], datetime] = _now,
    ) -> None:
        self._journal = journal
        self._window = window
        self._deadline_seconds = deadline_seconds
        self._clock = clock
        self._in_flight: dict[str, asyncio.Task[_FlightOutcome]] = {}

    @property
    def window(self) -> timedelta:
        """How long a landed write answers its retries: the one source of a write key's replay lifetime.

        ``services/triage_store.py::TriageStore`` is built with this value, so a
        shadow trial's lifetime is the replay's own (task 14596).
        """
        return self._window

    @classmethod
    def from_config(
        cls,
        write_journal: WriteJournalConfig,
        server: ServerConfig,
        *,
        journal: WriteJournal | None,
        clock: Callable[[], datetime] = _now,
    ) -> AddMemoryReplay:
        return cls(
            journal,
            window=timedelta(seconds=write_journal.add_memory_replay_window_seconds),
            deadline_seconds=server.add_memory_response_deadline_seconds,
            clock=clock,
        )

    async def run(self, key: str, write: AddMemoryWrite) -> dict[str, Any]:
        """Run ``write`` under ``key`` unless an identical write is running or recorded.

        The caller that starts a fresh write gets its ack unchanged. A recorded ack is
        marked replayed. A caller that joins a running write gets a copy of its ack,
        marked replayed only if that write reached a store. A write that raises
        re-raises here.
        """
        running = self._in_flight.get(key)
        if running is not None and not running.done():
            flight, joined = running, True
        else:
            flight, joined = self._launch(key, write), False
        done, _ = await asyncio.wait({flight}, timeout=self._deadline_seconds)
        if not done:
            return self._unresolved_ack(key)
        try:
            outcome = flight.result()
        except _LoopFatalEscape as carrier:
            raise carrier.escaped from None
        ack = outcome.attempt.ack
        if outcome.recorded:
            return _replayed(ack, key, ReplaySource.RECORDED)
        if not joined:
            return ack
        if outcome.attempt.reached_a_store:
            return _replayed(ack, key, ReplaySource.IN_FLIGHT)
        return copy.deepcopy(ack)

    async def wait_idle(self) -> None:
        """Wait until every write in flight now has finished, however it ended.

        A waiter that gives up leaves the writes running, as every caller of run() does.
        """
        if self._in_flight:
            await asyncio.wait(list(self._in_flight.values()))

    def _launch(self, key: str, write: AddMemoryWrite) -> asyncio.Task[_FlightOutcome]:
        flight = asyncio.create_task(self._fly(key, write))
        self._in_flight[key] = flight
        flight.add_done_callback(lambda done: self._land(key, done))
        return flight

    async def _fly(self, key: str, write: AddMemoryWrite) -> _FlightOutcome:
        op_id = f'{JOURNAL_OPERATION}:{key}'
        window_start = self._clock() - self._window
        if self._journal is not None:
            recorded = await self._journal.get_idempotent_result(
                op_id, recorded_since=window_start,
            )
            if recorded is not None:
                return _FlightOutcome(
                    attempt=WriteAttempt(recorded, reached_a_store=True), recorded=True,
                )
        try:
            attempt = await write()
        except (KeyboardInterrupt, SystemExit) as escaped:
            raise _LoopFatalEscape(escaped) from escaped
        if self._journal is not None and attempt.reached_a_store:
            await self._journal.record_idempotent_result(
                op_id,
                JOURNAL_OPERATION,
                attempt.ack,
                recorded_at=self._clock(),
                replace_recorded_before=window_start,
            )
        return _FlightOutcome(attempt=attempt, recorded=False)

    def _land(self, key: str, flight: asyncio.Task[_FlightOutcome]) -> None:
        if self._in_flight.get(key) is flight:
            del self._in_flight[key]
        if flight.cancelled():
            return
        error = flight.exception()
        if error is not None:
            logger.warning(
                'add_memory write %s failed; an identical retry writes afresh',
                key,
                exc_info=error,
            )

    def _unresolved_ack(self, key: str) -> dict[str, Any]:
        ack = AddMemoryResponse(
            message=(
                f'add_memory did not finish within {self._deadline_seconds:g}s; '
                'the write is still running and may land'
            ),
        ).model_dump()
        ack[WRITE_OUTCOME_KEY] = WriteOutcome.UNRESOLVED
        ack[WRITE_KEY_KEY] = key
        ack['hint'] = (
            'Re-issue the IDENTICAL call (same project_id, agent_id, category, '
            'dual_write, content, metadata and entities) to get this write\'s outcome; '
            'it does not write twice (barring a server restart mid-write).'
        )
        return ack


def _replayed(ack: dict[str, Any], key: str, source: ReplaySource) -> dict[str, Any]:
    replay = copy.deepcopy(ack)
    replay[WRITE_OUTCOME_KEY] = WriteOutcome.REPLAYED
    replay[WRITE_KEY_KEY] = key
    replay[REPLAY_SOURCE_KEY] = source
    return replay
