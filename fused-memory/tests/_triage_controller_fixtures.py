"""Shared rigs for the write-triage rollout controller suites (PRD write-triage-shadow leaf η).

Composes ``_triage_observer_fixtures``: a real TriageStore armed to SHADOW, a
real WriteJournal and a started TriageObserver, all over a caller's
``tmp_path``. The clock is a :class:`SettableClock` started at wall time, because
the journal stamps ``created_at`` with the real now and the audit compares
against it. The parent reader and the candidate transports are the only doubles.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import AsyncIterator, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import openai
from _triage_observer_fixtures import (
    CHILD_TEXT,
    PARENT_TEXT,
    PROJECT,
    T0,
    ParentReader,
    SettableClock,
    attach_decision,
    capture,
    frozen_over,
    journal_intent,
    journal_write_op,
    open_journal,
    parent_record,
    shadow_store,
)

from fused_memory.llm.openai_responses import ResponsesReply
from fused_memory.server.triage_observer import TriageCapture, TriageObserver
from fused_memory.services.triage_evidence import (
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
    TriageLimits,
)
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import Mem0IntentStatus, WriteJournal

#: The observer's settle grace in a worker rig: a journaled add younger than this is not audited yet.
SETTLE_GRACE = timedelta(minutes=10)


def tagged(name: str) -> str:
    """The child text of trial *name*: a transport tells trials apart by the ``trial-<name>`` marker."""
    return f'{CHILD_TEXT} trial-{name}'


@dataclass
class WorkerRig:
    """A live epoch in the rig's phase (SHADOW by default) with its journal and a started observer, on one settable clock.

    Under CANARY or FULL every trial offered carries the promoted phase version.
    """

    store: TriageStore
    epoch: EpochState
    journal: WriteJournal
    observer: TriageObserver
    reader: ParentReader
    clock: SettableClock

    async def linked(self, *names: str) -> dict[str, str]:
        """Enroll one attach per name whose journal receipt links it to its own parent; name -> write_op_id.

        Each trial stays OFFERED until a settle pass reads its COMPLETED intent,
        and is then a settled, linked pair the candidate can score.
        """
        answers = dict(self.reader.answers)
        captures = []
        for name in names:
            parent = f'mem-parent-{name}'
            answers[parent] = parent_record(parent, text=f'{PARENT_TEXT} {name}')
            captures.append(capture(f'wk-{name}', decision=attach_decision(parent), content=tagged(name)))
        self.reader.answers = answers
        ops = await self._enroll(captures)
        for name, op in zip(names, ops, strict=True):
            await journal_write_op(self.journal, op)
            await journal_intent(
                self.journal, op, status=Mem0IntentStatus.COMPLETED,
                memory_ids=(f'mem-child-{name}',), parent_id=f'mem-parent-{name}',
            )
        return dict(zip(names, ops, strict=True))

    async def unreceipted(self, *names: str) -> dict[str, str]:
        """Enroll one standalone write per name with no journal trace; name -> write_op_id.

        Each trial is OFFERED, and so holds a pending slot, until the settle
        grace after its offer runs out.
        """
        ops = await self._enroll([capture(f'wk-{name}', content=tagged(name)) for name in names])
        return dict(zip(names, ops, strict=True))

    async def _enroll(self, captures: Sequence[TriageCapture]) -> list[str]:
        ops = [self.observer.offer(made) for made in captures]
        await self.observer.drained()
        return ops


@contextlib.asynccontextmanager
async def worker_rig(
    tmp_path: Path,
    *,
    limits: TriageLimits | None = None,
    settle_grace: timedelta = SETTLE_GRACE,
    busy_timeout_ms: int | None = None,
    phase: Phase = Phase.SHADOW,
) -> AsyncIterator[WorkerRig]:
    """A :class:`WorkerRig` under *tmp_path* with its epoch in *phase*, closed (observer, journal, store) on exit."""
    clock = SettableClock(datetime.now(UTC))
    store_kwargs: dict[str, Any] = {} if limits is None else {'limits': limits}
    if busy_timeout_ms is not None:
        store_kwargs['busy_timeout_ms'] = busy_timeout_ms
    store, epoch = await shadow_store(tmp_path / 'triage', **store_kwargs)
    epoch = await _promoted(store, epoch, phase)
    journal = await open_journal(tmp_path / 'journal')
    reader = ParentReader()
    observer = TriageObserver(
        store, parent_reader=reader, journal=journal, scope_of=frozen_over(PROJECT), clock=clock,
        read_deadline_s=1.0, settle_grace=settle_grace,
    )
    observer.start()
    try:
        yield WorkerRig(store, epoch, journal, observer, reader, clock)
    finally:
        await observer.aclose()
        await journal.close()
        await store.close()


#: The promotions a fresh SHADOW epoch climbs, in order, each after shadow_store's SHADOW stamp.
_LADDER: tuple[tuple[Phase, datetime], ...] = (
    (Phase.CANARY, T0 - timedelta(minutes=30)),
    (Phase.FULL, T0 - timedelta(minutes=25)),
)
_RIG_PHASES: tuple[Phase, ...] = (Phase.SHADOW, *(target for target, _at in _LADDER))


async def _promoted(store: TriageStore, epoch: EpochState, phase: Phase) -> EpochState:
    """Walk a fresh SHADOW *epoch* up :data:`_LADDER` until it reaches *phase*."""
    if phase not in _RIG_PHASES:
        supported = ', '.join(rig_phase.name for rig_phase in _RIG_PHASES)
        raise ValueError(f'worker_rig opens its epoch only in {supported}; got {phase.name}')
    for target, at in _LADDER:
        if epoch.phase is phase:
            break
        moved = await store.transition(TransitionRequest(
            epoch_id=epoch.epoch_id, expected_version=epoch.version,
            target=target, cause=TransitionCause.PROMOTED, at=at,
        ))
        assert moved.applied and moved.state is not None, moved.refusal
        epoch = moved.state
    return epoch


@contextlib.contextmanager
def held_write_lock(db_path: Path) -> Iterator[None]:
    """Hold *db_path*'s sqlite write lock on a raw second connection for the block: its stores answer BUSY.

    The file must already exist: a raw connect would otherwise create it with
    the umask's mode rather than 0600.
    """
    assert db_path.is_file()
    with contextlib.closing(sqlite3.connect(db_path, timeout=0, isolation_level=None)) as holder:
        holder.execute('BEGIN IMMEDIATE')
        try:
            yield
        finally:
            holder.execute('ROLLBACK')


class HangingTransport:
    """A candidate transport whose every call waits until cut; ``entered`` is set by the first call.

    ``released`` is set once a call is cut, by its caller's deadline (the
    candidate's own budget ends one after 15 s) or by a cancel.
    """

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.released = asyncio.Event()
        self.calls = 0

    async def __call__(self, **_request: Any) -> ResponsesReply:
        self.calls += 1
        self.entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.released.set()
        raise AssertionError('a hung call never answers')


def refused() -> openai.AuthenticationError:
    """HTTP 401: the candidate route's key was refused."""
    request = httpx.Request('POST', 'https://api.openai.com/v1/responses')
    return openai.AuthenticationError(
        'key refused', response=httpx.Response(401, request=request), body=None,
    )
