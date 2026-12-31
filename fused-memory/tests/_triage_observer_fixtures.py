"""Shared builders for the write-triage observer suites: a live store, a real journal, a parent reader and captures.

Used by ``tests/test_triage_observer.py`` and ``tests/test_triage_replay.py``.
Everything here is real on-disk state over a caller's ``tmp_path`` except the
parent reader, a double keyed by memory id.
"""

from __future__ import annotations

import asyncio
import collections
import hashlib
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import openai

from fused_memory.llm.openai_responses import ResponsesReply, TokenUsage
from fused_memory.server import triage_prompts
from fused_memory.server.triage_candidate import (
    CANDIDATE_POLICY,
    CallerControl,
    CandidateRequest,
    Check,
    TargetRecord,
)
from fused_memory.server.triage_observer import TriageCapture
from fused_memory.server.write_triage import (
    OUTCOME_AMENDED,
    OUTCOME_STORED,
    PARENT_ID_KEY,
    BandDecision,
)
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_observation import (
    NO_JUDGE_CALL,
    JudgeMeasurement,
)
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import (
    Mem0IntentStatus,
    Mem0WriteMethod,
    WriteJournal,
)

REPLAY_WINDOW = timedelta(hours=1)
T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
POLICY = hashlib.sha256(b'write-triage policy v1').hexdigest()
SETTINGS_DIGEST = hashlib.sha256(b'write-triage settings').hexdigest()
JUDGE_MODEL = 'gpt-judge-test'
PROJECT = 'dark_factory'

#: Note texts that must never reach a log line or a measures row.
CHILD_TEXT = 'zebra-quill observer child note body'
PARENT_TEXT = 'ochre-lantern observer parent note body'

T_HIGH, T_LOW = 0.92, 0.70


class SettableClock:
    """A wall clock the test moves by hand."""

    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def store_at(data_dir: Path, **kwargs) -> TriageStore:
    kwargs.setdefault('replay_window', REPLAY_WINDOW)
    return TriageStore.in_data_dir(data_dir, **kwargs)


async def shadow_store(data_dir: Path, **kwargs) -> tuple[TriageStore, EpochState]:
    """A real store, opened, armed and moved BASELINE -> SHADOW, with its live epoch."""
    store = store_at(data_dir, **kwargs)
    await store.open()
    armed = await store.arm_epoch(ArmRequest(
        release_id='rel-observer', policy_digest=POLICY, expected_prior_epoch=None,
        at=T0 - timedelta(hours=2),
    ))
    assert armed.applied and armed.state is not None, armed.refusal
    moved = await store.transition(TransitionRequest(
        epoch_id=armed.state.epoch_id, expected_version=armed.state.version,
        target=Phase.SHADOW, cause=TransitionCause.PROMOTED, at=T0 - timedelta(hours=1),
    ))
    assert moved.applied and moved.state is not None, moved.refusal
    return store, moved.state


async def open_journal(data_dir: Path) -> WriteJournal:
    journal = WriteJournal(data_dir)
    await journal.initialize()
    return journal


#: A reader answer that never arrives, to exercise the read deadline.
HANG = object()


@dataclass
class ParentReader:
    """``parent_reader(project_id, memory_id)`` double: a record, ``None``, an exception, or :data:`HANG`."""

    answers: Mapping[str, object] = field(default_factory=dict)
    calls: list[tuple[str, str]] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, project_id: str, memory_id: str) -> TargetRecord | None:
        self.calls.append((project_id, memory_id))
        self.entered.set()
        answer = self.answers.get(memory_id)
        if answer is HANG:
            await asyncio.Event().wait()
        if isinstance(answer, BaseException):
            raise answer
        assert answer is None or isinstance(answer, TargetRecord)
        return answer


def frozen_over(*projects: str) -> Callable[[str], Awaitable[frozenset[str] | None]]:
    """A ``scope_of(epoch_id)`` double: every epoch is frozen over *projects*."""

    async def scope_of(epoch_id: str) -> frozenset[str] | None:
        return frozenset(projects)

    return scope_of


def parent_record(memory_id: str, text: str = PARENT_TEXT, parent_id: str | None = None) -> TargetRecord:
    return TargetRecord(memory_id=memory_id, text=text, parent_id=parent_id)


def live_request(marker: str) -> CandidateRequest:
    """An ordinary amendment of a re-read live parent, whose child text carries *marker* for a transport."""
    parent = f'mem-parent-{marker}'
    return CandidateRequest(
        decision=attach_decision(parent),
        child_text=f'{CHILD_TEXT} {marker}',
        target=parent_record(parent, text=f'{PARENT_TEXT} {marker}'),
    )


def stored_decision() -> BandDecision:
    return BandDecision(OUTCOME_STORED, None, 0.55, T_HIGH, T_LOW)


def attach_decision(
    canonical_id: str = 'mem-parent', source_id: str | None = None, outcome: str = OUTCOME_AMENDED,
) -> BandDecision:
    """A judged attach; a *source_id* other than *canonical_id* is a hoist."""
    return BandDecision(
        outcome, canonical_id, 0.81, T_HIGH, T_LOW,
        judged_candidate_id=canonical_id if source_id is None else source_id,
    )


def capture(
    write_key: str = 'wk-1',
    *,
    decision: BandDecision | None = None,
    content: str = CHILD_TEXT,
    caller_controls: frozenset[CallerControl] = frozenset(),
    judge: JudgeMeasurement = NO_JUDGE_CALL,
    category: str = 'procedural_knowledge',
    agent_id: str | None = 'claude-test',
    project_id: str = PROJECT,
) -> TriageCapture:
    return TriageCapture(
        write_key=write_key,
        project_id=project_id,
        agent_id=agent_id,
        category=category,
        content=content,
        decision=stored_decision() if decision is None else decision,
        caller_controls=caller_controls,
        judge=judge,
        settings_digest=SETTINGS_DIGEST,
        judge_model=JUDGE_MODEL,
    )


# ---------------------------------------------------------------------------
# Journal rows, written through the WriteJournal API as the write path does.
# ---------------------------------------------------------------------------


async def journal_write_op(
    journal: WriteJournal,
    write_op_id: str,
    *,
    success: bool = True,
    category: str = 'procedural_knowledge',
    category_source: str = 'explicit',
    project_id: str = PROJECT,
) -> None:
    """The add_memory write_ops row an MCP call journals."""
    await journal.log_write_op(
        write_op_id=write_op_id,
        operation='add_memory',
        project_id=project_id,
        params={'category': category, 'category_source': category_source},
        success=success,
    )


async def journal_intent(
    journal: WriteJournal,
    write_op_id: str,
    *,
    status: Mem0IntentStatus = Mem0IntentStatus.PENDING,
    memory_ids: tuple[str, ...] | None = None,
    parent_id: str | None = None,
    category: str = 'procedural_knowledge',
    project_id: str | None = PROJECT,
) -> str:
    """One Mem0 add intent under *write_op_id*, moved to *status*; returns its id."""
    intent_id = str(uuid.uuid4())
    await journal.log_mem0_intent(
        intent_id=intent_id,
        write_op_id=write_op_id,
        project_id=project_id,
        category=category,
        content='journaled body',
        metadata=None if parent_id is None else {PARENT_ID_KEY: parent_id},
        payload_digest='d',
        write_method=Mem0WriteMethod.ADD,
    )
    if status is Mem0IntentStatus.RETRYING:
        assert await journal.schedule_mem0_retry(
            intent_id, reason='rate_limited', retry_at=datetime.now(UTC),
        )
    elif status is not Mem0IntentStatus.PENDING:
        assert await journal.resolve_mem0_intent(intent_id, status, memory_ids=memory_ids)
    return intent_id


# ---------------------------------------------------------------------------
# A replayable candidate transport (server/triage_candidate.py::ResponsesCall).
# ---------------------------------------------------------------------------

CANDIDATE_USAGE = TokenUsage(input_tokens=1_000, output_tokens=100, reasoning_tokens=40)
_CHECK_OF_PROMPT = {
    triage_prompts.SHARED_CLAIM_PROMPT: Check.SHARED_CLAIM,
    triage_prompts.INDEPENDENT_SUMMARIES_PROMPT: Check.INDEPENDENT_SUMMARIES,
    triage_prompts.PROTECT_READER_PROMPT: Check.PROTECT_READER,
}
_PASSING_BODIES: Mapping[Check, Mapping[str, Any]] = {
    Check.SHARED_CLAIM: {'shared': None, 'relation': 'separate', 'separation': 80},
    Check.INDEPENDENT_SUMMARIES: {
        'earlier': 'key rotation needs a drained worker',
        'incoming': 'invoices are batched hourly',
        'relation': 'separate',
        'separation': 85,
    },
    Check.PROTECT_READER: {'risk': None, 'relation': 'separate', 'separation': 2},
}


def candidate_reply(body: Mapping[str, Any] | str) -> ResponsesReply:
    return ResponsesReply(
        text=body if isinstance(body, str) else json.dumps(body),
        incomplete=False,
        incomplete_reason=None,
        resolved_model=f'{CANDIDATE_POLICY.model}-2026-10-01',
        usage=CANDIDATE_USAGE,
    )


def throttled(retry_after_seconds: int = 30) -> openai.RateLimitError:
    request = httpx.Request('POST', 'https://api.openai.com/v1/responses')
    response = httpx.Response(429, request=request, headers={'retry-after': str(retry_after_seconds)})
    return openai.RateLimitError('rate limited', response=response, body=None)


class CandidateTransport:
    """Answers every check as passing unless scripted otherwise, and records each trial it was sent.

    A trial is told apart by the child text in its user message; *scripts*
    maps a marker in that text to the answer every check of that trial gets.

    With *await_peak*, every call is held until that many trials have been in
    flight at once. A scorer reads the store on aiosqlite's worker thread
    before each trial reaches the transport, so loop yields alone cannot
    guarantee two trials overlap here; the hold does. The hold has no
    deadline of its own: a scorer that never overlaps trials leaves it
    waiting, and the per-test timeout reports that red.
    """

    def __init__(
        self,
        scripts: Mapping[str, ResponsesReply | BaseException] | None = None,
        yields: int = 5,
        *,
        await_peak: int | None = None,
    ) -> None:
        self.scripts = dict(scripts or {})
        self.yields = yields
        self.sent: list[str] = []
        self._active: collections.Counter[str] = collections.Counter()
        self.peak_trials = 0
        self._await_peak = await_peak
        self._peak_reached = asyncio.Event()

    async def __call__(
        self,
        *,
        model: str,
        instructions: str,
        user_content: str,
        text_format: Any,
        max_output_tokens: int,
        timeout: float,
        reasoning_effort: str | None,
    ) -> ResponsesReply:
        check = _CHECK_OF_PROMPT[instructions]
        self.sent.append(user_content)
        self._active[user_content] += 1
        self.peak_trials = max(self.peak_trials, len(+self._active))
        try:
            if self._await_peak is not None:
                if self.peak_trials >= self._await_peak:
                    self._peak_reached.set()
                await self._peak_reached.wait()
            # Yields to the loop rather than sleeping, so concurrent trials
            # overlap here without any wall-clock dependence.
            for _ in range(self.yields):
                await asyncio.sleep(0)
        finally:
            self._active[user_content] -= 1
        for marker, answer in self.scripts.items():
            if marker in user_content:
                if isinstance(answer, BaseException):
                    raise answer
                return answer
        return candidate_reply(_PASSING_BODIES[check])

    def trials_sent(self, markers: list[str]) -> set[str]:
        return {marker for marker in markers if any(marker in sent for sent in self.sent)}


_LANE_MARKER = re.compile(r'lane-[a-z0-9]+')


class GatedTransport:
    """Each trial's calls wait on that trial's own gate; answers pass unless *scripts* says otherwise."""

    def __init__(self, scripts: dict[str, BaseException] | None = None) -> None:
        self._answers = CandidateTransport(scripts, yields=0)
        self._gates: dict[str, asyncio.Event] = collections.defaultdict(asyncio.Event)
        self._arrivals: dict[str, asyncio.Event] = collections.defaultdict(asyncio.Event)
        self._active: collections.Counter[str] = collections.Counter()
        self.peak = 0
        self.arrived: list[str] = []
        self.cancelled: set[str] = set()

    def script(self, marker: str, answer: BaseException) -> None:
        self._answers.scripts[marker] = answer

    def release(self, *markers: str) -> None:
        for marker in markers:
            self._gates[marker].set()

    async def entered(self, marker: str) -> None:
        await self._arrivals[marker].wait()

    async def __call__(self, **request: Any) -> ResponsesReply:
        found = _LANE_MARKER.search(request['user_content'])
        assert found is not None, 'every lane test request carries a lane- marker'
        marker = found.group(0)
        self.arrived.append(marker)
        self._arrivals[marker].set()
        self._active[marker] += 1
        self.peak = max(self.peak, len(+self._active))
        try:
            await self._gates[marker].wait()
        except asyncio.CancelledError:
            self.cancelled.add(marker)
            raise
        finally:
            self._active[marker] -= 1
        return await self._answers(**request)


# ---------------------------------------------------------------------------
# A deterministic Mem0 at the backend seam, for tests over a real MemoryService.
# ---------------------------------------------------------------------------

#: The score a point answers search with unless :meth:`ShadowMem0.score` set one: below every band.
UNRELATED_SCORE = 0.10


def sequential_id(n: int) -> str:
    """The *n*-th id a :class:`ShadowMem0` mints: a full UUID, the same in every run."""
    return str(uuid.UUID(int=n))


class ShadowMem0:
    """Mem0 at the backend seam: ``add``, ``search``, points by id, and a payload-filter scroll and count.

    Ids are minted in sequence (:func:`sequential_id`), so two instances given
    the same writes answer the same ids. Search answers every point of the
    scope's project in the processed shape
    ``services/memory_reads.py::MemoryReads._search_mem0`` reads, each with its
    :meth:`score` or :data:`UNRELATED_SCORE`. ``fail_adds`` makes that many
    next ``add`` calls raise a provider 5xx, which the write path classifies as
    transient and queues for retry.
    """

    def __init__(self, *, first_id: int = 1000) -> None:
        self.points: dict[str, dict[str, Any]] = {}
        self.scores: dict[str, float] = {}
        self.adds = 0
        self.fail_adds = 0
        self._next = first_id

    def put(self, memory_id: str, content: str, *, project_id: str = PROJECT, **metadata: Any) -> None:
        self.points[memory_id] = {
            **metadata,
            'project_id': project_id,
            'data': content,
            'created_at': T0.isoformat(),
        }

    def score(self, memory_id: str, value: float) -> None:
        self.scores[memory_id] = value

    async def add(self, content: str, scope: Any, metadata: dict[str, Any] | None = None) -> dict:
        self.adds += 1
        if self.fail_adds:
            self.fail_adds -= 1
            raise server_error()
        memory_id = sequential_id(self._next)
        self._next += 1
        self.put(memory_id, content, project_id=scope.project_id, **(metadata or {}))
        return {'results': [{'id': memory_id, 'memory': content, 'event': 'ADD'}]}

    async def get_point_by_id(self, memory_id: str, scope: Any) -> dict | None:
        payload = self.points.get(memory_id)
        return None if payload is None or payload['project_id'] != scope.project_id else dict(payload)

    async def get_points_by_ids(self, memory_ids: Sequence[str], scope: Any) -> dict[str, dict[str, Any]]:
        found = {memory_id: await self.get_point_by_id(memory_id, scope) for memory_id in memory_ids}
        return {memory_id: payload for memory_id, payload in found.items() if payload is not None}

    async def count_by_metadata(self, scope: Any, filters: dict[str, Any]) -> int:
        return len(await self.scroll_by_metadata(scope, filters, limit=len(self.points)))

    async def scroll_by_metadata(
        self, scope: Any, filters: dict[str, Any], limit: int = 1000, *, with_vectors: bool = False,
    ) -> list[dict[str, Any]]:
        rows = [
            {'id': memory_id, 'created_at': payload['created_at'], 'metadata': dict(payload)}
            for memory_id, payload in self.points.items()
            if payload['project_id'] == scope.project_id
            and all(payload.get(key) == value for key, value in filters.items())
        ]
        return rows[:limit]

    async def search(
        self, query: str, scope: Any, limit: int, categories: list[str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        results = []
        for memory_id, payload in self.points.items():
            custom = {
                key: value for key, value in payload.items()
                if key not in ('project_id', 'data', 'created_at')
            }
            if payload['project_id'] != scope.project_id:
                continue
            if categories and custom.get('category') not in categories:
                continue
            results.append({
                'id': memory_id,
                'memory': payload['data'],
                'score': self.scores.get(memory_id, UNRELATED_SCORE),
                'metadata': custom,
                'created_at': payload['created_at'],
                'user_id': scope.project_id,
            })
        results.sort(key=lambda hit: hit['score'], reverse=True)
        return {'results': results[:limit]}

    def reader(self) -> ParentReaderFn:
        """A ``parent_reader`` over these points, as the observer's re-read sees the store."""

        async def read(project_id: str, memory_id: str) -> TargetRecord | None:
            payload = self.points.get(memory_id)
            if payload is None or payload['project_id'] != project_id:
                return None
            return TargetRecord(memory_id, payload['data'], payload.get(PARENT_ID_KEY))

        return read


ParentReaderFn = Callable[[str, str], Awaitable[TargetRecord | None]]


def server_error() -> openai.InternalServerError:
    """A provider 5xx: transient to the Mem0 write retry and to the judge's retry loop."""
    request = httpx.Request('POST', 'https://api.openai.com/v1/responses')
    return openai.InternalServerError('boom', response=httpx.Response(500, request=request), body=None)
