"""Shared rig for the live write-boundary suites (PRD write-triage-shadow leaf θ).

Used by ``tests/test_triage_writer.py`` and ``tests/test_triage_stop_race.py``.
Everything is real over a caller's ``tmp_path``: a ``MemoryService`` over
``ShadowMem0`` at the Mem0 backend seam, a ``WriteJournal``, the η
``TriageController`` with its evidence and control stores, ``AddMemoryReplay``,
the related-note decoration and the MCP server from ``create_mcp_server``. The
doubles are the judge's provider client (it answers ``amends`` for the parent),
the candidate transport (:class:`CheckTransport`) and the controller's
evaluation inputs (never collected: the evaluation is parked).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import math
import types
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

from _sdk_client_stubs import sdk_client_double
from _triage_observer_fixtures import (
    REPLAY_WINDOW,
    T_HIGH,
    T_LOW,
    SettableClock,
    ShadowMem0,
    attach_decision,
    candidate_reply,
    open_journal,
    sequential_id,
    store_at,
)

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.llm.openai_responses import ResponsesReply
from fused_memory.maintenance.triage_cohort import Arm
from fused_memory.server import triage_prompts
from fused_memory.server.add_memory_replay import AddMemoryReplay, write_key
from fused_memory.server.related_notes import RelatedNotes
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST, Check
from fused_memory.server.triage_controller import (
    OverrideGrant,
    OverrideRefusal,
    TriageController,
    mem0_parent_reader,
)
from fused_memory.server.triage_duplicates import mem0_duplicate_probe
from fused_memory.server.triage_evaluation import arm_of
from fused_memory.server.triage_freeze import current_freeze
from fused_memory.server.triage_latency import LatencyLog
from fused_memory.server.triage_writer import LiveRequest, TriageWriter
from fused_memory.server.write_triage_judge import CANDIDATE_ID_KEY, VERDICT_KEY
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import StopFlag, StopReason
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import WriteJournal

PROJECT = 'dark_factory'
AGENT = 'claude-task-14602'
PARENT_ID = sequential_id(7)
PARENT_TEXT = 'Rotate the signing key only after the worker queue has drained.'
CHILD_TEXT = 'Invoices are batched hourly by the billing worker; retries wait for the next batch.'
IN_BAND_SCORE = (T_HIGH + T_LOW) / 2
_PATH = (Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL)
_RELEASE = 'rel-writer'

#: Each check's passing body, as the frozen prompts ask for it.
SEPARATE: Mapping[Check, Mapping[str, Any]] = {
    Check.SHARED_CLAIM: {'shared': None, 'relation': 'separate', 'separation': 80},
    Check.INDEPENDENT_SUMMARIES: {
        'earlier': 'key rotation waits for a drained queue',
        'incoming': 'invoices are batched hourly',
        'relation': 'separate',
        'separation': 85,
    },
    Check.PROTECT_READER: {'risk': None, 'relation': 'separate', 'separation': 2},
}
#: A and P say extension: a passing veto that must carry a related-note preview.
EXTENSION: Mapping[Check, Mapping[str, Any]] = {
    **SEPARATE,
    Check.SHARED_CLAIM: {'shared': 'the worker', 'relation': 'extension', 'separation': 40},
    Check.PROTECT_READER: {'risk': 'stale batches', 'relation': 'extension', 'separation': 0},
}
_CHECK_OF_PROMPT = {
    triage_prompts.SHARED_CLAIM_PROMPT: Check.SHARED_CLAIM,
    triage_prompts.INDEPENDENT_SUMMARIES_PROMPT: Check.INDEPENDENT_SUMMARIES,
    triage_prompts.PROTECT_READER_PROMPT: Check.PROTECT_READER,
}

Hook = Callable[[], Awaitable[None]]


def once(hook: Hook) -> Hook:
    """*hook*, run on the first call only."""
    pending = [hook]

    async def run() -> None:
        if pending:
            await pending.pop()()

    return run


@dataclass
class CheckTransport:
    """The candidate transport: each check answers its scripted body (or raises its exception).

    ``on_call`` runs inside every call before it answers, so a test can land a
    stop, edit the target or move the clock mid-decision.
    """

    bodies: Mapping[Check, Mapping[str, Any] | BaseException] = field(default_factory=lambda: dict(SEPARATE))
    on_call: Hook | None = None
    calls: list[Check] = field(default_factory=list)

    async def __call__(self, *, instructions: str, **_request: Any) -> ResponsesReply:
        check = _CHECK_OF_PROMPT[instructions]
        self.calls.append(check)
        if self.on_call is not None:
            await self.on_call()
        body = self.bodies[check]
        if isinstance(body, BaseException):
            raise body
        return candidate_reply(body)


@dataclass
class HookedAuthority:
    """The controller as the writer's ``OverrideAuthority``, with an ``on_*`` hook run before each call delegates.

    A test moves the writer's clock, hangs or raises inside η's calls through them.
    """

    controller: TriageController
    on_authorize: Hook | None = None
    on_confirm: Hook | None = None
    on_report_overrun: Hook | None = None

    async def authorize_override(self, project_id: str, write_key: str) -> OverrideGrant | OverrideRefusal:
        if self.on_authorize is not None:
            await self.on_authorize()
        return await self.controller.authorize_override(project_id, write_key)

    async def confirm(self, grant: OverrideGrant) -> OverrideGrant | OverrideRefusal:
        if self.on_confirm is not None:
            await self.on_confirm()
        return await self.controller.confirm(grant)

    async def report_overrun(self, grant: OverrideGrant) -> None:
        if self.on_report_overrun is not None:
            await self.on_report_overrun()
        await self.controller.report_overrun(grant)


async def hang_forever() -> None:
    """A hook that never returns: only a cancel ends it."""
    await asyncio.Event().wait()


class HookedMem0(ShadowMem0):
    """``ShadowMem0`` whose ``add`` runs ``on_add`` first, once, so a stop can land after the intent committed."""

    def __init__(self) -> None:
        super().__init__()
        self.on_add: Hook | None = None

    async def add(self, content: str, scope: Any, metadata: dict[str, Any] | None = None) -> dict:
        hook, self.on_add = self.on_add, None
        if hook is not None:
            await hook()
        return await super().add(content, scope, metadata)

    def written(self) -> dict[str, dict[str, Any]]:
        """Every point but the parent, by id."""
        return {memory_id: point for memory_id, point in self.points.items() if memory_id != PARENT_ID}


class ParkedInputs:
    """An evaluation inputs source that is never answered: the evaluation stays parked."""

    async def collect(self, epoch: EpochState, now: datetime) -> Any:
        await asyncio.Event().wait()
        raise AssertionError('a parked collection never answers')


class SteppedClock:
    """A monotonic clock the test moves by hand; the writer measures its budget on it."""

    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def triage_config(mock_config):
    """*mock_config* with triage on, the judge enabled through the patched client, and the rollout enabled."""
    triage = mock_config.write_triage
    triage.enabled = True
    triage.t_high = T_HIGH
    triage.t_low = T_LOW
    triage.min_parent_cosine = None
    triage.hoist_max_cosine_gap = None
    triage.judge_enabled = True
    triage.judge_provider = 'openai'
    triage.judge_model = 'test-model'
    triage.judge_api_key = 'test-key'
    triage.judge_max_attempts = 1
    triage.judge_retry_base_delay_seconds = 0.0
    mock_config.triage_rollout = TriageRolloutConfig(enabled=True)
    return mock_config


def amends_client() -> Any:
    """The judge's provider client: every call answers ``amends`` naming the parent."""
    client = sdk_client_double()
    client.responses.create = AsyncMock(return_value=types.SimpleNamespace(
        output_text=json.dumps({VERDICT_KEY: 'amends', CANDIDATE_ID_KEY: PARENT_ID}),
        usage=types.SimpleNamespace(
            input_tokens=100, output_tokens=10, output_tokens_details=types.SimpleNamespace(reasoning_tokens=1),
        ),
        status='completed', incomplete_details=None,
    ))
    return client


def content_in_arm(epoch: EpochState, *, treated: bool, base: str = CHILD_TEXT) -> str:
    """A child text whose add_memory write key falls in (or out of) *epoch*'s treated arm."""
    for n in range(10_000):
        content = f'{base} Case {n}.'
        key = write_key(
            project_id=PROJECT, agent_id=AGENT, category='procedural_knowledge', dual_write=False,
            content=content, metadata=None, entities=None,
        )
        if (arm_of(epoch.phase, epoch.bucket(key)) is Arm.TREATED) is treated:
            return content
    raise AssertionError('no content found in the asked arm')


@dataclass
class WriterRig:
    """A live epoch, the controller, the writer and the MCP server over one tmp data dir."""

    tmp_path: Path
    config: Any
    mem0: HookedMem0
    service: Any
    journal: WriteJournal
    controller: TriageController
    authority: HookedAuthority
    writer: TriageWriter
    transport: CheckTransport
    clock: SteppedClock
    epoch: EpochState
    server: Any
    #: The controller's wall clock: move it past the settle grace before a tick.
    controller_clock: SettableClock
    #: The server's add_memory samples, timed on ``latency_timer``.
    latency: LatencyLog
    latency_timer: SteppedClock

    async def add(self, content: str = CHILD_TEXT, **arguments: Any) -> dict:
        ack = await self.server._tool_manager.call_tool('add_memory', {
            'content': content, 'category': 'procedural_knowledge', 'agent_id': AGENT, 'project_id': PROJECT,
            **arguments,
        })
        await self.controller.observer.drained()
        return ack

    @contextlib.asynccontextmanager
    async def second_stores(self) -> AsyncIterator[tuple[TriageStore, TriageControlStore]]:
        """A second store and control store on the controller's files, as the operator CLI opens them."""
        store = store_at(self.tmp_path / 'data')
        control = TriageControlStore.in_data_dir(self.tmp_path / 'data')
        await store.open()
        await control.open()
        try:
            yield store, control
        finally:
            await control.close()
            await store.close()

    async def operator_stop(self) -> None:
        """What ``triage_rollout.py stop`` does: latch the flag, then stop the epoch."""
        async with self.second_stores() as (store, control):
            now = datetime.now(UTC)
            await control.latch_stop(StopFlag(
                epoch_id=self.epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=StopReason.OPERATOR, at=now,
            ))
            assert (await store.stop(self.epoch.epoch_id, cause=TransitionCause.OPERATOR_STOP, at=now)).applied

    async def intents(self, write_op_id: str) -> tuple[Any, ...]:
        return (await self.journal.mem0_receipt(write_op_id)).intents

    def build_writer(self, **overrides: Any) -> TriageWriter:
        """A writer over this rig's authority, the controller's lane and observer, Mem0 reads and clock, with *overrides* applied."""
        return _writer(self.authority, self.service, self.controller, self.clock, **overrides)

    def standalone_write(self, write_op_id: str, content: str = CHILD_TEXT) -> Callable[..., Awaitable[Any]]:
        """The standalone write ``finalize_triage`` performs, as the handler binds it."""
        return functools.partial(
            self.service.add_memory, content=content, category='procedural_knowledge', project_id=PROJECT,
            agent_id=AGENT, metadata=None, write_op_id=write_op_id,
        )


def live_request(write_op_id: str, content: str = CHILD_TEXT) -> LiveRequest:
    """A fresh, bound, judged amendment of the parent, as the handler hands it to ``propose``."""
    return LiveRequest(
        project_id=PROJECT, write_key=f'wk-{write_op_id}', write_op_id=write_op_id,
        content=content, decision=attach_decision(PARENT_ID), caller_controls=frozenset(), dual_write=False,
        previews_readable=True,
    )


def _writer(
    authority: HookedAuthority, service: Any, controller: TriageController, clock: SteppedClock, **overrides: Any,
) -> TriageWriter:
    arguments: dict[str, Any] = {
        'lane': controller.candidates,
        'live_verdicts': controller.observer,
        'parent_reader': mem0_parent_reader(service),
        'duplicate_probe': mem0_duplicate_probe(service),
        'clock': clock,
        **overrides,
    }
    return TriageWriter(authority, **arguments)


async def _arm(tmp_path: Path, config: Any, service: Any, phase: Phase) -> EpochState:
    data_dir = tmp_path / 'data'
    data_dir.mkdir(parents=True, exist_ok=True)
    store = store_at(data_dir)
    control = TriageControlStore.in_data_dir(data_dir)
    await store.open()
    await control.open()
    try:
        at = datetime.now(UTC) - timedelta(hours=6)
        armed = await store.arm_epoch(ArmRequest(
            release_id=_RELEASE, policy_digest=CANDIDATE_POLICY_DIGEST, expected_prior_epoch=None, at=at,
        ))
        assert armed.applied and armed.state is not None, armed.refusal
        state = armed.state
        for target in _PATH[1:_PATH.index(phase) + 1]:
            at += timedelta(hours=1)
            moved = await store.transition(TransitionRequest(
                epoch_id=state.epoch_id, expected_version=state.version, target=target,
                cause=TransitionCause.PROMOTED, at=at,
            ))
            assert moved.applied and moved.state is not None, moved.refusal
            state = moved.state
        freeze = current_freeze(config, service, project_scope=frozenset({PROJECT}))
        assert await control.write_freeze(state.epoch_id, freeze, at=at) is None
    finally:
        await control.close()
        await store.close()
    return state


@contextlib.asynccontextmanager
async def writer_rig(
    tmp_path: Path,
    mock_config: Any,
    build_memory_service: Callable[..., Any],
    *,
    phase: Phase = Phase.FULL,
    transport: CheckTransport | None = None,
    wire_writer: bool = True,
    previews: bool = True,
    timed: bool = True,
) -> AsyncIterator[WriterRig]:
    """A :class:`WriterRig` in *phase*; closed (controller, journal) on exit."""
    config = triage_config(mock_config)
    journal = await open_journal(tmp_path / 'journal')
    mem0 = HookedMem0()
    mem0.put(PARENT_ID, PARENT_TEXT, category='procedural_knowledge')
    mem0.score(PARENT_ID, IN_BAND_SCORE)
    service = build_memory_service(config, mem0=mem0, write_journal=journal)
    epoch = await _arm(tmp_path, config, service, phase)
    transport = CheckTransport() if transport is None else transport
    clock = SteppedClock()
    controller_clock = SettableClock(datetime.now(UTC))
    controller = await TriageController.from_config(
        config, data_dir=tmp_path / 'data', memory_service=service, journal=journal,
        operator_root=tmp_path / 'operator', clock=controller_clock,
        inputs=ParkedInputs(), model_call=transport,
    )
    assert controller is not None
    try:
        await controller.run_tick()
        authority = HookedAuthority(controller)
        writer = _writer(authority, service, controller, clock)
        latency_timer = SteppedClock()
        latency = LatencyLog(controller.store.measurements, clock=controller_clock, timer=latency_timer)
        server = create_mcp_server(
            service, write_journal=journal,
            add_memory_replay=AddMemoryReplay(journal, window=REPLAY_WINDOW, deadline_seconds=math.inf),
            triage_observer=controller.observer,
            triage_writer=writer if wire_writer else None,
            related_notes=RelatedNotes(journal.related_note_index_store(), service) if previews else None,
            triage_latency=latency if timed else None,
        )
        with patch('openai.AsyncOpenAI', return_value=amends_client()):
            yield WriterRig(
                tmp_path, config, mem0, service, journal, controller, authority, writer, transport, clock, epoch,
                server, controller_clock, latency, latency_timer,
            )
    finally:
        await controller.aclose()
        await journal.close()
