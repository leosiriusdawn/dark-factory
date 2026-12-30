"""One isolated fused-memory service world on a settable clock, and the evaluation inputs injected into it.

Used by ``tests/test_triage_rollout_integration.py`` and
``tests/test_triage_rollout_boundaries.py``, the integration gate of
plans/write-triage-shadow-prd.md (leaf ι).

Real, over a caller's ``tmp_path``: the config file and its loader, the MCP
handlers from ``create_mcp_server``, ``MemoryService``, the write journal and
replay, the rollout controller with its evidence, control and audit stores, the
live writer, related notes, ``link_heal.db`` written through its ledger, the
evaluation inputs of ``StoreInputs``, the gates at the shipped ``GATE_POLICY``,
and the operator and audit commands through their public ``main``. The
report rows alone replace ``StoreInputs`` with :class:`CohortInputs`.

Substituted: Mem0 at the backend seam, the judge's provider client, the
candidate and reader transports, the clock, and the renderer's process start:
:class:`WarmRenderer` serves the deployed renderer's own ``main`` from one
process, because a survey renders about a hundred documents.

Injected, through :class:`InjectedInputs` only: the measurements of
:class:`Measurements` and, in BASELINE, whether the readers are live. Nothing in
production produces those values yet. So these suites prove the sequence with
injected health inputs and injected BASELINE reader liveness; the production
producers are owned by tasks 15666 and 15672, and nothing here shows they work.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import json
import math
import random
import subprocess
import sys
import tempfile
import types
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml
from _fm_helpers import load_script_module
from _fm_polling import poll_until
from _sdk_client_stubs import sdk_client_double
from _triage_audit_fixtures import LinkHealBuilder, SweptLink, fill, question_of
from _triage_gate_fixtures import CohortSpec, build_ops, with_live_evidence
from _triage_observer_fixtures import (
    PROJECT,
    REPLAY_WINDOW,
    SettableClock,
    open_journal,
    sequential_id,
    store_at,
)
from _triage_writer_fixtures import EXTENSION, IN_BAND_SCORE, SEPARATE, CheckTransport, HookedMem0
from df_pytest_child_env import workspace_child_env
from pydantic_core import to_jsonable_python
from shared.project_layout import escalation_queue_dir

from fused_memory.llm.openai_responses import ResponsesReply, TokenUsage
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit_render import RendererCommand
from fused_memory.maintenance.triage_audit_setup import GroupedSiblings, expected_adjudicator
from fused_memory.maintenance.triage_cohort import (
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    RolloutInputs,
)
from fused_memory.maintenance.triage_readers import ReaderId, ReaderReply, ReaderRoute
from fused_memory.server.add_memory_replay import AddMemoryReplay, write_key
from fused_memory.server.related_notes import RelatedNotes
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST, Check
from fused_memory.server.triage_controller import TriageController
from fused_memory.server.triage_evaluation import InputsSource, StoreInputs, arm_of
from fused_memory.server.triage_freeze import current_freeze, epoch_scope
from fused_memory.server.triage_writer import build_triage_writer
from fused_memory.server.write_triage_judge import CANDIDATE_ID_KEY, VERDICT_KEY
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import Pulse
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FM_SCRIPTS = _REPO_ROOT / 'fused-memory' / 'scripts'

#: The gate command: the one home of the boundary rows these suites evidence.
gate = load_script_module(_REPO_ROOT / 'scripts' / 'check-triage-rollout.py', mod_name='check_triage_rollout')
rollout_command = load_script_module(_FM_SCRIPTS / 'triage_rollout.py', mod_name='triage_rollout_command')
audit_command = load_script_module(_FM_SCRIPTS / 'triage_audit.py', mod_name='triage_audit_command')

Boundary = gate.Boundary
Polarity = gate.Polarity

AGENT = 'claude-task-14603'
CATEGORY = 'procedural_knowledge'
RELEASE = 'rel-integration'
RENDERER_UNIT = 'orchestrator-dark-factory'
#: A word every note text here carries and nothing text-free may: find it to prove a leak.
NOTE_TEXT_MARK = 'quillfeather'
#: What a note that earns a preview ends with: a caveat past the first 400 characters, where a short cut would lose it.
_LATE_CAVEAT = f'{"Background no reader needs. " * 16}"Never rotate the {NOTE_TEXT_MARK} key twice in an hour."'

_ENVIRONMENT = {'OPUS_KEY': 'opus-key', 'ASTRA_KEY': 'astra-key'}


@pytest.fixture(name='evidences')
def evidences_fixture(record_property: Callable[[str, object], None]) -> Callable[[Any, Any], None]:
    """Record which boundary row the test evidences, as ``scripts/check-triage-rollout.py`` reads it."""

    def evidences(boundary: Any, polarity: Any) -> None:
        record_property(gate.ROW_PROPERTY, gate.row_id(boundary, polarity))

    return evidences


# ---------------------------------------------------------------------------
# The injected inputs.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Measurements:
    """Every value an evaluation needs that no production code measures yet; ``None`` is "not measured"."""

    fail_open: FailOpenCounts | None
    baseline_fail_open: FailOpenCounts | None
    control_fail_open: FailOpenCounts | None
    baseline_overdue_repair_max: int | None
    decorated_read_extra_p95_ms: float | None
    add_p95_extra_ms: float | None
    #: Of each changed op: it repeats a standalone already in scope.
    duplicate: bool | None
    #: Of each treated change: it reached the store as decided.
    delivered: bool | None
    #: In BASELINE only: every reader route has been proven live.
    baseline_readers_live: bool


_ONE_PERCENT = FailOpenCounts(attempts=1000, fail_opens=10)
HEALTHY = Measurements(
    fail_open=_ONE_PERCENT,
    baseline_fail_open=_ONE_PERCENT,
    control_fail_open=_ONE_PERCENT,
    baseline_overdue_repair_max=0,
    decorated_read_extra_p95_ms=10.0,
    add_p95_extra_ms=20.0,
    duplicate=False,
    delivered=True,
    baseline_readers_live=True,
)


class InjectedInputs:
    """*inner*'s inputs with every :class:`Measurements` value set over them, ``None`` and False included.

    Setting each value in every evaluation, rather than filling gaps, keeps a
    test's meaning once production measures the value itself. *real* is the
    last inputs *inner* answered, before the injection.
    """

    def __init__(self, inner: InputsSource, measurements: Measurements) -> None:
        self.inner = inner
        self.measurements = measurements
        self.real: RolloutInputs | None = None

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.real = real = await self.inner.collect(epoch, now)
        values = self.measurements
        return replace(
            real,
            ops=tuple(self._measured(op) for op in real.ops),
            liveness=self._liveness(real),
            health=replace(
                real.health,
                fail_open=values.fail_open,
                baseline_fail_open=values.baseline_fail_open,
                control_fail_open=values.control_fail_open,
                baseline_overdue_repair_max=values.baseline_overdue_repair_max,
                decorated_read_extra_p95_ms=values.decorated_read_extra_p95_ms,
                add_p95_extra_ms=values.add_p95_extra_ms,
            ),
        )

    def _measured(self, op: CohortOp) -> CohortOp:
        if not op.changed:
            return op
        delivered = self.measurements.delivered if op.arm is Arm.TREATED else op.delivered
        return replace(op, duplicate=self.measurements.duplicate, delivered=delivered)

    def _liveness(self, real: RolloutInputs) -> frozenset[Component]:
        if real.phase is not Phase.BASELINE:
            return real.liveness
        readers = {Component.READERS}
        return real.liveness | readers if self.measurements.baseline_readers_live else real.liveness - readers


@dataclass(frozen=True)
class CohortInputs:
    """An :class:`InputsSource` answering synthetic *ops* as the live epoch's own, with every component live.

    For the PRD's report and ledger rows, which are stated as counts. It fills
    only the health ``StoreInputs`` measures; the rest is
    :class:`InjectedInputs`' to set, as over any other source. The sequence
    test proves that ``StoreInputs`` builds such counts from real writes.
    """

    ops: tuple[CohortOp, ...]

    @classmethod
    def of(cls, spec: CohortSpec, *, start: datetime) -> CohortInputs:
        """*spec* laid out over the fourteen days from *start*, its duplicates and deliveries unmeasured."""
        ops = with_live_evidence(build_ops(spec, start=start))
        return cls(tuple(replace(op, duplicate=None, near_duplicate=None, delivered=None) for op in ops))

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        linked = sum(1 for op in self.ops if op.linked)
        return RolloutInputs(
            epoch_id=epoch.epoch_id, phase=epoch.phase, phase_started_at=epoch.phase_started_at, now=now,
            ops=self.ops,
            health=OperationalHealth(
                eligible_pairs=linked, executed_pairs=linked,
                journal_writes=len(self.ops), reconciled_writes=len(self.ops),
                overdue_repair=0, sweep_overdue=False,
            ),
            liveness=frozenset(Component),
        )


# ---------------------------------------------------------------------------
# The transports: each answers from a marker in the note text.
# ---------------------------------------------------------------------------


class Candidate(StrEnum):
    """What the candidate answers on an amendment, by the marker its text carries."""

    KEEP = 'keep'
    VETO = 'veto'
    PREVIEW = 'veto-preview'

    @property
    def marker(self) -> str:
        return f'[candidate:{self.value}]'


_CANDIDATE_BODIES: Mapping[Candidate, Mapping[Check, Mapping[str, Any]]] = {
    Candidate.KEEP: {**SEPARATE, Check.SHARED_CLAIM: {'shared': 'the key', 'relation': 'same', 'separation': 5}},
    Candidate.VETO: SEPARATE,
    Candidate.PREVIEW: EXTENSION,
}


class MarkedCandidate:
    """The candidate transport: each check answers for the :class:`Candidate` marker in the pair it is asked about."""

    def __init__(self) -> None:
        self._answers = {candidate: CheckTransport(bodies) for candidate, bodies in _CANDIDATE_BODIES.items()}

    @property
    def calls(self) -> int:
        return sum(len(transport.calls) for transport in self._answers.values())

    async def __call__(self, *, user_content: str, **request: Any) -> ResponsesReply:
        (candidate,) = [candidate for candidate in Candidate if candidate.marker in user_content]
        return await self._answers[candidate](user_content=user_content, **request)


def _useful_marker(reader: ReaderId) -> str:
    return f'[useful-to:{reader.value}]'


#: Each frozen question's reply, in the placeholder form ``_triage_audit_fixtures.fill`` completes.
_READER_REPLIES: Mapping[str, str] = {
    'membership': '{"verdicts": [{"id": "{{ITEM_ID}}", "verdict": "RELATED", "reason": "synthetic"}]}',
    'harm': '{"id": "{{ITEM_ID}}", "home": "YES", "conflict": "NO", "loss": "NO", "reason": "synthetic"}',
    'rendered': (
        '{"id": "{{ITEM_ID}}", "missing_detail": "NO", "previews": "{{PREVIEWS:USEFUL}}", "reason": "synthetic"}'
    ),
}


class MarkedReader:
    """One blind reader's transport: a separated link was wrong unless the note is marked useful to this reader."""

    def __init__(self, reader: ReaderId) -> None:
        self._useful = _useful_marker(reader)

    async def __call__(
        self, *, model: str, system: str, user: str, max_output_tokens: int, timeout: float,
    ) -> ReaderReply:
        text = fill(_READER_REPLIES[question_of(system)], user)
        if self._useful in user:
            text = text.replace(f'"{Verdict.RELATED}"', f'"{Verdict.SAME}"')
        return ReaderReply(text, model, TokenUsage(input_tokens=10, output_tokens=5, reasoning_tokens=1), False)


@dataclass
class ScriptedJudge:
    """The judge's provider client: every call answers *verdict* naming *candidate_id*."""

    verdict: str = 'amends'
    candidate_id: str | None = None

    async def create(self, **_request: Any) -> Any:
        return types.SimpleNamespace(
            output_text=json.dumps({VERDICT_KEY: self.verdict, CANDIDATE_ID_KEY: self.candidate_id}),
            usage=types.SimpleNamespace(
                input_tokens=500, output_tokens=40,
                output_tokens_details=types.SimpleNamespace(reasoning_tokens=1),
            ),
            status='completed', incomplete_details=None,
        )

    def client(self) -> Any:
        client = sdk_client_double()
        client.responses.create = self.create
        return client


# ---------------------------------------------------------------------------
# A cohort's writes.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PlannedWrite:
    """One write of a cohort: what the candidate and the sweep say of its link, and which readers call it useful."""

    linked: bool
    candidate: Candidate = Candidate.KEEP
    verdict: Verdict = Verdict.SAME
    useful_to: frozenset[ReaderId] = frozenset()


def kept_writes(spec: CohortSpec) -> list[PlannedWrite]:
    """*spec*'s standalones and the links its candidate keeps, in one fixed shuffled order."""
    wrong = PlannedWrite(linked=True, verdict=Verdict.UNRELATED)
    writes = [
        *[wrong] * (spec.matched_wrong - spec.vetoed_wrong),
        *[PlannedWrite(linked=True)] * (spec.matched_useful - spec.vetoed_useful),
        *[PlannedWrite(linked=False)] * (spec.writes - spec.linked),
    ]
    random.Random(0).shuffle(writes)
    return writes


def separated_writes(spec: CohortSpec) -> list[PlannedWrite]:
    """*spec*'s separations, wrong links first; each reader calls the last ones useful, as many as it lost."""
    changes = (
        [(Candidate.PREVIEW, Verdict.UNRELATED)] * spec.preview_wrong
        + [(Candidate.VETO, Verdict.UNRELATED)] * (spec.vetoed_wrong - spec.preview_wrong)
        + [(Candidate.PREVIEW, Verdict.SAME)] * spec.preview_useful
        + [(Candidate.VETO, Verdict.SAME)] * (spec.vetoed_useful - spec.preview_useful)
    )
    avoided: dict[ReaderId, int] = dict(zip((ReaderId.OPUS, ReaderId.ASTRA), spec.avoided, strict=True))
    return [
        PlannedWrite(True, candidate, verdict, frozenset(reader for reader in ReaderId if n >= avoided[reader]))
        for n, (candidate, verdict) in enumerate(changes)
    ]


# ---------------------------------------------------------------------------
# The renderer, warm.
# ---------------------------------------------------------------------------

_RENDERER_SERVER = """
import io, pathlib, socketserver, sys, time
from orchestrator.agents import recorded_recall

HOME = pathlib.Path(sys.argv[1])

class Render(socketserver.StreamRequestHandler):
    def handle(self):
        document = self.rfile.read().decode()
        if (HOME / 'hold').exists():
            (HOME / 'entered').touch()
        while (HOME / 'hold').exists():
            time.sleep(0.01)
        out = io.StringIO()
        code = recorded_recall.main([], stdin=io.StringIO(document), stdout=out, stderr=sys.stderr)
        self.wfile.write(bytes([code]) + out.getvalue().encode())

class Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    request_queue_size = 64

with Server(str(HOME / 'socket'), Render) as server:
    print('ready', flush=True)
    server.serve_forever()
"""

_RENDERER_CLIENT = """
import socket, sys
connection = socket.socket(socket.AF_UNIX)
connection.connect(sys.argv[1])
connection.sendall(sys.stdin.buffer.read())
connection.shutdown(socket.SHUT_WR)
answer = connection.makefile('rb').read()
sys.stdout.buffer.write(answer[1:])
sys.exit(answer[0] if answer else 70)
"""


class WarmRenderer:
    """``orchestrator.agents.recorded_recall``'s ``main``, served from one process that imported it once.

    *command* is what a survey runs in place of the deployed command: a client
    that passes the document through and exits with the renderer's own code.
    """

    def __init__(self, home: Path) -> None:
        self._home = home
        self.command = RendererCommand(
            argv=(sys.executable, '-S', '-c', _RENDERER_CLIENT, str(home / 'socket')), timeout=120.0,
        )

    @contextlib.contextmanager
    def held(self) -> Iterator[None]:
        """Every render asked for in the block waits until it ends; :meth:`entered` says one is waiting."""
        hold = self._home / 'hold'
        (self._home / 'entered').unlink(missing_ok=True)
        hold.touch()
        try:
            yield
        finally:
            hold.unlink()

    async def entered(self) -> None:
        """Wait until a render is held."""
        await poll_until((self._home / 'entered').exists, timeout=None)


@pytest.fixture(name='renderer', scope='module')
def renderer_fixture() -> Iterator[WarmRenderer]:
    """One warm renderer process for the module's tests."""
    with tempfile.TemporaryDirectory(prefix='fm-render-') as directory:
        home = Path(directory)
        with subprocess.Popen(
            [sys.executable, '-c', _RENDERER_SERVER, str(home)], env=workspace_child_env(),
            stdout=subprocess.PIPE, text=True,
        ) as server:
            try:
                assert server.stdout is not None
                assert server.stdout.readline() == 'ready\n', 'the renderer server did not start'
                yield WarmRenderer(home)
            finally:
                server.terminate()


# ---------------------------------------------------------------------------
# The world.
# ---------------------------------------------------------------------------

ConfigSections = Mapping[str, Mapping[str, Any]]
#: The promotions an epoch climbs, in order.
_LADDER = (Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL)


def _config_document(root: Path, overrides: ConfigSections) -> dict[str, Any]:
    """The service's config file, each section updated from *overrides*."""
    openai = {'providers': {'openai': {'api_key': 'test-key'}}}
    document: dict[str, dict[str, Any]] = {
        'reconciliation': {'data_dir': str(root / 'data')},
        'llm': {'provider': 'openai', 'model': 'test-llm', **openai},
        'embedder': {'provider': 'openai', 'model': 'text-embedding-3-small', **openai},
        'write_triage': {
            'enabled': True, 't_high': 0.92, 't_low': 0.70, 'min_parent_cosine': None, 'hoist_max_cosine_gap': None,
            'judge_enabled': True, 'judge_provider': 'openai', 'judge_model': 'test-model',
            'judge_api_key': 'test-key', 'judge_max_attempts': 1, 'judge_retry_base_delay_seconds': 0.0,
        },
        'link_heal': {'projects': [PROJECT]},
        'triage_rollout': {
            'enabled': True, 'release_id': RELEASE, 'operator_project_root': str(root / 'operator'),
            'pass_page': 256, 'evaluation_interval_seconds': timedelta(days=1).total_seconds(),
        },
        'triage_audit': {
            'enabled': True, 'renderer_timeout_seconds': 120.0,
            'opus': {'base_url': 'http://127.0.0.1:8787', 'api_key_env': 'OPUS_KEY'},
            'astra': {'api_key_env': 'ASTRA_KEY'},
        },
    }
    return {name: {**section, **overrides.get(name, {})} for name, section in document.items()}


@dataclass(frozen=True)
class CommandRun:
    """What one run of an operator command answered."""

    code: int
    output: Any


class World:
    """One service over one data dir: armed once, opened and closed like restarts, written to only through its tools.

    Its clock starts at today's midnight, because the journal stamps rows with
    the wall clock and an audit must find them in the past; :meth:`at` moves it
    by days since then.
    """

    def __init__(
        self, root: Path, build_memory_service: Callable[..., Any], *, measurements: Measurements = HEALTHY,
        config: ConfigSections | None = None, renderer: WarmRenderer | None = None,
    ) -> None:
        self.root = root
        self.data_dir = root / 'data'
        self.data_dir.mkdir(parents=True)
        self._build = build_memory_service
        self._renderer = renderer
        self._config_path = root / 'config.yaml'
        self._config_path.write_text(yaml.safe_dump(_config_document(root, config or {})))
        self.config = rollout_command.load_config(str(self._config_path))
        self.armed_at = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        self.clock = SettableClock(self.armed_at)
        self.mem0 = HookedMem0()
        self.judge = ScriptedJudge()
        self.candidate = MarkedCandidate()
        self._readers = {reader: MarkedReader(reader) for reader in ReaderId}
        self._healer = LinkHealBuilder(self.data_dir / LEDGER_FILENAME)
        self._measurements = measurements
        self._notes = 0
        #: Every link an amendment made, with the verdict its sweep will give it.
        self.links: list[SweptLink] = []
        self._swept = 0

    def at(self, *, days: float) -> None:
        """Move the clock to *days* after the epoch was armed."""
        self.clock.now = self.armed_at + timedelta(days=days)

    # -- the service's life ------------------------------------------------------

    async def arm(self, phase: Phase = Phase.BASELINE) -> None:
        """Arm one epoch under this config's freeze before the service starts, and walk it to *phase*.

        The walk uses the store's own transitions, and leaves the EVALUATION
        beat a promotion leaves: without one the first tick would evaluate at
        once, before anything could be proven live.
        """
        service = self._build(self.config, mem0=self.mem0)
        async with self._stores() as (store, control):
            armed = await store.arm_epoch(ArmRequest(
                release_id=RELEASE, policy_digest=CANDIDATE_POLICY_DIGEST, expected_prior_epoch=None, at=self.armed_at,
            ))
            assert armed.applied and armed.state is not None, armed.refusal
            state = armed.state
            freeze = current_freeze(self.config, service, project_scope=epoch_scope(self.config))
            assert await control.write_freeze(state.epoch_id, freeze, at=self.armed_at) is None
            for target in _LADDER[1:_LADDER.index(phase) + 1]:
                moved = await store.transition(TransitionRequest(
                    epoch_id=state.epoch_id, expected_version=state.version, target=target,
                    cause=TransitionCause.PROMOTED, at=self.armed_at,
                ))
                assert moved.applied and moved.state is not None, moved.refusal
                state = moved.state
                await control.beat(Pulse.EVALUATION, at=self.armed_at, detail={
                    'epoch_id': state.epoch_id, 'action': 'promoted', 'outcome': 'promote', 'reasons': [],
                })

    @contextlib.asynccontextmanager
    async def _stores(self) -> AsyncIterator[tuple[Any, TriageControlStore]]:
        """The evidence and control stores, opened beside whatever else holds them."""
        store = store_at(self.data_dir)
        control = TriageControlStore.in_data_dir(self.data_dir)
        await store.open()
        await control.open()
        try:
            yield store, control
        finally:
            await control.close()
            await store.close()

    async def open(self) -> None:
        """Start the service: journal, controller, writer and MCP server over the data dir as it stands."""
        self._stack = stack = contextlib.AsyncExitStack()
        journal = await open_journal(self.root / 'journal')
        stack.push_async_callback(journal.close)
        self.service = service = self._build(self.config, mem0=self.mem0, write_journal=journal)
        control = TriageControlStore.in_data_dir(self.data_dir)
        await control.open()
        stack.push_async_callback(control.close)
        audit = await stack.enter_async_context(self._audit_deps_factory(self._renderer)(str(self._config_path)))
        self.inputs = InjectedInputs(
            StoreInputs(
                audit=audit.audit_deps(GroupedSiblings(service)), control=control, config=self.config.triage_rollout,
            ),
            self._measurements,
        )
        controller = await TriageController.from_config(
            self.config, data_dir=self.data_dir, memory_service=service, journal=journal,
            operator_root=self.root / 'operator', clock=self.clock, inputs=self.inputs, model_call=self.candidate,
        )
        assert controller is not None
        self.controller = controller
        stack.push_async_callback(controller.aclose)
        self._server = create_mcp_server(
            service, write_journal=journal,
            add_memory_replay=AddMemoryReplay(journal, window=REPLAY_WINDOW, deadline_seconds=math.inf),
            triage_observer=controller.observer, triage_writer=build_triage_writer(controller, service),
            related_notes=RelatedNotes(journal.related_note_index_store(), service),
        )

    async def close(self) -> None:
        """Stop the service, as a graceful shutdown does; what is measured stays measured across the restart."""
        self._measurements = self.inputs.measurements
        await self._stack.aclose()

    async def restart(self) -> None:
        await self.close()
        await self.open()

    # -- writes, reads and sweeps -------------------------------------------------

    async def call(self, tool: str, **arguments: Any) -> Any:
        return await self._server._tool_manager.call_tool(tool, {'project_id': PROJECT, **arguments})

    async def read(self, tool: str, **arguments: Any) -> dict[str, Any]:
        """A read tool's reply as its caller receives it: JSON values only."""
        return to_jsonable_python(await self.call(tool, **arguments))

    async def search(self, query: str, **arguments: Any) -> dict[str, Any]:
        """A search of the Mem0 store alone; naming the store and category keeps the read router's model out."""
        return await self.read('search', query=query, stores=['mem0'], categories=[CATEGORY], **arguments)

    async def add(self, content: str, **arguments: Any) -> dict[str, Any]:
        ack = await self.call('add_memory', content=content, category=CATEGORY, agent_id=AGENT, **arguments)
        await self.controller.observer.drained()
        return ack

    def earlier_record(self) -> str:
        """A new earlier record in the store; its id."""
        self._notes += 1
        memory_id = sequential_id(5_000_000 + self._notes)
        self.mem0.put(
            memory_id, f'Rotate {NOTE_TEXT_MARK} key {self._notes} only after its worker pool has drained.',
            category=CATEGORY,
        )
        return memory_id

    async def standalone(self, *, canary_arm: Arm | None = None) -> dict[str, Any]:
        """One add_memory no earlier record is near; its ack."""
        self._notes += 1
        return await self.add(await self._routed(f'A {NOTE_TEXT_MARK} fact {self._notes}, on its own.', canary_arm))

    async def write(self, planned: PlannedWrite, *, parent: str | None = None) -> dict[str, Any]:
        if not planned.linked:
            return await self.standalone()
        return await self.amend(
            candidate=planned.candidate, verdict=planned.verdict, parent=parent, useful_to=planned.useful_to,
        )

    async def amend(
        self, *, candidate: Candidate = Candidate.KEEP, verdict: Verdict = Verdict.SAME, parent: str | None = None,
        useful_to: frozenset[ReaderId] = frozenset(), canary_arm: Arm | None = None,
    ) -> dict[str, Any]:
        """One add_memory the judge calls an amendment of *parent* (a new record when None); its ack.

        *candidate* is what the candidate answers, *verdict* what the sweep
        will rate the link if the write files as one, *useful_to* the blind
        readers that would call that link useful, and *canary_arm* the arm the
        epoch's canary routes the write to (any when None).
        """
        parent = parent or self.earlier_record()
        self._notes += 1
        text = await self._routed(self._amendment_text(candidate, useful_to), canary_arm)
        self.judge.candidate_id = parent
        self.mem0.score(parent, IN_BAND_SCORE)
        try:
            ack = await self.add(text)
        finally:
            del self.mem0.scores[parent]
        if ack['routed'] == 'amended':
            self.links.append(self._link(ack['memory_ids'][0], parent, text, verdict))
        return ack

    def _amendment_text(self, candidate: Candidate, useful_to: frozenset[ReaderId]) -> str:
        markers = ' '.join((candidate.marker, *(_useful_marker(reader) for reader in sorted(useful_to))))
        text = f'Note {self._notes} on the {NOTE_TEXT_MARK} key: jobs in flight need a grace period. {markers}'
        return f'{text} {_LATE_CAVEAT}' if candidate is Candidate.PREVIEW else text

    async def _routed(self, text: str, canary_arm: Arm | None) -> str:
        """*text*, extended until this epoch's canary would route its write to *canary_arm*."""
        if canary_arm is None:
            return text
        epoch = await self.controller.store.current_epoch()
        assert epoch is not None
        for n in range(1000):
            routed = f'{text} Case {n}.'
            key = write_key(
                project_id=PROJECT, agent_id=AGENT, category=CATEGORY, dual_write=False, content=routed,
                metadata=None, entities=None,
            )
            if arm_of(Phase.CANARY, epoch.bucket(key)) is canary_arm:
                return routed
        raise AssertionError(f'no case of the note routes to {canary_arm}')

    def _link(self, child_id: str, parent_id: str, child_text: str, verdict: Verdict) -> SweptLink:
        adjudicator = expected_adjudicator(self.config)
        return SweptLink(
            child_id=child_id, parent_id=parent_id, child_text=child_text,
            parent_text=self.mem0.points[parent_id]['data'], verdict=verdict,
            model=adjudicator.model, prompt_sha256=adjudicator.prompt_sha256,
        )

    def sweep(self) -> None:
        """One finished sweep, now, over the links made since the last one."""
        self.examine(*self.links[self._swept:])
        self._swept = len(self.links)

    def examine(self, *links: SweptLink) -> None:
        """One finished sweep, now, over exactly *links*."""
        self._healer.backdate_run_finish(self._healer.run(links), self.clock.now)

    def leave_heal_overdue(self) -> None:
        """Stage one heal of a link no trial made, already older than the 48 h a repair may take."""
        parent = self.earlier_record()
        stray = self._link(sequential_id(9_000_000), parent, f'A stray {NOTE_TEXT_MARK} note.', Verdict.UNRELATED)
        self._healer.run([stray], stage=True)
        self._healer.backdate_pending(timedelta(hours=49), now=self.clock.now)

    async def prove_live(self, *, treated_writes: int) -> None:
        """An hour after arming, the least evidence that proves every component live.

        One previewed change among *treated_writes* treated writes, one kept
        and swept link, a tick past the settle grace, and an audit run. The
        first evaluation is then the next one due.
        """
        self.at(days=1 / 24)
        await self.tick()
        await self.amend(candidate=Candidate.PREVIEW, verdict=Verdict.UNRELATED, canary_arm=Arm.TREATED)
        for _ in range(treated_writes - 1):
            await self.standalone(canary_arm=Arm.TREATED)
        await self.amend(canary_arm=Arm.CONTROL)
        self.sweep()
        self.clock.advance(timedelta(minutes=11))
        await self.tick()
        audit = await self.audit('run')
        assert (audit.code, audit.output['outcome'], audit.output['refusals']) == (0, 'completed', []), audit.output

    # -- the worker, the evaluation and the operator's commands --------------------

    async def tick(self) -> None:
        await self.controller.run_tick()

    async def evaluate(self) -> Mapping[str, Any] | None:
        """One tick and the evaluation it started, as the EVALUATION beat records it; None when none was due."""
        await self.tick()
        if await self.controller.join_evaluation() is None:
            return None
        return (await self.controller.control.beats())[Pulse.EVALUATION].detail

    async def operator(self, *argv: str) -> CommandRun:
        """One run of ``scripts/triage_rollout.py`` on this world's config and clock."""
        return await self._command(
            rollout_command.main, functools.partial(rollout_command.open_deps, clock=self.clock), argv,
        )

    async def audit(self, *argv: str, deployed_renderer: bool = False) -> CommandRun:
        """One run of ``scripts/triage_audit.py``, with a service of its own over this world's Mem0 and readers."""
        renderer = None if deployed_renderer else self._renderer
        return await self._command(audit_command.main, self._audit_deps_factory(renderer), argv)

    async def _command(self, main: Callable[..., int], deps_factory: Any, argv: Sequence[str]) -> CommandRun:
        """*main* in a thread of its own, because it runs its own event loop, with its JSON output parsed."""
        stdout = io.StringIO()

        def run() -> int:
            with contextlib.redirect_stdout(stdout):
                return main([*argv, '--config', str(self._config_path)], deps_factory=deps_factory)

        code = await asyncio.to_thread(run)
        return CommandRun(code, json.loads(stdout.getvalue()))

    async def status(self) -> dict[str, Any]:
        return await self._answer('status')

    async def report(self, report_id: str) -> dict[str, Any]:
        return await self._answer('report', report_id)

    async def remediation(self, report_id: str) -> list[str]:
        """The op ids the operator is given behind a stop's report."""
        return (await self._answer('remediation', report_id))['op_ids']

    async def watch(self, version: int | None = None) -> dict[str, Any]:
        """The watchdog's pass, carrying the consumer's renderer *version* (the required one when None)."""
        required = self.config.triage_audit.renderer_version
        return await self._answer('watch', '--renderer', f'{RENDERER_UNIT}={required if version is None else version}')

    async def _answer(self, *argv: str) -> dict[str, Any]:
        run = await self.operator(*argv)
        assert run.code == 0, run.output
        return run.output

    def filed_escalations(self) -> list[dict[str, Any]]:
        """Every escalation record in the operator's queue."""
        queue = escalation_queue_dir(self.root / 'operator')
        return [json.loads(path.read_text()) for path in sorted(queue.glob('esc-*.json'))]

    def _audit_deps_factory(self, renderer: WarmRenderer | None) -> Callable[..., Any]:
        """``scripts/triage_audit.py``'s dependencies over this world's Mem0, readers and clock.

        They run *renderer*, or the deployed command when it is None.
        """

        def reader(route: ReaderRoute) -> MarkedReader:
            return self._readers[route.reader]

        return functools.partial(
            audit_command.open_deps, stores_factory=self._maintenance_stores, call_factory=reader,
            environ=_ENVIRONMENT, clock=self.clock, renderer=None if renderer is None else renderer.command,
        )

    @contextlib.asynccontextmanager
    async def _maintenance_stores(self, **_open: Any) -> AsyncIterator[Any]:
        yield types.SimpleNamespace(service=self._build(self.config, mem0=self.mem0))


@contextlib.asynccontextmanager
async def rollout_world(
    tmp_path: Path, build_memory_service: Callable[..., Any], *, phase: Phase = Phase.BASELINE,
    measurements: Measurements = HEALTHY, config: ConfigSections | None = None, renderer: WarmRenderer | None = None,
) -> AsyncIterator[World]:
    """A :class:`World` with an epoch armed into *phase* and its service open; closed on exit."""
    world = World(tmp_path, build_memory_service, measurements=measurements, config=config, renderer=renderer)
    with patch('openai.AsyncOpenAI', return_value=world.judge.client()):
        await world.arm(phase)
        await world.open()
        try:
            yield world
        finally:
            await world.close()
