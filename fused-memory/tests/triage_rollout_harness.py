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

Substituted: the clock, Mem0 at the backend seam, and the doubles of
``tests/_triage_rollout_transports.py``: the judge's provider client, the
candidate and reader transports, and the renderer's process start. The
renderer itself is the deployed one, served warm because a survey renders
about a hundred documents.

Injected, through :class:`InjectedInputs` only: the measurements of
:class:`Measurements` and, in BASELINE, whether the readers are live. Production
measures all of the first. They are injected so that a test of the gates depends
neither on the machine's timer nor on reaching a sample size; a world opened
with ``measurements=None`` runs on production's own values instead, as
``test_a_baseline_promotes_itself_on_what_production_measured`` does, and
``test_a_canary_measures_both_arms_and_checks_its_treated_change`` reads them
beside the injected ones. BASELINE reader liveness is injected in every world:
nothing in production proves it yet (task 15672).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import json
import math
import random
import types
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml
from _fm_helpers import load_script_module
from _triage_audit_fixtures import LinkHealBuilder, SweptLink
from _triage_gate_fixtures import CohortSpec, build_ops, with_live_evidence
from _triage_observer_fixtures import (
    PROJECT,
    REPLAY_WINDOW,
    SettableClock,
    open_journal,
    sequential_id,
    store_at,
)
from _triage_rollout_transports import (
    Candidate,
    MarkedCandidate,
    MarkedReader,
    ScriptedJudge,
    WarmRenderer,
    useful_marker,
)
from _triage_writer_fixtures import AGENT, IN_BAND_SCORE, HookedMem0, content_in_arm
from pydantic_core import to_jsonable_python
from shared.project_layout import escalation_queue_dir

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.link_heal_ledger import LEDGER_FILENAME
from fused_memory.maintenance.triage_audit_setup import GroupedSiblings, expected_adjudicator
from fused_memory.maintenance.triage_cohort import (
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    RolloutInputs,
)
from fused_memory.maintenance.triage_readers import ReaderId, ReaderRoute
from fused_memory.server.add_memory_replay import AddMemoryReplay
from fused_memory.server.main import build_related_notes
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.server.triage_controller import TriageController, mem0_parent_reader
from fused_memory.server.triage_evaluation import InputsSource, StoreInputs
from fused_memory.server.triage_freeze import current_freeze, epoch_scope
from fused_memory.server.triage_observer import TriageObserver
from fused_memory.server.triage_writer import build_triage_writer
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import Pulse
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    Phase,
    TransitionCause,
    TransitionRequest,
)
from fused_memory.services.write_journal import WriteJournal

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FM_SCRIPTS = _REPO_ROOT / 'fused-memory' / 'scripts'

#: The gate command: the one home of the boundary rows these suites evidence.
gate = load_script_module(_REPO_ROOT / 'scripts' / 'check-triage-rollout.py', mod_name='check_triage_rollout')
rollout_command = load_script_module(_FM_SCRIPTS / 'triage_rollout.py', mod_name='triage_rollout_command')
audit_command = load_script_module(_FM_SCRIPTS / 'triage_audit.py', mod_name='triage_audit_command')

Boundary = gate.Boundary
Polarity = gate.Polarity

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
    """The measured values a gate test chooses for itself; ``None`` is "not measured"."""

    fail_open: FailOpenCounts | None
    baseline_fail_open: FailOpenCounts | None
    control_fail_open: FailOpenCounts | None
    baseline_overdue_repair_max: int | None
    decorated_read_extra_p95_ms: float | None
    add_p95_extra_ms: float | None
    #: Of each changed op: it repeats a standalone already in scope.
    duplicate: bool | None
    #: Of each treated change: it was stored as decided and a read shows it.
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

    Each value is set in every evaluation, whatever production measured, so a
    test decides what the gates see. With no *measurements*, production's
    values stand and only BASELINE reader liveness is set. *real* is the last
    inputs *inner* answered, before the injection.
    """

    def __init__(self, inner: InputsSource, measurements: Measurements | None) -> None:
        self.inner = inner
        self.measurements = measurements
        self.real: RolloutInputs | None = None

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        self.real = real = await self.inner.collect(epoch, now)
        values = self.measurements
        if values is None:
            return replace(real, liveness=self._liveness(real, readers_live=True))
        return replace(
            real,
            ops=tuple(self._measured(op, values) for op in real.ops),
            liveness=self._liveness(real, readers_live=values.baseline_readers_live),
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

    @staticmethod
    def _measured(op: CohortOp, values: Measurements) -> CohortOp:
        if not op.changed:
            return op
        delivered = values.delivered if op.arm is Arm.TREATED else op.delivered
        return replace(op, duplicate=values.duplicate, delivered=delivered)

    @staticmethod
    def _liveness(real: RolloutInputs, *, readers_live: bool) -> frozenset[Component]:
        if real.phase is not Phase.BASELINE:
            return real.liveness
        readers = {Component.READERS}
        return real.liveness | readers if readers_live else real.liveness - readers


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
        self, root: Path, build_memory_service: Callable[..., Any], *, measurements: Measurements | None = HEALTHY,
        config: ConfigSections | None = None, renderer: WarmRenderer | None = None, observed: bool = True,
        parked_handoff: int | None = None,
    ) -> None:
        self.root = root
        self.data_dir = root / 'data'
        self.data_dir.mkdir(parents=True)
        self._build = build_memory_service
        self._renderer = renderer
        self._observed = observed
        self._parked_handoff = parked_handoff
        self._config_path = root / 'config.yaml'
        self._configure(config or {})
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
        self._abandoned: list[contextlib.AsyncExitStack[bool | None]] = []

    def _configure(self, sections: ConfigSections) -> None:
        """Write the config file with *sections* over the defaults, and load it as the service does."""
        self._config_path.write_text(yaml.safe_dump(_config_document(self.root, sections)))
        self.config = rollout_command.load_config(str(self._config_path))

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
        self._controller = controller = await TriageController.from_config(
            self.config, data_dir=self.data_dir, memory_service=service, journal=journal,
            operator_root=self.root / 'operator', clock=self.clock, inputs=self.inputs, model_call=self.candidate,
        )
        if controller is not None:
            stack.push_async_callback(controller.aclose)
            self.writer = build_triage_writer(controller, service)
            self.observer = self._observer(controller, journal)
            stack.push_async_callback(self.observer.aclose)
        latency = None if controller is None else controller.latency
        self._server = create_mcp_server(
            service, write_journal=journal,
            add_memory_replay=AddMemoryReplay(journal, window=REPLAY_WINDOW, deadline_seconds=math.inf),
            triage_observer=self.observer if self._observed and controller is not None else None,
            triage_writer=None if controller is None else self.writer,
            related_notes=build_related_notes(self.config, service, journal, latency),
            triage_latency=latency,
        )

    @property
    def controller(self) -> TriageController:
        assert self._controller is not None, 'this world was opened with its rollout disabled'
        return self._controller

    def _observer(self, controller: TriageController, journal: WriteJournal) -> TriageObserver:
        """The controller's observer, or one with a parked handoff that nothing drains until a test starts it."""
        if self._parked_handoff is None:
            return controller.observer
        return TriageObserver(
            controller.store, parent_reader=mem0_parent_reader(self.service), journal=journal,
            scope_of=controller.control.project_scope, clock=self.clock, handoff_capacity=self._parked_handoff,
        )

    async def close(self) -> None:
        """Stop the service, as a graceful shutdown does."""
        await self._stack.aclose()

    async def restart(self, *, config: ConfigSections | None = None) -> None:
        """Close and reopen the service, under *config*'s sections when it names any."""
        await self.close()
        if config is not None:
            self._configure(config)
        await self.open()

    def abandon(self) -> None:
        """Lose the service without closing it, as a crash does; :meth:`reap` closes what it held at teardown."""
        self._abandoned.append(self._stack)

    async def reap(self) -> None:
        while self._abandoned:
            await self._abandoned.pop().aclose()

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
        if self._controller is not None and self.observer.status().running:
            await self.observer.drained()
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
        useful_to: frozenset[ReaderId] = frozenset(), canary_arm: Arm | None = None, note: str | None = None,
    ) -> dict[str, Any]:
        """One add_memory the judge calls an amendment of *parent* (a new record when None); its ack.

        *note* is what the write says, before the markers the transports read
        (a note on the parent's key when None). *candidate* is what the candidate answers, *verdict* what the sweep
        will rate the link if the write files as one, *useful_to* the blind
        readers that would call that link useful, and *canary_arm* the arm the
        epoch's canary routes the write to (any when None).
        """
        parent = parent or self.earlier_record()
        self._notes += 1
        said = self._note_on_the_key(candidate) if note is None else note
        markers = (candidate.marker, *(useful_marker(reader) for reader in sorted(useful_to)))
        text = await self._routed(' '.join((said, *markers)), canary_arm)
        self.judge.candidate_id = parent
        self.mem0.score(parent, IN_BAND_SCORE)
        try:
            ack = await self.add(text)
        finally:
            del self.mem0.scores[parent]
        if ack['routed'] == 'amended':
            self.links.append(self._link(ack['memory_ids'][0], parent, text, verdict))
        return ack

    def _note_on_the_key(self, candidate: Candidate) -> str:
        note = f'Note {self._notes} on the {NOTE_TEXT_MARK} key: jobs in flight need a grace period.'
        return f'{note} {_LATE_CAVEAT}' if candidate is Candidate.PREVIEW else note

    async def _routed(self, text: str, canary_arm: Arm | None) -> str:
        """*text*, extended until this epoch's canary would route its write to *canary_arm*."""
        if canary_arm is None:
            return text
        epoch = await self.controller.store.current_epoch()
        assert epoch is not None
        return content_in_arm(replace(epoch, phase=Phase.CANARY), treated=canary_arm is Arm.TREATED, base=text)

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

    async def collected(self) -> RolloutInputs:
        """What an evaluation would read of the current epoch now, before any injection."""
        epoch = await self.controller.store.current_epoch()
        assert epoch is not None
        return await self.inputs.inner.collect(epoch, self.clock.now)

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

    async def gaps(self) -> dict[str, int]:
        """The writes no trial observed, counted by reason."""
        return {reason: count for reason, count in (await self.status())['gaps'].items() if count}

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
    measurements: Measurements | None = HEALTHY, config: ConfigSections | None = None,
    renderer: WarmRenderer | None = None, observed: bool = True, parked_handoff: int | None = None,
) -> AsyncIterator[World]:
    """A :class:`World` with an epoch armed into *phase* and its service open; closed on exit.

    Its MCP server offers no write to an observer unless *observed*. With
    *parked_handoff*, the observer it offers to holds that many writes and
    drains none until the test starts it.
    """
    world = World(
        tmp_path, build_memory_service, measurements=measurements, config=config, renderer=renderer, observed=observed,
        parked_handoff=parked_handoff,
    )
    with patch('openai.AsyncOpenAI', return_value=world.judge.client()):
        await world.arm(phase)
        await world.open()
        try:
            yield world
        finally:
            await world.close()
            await world.reap()
