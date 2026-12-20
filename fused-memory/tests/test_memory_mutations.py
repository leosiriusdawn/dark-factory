"""MemoryMutations: the Mem0 memory mutators and hierarchy MemoryService delegates to (boundary row 23).

The parity tests drive delete_memory and update_memory through the service
delegate and through a directly built MemoryMutations with the same
arguments, over identically seeded stores and two real write journals, and
require the same result, the same journal rows and the same storm reports.
The read-only hierarchy pre-flights (list_child_ids, list_descendant_ids,
memory_exists, refuse_if_children) are driven the same way over a
three-generation family, whose answers differ per method, so a delegate
forwarding to the wrong collaborator method fails.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _journal_rows import comparable_journal_rows
from _memory_mutations_fixtures import (
    DEFAULT_POINT_PAYLOAD,
    FakeMem0Points,
    RecordingStormEscalator,
    build_memory_mutations,
    mem0_double,
)

from fused_memory.backends.mem0_client import split_managed_metadata
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.content_amend_contract import PARENT_CONTENT_AMEND_REFUSED, REDACTION_ADDS_TEXT
from fused_memory.curator_retain import CuratorRetainedError
from fused_memory.memory_metadata import SUPERSEDED_BY_METADATA_KEY, ParentHasChildrenError
from fused_memory.models.enums import SourceStore
from fused_memory.models.scope import Scope
from fused_memory.services import memory_mutations
from fused_memory.services.journaled_ops import EventSink
from fused_memory.services.memory_mutations import (
    CHILD_SCAN_LIMIT,
    MemoryMutations,
    apply_metadata_delta,
)
from fused_memory.services.write_journal import WriteJournal

pytestmark = pytest.mark.medium


def _dm_uuid(suffix: str) -> str:
    """Build a canonical UUID ending in *suffix* (<=12 hex chars)."""
    return f'00000000-0000-4000-8000-{suffix.rjust(12, "0")}'


_DM_PARENT = _dm_uuid('d001')
_DM_CHILD_A = _dm_uuid('d00a')
_DM_CHILD_B = _dm_uuid('d00b')
_DM_GRANDCHILD = _dm_uuid('d0aa')
_DM_ABSENT = _dm_uuid('dead')
_AMENDED = _dm_uuid('a001')
_CR_RETAINED = _dm_uuid('c001')
_CR_OTHER_RETAINED = _dm_uuid('c003')
_CR_PLAIN = _dm_uuid('c002')
_RETAINED_PAYLOAD = {**DEFAULT_POINT_PAYLOAD, 'curator_retain': True}


@pytest.fixture
def escalators(monkeypatch) -> list[RecordingStormEscalator]:
    """Every update-storm escalator built after this fixture, in construction order."""
    built: list[RecordingStormEscalator] = []

    def _build(**kwargs) -> RecordingStormEscalator:
        escalator = RecordingStormEscalator(**kwargs)
        built.append(escalator)
        return escalator

    monkeypatch.setattr(memory_mutations, 'Mem0UpdateStormEscalator', _build)
    return built


@pytest_asyncio.fixture
async def open_journal(tmp_path):
    """Factory: a real WriteJournal under *tmp_path*/<name>, closed at teardown."""
    opened: list[WriteJournal] = []

    async def _open(name: str) -> WriteJournal:
        journal = WriteJournal(tmp_path / name)
        await journal.initialize()
        opened.append(journal)
        return journal

    yield _open
    for journal in opened:
        await journal.close()


def _family() -> dict[str, dict]:
    """A parent with two children, as Mem0 payloads."""
    return {
        _DM_PARENT: dict(DEFAULT_POINT_PAYLOAD),
        _DM_CHILD_A: {**DEFAULT_POINT_PAYLOAD, 'data': 'child a', 'parent_id': _DM_PARENT},
        _DM_CHILD_B: {**DEFAULT_POINT_PAYLOAD, 'data': 'child b', 'parent_id': _DM_PARENT},
    }


def _three_generations() -> dict[str, dict]:
    """Parent -> child -> grandchild, as Mem0 payloads."""
    return {
        _DM_PARENT: dict(DEFAULT_POINT_PAYLOAD),
        _DM_CHILD_A: {**DEFAULT_POINT_PAYLOAD, 'data': 'child a', 'parent_id': _DM_PARENT},
        _DM_GRANDCHILD: {**DEFAULT_POINT_PAYLOAD, 'data': 'grandchild', 'parent_id': _DM_CHILD_A},
    }


async def _both_paths(mock_config, build_memory_service, open_journal, points):
    """A service and a direct MemoryMutations, each over its own copy of *points* and its own real journal."""
    service_journal = await open_journal('service')
    direct_journal = await open_journal('direct')
    service = build_memory_service(
        mock_config, graphiti=MagicMock(), mem0=FakeMem0Points(points), write_journal=service_journal,
    )
    direct = build_memory_mutations(mock_config, FakeMem0Points(points), write_journal=direct_journal)
    return (service, service_journal), (direct, direct_journal)


class TestServiceDelegateParity:
    @pytest.mark.asyncio
    async def test_delete_refusal_and_cascade_agree_on_result_and_rows(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, _family(),
        )

        refusals = []
        for path in (service, direct):
            with pytest.raises(ParentHasChildrenError) as refused:
                await path.delete_memory(_DM_PARENT, 'mem0')
            refusals.append((refused.value.parent_id, refused.value.child_ids, refused.value.truncated))

        assert refusals[0] == refusals[1] == (_DM_PARENT, [_DM_CHILD_A, _DM_CHILD_B], False)
        assert await comparable_journal_rows(service_journal, 'delete_memory') == ([], [])
        assert await comparable_journal_rows(direct_journal, 'delete_memory') == ([], [])

        via_service = await service.delete_memory(_DM_PARENT, 'mem0', cascade=True)
        via_direct = await direct.delete_memory(_DM_PARENT, 'mem0', cascade=True)

        assert via_service == via_direct
        assert via_direct['cascaded_child_ids'] == [_DM_CHILD_A, _DM_CHILD_B]
        service_rows = await comparable_journal_rows(service_journal, 'delete_memory')
        direct_rows = await comparable_journal_rows(direct_journal, 'delete_memory')
        assert service_rows == direct_rows
        write_rows, backend_rows = direct_rows
        assert len(write_rows) == len(backend_rows) == 3

    @pytest.mark.asyncio
    async def test_update_agrees_on_result_rows_and_storm_report(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        mock_config.mem0_update.storm_threshold = 1
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, {_AMENDED: dict(DEFAULT_POINT_PAYLOAD)},
        )
        amend: dict[str, Any] = {
            'memory_id': _AMENDED, 'project_id': 'proj', 'content': 'amended text',
            'reason': 'parity', 'agent_id': 'recon-stage-1',
        }

        via_service = await service.update_memory(**amend)
        via_direct = await direct.update_memory(**amend)

        assert via_service == via_direct
        assert via_direct['content_amended'] is True
        service_rows = await comparable_journal_rows(service_journal, 'update_memory')
        direct_rows = await comparable_journal_rows(direct_journal, 'update_memory')
        assert service_rows == direct_rows
        assert len(direct_rows[0]) == 1
        service_escalator, direct_escalator = escalators
        assert service_escalator.reports == direct_escalator.reports
        assert len(direct_escalator.reports) == 1

    @pytest.mark.asyncio
    async def test_a_parent_content_amend_is_refused_alike_and_journals_nothing(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, _family(),
        )
        amend: dict[str, Any] = {
            'memory_id': _DM_PARENT, 'project_id': 'proj', 'content': 'rewritten',
            'reason': 'parity', 'agent_id': 'recon-stage-1',
        }

        via_service = await service.update_memory(**amend)
        via_direct = await direct.update_memory(**amend)

        assert via_service == via_direct
        assert via_direct['error_type'] == PARENT_CONTENT_AMEND_REFUSED
        for journal in (service_journal, direct_journal):
            assert await comparable_journal_rows(journal, 'update_memory') == ([], [])

    @pytest.mark.asyncio
    async def test_a_parent_redaction_agrees_on_result_and_rows(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, _secret_family(),
        )
        redaction: dict[str, Any] = {
            'memory_id': _DM_PARENT, 'project_id': 'proj',
            'content': 'deploy uses token [REDACTED: api token] for the api',
            'reason': 'remove leaked token', 'redaction': True, 'agent_id': 'curator-x',
        }

        via_service = await service.update_memory(**redaction)
        via_direct = await direct.update_memory(**redaction)

        assert via_service == via_direct
        assert via_direct['status'] == 'updated'
        service_rows = await comparable_journal_rows(service_journal, 'update_memory')
        direct_rows = await comparable_journal_rows(direct_journal, 'update_memory')
        assert service_rows == direct_rows
        assert direct_rows[0][0]['params']['redaction'] is True

    @pytest.mark.asyncio
    async def test_hierarchy_reads_agree_and_journal_nothing(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, _three_generations(),
        )

        answers = []
        for path in (service, direct):
            children = await path.list_child_ids(_DM_PARENT, project_id='proj')
            descendants = await path.list_descendant_ids(_DM_PARENT, project_id='proj')
            exists = [
                await path.memory_exists(memory_id, store=SourceStore.mem0, project_id='proj')
                for memory_id in (_DM_GRANDCHILD, _DM_ABSENT)
            ]
            with pytest.raises(ParentHasChildrenError) as refused:
                await path.refuse_if_children(_DM_CHILD_A, project_id='proj')
            await path.refuse_if_children(_DM_GRANDCHILD, project_id='proj')
            refusal = (refused.value.parent_id, refused.value.child_ids, refused.value.truncated)
            answers.append((children, descendants, exists, refusal))

        assert answers[0] == answers[1]
        children, descendants, exists, refusal = answers[1]
        assert (children.ids, children.truncated) == ([_DM_CHILD_A], False)
        assert (descendants.ids, descendants.truncated) == ([_DM_GRANDCHILD, _DM_CHILD_A], False)
        assert exists == [True, False]
        assert refusal == (_DM_CHILD_A, [_DM_GRANDCHILD], False)
        for journal in (service_journal, direct_journal):
            for operation in ('delete_memory', 'update_memory'):
                assert await comparable_journal_rows(journal, operation) == ([], [])

    @pytest.mark.asyncio
    async def test_a_curator_retained_record_is_refused_alike_and_journals_nothing(
        self, mock_config, build_memory_service, open_journal, escalators,
    ):
        (service, service_journal), (direct, direct_journal) = await _both_paths(
            mock_config, build_memory_service, open_journal, {_CR_RETAINED: dict(_RETAINED_PAYLOAD)},
        )

        refusals = []
        for path in (service, direct):
            with pytest.raises(CuratorRetainedError) as refused_delete:
                await path.delete_memory(_CR_RETAINED, 'mem0', project_id='proj')
            with pytest.raises(CuratorRetainedError) as refused_preflight:
                await path.refuse_if_curator_retained([_CR_RETAINED], project_id='proj')
            refusals.append((refused_delete.value.retained, refused_preflight.value.retained))

        assert refusals[0] == refusals[1] == ({_CR_RETAINED: True}, {_CR_RETAINED: True})
        for journal in (service_journal, direct_journal):
            assert await comparable_journal_rows(journal, 'delete_memory') == ([], [])


class TestConstruction:
    def test_a_direct_build_constructs_one_escalator_over_the_given_projects(self, mock_config, escalators):
        build_memory_mutations(mock_config, mem0_double(), known_projects={'p': '/r'})

        assert [e.constructed_with['known_projects'] for e in escalators] == [{'p': '/r'}]

    def test_a_service_constructs_one_escalator_over_its_projects(
        self, mock_config, build_memory_service, escalators,
    ):
        """Owned by the mutations the service builds, never borrowed from a conditional component."""
        build_memory_service(
            mock_config, graphiti=MagicMock(), mem0=mem0_double(), known_projects={'p': '/r'},
        )

        assert [e.constructed_with['known_projects'] for e in escalators] == [{'p': '/r'}]


class TestMetadataFastPathEquivalence:
    """The two fast paths must agree with ``apply_metadata_delta``.

    ``update_memory`` computes ``new_custom`` once, but only two of its four
    write routes consume it (``mem0.update`` and ``overwrite_payload``). The
    ``set_payload`` / ``delete_payload`` fast paths hand the raw patch / key
    list to Qdrant and let it apply merge and delete SERVER-side — that is what
    lets them skip a read-modify-write, and it is also a SECOND implementation
    of the same semantics.

    So the single-home guarantee is not structural here, it is an agreement
    between two implementations, and this class is what turns that agreement
    into a test. A rule added to ``apply_metadata_delta`` that Qdrant's
    primitives cannot reproduce (a second entry in
    ``_FUSED_MEMORY_OWNED_METADATA_KEYS`` needing protection in MERGE mode,
    say) would otherwise split the fast paths away from the combined path
    silently — nothing else in the suite compares them.

    Both models below are Qdrant's documented payload semantics, deliberately
    restated in the test rather than mocked off the backend: mocking the
    backend would only re-assert what the service passed it, which is what the
    routing tests already do.
    """

    @staticmethod
    def _qdrant_set_payload(payload: dict, patch: dict) -> dict:
        """Qdrant ``set_payload``: shallow merge of *patch* over the point."""
        return {**payload, **patch}

    @staticmethod
    def _qdrant_delete_payload(payload: dict, keys: list[str]) -> dict:
        """Qdrant ``delete_payload``: drop exactly the named keys."""
        return {k: v for k, v in payload.items() if k not in keys}

    @staticmethod
    def _via_delta(payload: dict, **delta) -> dict:
        """The full payload the read-modify-overwrite route would have written."""
        managed, custom = split_managed_metadata(dict(payload))
        return {
            **managed,
            **apply_metadata_delta(custom, **delta),
        }

    @pytest.mark.parametrize('patch', [
        {'topic': 'cgl-eta'},                       # overwrite an existing key
        {'parent_id': 'mem-9'},                     # add a new key
        {'topic': 'cgl-eta', 'parent_id': 'mem-9'}, # both at once
        {'category': 'procedural_knowledge'},       # a fused-memory-owned key
    ], ids=['overwrite', 'add', 'both', 'protected_key'])
    def test_set_payload_agrees_with_the_delta_helper(self, patch):
        """merge + patch-only: Qdrant's server-side merge == the helper's."""
        payload = dict(DEFAULT_POINT_PAYLOAD)

        assert self._qdrant_set_payload(payload, patch) == self._via_delta(
            payload,
            metadata_patch=patch,
            metadata_delete_keys=None,
            metadata_mode='merge',
        )

    @pytest.mark.parametrize('keys', [
        ['topic'],
        ['topic', 'kind'],
        ['not_present_at_all'],
        ['category'],                               # a fused-memory-owned key
        ['topic', 'category'],
    ], ids=['one', 'several', 'absent', 'protected_key', 'mixed_with_protected'])
    def test_delete_payload_agrees_with_the_delta_helper(self, keys):
        """merge + delete-only: Qdrant's server-side delete == the helper's."""
        payload = dict(DEFAULT_POINT_PAYLOAD)

        assert self._qdrant_delete_payload(payload, keys) == self._via_delta(
            payload,
            metadata_patch=None,
            metadata_delete_keys=keys,
            metadata_mode='merge',
        )


class _FakeClock:
    """Advanceable monotonic-ish clock — the 3600s window without sleeping."""

    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@dataclass(frozen=True)
class _Stormy:
    mutations: MemoryMutations
    clock: _FakeClock
    escalator: RecordingStormEscalator
    mem0: MagicMock
    journal: AsyncMock
    config: FusedMemoryConfig


class TestUpdateMemoryStormCounter:
    """INV-4 storm-escape for the silent-rewrite primitive (§4).

    An agent stuck in a rewrite loop leaves no new records, no id churn and no
    failed calls, so this alarm is the ONLY signal it produces. It is a
    monitoring alarm, not a rate limiter: it never blocks the write.
    """

    @pytest.fixture
    def stormy(self, mock_config, escalators):
        """MemoryMutations on a fake clock, with a recording escalator and a journal double."""
        clock = _FakeClock()
        mem0 = mem0_double()
        journal = AsyncMock(spec=WriteJournal)
        mutations = build_memory_mutations(
            mock_config, mem0, write_journal=journal, update_storm_clock=clock,
        )
        (escalator,) = escalators
        return _Stormy(
            mutations=mutations, clock=clock, escalator=escalator,
            mem0=mem0, journal=journal, config=mock_config,
        )

    async def _amend(self, mutations, agent_id='recon-stage-1', **kwargs):
        return await mutations.update_memory(
            memory_id='point-1', project_id='test',
            content='amended text', reason='consolidation',
            agent_id=agent_id, **kwargs,
        )

    @pytest.mark.asyncio
    async def test_burst_reports_exactly_once(self, stormy):
        """threshold calls in-window → one report, carrying the offending agent."""
        threshold = stormy.config.mem0_update.storm_threshold

        for _ in range(threshold):
            await self._amend(stormy.mutations)

        assert len(stormy.escalator.reports) == 1
        kwargs = stormy.escalator.reports[-1]
        assert kwargs['agent_id'] == 'recon-stage-1'
        assert kwargs['project_id'] == 'test'
        assert kwargs['count'] == threshold
        assert kwargs['threshold'] == threshold
        assert kwargs['window_seconds'] == stormy.config.mem0_update.storm_window_seconds

        # A sustained storm keeps writing but does not keep paging.
        for _ in range(threshold):
            await self._amend(stormy.mutations)
        assert len(stormy.escalator.reports) == 1

    @pytest.mark.asyncio
    async def test_metadata_only_calls_never_count(self, stormy):
        """§4's differential bar, made mechanical.

        A mistagged patch is cheap to notice and cheap to correct; a runaway
        silent content rewrite is neither. Counting patches would drown the
        signal the counter exists to raise.
        """
        threshold = stormy.config.mem0_update.storm_threshold

        for _ in range(threshold * 2):
            await stormy.mutations.update_memory(
                memory_id='point-1', project_id='test',
                metadata_patch={'topic': 'x'}, agent_id='recon-stage-1',
            )

        assert stormy.escalator.reports == []

    @pytest.mark.asyncio
    async def test_counter_is_keyed_per_agent(self, stormy):
        """Two busy-but-innocent agents must not sum into a false alarm."""
        threshold = stormy.config.mem0_update.storm_threshold

        # Each agent gets threshold-1 calls: individually innocent, jointly
        # well past the bar. A shared counter would page here.
        for i in range((threshold - 1) * 2):
            await self._amend(stormy.mutations, agent_id=f'recon-stage-{i % 2}')

        assert stormy.escalator.reports == []

    @pytest.mark.asyncio
    async def test_breaching_call_still_succeeds_and_is_journaled(self, stormy):
        """Alarm, not rate limiter.

        Blocking would fail a legitimate large consolidation cycle mid-run over
        its own success count — and would do it precisely when the run is going
        well.
        """
        threshold = stormy.config.mem0_update.storm_threshold

        result = None
        for _ in range(threshold):
            result = await self._amend(stormy.mutations)

        assert result is not None
        assert result['status'] == 'updated'
        assert result['content_amended'] is True
        assert stormy.mem0.update.await_count == threshold
        assert stormy.journal.log_write_op.await_count == threshold

    @pytest.mark.asyncio
    async def test_calls_outside_the_window_are_evicted(self, stormy):
        """A slow steady rate never trips it."""
        clock = stormy.clock
        threshold = stormy.config.mem0_update.storm_threshold
        window = stormy.config.mem0_update.storm_window_seconds

        for _ in range(threshold * 3):
            await self._amend(stormy.mutations)
            clock.advance(window)

        assert stormy.escalator.reports == []

    @pytest.mark.asyncio
    async def test_threshold_change_takes_effect_on_the_next_call(self, stormy):
        """The green-tier leaf is only honest if it is read live per call.

        A threshold captured once at construction would leave
        mem0_update.storm_threshold registered as hot-reloadable while silently
        ignoring reloads — restart-only in disguise.
        """
        stormy.config.mem0_update.storm_threshold = 3

        await self._amend(stormy.mutations)
        await self._amend(stormy.mutations)
        assert stormy.escalator.reports == []

        stormy.config.mem0_update.storm_threshold = 2
        await self._amend(stormy.mutations)
        assert len(stormy.escalator.reports) == 1
        assert stormy.escalator.reports[-1][
            'threshold'
        ] == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize('recon', ['absent', 'disabled'])
    async def test_alarm_survives_reconciliation_being_off(self, stormy, recon):
        """The escape hatch must exist unconditionally.

        Reconciliation-disabled is exactly the degraded configuration where an
        unattended rewrite loop is least likely to be noticed any other way, so
        an alarm that vanished with it would be missing when it matters most.
        """
        if recon == 'absent':
            stormy.config.reconciliation = None
        else:
            stormy.config.reconciliation.enabled = False
        threshold = stormy.config.mem0_update.storm_threshold

        for _ in range(threshold):
            await self._amend(stormy.mutations)

        assert len(stormy.escalator.reports) == 1

    @pytest.mark.asyncio
    async def test_escalator_failure_never_reaches_the_caller(self, stormy, caplog):
        """The belt to the escalator's braces.

        The escalator is itself never-raise, but update_memory must not DEPEND on
        that: the write has already landed by the time the alarm runs, so a
        monitoring failure that propagated would turn a completed amendment
        into a tool exception — telling the caller its write failed when it
        did not, and inviting a retry that amends the record twice. Losing the
        signal is strictly the lesser harm, and it is still logged.
        """
        stormy.escalator.raise_on_report = RuntimeError('boom')
        threshold = stormy.config.mem0_update.storm_threshold

        result = None
        with caplog.at_level(logging.ERROR):
            for _ in range(threshold):
                result = await self._amend(stormy.mutations)

        assert result is not None
        assert result['status'] == 'updated'
        assert result['id'] == 'point-1'
        assert result['content_amended'] is True
        assert stormy.mem0.update.await_count == threshold
        assert len(stormy.escalator.reports) == 1
        assert any(
            'storm escalation failed' in r.getMessage() for r in caplog.records
        ), 'the swallowed failure must still be logged, not silently dropped'

    @pytest.mark.asyncio
    async def test_dormant_agent_counters_are_evicted(self, stormy):
        """Counters are keyed by an UNBOUNDED, caller-supplied ``agent_id``.

        The gate is a self-reported prefix match, so a widened prefix admits
        arbitrary suffixes (``recon-stage-1-run-<uuid>`` mints a fresh key
        every run). Each counter self-prunes its deque, but without an eviction
        sweep the counter OBJECTS accumulate for the process lifetime — small
        each, unbounded in total, in a server that runs for weeks between
        restarts.
        """
        clock = stormy.clock
        window = stormy.config.mem0_update.storm_window_seconds

        for i in range(5):
            await self._amend(stormy.mutations, agent_id=f'recon-stage-1-run-{i}')
        assert len(stormy.mutations.mem0_update_storm_tracked_agents) == 5

        # Every one of those agents has now gone quiet for a full window.
        clock.advance(window + 1)
        await self._amend(stormy.mutations, agent_id='recon-stage-2')

        assert stormy.mutations.mem0_update_storm_tracked_agents == {'recon-stage-2'}, (
            'a counter whose window has emptied carries no state that could '
            'change a later decision, so it must not survive'
        )

    @pytest.mark.asyncio
    async def test_a_malformed_storm_leaf_tracks_no_agent(self, stormy):
        """A bad leaf disables the alarm; it must not also leak a key per agent.

        The sweep never runs while the leaf is bad, so a counter minted per
        agent BEFORE the config check would accumulate without bound for as
        long as the leaf stays malformed.
        """
        stormy.config.mem0_update.storm_threshold = 'ten'

        for i in range(3):
            await self._amend(stormy.mutations, agent_id=f'recon-stage-1-run-{i}')

        assert stormy.mutations.mem0_update_storm_tracked_agents == frozenset()

    @pytest.mark.asyncio
    async def test_eviction_does_not_disarm_a_live_burst(self, stormy):
        """The sweep must only ever drop counters that have gone quiet."""
        clock = stormy.clock
        threshold = stormy.config.mem0_update.storm_threshold
        window = stormy.config.mem0_update.storm_window_seconds

        # A slow burst from one agent, interleaved with chatter from throwaway
        # agent_ids that each go dormant. The sweep runs on every amend.
        for i in range(threshold - 1):
            await self._amend(stormy.mutations, agent_id='recon-stage-1')
            await self._amend(stormy.mutations, agent_id=f'throwaway-{i}')
            clock.advance(window / (threshold * 2))

        assert stormy.escalator.reports == []
        await self._amend(stormy.mutations, agent_id='recon-stage-1')

        assert len(stormy.escalator.reports) == 1
        assert stormy.escalator.reports[-1][
            'agent_id'
        ] == 'recon-stage-1'


@dataclass(frozen=True)
class _Children:
    """Builds a MemoryMutations whose Mem0 double reports given DIRECT children."""

    config: FusedMemoryConfig
    journal: AsyncMock
    buffer: MagicMock

    def __call__(self, child_ids, *, count=None) -> tuple[MemoryMutations, MagicMock]:
        """*count* defaults to ``len(child_ids)``; pass it explicitly to model a
        count/scroll DISAGREEMENT (the ``CHILD_SCAN_LIMIT`` bound, or a
        concurrent write landing between the two reads)."""
        mem0 = mem0_double()
        mem0.count_by_metadata = AsyncMock(return_value=len(child_ids) if count is None else count)
        mem0.scroll_by_metadata = AsyncMock(
            return_value=[{'id': cid, 'created_at': None, 'metadata': {}} for cid in child_ids]
        )
        events = EventSink()
        events.wire(self.buffer)
        mutations = build_memory_mutations(
            self.config, mem0, write_journal=self.journal, events=events,
        )
        return mutations, mem0


@pytest.fixture
def children(mock_config) -> _Children:
    buffer = MagicMock()
    buffer.push = AsyncMock()
    return _Children(config=mock_config, journal=AsyncMock(spec=WriteJournal), buffer=buffer)


class TestListChildIds:
    """The DIRECT-children enumeration the consolidate op reparents from.

    Deliberately not `list_descendant_ids`: consolidation re-points a
    victim's immediate children onto the new canonical and then deletes only
    that victim, so the boundary it needs is one level deep. A transitive
    post-order walk would enumerate grandchildren the op never touches and
    invite reparenting records whose parent is still alive.
    """

    @pytest.mark.asyncio
    async def test_childless_target_costs_one_count_and_zero_scrolls(self, children):
        """The cheap exact count short-circuits before any payload fetch.

        The scroll pulls full payloads; the count is exact and cheap. A
        consolidation pre-flights this once per supersede, so paying a
        scroll for a listing that is empty by construction would be a real
        per-victim cost for nothing.
        """
        mutations, mem0 = children([])

        scan = await mutations.list_child_ids(_DM_PARENT, project_id='test')

        assert scan == ([], False)
        assert scan.truncated is False
        mem0.scroll_by_metadata.assert_not_called()

    @pytest.mark.asyncio
    async def test_returns_child_ids_in_scroll_order(self, children):
        grandchild = _dm_uuid('9a1')
        mutations, mem0 = children([_DM_CHILD_A, _DM_CHILD_B, grandchild])

        scan = await mutations.list_child_ids(_DM_PARENT, project_id='test')

        assert scan.ids == [_DM_CHILD_A, _DM_CHILD_B, grandchild]
        assert scan.truncated is False

    @pytest.mark.asyncio
    async def test_asks_exactly_one_question_bounded_by_the_scan_limit(self, children):
        mutations, mem0 = children([_DM_CHILD_A])

        await mutations.list_child_ids(_DM_PARENT, project_id='dark_factory')

        scope = Scope(project_id='dark_factory')
        mem0.count_by_metadata.assert_awaited_once_with(scope, {'parent_id': _DM_PARENT})
        mem0.scroll_by_metadata.assert_awaited_once_with(
            scope, {'parent_id': _DM_PARENT}, CHILD_SCAN_LIMIT,
        )

    @pytest.mark.asyncio
    async def test_fan_out_past_the_scan_limit_reports_truncated(self, children):
        """THE load-bearing case: a partial listing must not read as complete.

        A caller that reparents the visible page and then deletes the parent
        would silently orphan every child it could not see.
        """
        visible = [_dm_uuid(f'c{n:03x}') for n in range(CHILD_SCAN_LIMIT)]
        mutations, mem0 = children(visible, count=150)

        scan = await mutations.list_child_ids(_DM_PARENT, project_id='test')

        assert scan.truncated is True
        assert scan.ids == visible

    @pytest.mark.asyncio
    async def test_count_scroll_disagreement_is_never_downgraded(self, children):
        """A concurrent write between the two reads still reports truncated.

        Reconciling the disagreement toward the smaller answer would turn a
        "I could not see all of them" into a confident partial listing.
        """
        mutations, mem0 = children([_DM_CHILD_A, _DM_CHILD_B], count=3)

        scan = await mutations.list_child_ids(_DM_PARENT, project_id='test')

        assert scan.truncated is True
        assert scan.ids == [_DM_CHILD_A, _DM_CHILD_B]

    @pytest.mark.asyncio
    async def test_scan_is_read_only(self, children):
        mutations, mem0 = children([_DM_CHILD_A])

        await mutations.list_child_ids(_DM_PARENT, project_id='test')

        mem0.delete.assert_not_awaited()
        children.journal.log_write_op.assert_not_awaited()
        children.buffer.push.assert_not_awaited()


# ---------------------------------------------------------------------------
# Declared links survive update_memory (fused-recall plan 2 α, B15; task 12464)
# ---------------------------------------------------------------------------

_LINKS = {
    'task_links': ['dark_factory:3127'],
    'task_link_relations': {'dark_factory:3127': 'blocker'},
    'file_links': ['scripts/x.py'],
}
_LINKED_PARENT = _dm_uuid('1a01')


class _PayloadPoints(FakeMem0Points):
    """FakeMem0Points plus Qdrant's payload primitives and mem0's fresh-payload update."""

    def __init__(self, points) -> None:
        super().__init__(points)
        self.writes: list[str] = []

    async def set_payload(self, memory_id: str, payload: dict, scope: Any) -> bool:
        self.writes.append('set_payload')
        self.points[memory_id] = {**self.points[memory_id], **payload}
        return True

    async def delete_payload(self, memory_id: str, keys: list[str], scope: Any) -> bool:
        self.writes.append('delete_payload')
        self.points[memory_id] = {
            k: v for k, v in self.points[memory_id].items() if k not in keys
        }
        return True

    async def overwrite_payload(self, memory_id: str, payload: dict, scope: Any) -> bool:
        self.writes.append('overwrite_payload')
        self.points[memory_id] = dict(payload)
        return True

    async def update(self, memory_id: str, content: str, scope: Any, *, metadata: Any = None) -> dict:
        return self._rewrite('update', memory_id, content, metadata)

    async def redact(self, memory_id: str, content: str, scope: Any, *, metadata: Any = None) -> dict:
        return self._rewrite('redact', memory_id, content, metadata)

    def _rewrite(self, writer: str, memory_id: str, content: str, metadata: Any) -> dict:
        self.writes.append(writer)
        managed, _ = split_managed_metadata(self.points[memory_id])
        self.points[memory_id] = {**dict(metadata or {}), **managed, 'data': content}
        return {'message': 'Memory updated successfully!'}


@pytest.fixture
def linked_points() -> _PayloadPoints:
    return _PayloadPoints({
        _AMENDED: {**DEFAULT_POINT_PAYLOAD, **_LINKS},
        _LINKED_PARENT: dict(DEFAULT_POINT_PAYLOAD),
    })


@pytest.fixture
def linked_mutations(mock_config, linked_points) -> MemoryMutations:
    return build_memory_mutations(mock_config, linked_points)


def _stored_links(points: _PayloadPoints) -> dict[str, Any]:
    return {k: v for k, v in points.points[_AMENDED].items() if k in _LINKS}


class TestDeclaredLinksSurviveUpdate:
    """Only the writer of a declaration writes its link keys: update_memory never does."""

    @pytest.mark.asyncio
    async def test_a_merge_patch_cannot_overwrite_a_link_key(self, linked_mutations, linked_points):
        result = await linked_mutations.update_memory(
            _AMENDED, project_id='testproject',
            metadata_patch={'task_links': ['dark_factory:1'], 'topic': 'cgl-eta'},
        )

        assert 'error_type' not in result
        assert _stored_links(linked_points) == _LINKS
        assert linked_points.points[_AMENDED]['topic'] == 'cgl-eta'
        assert result['ignored_metadata_keys'] == ['task_links']

    @pytest.mark.asyncio
    async def test_a_delete_key_cannot_remove_a_link_key(self, linked_mutations, linked_points):
        result = await linked_mutations.update_memory(
            _AMENDED, project_id='testproject',
            metadata_delete_keys=['task_link_relations', 'topic'],
        )

        assert _stored_links(linked_points) == _LINKS
        assert 'topic' not in linked_points.points[_AMENDED]
        assert result['ignored_metadata_keys'] == ['task_link_relations']

    @pytest.mark.asyncio
    async def test_replace_mode_carries_the_link_keys_over(self, linked_mutations, linked_points):
        await linked_mutations.update_memory(
            _AMENDED, project_id='testproject',
            metadata_patch={'topic': 'cgl-eta'}, metadata_mode='replace',
        )

        assert _stored_links(linked_points) == _LINKS
        assert 'kind' not in linked_points.points[_AMENDED]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'patch', [None, {'topic': 'cgl-eta'}], ids=['content-only', 'content-and-patch'],
    )
    async def test_a_content_amend_keeps_the_link_keys(self, linked_mutations, linked_points, patch):
        await linked_mutations.update_memory(
            _AMENDED, project_id='testproject', content='amended text', metadata_patch=patch,
        )

        assert linked_points.points[_AMENDED]['data'] == 'amended text'
        assert _stored_links(linked_points) == _LINKS

    @pytest.mark.asyncio
    async def test_a_link_heal_patch_keeps_the_link_keys(self, linked_mutations, linked_points):
        result = await linked_mutations.update_memory(
            _AMENDED, project_id='testproject',
            metadata_patch={'parent_id': _LINKED_PARENT, 'kind': 'amendment'},
        )

        assert 'error_type' not in result
        assert linked_points.points[_AMENDED]['parent_id'] == _LINKED_PARENT
        assert _stored_links(linked_points) == _LINKS
        assert 'ignored_metadata_keys' not in result

    @pytest.mark.asyncio
    async def test_a_patch_of_only_link_keys_writes_nothing(self, linked_mutations, linked_points):
        before = dict(linked_points.points[_AMENDED])

        result = await linked_mutations.update_memory(
            _AMENDED, project_id='testproject',
            metadata_patch={'task_links': [], 'file_links': []},
            metadata_delete_keys=['task_link_relations'],
        )

        assert linked_points.writes == []
        assert linked_points.points[_AMENDED] == before
        assert 'error_type' not in result
        assert result['id'] == _AMENDED
        assert result['metadata_patched'] is False
        assert result['ignored_metadata_keys'] == ['file_links', 'task_link_relations', 'task_links']

    def test_the_replace_seed_keeps_the_link_keys(self):
        existing = {'category': 'observations_and_summaries', 'topic': 'old', **_LINKS}

        replaced = apply_metadata_delta(
            existing, metadata_patch={'topic': 'new'}, metadata_delete_keys=None,
            metadata_mode='replace',
        )

        assert replaced == {'category': 'observations_and_summaries', 'topic': 'new', **_LINKS}


# ---------------------------------------------------------------------------
# A parent's text is frozen (task 7163)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Family:
    """A stateful parent-and-children store behind a MemoryMutations with a real journal and an observed event buffer."""

    points: _PayloadPoints
    journal: WriteJournal
    buffer: MagicMock
    mutations: MemoryMutations

    async def update_rows(self) -> tuple[list[dict], list[dict]]:
        return await comparable_journal_rows(self.journal, 'update_memory')

    async def delete_rows(self) -> tuple[list[dict], list[dict]]:
        return await comparable_journal_rows(self.journal, 'delete_memory')


@pytest_asyncio.fixture
async def family_store(mock_config, open_journal):
    """Factory: a _Family over *payloads* (default ``_family()``)."""

    async def _build(payloads: dict[str, dict] | None = None) -> _Family:
        points = _PayloadPoints(_family() if payloads is None else payloads)
        journal = await open_journal('family')
        buffer = MagicMock()
        buffer.push = AsyncMock()
        events = EventSink()
        events.wire(buffer)
        mutations = build_memory_mutations(mock_config, points, write_journal=journal, events=events)
        return _Family(points=points, journal=journal, buffer=buffer, mutations=mutations)

    return _build


class TestParentContentIsFrozen:
    @pytest.mark.asyncio
    async def test_a_content_amend_of_a_parent_is_refused_and_a_childless_one_lands(self, family_store):
        family = await family_store()
        amend = {'content': 'rewritten', 'reason': 'x', 'agent_id': 'recon-stage-1', 'project_id': 'proj'}

        refused = await family.mutations.update_memory(_DM_PARENT, **amend)

        assert refused['error_type'] == PARENT_CONTENT_AMEND_REFUSED
        assert refused['child_ids'] == [_DM_CHILD_A, _DM_CHILD_B]
        assert refused['truncated'] is False
        assert refused['remedy']['metadata']['supersedes'] == [_DM_PARENT]
        assert family.points.points[_DM_PARENT]['data'] == 'original content'
        assert family.points.writes == []
        assert await family.update_rows() == ([], [])
        family.buffer.push.assert_not_awaited()

        landed = await family.mutations.update_memory(_DM_CHILD_A, **amend)

        assert landed['status'] == 'updated'
        assert family.points.points[_DM_CHILD_A]['data'] == 'rewritten'
        write_rows, _ = await family.update_rows()
        assert len(write_rows) == 1
        family.buffer.push.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_combined_content_and_metadata_amend_of_a_parent_is_refused_whole(self, family_store):
        family = await family_store()

        refused = await family.mutations.update_memory(
            _DM_PARENT, project_id='proj', content='rewritten', reason='x',
            metadata_patch={'topic': 'cgl-eta'},
        )

        assert refused['error_type'] == PARENT_CONTENT_AMEND_REFUSED
        assert family.points.points[_DM_PARENT]['data'] == 'original content'
        assert family.points.points[_DM_PARENT]['topic'] == 'docs-prd-landing'
        assert family.points.writes == []

    @pytest.mark.asyncio
    async def test_a_metadata_only_patch_of_a_parent_lands(self, family_store):
        family = await family_store()

        tagged = await family.mutations.update_memory(
            _DM_PARENT, project_id='proj', metadata_patch={'topic': 'cgl-eta'},
        )
        marked = await family.mutations.update_memory(
            _DM_PARENT, project_id='proj', metadata_patch={SUPERSEDED_BY_METADATA_KEY: _AMENDED},
        )

        for result in (tagged, marked):
            assert result['status'] == 'updated'
            assert result['metadata_patched'] is True
        assert family.points.points[_DM_PARENT]['topic'] == 'cgl-eta'
        assert family.points.points[_DM_PARENT][SUPERSEDED_BY_METADATA_KEY] == _AMENDED
        assert family.points.points[_DM_PARENT]['data'] == 'original content'

    @pytest.mark.asyncio
    async def test_a_count_scroll_disagreement_still_refuses(self, children):
        mutations, mem0 = children([], count=1)

        refused = await mutations.update_memory(
            _DM_PARENT, project_id='test', content='rewritten', reason='x',
        )

        assert refused['error_type'] == PARENT_CONTENT_AMEND_REFUSED
        assert refused['truncated'] is True
        mem0.update.assert_not_awaited()


_SECRET = 'sk-FAKE-123'
_SECRET_TEXT = f'deploy uses token {_SECRET} for the api'


def _secret_family() -> dict[str, dict]:
    """``_family()`` with a leaked secret in the parent's text."""
    family = _family()
    family[_DM_PARENT] = {**family[_DM_PARENT], 'data': _SECRET_TEXT}
    return family


def _warnings_naming(caplog, memory_id: str) -> list[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == memory_mutations.logger.name
        and record.levelno >= logging.WARNING
        and memory_id in record.getMessage()
    ]


class TestRedactionEscape:
    @pytest.mark.asyncio
    async def test_a_marked_redaction_of_a_parent_lands_logged_without_its_pre_image(
        self, family_store, caplog,
    ):
        family = await family_store(_secret_family())
        redacted = 'deploy uses token [REDACTED: api token] for the api'

        with caplog.at_level(logging.WARNING, logger=memory_mutations.logger.name):
            result = await family.mutations.update_memory(
                _DM_PARENT, project_id='proj', content=redacted,
                reason='remove leaked token', redaction=True, agent_id='curator-x',
            )

        assert result['status'] == 'updated'
        assert family.points.points[_DM_PARENT]['data'] == redacted
        [warning] = _warnings_naming(caplog, _DM_PARENT)
        assert _DM_CHILD_A in warning.getMessage()
        assert _DM_CHILD_B in warning.getMessage()
        assert f'cutting {len(_SECRET)} character(s)' in warning.getMessage()
        rows = await family.update_rows()
        [write_row], _ = rows
        assert write_row['params']['redaction'] is True
        assert write_row['params']['redaction_removed_chars'] == len(_SECRET)
        assert 'content_before' not in json.dumps(rows, default=str)
        assert _SECRET not in json.dumps(rows, default=str)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('memory_id', 'content'),
        [
            pytest.param(
                _DM_PARENT, 'deploy uses token [REDACTED] for the api, verified working', id='parent',
            ),
            pytest.param(_DM_CHILD_A, 'child a, verified working', id='childless'),
        ],
    )
    async def test_a_redaction_that_adds_text_is_refused(self, family_store, memory_id, content):
        family = await family_store(_secret_family())

        refused = await family.mutations.update_memory(
            memory_id, project_id='proj', content=content, reason='x', redaction=True,
        )

        assert refused['error_type'] == REDACTION_ADDS_TEXT
        assert refused['id'] == memory_id
        assert family.points.writes == []
        assert await family.update_rows() == ([], [])

    @pytest.mark.asyncio
    async def test_an_unmarked_tail_cut_of_a_parent_lands(self, family_store):
        family = await family_store(_secret_family())

        result = await family.mutations.update_memory(
            _DM_PARENT, project_id='proj', content='deploy uses token', reason='x', redaction=True,
        )

        assert result['status'] == 'updated'
        assert family.points.points[_DM_PARENT]['data'] == 'deploy uses token'
        [write_row], _ = await family.update_rows()
        assert write_row['params']['redaction_removed_chars'] == len(_SECRET_TEXT) - len('deploy uses token')

    @pytest.mark.asyncio
    async def test_a_redaction_writes_through_the_history_erasing_writer(self, family_store):
        family = await family_store(_secret_family())

        await family.mutations.update_memory(
            _DM_PARENT, project_id='proj', content='deploy uses token [REDACTED] for the api',
            reason='remove leaked token', redaction=True,
        )

        assert family.points.writes == ['redact']

    @pytest.mark.asyncio
    async def test_a_plain_content_amend_writes_through_update(self, family_store):
        family = await family_store()

        await family.mutations.update_memory(
            _DM_CHILD_A, project_id='proj', content='rewritten', reason='x',
        )

        assert family.points.writes == ['update']

    @pytest.mark.asyncio
    async def test_a_redaction_of_a_parent_behind_a_truncated_scan_lands_as_at_least(
        self, children, caplog,
    ):
        mutations, mem0 = children([], count=1)

        with caplog.at_level(logging.WARNING, logger=memory_mutations.logger.name):
            result = await mutations.update_memory(
                _DM_PARENT, project_id='test', content='original', reason='x', redaction=True,
            )

        assert result['status'] == 'updated'
        mem0.redact.assert_awaited_once()
        mem0.update.assert_not_awaited()
        [warning] = _warnings_naming(caplog, _DM_PARENT)
        assert 'at least' in warning.getMessage()

    @pytest.mark.asyncio
    async def test_a_redaction_of_a_childless_record_lands_without_a_parent_warning(
        self, family_store, caplog,
    ):
        family = await family_store(_secret_family())

        with caplog.at_level(logging.WARNING, logger=memory_mutations.logger.name):
            result = await family.mutations.update_memory(
                _DM_CHILD_A, project_id='proj', content='child', reason='x', redaction=True,
            )

        assert result['status'] == 'updated'
        assert family.points.points[_DM_CHILD_A]['data'] == 'child'
        assert _warnings_naming(caplog, _DM_CHILD_A) == []


def _retained_grandchild() -> dict[str, dict]:
    """Parent -> child -> grandchild, where only the grandchild carries curator_retain."""
    family = _three_generations()
    family[_DM_GRANDCHILD] = {**family[_DM_GRANDCHILD], 'curator_retain': True}
    return family


def _wide_family_with_a_hidden_retained_child() -> tuple[dict[str, dict], list[str]]:
    """A parent with ``CHILD_SCAN_LIMIT + 1`` children, the LAST of which carries curator_retain.

    The descendant listing stops at ``CHILD_SCAN_LIMIT``, so the top-level
    pre-flight cannot see the retained child; only the cascade reaches it.
    """
    children = [_dm_uuid(f'e{n:03x}') for n in range(CHILD_SCAN_LIMIT + 1)]
    family: dict[str, dict] = {_DM_PARENT: dict(DEFAULT_POINT_PAYLOAD)}
    for child_id in children:
        family[child_id] = {**DEFAULT_POINT_PAYLOAD, 'parent_id': _DM_PARENT}
    family[children[-1]]['curator_retain'] = True
    return family, children


class TestCuratorRetainGate:
    @pytest.mark.asyncio
    async def test_a_retained_record_is_refused_before_any_backend_call_or_journal_row(
        self, family_store,
    ):
        family = await family_store({_CR_RETAINED: dict(_RETAINED_PAYLOAD)})

        with pytest.raises(CuratorRetainedError) as refused:
            await family.mutations.delete_memory(_CR_RETAINED, 'mem0', project_id='proj')

        assert refused.value.retained == {_CR_RETAINED: True}
        assert _CR_RETAINED in family.points.points
        assert await family.delete_rows() == ([], [])
        family.buffer.push.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_plain_record_still_deletes(self, family_store):
        family = await family_store({_CR_PLAIN: dict(DEFAULT_POINT_PAYLOAD)})

        result = await family.mutations.delete_memory(_CR_PLAIN, 'mem0', project_id='proj')

        assert result['status'] == 'deleted'
        assert _CR_PLAIN not in family.points.points

    @pytest.mark.asyncio
    async def test_a_cascade_reaching_a_retained_descendant_destroys_nothing(self, family_store):
        family = await family_store(_retained_grandchild())

        with pytest.raises(CuratorRetainedError) as refused:
            await family.mutations.delete_memory(
                _DM_PARENT, 'mem0', project_id='proj', cascade=True,
            )

        assert refused.value.retained == {_DM_GRANDCHILD: True}
        assert set(family.points.points) == {_DM_PARENT, _DM_CHILD_A, _DM_GRANDCHILD}
        assert await family.delete_rows() == ([], [])
        family.buffer.push.assert_not_awaited()
        assert 'nothing was deleted' in str(refused.value)

    @pytest.mark.asyncio
    async def test_a_missing_target_is_not_found_even_over_a_retained_orphan(self, family_store):
        family = await family_store({
            _CR_RETAINED: {**_RETAINED_PAYLOAD, 'parent_id': _DM_ABSENT},
        })

        result = await family.mutations.delete_memory(
            _DM_ABSENT, 'mem0', project_id='proj', cascade=True,
        )

        assert result['error_type'] == 'MemoryNotFound'
        assert _CR_RETAINED in family.points.points
        assert await family.delete_rows() == ([], [])
        family.buffer.push.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_preflight_names_every_retained_id_in_one_refusal(self, family_store):
        family = await family_store({
            _CR_RETAINED: dict(_RETAINED_PAYLOAD),
            _CR_PLAIN: dict(DEFAULT_POINT_PAYLOAD),
            _CR_OTHER_RETAINED: {**DEFAULT_POINT_PAYLOAD, 'curator_retain': 'true'},
        })

        with pytest.raises(CuratorRetainedError) as refused:
            await family.mutations.refuse_if_curator_retained(
                [_CR_RETAINED, _CR_PLAIN, _CR_OTHER_RETAINED], project_id='proj',
            )

        assert refused.value.retained == {_CR_RETAINED: True, _CR_OTHER_RETAINED: 'true'}
        assert set(family.points.points) == {_CR_RETAINED, _CR_PLAIN, _CR_OTHER_RETAINED}
        family.buffer.push.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_preflight_passes_when_nothing_is_retained(self, family_store):
        family = await family_store({_CR_PLAIN: dict(DEFAULT_POINT_PAYLOAD)})

        assert await family.mutations.refuse_if_curator_retained(
            [_CR_PLAIN, _DM_ABSENT], project_id='proj',
        ) is None
        assert await family.mutations.refuse_if_curator_retained([], project_id='proj') is None

    @pytest.mark.asyncio
    async def test_a_retained_child_hidden_from_the_preflight_stops_the_cascade_and_names_its_deletes(
        self, family_store,
    ):
        payloads, children = _wide_family_with_a_hidden_retained_child()
        family = await family_store(payloads)
        *taken, hidden = children

        with pytest.raises(CuratorRetainedError) as refused:
            await family.mutations.delete_memory(
                _DM_PARENT, 'mem0', project_id='proj', cascade=True,
            )

        assert refused.value.retained == {hidden: True}
        assert refused.value.cascade_deleted == taken
        assert set(family.points.points) == {_DM_PARENT, hidden}
        message = str(refused.value)
        assert 'nothing was deleted' not in message
        assert all(child_id in message for child_id in taken)
        write_rows, _ = await family.delete_rows()
        assert [row['params']['memory_id'] for row in write_rows] == taken
        assert family.buffer.push.await_count == len(taken)
