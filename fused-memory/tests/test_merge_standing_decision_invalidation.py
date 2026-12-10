"""Tests for the merge_entities → entity_standing_decision invalidation hook (task 2899 ζ).

Covers ``services/graph_mutations.py::GraphMutations.merge_entities``' merge-invalidation
hook, driven on a directly built GraphMutations, and its best-effort wiring
through the ``MemoryService.merge_entities`` delegate:

* a successful merge expires ACTIVE standing decisions on EITHER merged uuid with
  ``expiry_reason='merge'`` (the post-merge entity is a new subject, so a prior
  dismissal no longer applies — research fact 9's dangling-uuid fix), and
* a hook failure NEVER breaks the authoritative merge (the invalidation is a
  secondary consequence — a failed hook simply leaves the row ACTIVE, caught
  later by TTL or the growth sweep).

Scoped to ζ's own capabilities only: the row-state flips (``expired/merge``) and
the fail-safe wiring. NOT Hook A re-read (γ/η) nor the TTL gc flip (α).
"""
from __future__ import annotations

import json
import logging
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _graph_mutations_fixtures import build_graph_mutations, graph_double
from _injected_backends import injected_backends

from fused_memory.recon_state.recon_ledger import (
    ReconLedgerRecord,
    ReconLedgerStore,
)
from fused_memory.reconciliation.standing_decision_constants import (
    EXPIRY_REASON_MERGE,
    GROUNDS_STRUCTURAL_SIZE_CONFLATION,
    RECORD_KIND_ENTITY_STANDING_DECISION,
    STATE_ACTIVE,
    STATE_EXPIRED,
)

_PROJECT_ID = 'dark_factory'
_DEPRECATED_UUID = 'dddddddd-1111-1111-1111-111111111111'
_SURVIVING_UUID = 'ssssssss-2222-2222-2222-222222222222'
_UNRELATED_UUID = 'uuuuuuuu-3333-3333-3333-333333333333'
_DECIDED_AT = '2026-07-01T00:00:00+00:00'
_EXPIRES_AT = '2026-09-29T00:00:00+00:00'
_GRAPH_MUTATIONS_LOGGER = 'fused_memory.services.graph_mutations'
_HOOK_FAILED_LOG = 'standing-decision invalidation hook failed'


async def _seed_active_decision(ledger, *, entity_uuid, edge_count=5):
    """Seed one ACTIVE entity_standing_decision row on *entity_uuid*."""
    await ledger.upsert_entity_standing_decision(
        project_id=_PROJECT_ID,
        entity_uuid=entity_uuid,
        grounds=GROUNDS_STRUCTURAL_SIZE_CONFLATION,
        decided_at=_DECIDED_AT,
        expires_at=_EXPIRES_AT,
        edge_count_at_decision=edge_count,
        evidence=[{'type': 'mem0', 'id': 'ev-1'}],
        state=STATE_ACTIVE,
    )


async def _active_uuids(ledger):
    """The set of entity_uuids that still carry an ACTIVE standing decision."""
    rows = await ledger.list_entity_standing_decisions(_PROJECT_ID, state=STATE_ACTIVE)
    return {r.entity_uuid for r in rows}


async def _expired_row(ledger, entity_uuid):
    """The single EXPIRED standing-decision row for *entity_uuid*, or None."""
    rows = await ledger.list_entity_standing_decisions(_PROJECT_ID, state=STATE_EXPIRED)
    return next((r for r in rows if r.entity_uuid == entity_uuid), None)


_MERGE_RESULT = {
    'surviving_uuid': _SURVIVING_UUID,
    'surviving_name': 'SurvivingName',
    'deprecated_uuid': _DEPRECATED_UUID,
    'deprecated_name': 'DeprecatedName',
    'edges_redirected': {
        'outgoing_redirected': 2, 'incoming_redirected': 1, 'inter_node_deleted': 0,
    },
    'surviving_summary': {'before': 'old', 'after': 'new', 'edge_count': 3},
}


def _merging_graph():
    """A graph double whose merge_entities succeeds with _MERGE_RESULT."""
    graphiti = graph_double()
    graphiti.merge_entities = AsyncMock(return_value=dict(_MERGE_RESULT))
    return graphiti


async def _merge(mutations):
    return await mutations.merge_entities(
        deprecated_uuid=_DEPRECATED_UUID,
        surviving_uuid=_SURVIVING_UUID,
        project_id=_PROJECT_ID,
    )


@pytest_asyncio.fixture
async def ledger(tmp_path):
    """A REAL initialized ReconLedgerStore on tmp_path."""
    store = ReconLedgerStore(tmp_path / 'reconciliation.db')
    await store.initialize()
    try:
        yield store
    finally:
        await store.close()


@pytest.fixture
def merge_mutations(mock_config, ledger):
    """GraphMutations wired with the real ledger over a graph whose merge succeeds."""
    return build_graph_mutations(mock_config, _merging_graph(), recon_ledger=ledger)


@pytest.fixture
def merge_memory_service(mock_config, ledger, build_memory_service):
    """MemoryService with the REAL ledger wired at construction and a mocked
    graphiti backend whose ``merge_entities`` succeeds (mirrors
    test_merge_entities.py's service fixture + the writer test's
    real-ledger-on-tmp_path fixture)."""
    svc = build_memory_service(
        mock_config, graphiti=_merging_graph(), mem0=MagicMock(), recon_ledger=ledger,
    )
    svc.durable_queue = MagicMock()
    svc.durable_queue.enqueue = AsyncMock(return_value=1)
    return svc


class TestExpireStandingDecisionsForMerge:
    """GraphMutations.merge_entities expires ACTIVE decisions on EITHER merged
    uuid with reason='merge', leaving unrelated rows untouched."""

    @pytest.mark.asyncio
    async def test_expires_row_on_deprecated_uuid(self, merge_mutations, ledger):
        """(a) A row on the DEPRECATED uuid flips to expired with
        payload expiry_reason=='merge'."""
        await _seed_active_decision(ledger, entity_uuid=_DEPRECATED_UUID)

        await _merge(merge_mutations)

        assert _DEPRECATED_UUID not in await _active_uuids(ledger)
        flipped = await _expired_row(ledger, _DEPRECATED_UUID)
        assert flipped is not None
        assert flipped.state == STATE_EXPIRED
        assert json.loads(flipped.payload_json)['expiry_reason'] == EXPIRY_REASON_MERGE

    @pytest.mark.asyncio
    async def test_expires_row_on_surviving_uuid(self, merge_mutations, ledger):
        """(b) A row on the SURVIVING uuid also flips to expired/merge."""
        await _seed_active_decision(ledger, entity_uuid=_SURVIVING_UUID)

        await _merge(merge_mutations)

        assert _SURVIVING_UUID not in await _active_uuids(ledger)
        flipped = await _expired_row(ledger, _SURVIVING_UUID)
        assert flipped is not None
        assert flipped.state == STATE_EXPIRED
        assert json.loads(flipped.payload_json)['expiry_reason'] == EXPIRY_REASON_MERGE

    @pytest.mark.asyncio
    async def test_unrelated_uuid_stays_active(self, merge_mutations, ledger):
        """(c) A row on an unrelated uuid is left ACTIVE."""
        await _seed_active_decision(ledger, entity_uuid=_UNRELATED_UUID)

        await _merge(merge_mutations)

        assert _UNRELATED_UUID in await _active_uuids(ledger)
        assert await _expired_row(ledger, _UNRELATED_UUID) is None

    @pytest.mark.asyncio
    async def test_an_unwired_ledger_leaves_the_merge_whole(self, mock_config, caplog):
        """(d) recon_ledger unwired ⇒ the hook is a no-op, not a swallowed failure,
        and the merge still returns its result."""
        mutations = build_graph_mutations(mock_config, _merging_graph(), recon_ledger=None)

        with caplog.at_level(logging.WARNING, logger=_GRAPH_MUTATIONS_LOGGER):
            result = await _merge(mutations)

        assert result == _MERGE_RESULT
        assert not [
            record for record in caplog.records
            if _HOOK_FAILED_LOG in record.getMessage()
        ]

    @pytest.mark.asyncio
    async def test_both_merged_uuids_expire_and_the_unrelated_row_stays(
        self, merge_mutations, ledger,
    ):
        """Both merged uuids flip while the unrelated row stays ACTIVE (robust to
        multiple grounds/rows)."""
        await _seed_active_decision(ledger, entity_uuid=_DEPRECATED_UUID)
        await _seed_active_decision(ledger, entity_uuid=_SURVIVING_UUID)
        await _seed_active_decision(ledger, entity_uuid=_UNRELATED_UUID)

        await _merge(merge_mutations)

        assert await _active_uuids(ledger) == {_UNRELATED_UUID}
        for entity_uuid in (_DEPRECATED_UUID, _SURVIVING_UUID):
            assert await _expired_row(ledger, entity_uuid) is not None

    @pytest.mark.asyncio
    async def test_malformed_row_does_not_block_sibling_flip(self, merge_mutations, ledger):
        """Per-row fail-safe: a malformed ACTIVE row on ONE merged uuid (payload
        missing ``edge_count_at_decision`` → ``KeyError`` inside the flip helper)
        must NOT abort the loop before the well-formed sibling row on the OTHER
        merged uuid is flipped. The bad row is left ACTIVE (re-caught later by
        TTL or the growth sweep); the good row still flips to expired/merge —
        mirroring the per-row guard in ``_sweep_entity_standing_decision_growth``."""
        # Well-formed ACTIVE row on the deprecated uuid.
        await _seed_active_decision(ledger, entity_uuid=_DEPRECATED_UUID)
        # Malformed ACTIVE row on the surviving uuid seeded via the low-level
        # upsert: its payload OMITS edge_count_at_decision, which
        # expire_entity_standing_decision reads directly (→ KeyError). The normal
        # upsert_entity_standing_decision path always writes that key, so the raw
        # record is the only faithful way to reproduce the malformed-payload case.
        await ledger.upsert(
            ReconLedgerRecord(
                project_id=_PROJECT_ID,
                record_kind=RECORD_KIND_ENTITY_STANDING_DECISION,
                flag_type=GROUNDS_STRUCTURAL_SIZE_CONFLATION,
                run_id=_SURVIVING_UUID,
                entity_uuid=_SURVIVING_UUID,
                payload_json=json.dumps(
                    {'grounds': GROUNDS_STRUCTURAL_SIZE_CONFLATION}
                ),
                state=STATE_ACTIVE,
                created_at=_DECIDED_AT,
                expires_at=_EXPIRES_AT,
            )
        )

        result = await _merge(merge_mutations)

        # The merge is authoritative; the malformed row's KeyError was swallowed
        # per-row and did NOT abort the sibling's flip.
        assert result == _MERGE_RESULT
        good = await _expired_row(ledger, _DEPRECATED_UUID)
        assert good is not None
        assert good.state == STATE_EXPIRED
        assert json.loads(good.payload_json)['expiry_reason'] == EXPIRY_REASON_MERGE
        # The malformed row is left ACTIVE for TTL / the growth sweep to re-catch.
        assert _SURVIVING_UUID in await _active_uuids(ledger)


class TestMergeEntitiesInvalidationWiring:
    """merge_entities best-effort-invalidates standing decisions on a SUCCESSFUL
    merge, and a hook failure never breaks the authoritative merge."""

    @pytest.mark.asyncio
    async def test_merge_expires_active_decision_on_either_uuid(self, merge_memory_service):
        """A seeded ACTIVE row on either merged uuid ends expired/merge after a
        successful merge_entities, and the graphiti merge result is returned
        unchanged."""
        svc = merge_memory_service
        ledger = svc.recon_ledger
        await _seed_active_decision(ledger, entity_uuid=_DEPRECATED_UUID)
        await _seed_active_decision(ledger, entity_uuid=_SURVIVING_UUID)

        result = await svc.merge_entities(
            deprecated_uuid=_DEPRECATED_UUID,
            surviving_uuid=_SURVIVING_UUID,
            project_id=_PROJECT_ID,
        )

        # The authoritative merge result is unchanged.
        assert result['surviving_uuid'] == _SURVIVING_UUID
        injected_backends(svc).graphiti.merge_entities.assert_awaited_once_with(
            _DEPRECATED_UUID, _SURVIVING_UUID, group_id=_PROJECT_ID
        )

        # Both rows flipped to expired/merge; none remain ACTIVE.
        assert await _active_uuids(ledger) == set()
        for entity_uuid in (_DEPRECATED_UUID, _SURVIVING_UUID):
            flipped = await _expired_row(ledger, entity_uuid)
            assert flipped is not None
            assert flipped.state == STATE_EXPIRED
            assert (
                json.loads(flipped.payload_json)['expiry_reason'] == EXPIRY_REASON_MERGE
            )

    @pytest.mark.asyncio
    async def test_hook_failure_does_not_break_merge(self, merge_memory_service):
        """A ledger failure inside the invalidation hook is swallowed: the hook is
        attempted (list called) but merge_entities still returns the graphiti
        result and does not propagate the error."""
        svc = merge_memory_service
        # Make the ledger enumeration raise so the hook fails mid-merge.
        svc.recon_ledger.list_entity_standing_decisions = AsyncMock(
            side_effect=RuntimeError('ledger down')
        )

        result = await svc.merge_entities(
            deprecated_uuid=_DEPRECATED_UUID,
            surviving_uuid=_SURVIVING_UUID,
            project_id=_PROJECT_ID,
        )

        # Merge is authoritative — its result survives the hook failure.
        assert result['surviving_uuid'] == _SURVIVING_UUID
        injected_backends(svc).graphiti.merge_entities.assert_awaited_once()
        # The hook WAS attempted (its failure was swallowed, not skipped).
        svc.recon_ledger.list_entity_standing_decisions.assert_awaited()
