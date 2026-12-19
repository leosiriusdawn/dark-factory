"""Service-seam tests for MemoryService.search's use of the topic-anchored pin (task 3111).

This file proves the composition: when ``search`` runs the pin (the
``anchor_topics`` opt-out, the live kill switch, the Graphiti-only route),
how it wires the canonical lookup, that a pinned record keeps the wire shape
of the same record reached as a direct hit, and that the fail-open band holds
through ``search``.  The pin algorithm itself, ``apply_topic_anchor``, and the
pure selectors are unit-tested in ``tests/test_topic_anchor.py``; the MCP
composition proof lives in ``tests/server/test_topic_anchored_recall_mcp.py``.

THE USER-OBSERVABLE SIGNAL. Consolidating a near-duplicate cluster into one
canonical makes that canonical the LEAST retrievable member of its own
cluster: it is long, general and multi-claim, so its embedding sits far from
any narrow query, while every surviving narrow sibling stays a tight cosine
match. At ``limit=5`` the window fills with siblings and the record that
actually answers the question never appears. These tests assert that the
canonical now arrives at index 0 — and that it arrives by ORDER, never by a
synthetic score (see ``tests/test_topic_anchor.py::TestTopicPinScoreContract``).

The promoting pin is the arm SELECTED BY MEASUREMENT in task 4004
(``plans/read-transform-selection-report.md``, ``recommendation.arm =
promoting_pin``), not chosen by argument here.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import install_identity_mocks
from _injected_backends import injected_backends
from _topic_anchor_payloads import CANONICAL_BODY, CANONICAL_ID, TOPIC, canonical_payload

from fused_memory.models.enums import SourceStore

_PROJECT_ID = 'dark_factory'
_QUERY = 'which harness layout does the gate decision rule accept'


@pytest.fixture
def service(mock_config, build_memory_service):
    """MemoryService with both backends mocked — no real DB needed.

    Mirrors tests/test_memory_service.py's ``service`` fixture, trimmed to the
    surface this module exercises. The service is REAL: the point is to run the
    production ``search`` tail (sort -> category filter -> anchor -> truncate),
    not a re-implementation of it.
    """
    svc = build_memory_service(mock_config, graphiti=MagicMock(), mem0=MagicMock())
    injected_backends(svc).graphiti.search = AsyncMock(return_value=[])
    injected_backends(svc).graphiti.search_nodes = AsyncMock(return_value=[])
    install_identity_mocks(injected_backends(svc).graphiti)

    injected_backends(svc).mem0.search = AsyncMock(return_value={'results': []})
    injected_backends(svc).mem0.scroll_by_metadata = AsyncMock(return_value=[])
    return svc


def _sibling(n: int, *, topic: str | None = TOPIC, category: str = 'procedural_knowledge') -> dict:
    """One narrow sibling as Mem0Backend.search really returns it.

    ``score`` is the raw COSINE; ``MemoryReads._search_mem0`` moves it to
    ``metadata['store_score']`` and puts an ordinal RRF value in
    ``relevance_score`` (task 3658). Cosines here are high — these are tight
    matches — but all safely below the 0.92 near-dup threshold.
    """
    metadata: dict = {'category': category}
    if topic is not None:
        metadata['topic'] = topic
    return {
        'id': f'sibling-{n}',
        'memory': f'narrow sibling {n} on the harness layout gate',
        'score': round(0.89 - 0.01 * n, 4),
        'metadata': metadata,
    }


def _seed(service, *, siblings: int = 9, scroll: list[dict] | None = None) -> None:
    """Nine tight siblings in the store, one canonical reachable only by scroll."""
    injected_backends(service).mem0.search = AsyncMock(
        return_value={'results': [_sibling(n) for n in range(1, siblings + 1)]}
    )
    injected_backends(service).mem0.scroll_by_metadata = AsyncMock(
        return_value=[canonical_payload()] if scroll is None else scroll
    )


class TestPromotingTopicPin:
    """The headline: the canonical reaches index 0 of a limit=5 window."""

    @pytest.mark.asyncio
    async def test_canonical_is_promoted_to_index_zero(self, service):
        """FAILS BEFORE THIS TASK: at limit=5 the canonical is never returned at all."""
        _seed(service)

        results = await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert results[0].id == CANONICAL_ID
        assert results[0].topic_anchored is True
        assert results[0].source_store is SourceStore.mem0

    @pytest.mark.asyncio
    async def test_canonical_content_comes_from_the_raw_data_key(self, service):
        """A scroll payload is not a search item — item.get('memory') does not apply.

        The body is under ``'data'``; reading it requires the
        ``fused_memory/utils/mem0_content_keys.py::MEM0_CONTENT_KEYS`` fallback order, so this pins that the pin uses
        the shared helper rather than guessing a key.
        """
        _seed(service)

        results = await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert results[0].content == CANONICAL_BODY

    @pytest.mark.asyncio
    async def test_window_stays_exactly_limit_and_displaces_the_last_sibling(self, service):
        """PROMOTING, not appending — the whole reason 4004 rejected the additive arm.

        At an already-full window an appended 6th result is truncated straight
        back off by ``final = results[:limit]``, so the additive shape delivers
        nothing. The promoting pin displaces the LOWEST-ranked sibling instead;
        that displacement is exactly the measured cost 4004 priced in and
        accepted (baseline retention 0.83, displacement 1.71 authored).
        """
        _seed(service)

        results = await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert len(results) == 5
        # Four siblings survive alongside the pin, in their original rank order.
        assert [r.id for r in results[1:]] == ['sibling-1', 'sibling-2', 'sibling-3', 'sibling-4']

    @pytest.mark.asyncio
    async def test_canonical_appears_exactly_once(self, service):
        """Nine siblings share ONE topic; the canonical must not be pinned nine times."""
        _seed(service)

        results = await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert [r.id for r in results].count(CANONICAL_ID) == 1

    @pytest.mark.asyncio
    async def test_lookup_is_made_once_with_the_write_side_filter_shape(self, service):
        """Same two-key filter the write-side uniqueness check uses (memory_service.py:955).

        Nine siblings carry the SAME topic, so a per-result lookup would make
        nine round-trips; the de-duplication in ``extract_anchor_topics`` is
        what makes it one.
        """
        _seed(service)

        await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert injected_backends(service).mem0.scroll_by_metadata.await_count == 1
        _scope, filters, _limit = injected_backends(service).mem0.scroll_by_metadata.await_args.args
        assert filters == {'topic': TOPIC, 'canonical': True}


class TestTopicPinFailOpenAndGating:
    """Anchoring is an ENRICHMENT — a failure to enrich must never become a
    failure to retrieve.

    This seam is shared by all of MemoryService.search's call sites, including
    the near-duplicate guard's pre-check on every procedural_knowledge write.
    Without fail-open, one Qdrant read timeout would break every search in the
    system. ``get_memories_by_metadata`` genuinely PROPAGATES a TimeoutError
    (as every ``Mem0Backend`` read does), so this is a live path, not a
    defensive hypothetical.
    """

    @pytest.mark.asyncio
    async def test_timeout_fails_open_and_warns(self, service, caplog):
        """A propagated backend timeout leaves the un-pinned results intact."""
        _seed(service)
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(side_effect=TimeoutError('qdrant scroll'))

        with caplog.at_level('WARNING'):
            results = await service.search(
                query=_QUERY, project_id=_PROJECT_ID,
                categories=['procedural_knowledge'], stores=['mem0'], limit=5,
            )

        assert [r.id for r in results] == [f'sibling-{n}' for n in range(1, 6)]
        assert not any(r.topic_anchored for r in results)
        assert any(
            'topic-anchored' in record.getMessage() and TOPIC in record.getMessage()
            for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_generic_exception_fails_open(self, service):
        """Same for any other transient backend failure."""
        _seed(service)
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(side_effect=RuntimeError('qdrant down'))

        results = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )

        assert [r.id for r in results] == [f'sibling-{n}' for n in range(1, 6)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('wiring_bug', [TypeError, AttributeError, NameError])
    async def test_wiring_bugs_propagate_loudly(self, service, wiring_bug):
        """LOUD ON WIRING BUG — a signature drift must not silently disable the pin.

        Mirrors the near-dup pre-check's two-tier idiom at
        server/tools.py:3097-3113. Absorbing these into fail-open would leave
        the transform inert in production behind nothing but a WARNING.
        """
        _seed(service)
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(side_effect=wiring_bug('signature drift'))

        with pytest.raises(wiring_bug):
            await service.search(
                query=_QUERY, project_id=_PROJECT_ID,
                categories=['procedural_knowledge'], stores=['mem0'], limit=5,
            )

    @pytest.mark.asyncio
    async def test_kill_switch_disables_the_lookup_entirely(self, service):
        """reconciliation.topic_anchored_recall_enabled=False => no I/O, no change."""
        _seed(service)
        service.config.reconciliation.topic_anchored_recall_enabled = False

        results = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )

        injected_backends(service).mem0.scroll_by_metadata.assert_not_awaited()
        assert [r.id for r in results] == [f'sibling-{n}' for n in range(1, 6)]

    @pytest.mark.asyncio
    async def test_graphiti_only_route_makes_no_lookup(self, service):
        """metadata.topic is a Mem0 vocabulary key — a Graphiti route cannot anchor."""
        _seed(service)

        await service.search(
            query=_QUERY, project_id=_PROJECT_ID, stores=['graphiti'], limit=5,
        )

        injected_backends(service).mem0.scroll_by_metadata.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fires_for_a_scoped_agent_search(self, service):
        """SCOPED-SEARCH OBLIGATION, per the task's SEAM CORRECTION.

        Anchoring is contractually required to fire for scoped searches, not
        only unscoped auto-routed ones: `stores` only short-circuits ROUTING,
        never the sort/filter/anchor/truncate tail. This is precisely why the
        pin lands at the service seam and not at the MCP boundary, where a
        direct MemoryService.search caller would never reach it.

        NOTE this asserts the DEFAULT (`anchor_topics` unset). It deliberately
        no longer claims to mirror the near-duplicate guard's call: that guard
        now opts OUT — see TestAnchorTopicsOptOut for why a candidate-set
        consumer must, and for the assertion that it really does.
        """
        _seed(service)

        results = await service.search(
            query=_QUERY,
            project_id=_PROJECT_ID,
            categories=['procedural_knowledge'],
            stores=['mem0'],
            limit=5,
        )

        assert injected_backends(service).mem0.scroll_by_metadata.await_count == 1
        assert results[0].id == CANONICAL_ID
        assert results[0].topic_anchored is True


class TestPinnedAnchorWireShape:
    """ONE canonical must look the same however it was reached (INV-5).

    ``get_memories_by_metadata`` hands back the FULL raw Qdrant payload,
    whereas ``MemoryReads._search_mem0`` builds a hit's ``metadata`` from mem0's
    already-normalized ``item['metadata']`` — the mem0-owned keys stripped.
    Forwarding the raw payload would give the same record two different wire
    shapes depending on whether it arrived by the pin or by its own cosine,
    leaking ``hash``/``user_id``/``role`` to the MCP consumer and emitting the
    body text twice (once as ``content``, once as ``metadata['data']``).
    ``grouped_read._promoted_parent`` already solved this for the structurally
    identical case, via ``mem0_client.split_managed_metadata``.
    """

    _MANAGED_NOISE = {
        'data': CANONICAL_BODY,
        'hash': 'ab' * 16,
        'user_id': _PROJECT_ID,
        'agent_id': 'claude-interactive',
        'role': 'user',
        'updated_at': '2026-08-10T00:00:00+00:00',
    }

    @pytest.mark.asyncio
    async def test_pinned_metadata_matches_the_same_record_as_a_direct_hit(self, service):
        """Key-set parity against the DIRECT-HIT shape, modulo the score keys.

        ``store_rank``/``store_score`` are stamped by ``MemoryReads._search_mem0`` onto a
        cosine hit and must NOT appear on a pinned one — that absence is the
        write-guard contract (see ``tests/test_topic_anchor.py::TestTopicPinScoreContract``) — so they are
        the one sanctioned difference. Everything else must agree.
        """
        # The same record reached BOTH ways: as a scroll payload (pinned) and
        # as a cosine hit (direct). The scroll payload carries the mem0-managed
        # noise a raw Qdrant payload really has; the search item does not.
        injected_backends(service).mem0.search = AsyncMock(return_value={'results': [
            _sibling(1),
            {
                'id': CANONICAL_ID,
                'memory': CANONICAL_BODY,
                'score': 0.61,
                'metadata': {
                    'category': 'procedural_knowledge',
                    'topic': TOPIC,
                    'canonical': True,
                },
            },
        ]})
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(return_value=[])
        direct = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )
        direct_hit = next(r for r in direct if r.id == CANONICAL_ID)

        injected_backends(service).mem0.search = AsyncMock(return_value={'results': [_sibling(1)]})
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(
            return_value=[canonical_payload(**self._MANAGED_NOISE)]
        )
        anchored = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )

        pin = anchored[0]
        assert pin.id == CANONICAL_ID
        assert pin.topic_anchored is True
        assert set(pin.metadata) == set(direct_hit.metadata) - {'store_rank', 'store_score'}

    @pytest.mark.asyncio
    async def test_mem0_managed_keys_never_reach_the_wire(self, service):
        """No hash/user_id/role leak, and no second copy of the body."""
        injected_backends(service).mem0.search = AsyncMock(return_value={'results': [_sibling(1)]})
        injected_backends(service).mem0.scroll_by_metadata = AsyncMock(
            return_value=[canonical_payload(**self._MANAGED_NOISE)]
        )

        results = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )

        pin = results[0]
        assert set(pin.metadata) & set(self._MANAGED_NOISE) == set()
        # The body is carried ONCE, as content — not duplicated into metadata,
        # which would work against this arm's measured tokens/query budget on
        # the hottest read path in the system.
        assert pin.content == CANONICAL_BODY
        assert CANONICAL_BODY not in str(pin.metadata)
        # The custom half survives intact: stripping is scoped to mem0's keys.
        assert pin.metadata['topic'] == TOPIC
        assert pin.metadata['canonical'] is True
        assert pin.category is not None and pin.category.value == 'procedural_knowledge'
        assert pin.created_at == '2026-08-09T00:00:00+00:00'


class TestAnchorTopicsOptOut:
    """`anchor_topics=False` is the escape hatch for CANDIDATE-SET consumers.

    The pin PROMOTES rather than adds — the window stays exactly ``limit``
    long — so every pin evicts the lowest-ranked genuine hit. That trade is
    right for an agent-facing read and WRONG for a machine consumer that reads
    the window as a candidate set and post-filters or thresholds it. Those
    consumers (the procedural_knowledge near-duplicate WRITE guard, the recon
    idempotency check, the Stage-2 marker sweep) opt out here; the tests that
    they REALLY pass the flag live next to each caller's own suite, while the
    hazard itself is proven below.
    """

    @pytest.mark.asyncio
    async def test_opt_out_suppresses_the_lookup_entirely(self, service):
        """Cheapest possible opt-out: no scroll round-trip, not even a filtered one."""
        _seed(service)

        results = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
            anchor_topics=False,
        )

        assert injected_backends(service).mem0.scroll_by_metadata.await_count == 0
        assert [r.id for r in results] == [f'sibling-{n}' for n in range(1, 6)]
        assert not any(r.topic_anchored for r in results)

    @pytest.mark.asyncio
    async def test_default_is_on_so_a_forgetful_caller_gets_todays_behaviour(self, service):
        """The flag is an OPT-OUT, never an opt-in.

        A future machine consumer that forgets it degrades to the
        already-shipped anchored behaviour, not to a silent correctness bug in
        the other direction (an agent seam quietly losing its canonical).
        """
        _seed(service)

        results = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )

        assert results[0].id == CANONICAL_ID

    @pytest.mark.asyncio
    async def test_opt_out_preserves_the_rank_five_hit_the_pin_would_evict(self, service):
        """THE HAZARD, stated concretely at the near-dup guard's limit=5.

        The guard qualifies a candidate on ``metadata['store_score'] >=
        threshold``, and a pinned canonical deliberately carries NO
        ``store_score`` (``tests/test_topic_anchor.py::TestTopicPinScoreContract``) — so a pin is a candidate
        slot spent on a record the guard can never qualify. With the pin on,
        the rank-5 sibling — which here IS the true near-duplicate — is pushed
        out of a 5-deep window and the guard would return None, landing the
        duplicate. Opting out keeps it.
        """
        _seed(service)

        anchored = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
        )
        opted_out = await service.search(
            query=_QUERY, project_id=_PROJECT_ID,
            categories=['procedural_knowledge'], stores=['mem0'], limit=5,
            anchor_topics=False,
        )

        # Both windows honour the limit contract; only their CONTENTS differ.
        assert len(anchored) == len(opted_out) == 5
        # The pin displaced the rank-5 sibling...
        assert 'sibling-5' not in {r.id for r in anchored}
        # ...and consumed a slot with a record carrying no comparable cosine.
        assert anchored[0].metadata.get('store_score') is None
        # The opt-out keeps every genuine candidate, all of them scored.
        assert [r.id for r in opted_out] == [f'sibling-{n}' for n in range(1, 6)]
        assert all(r.metadata.get('store_score') is not None for r in opted_out)
