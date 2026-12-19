"""Unit tests for server-side grouped reads (task 3129, leaf δ).

step-1 (RED) / step-2 (GREEN):
  ``build_grouped_document`` turns a canonical id into ONE grouped block —
  bounded amendment entries plus an EXACT sighting count — over the three
  landed Mem0 read primitives (``count_memories_by_metadata`` /
  ``get_memories_by_metadata`` / ``get_memory_by_id``).

This file also pins the CHILD-RECORD SCHEMA as a contract: an amendment or
sighting is an ordinary Mem0 entry with its own UUID whose ``metadata``
carries ``parent_id`` (canonical full-UUID) plus ``kind`` in
``{'amendment', 'sighting'}`` — both already members of the landed
``memory_metadata.KIND_REGISTRY`` (task 3195).  The representation is
strictly ADD-ONLY: no code path in this task edits a canonical's text.
"""

from __future__ import annotations

import copy
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_helpers import install_identity_mocks
from _injected_backends import injected_backends
from _mem0_record_shapes import mem0_record, raw_record

from fused_memory.backends.mem0_client import MEM0_MANAGED_METADATA_KEYS
from fused_memory.memory_metadata import (
    KIND_REGISTRY,
    validate_memory_metadata,
)
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.server.grouped_read import (
    AMENDMENT_KIND,
    AMENDMENT_LIST_CAP,
    CHILD_KINDS,
    CHILDREN_UNAVAILABLE_KEY,
    CONTESTED_METADATA_KEY,
    PARENT_ID_KEY,
    PARENT_UNAVAILABLE_KEY,
    PARENT_UNRESOLVED_KEY,
    SIGHTING_KIND,
    _suppress_child,
    amendment_text,
    build_grouped_document,
    child_parent_id,
    group_memory_document,
    group_search_results,
    is_contested_child,
)
from server.grouped_read_doubles import (
    AMEND_1,
    AMEND_2,
    CANONICAL_ID,
    PROJECT_ID,
    SIGHT_1,
    SIGHT_2,
    SIGHT_3,
    TOTAL_COUNT_KEY,
    child_row,
    child_search_hit,
    parent_record,
    search_hit,
    stub_service,
    two_amendments_three_sightings,
)

#: Where a search entry carries what only a store's RANKING stamps: a key path
#: from the entry down.  A promoted parent was never ranked, so these are the
#: only fields it may differ from the same record reached as a direct hit.
_RANKING_DERIVED_PATHS = (
    ('relevance_score',),
    ('metadata', 'store_rank'),
    ('metadata', 'store_score'),
)


def _without_ranking(entry: dict) -> dict:
    unranked = copy.deepcopy(entry)
    for *parents, leaf in _RANKING_DERIVED_PATHS:
        node = unranked
        for key in parents:
            node = node[key]
        node.pop(leaf, None)
    return unranked


class TestBuildGroupedDocument:
    """The leaf's headline signal: one canonical → one grouped block."""

    @pytest.mark.asyncio
    async def test_two_amendments_and_three_sightings_collapse_to_one_block(self):
        """2 amendment + 3 sighting children → 2 digests and sighting_count == 3."""
        service = stub_service(two_amendments_three_sightings())

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None, (
            'A canonical WITH children must produce a grouped block, got None. '
            'RED: build_grouped_document does not exist / returns nothing yet.'
        )
        assert len(block['amendments']) == 2, (
            f"Expected exactly 2 amendment digests, got {block.get('amendments')!r}"
        )
        assert block['sighting_count'] == 3, (
            f"Expected sighting_count == 3 (the EXACT count API), got {block!r}"
        )
        # Sightings are counted, never listed — a sighting body carries no
        # information a count does not, and listing them would reintroduce the
        # unbounded fan-out the digest cap exists to bound.
        digest_ids = {d['id'] for d in block['amendments']}
        assert digest_ids == {AMEND_1, AMEND_2}, (
            f'Digest list must contain the AMENDMENT children only, got {digest_ids!r}'
        )

    @pytest.mark.asyncio
    async def test_amendment_entry_shape(self):
        """Each amendment entry carries id / content / created_at / kind, and no digest."""
        service = stub_service(two_amendments_three_sightings())

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        for entry in block['amendments']:
            assert set(entry) == {'id', 'content', 'created_at', 'kind'}, (
                f'Amendment entry must carry id/content/created_at/kind, got {entry!r}'
            )
            assert entry['kind'] == AMENDMENT_KIND, (
                f"Amendment entry kind must be {AMENDMENT_KIND!r}, got {entry!r}"
            )
        first = block['amendments'][0]
        assert first['id'] == AMEND_1
        assert first['content'] == 'first correction', (
            f"A short body must pass through VERBATIM, got {first['content']!r}"
        )
        assert first['created_at'] == '2026-08-01T00:00:00+00:00'

    @pytest.mark.asyncio
    async def test_amendment_entry_ordering_is_deterministic(self):
        """Amendment entries sort by (created_at, id) so two runs over one corpus agree."""
        older = '2026-08-01T00:00:00+00:00'
        newer = '2026-08-09T00:00:00+00:00'
        # Deliberately scrolled out of order, and with a created_at TIE broken by id.
        service = stub_service([
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'b', newer),
            child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a', newer),
            child_row('00000000-0000-4000-8000-000000000001', CANONICAL_ID, AMENDMENT_KIND, 'c', older),
        ])

        first = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)
        second = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert first is not None and second is not None
        order = [d['id'] for d in first['amendments']]
        assert order == [
            '00000000-0000-4000-8000-000000000001',  # oldest created_at first
            AMEND_1,  # created_at tie → lower id first
            AMEND_2,
        ], f'Amendment entries must sort by (created_at, id), got {order!r}'
        assert order == [d['id'] for d in second['amendments']], (
            'Two runs over the same corpus must produce the same amendment order'
        )

    @pytest.mark.asyncio
    async def test_missing_created_at_does_not_crash_ordering(self):
        """A child with created_at None still sorts deterministically (empty-string key)."""
        service = stub_service([
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'b', '2026-08-02T00:00:00+00:00'),
            child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a', None),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert [d['id'] for d in block['amendments']] == [AMEND_1, AMEND_2], (
            'A None created_at must sort as the empty string, not raise a '
            'TypeError comparing None to str'
        )

    @pytest.mark.asyncio
    async def test_children_of_no_listed_kind_still_yield_an_empty_block(self):
        """A non-zero total is children that EXIST, whatever kind they are."""
        service = stub_service([], counts={TOTAL_COUNT_KEY: 2})

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block == {'amendments': [], 'amendment_count': 0, 'sighting_count': 0}, (
            'A parent that demonstrably has children must not read as childless '
            f'(None) just because none is an amendment or a sighting, got {block!r}'
        )


class TestGroupSearchResults:
    """List-level collapse: children fold into their parent's grouped hit."""

    @pytest.mark.asyncio
    async def test_child_is_dropped_when_its_parent_is_also_a_hit(self):
        """esc-5541: an untagged child must not outrank the canonical it amends."""
        service = stub_service(two_amendments_three_sightings())
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'}),
            child_search_hit(AMEND_1, 0.8),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 1, (
            f'The child must fold into its parent, leaving ONE hit, got {grouped!r}. '
            'RED: group_search_results does not exist yet.'
        )
        assert grouped[0]['id'] == CANONICAL_ID
        assert grouped[0]['grouped']['sighting_count'] == 3
        assert len(grouped[0]['grouped']['amendments']) == 2

    @pytest.mark.asyncio
    async def test_child_only_match_resolves_upward_to_the_parent(self):
        """D6: a child's content is never unreachable — the group takes its rank."""
        service = stub_service(
            two_amendments_three_sightings(),
            parents={CANONICAL_ID: parent_record()},
        )
        hits = [child_search_hit(AMEND_1, 0.77)]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 1, f'Expected the parent to take the hit slot, got {grouped!r}'
        promoted = grouped[0]
        assert promoted['id'] == CANONICAL_ID, (
            f'A child-only match must resolve UPWARD to its parent, got {promoted!r}'
        )
        assert promoted['content'] == 'the canonical claim', (
            'The promoted hit must carry the PARENT\'s content, not the child\'s'
        )
        assert promoted['grouped']['sighting_count'] == 3
        assert promoted['relevance_score'] == pytest.approx(0.77), (
            'The promoted parent occupies the CHILD\'s rank position and score'
        )
        service.get_memory_by_id.assert_awaited_once_with(
            project_id=PROJECT_ID, memory_id=CANONICAL_ID
        )

    @pytest.mark.asyncio
    async def test_parent_reached_twice_is_emitted_once_with_the_higher_score(self):
        """Direct hit + upward resolution must not double-list the same parent."""
        service = stub_service(
            two_amendments_three_sightings(),
            parents={CANONICAL_ID: parent_record()},
        )
        hits = [
            child_search_hit(AMEND_1, 0.95),
            search_hit(CANONICAL_ID, 'the canonical claim', 0.4, metadata={'kind': 'canonical'}),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 1, f'The parent must be emitted EXACTLY once, got {grouped!r}'
        assert grouped[0]['id'] == CANONICAL_ID
        assert grouped[0]['relevance_score'] == pytest.approx(0.95), (
            'Dedup must keep the HIGHER relevance_score of the two routes, got '
            f"{grouped[0]['relevance_score']}"
        )

    @pytest.mark.asyncio
    async def test_surviving_order_is_preserved_and_the_list_never_grows(self):
        """Relative rank order survives; grouping only ever shortens the list."""
        service = stub_service(two_amendments_three_sightings())
        hits = [
            search_hit('55555555-5555-4555-8555-555555555551', 'unrelated a', 0.99),
            child_search_hit(AMEND_1, 0.85),
            search_hit(CANONICAL_ID, 'the canonical claim', 0.8, metadata={'kind': 'canonical'}),
            search_hit('55555555-5555-4555-8555-555555555552', 'unrelated b', 0.7),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) <= len(hits), 'Grouping must never GROW the result list'
        assert [r['id'] for r in grouped] == [
            '55555555-5555-4555-8555-555555555551',
            CANONICAL_ID,
            '55555555-5555-4555-8555-555555555552',
        ], (
            'Survivors must keep their relative order, with the group occupying the '
            f'best rank any of its members held, got {[r["id"] for r in grouped]!r}'
        )

    @pytest.mark.asyncio
    async def test_grouping_is_keyed_strictly_on_parent_id_not_topic(self):
        """D5: a shared `topic` is NOT a grouping key — only parent_id is."""
        service = stub_service([])
        peer_a = '66666666-6666-4666-8666-666666666661'
        peer_b = '66666666-6666-4666-8666-666666666662'
        hits = [
            search_hit(peer_a, 'first note', 0.9, metadata={'topic': 'merge-lane'}),
            search_hit(peer_b, 'second note', 0.8, metadata={'topic': 'merge-lane'}),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert [r['id'] for r in grouped] == [peer_a, peer_b], (
            'Two entries sharing only a topic are independent peers and must both '
            f'survive as top-level hits, got {grouped!r}'
        )
        assert service.get_memory_by_id.await_count == 0, (
            'A topic is not a parent pointer — no upward resolution may be attempted'
        )

    @pytest.mark.asyncio
    async def test_result_dicts_keep_the_model_dump_shape(self):
        """Grouped output is model_dump()-shaped, so the wire contract is unchanged."""
        service = stub_service([])
        hit = search_hit('77777777-7777-4777-8777-777777777771', 'plain', 0.5)

        grouped = await group_search_results(service, PROJECT_ID, [hit])

        assert grouped[0] == hit.model_dump(), (
            'A childless, non-child result must dump EXACTLY as today — no grouped '
            f'key, no reshaping, got {grouped[0]!r}'
        )

    @pytest.mark.asyncio
    async def test_graphiti_results_cost_no_child_probe(self):
        """Only Mem0 points can be parents, so a graph edge is never probed.

        ``parent_id`` liveness resolves through ``Mem0Backend.get_point_by_id``
        (memory_service's write seam, task 3197), so a Graphiti edge uuid can
        never be a live parent — probing one would be a guaranteed-zero Qdrant
        count per graph hit on every search.
        """
        service = stub_service([])
        hits = [
            search_hit(
                '88888888-8888-4888-8888-888888888881',
                'an edge fact',
                0.9,
                source_store=SourceStore.graphiti,
            )
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 1
        assert 'grouped' not in grouped[0]
        assert service.count_memories_by_metadata.await_count == 0, (
            'A Graphiti-sourced hit must issue no child count at all, got '
            f'{service.count_memories_by_metadata.await_args_list!r}'
        )


class TestNeverSuppressCarveOuts:
    """Three cases where a child must survive as a top-level hit regardless."""

    @pytest.mark.asyncio
    async def test_contested_child_stays_top_level_beside_its_parent(self):
        """esc-5712: a correction must not be demoted to a digest under what it contests."""
        service = stub_service([
            child_row(
                AMEND_1,
                CANONICAL_ID,
                AMENDMENT_KIND,
                'this claim is WRONG',
                '2026-08-01T00:00:00+00:00',
                **{CONTESTED_METADATA_KEY: True},
            ),
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'a routine addendum', '2026-08-02T00:00:00+00:00'),
        ])
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'}),
            child_search_hit(AMEND_1, 0.8, AMENDMENT_KIND, **{CONTESTED_METADATA_KEY: True}),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert [r['id'] for r in grouped] == [CANONICAL_ID, AMEND_1], (
            'A CONTESTED child must survive as a top-level hit in its own right '
            f'even when its parent is present, got {[r["id"] for r in grouped]!r}. '
            'RED: the contested carve-out does not exist yet.'
        )
        assert grouped[1]['content'] == 'a correction'

    @pytest.mark.asyncio
    async def test_contested_child_is_also_marked_in_the_parents_amendment_list(self):
        """Surfacing it in BOTH places is strictly more informative than either."""
        service = stub_service([
            child_row(
                AMEND_1,
                CANONICAL_ID,
                AMENDMENT_KIND,
                'this claim is WRONG',
                '2026-08-01T00:00:00+00:00',
                **{CONTESTED_METADATA_KEY: True},
            ),
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'a routine addendum', '2026-08-02T00:00:00+00:00'),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        by_id = {d['id']: d for d in block['amendments']}
        assert by_id[AMEND_1].get('contested') is True, (
            f'The contested amendment must be marked in the amendment list, got {by_id[AMEND_1]!r}'
        )
        assert 'contested' not in by_id[AMEND_2], (
            "An ordinary amendment entry must OMIT the contested key entirely, "
            f'got {by_id[AMEND_2]!r}'
        )

    @pytest.mark.asyncio
    async def test_child_with_an_unresolvable_parent_survives_and_is_marked(self):
        """A dangling parent pointer must never make a child's content vanish."""
        # parents={} → get_memory_by_id returns None: a dead/dangling pointer.
        service = stub_service([], parents={})
        hits = [child_search_hit(AMEND_1, 0.8)]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 1, (
            f'A child whose parent does not resolve must NOT be dropped, got {grouped!r}'
        )
        assert grouped[0]['id'] == AMEND_1
        assert grouped[0]['content'] == 'a correction', (
            'The surviving child keeps its OWN content'
        )
        assert grouped[0].get('parent_unresolved') is True, (
            'The survivor must carry an explicit dangling-pointer marker rather '
            f'than silently looking like an ordinary hit, got {grouped[0]!r}'
        )

    @pytest.mark.asyncio
    async def test_child_whose_parent_lookup_failed_is_unavailable_not_unresolved(self):
        """Not knowing whether the parent exists is not a dangling pointer."""
        service = stub_service([], parent_errors={CANONICAL_ID: TimeoutError('qdrant timed out')})
        hits = [child_search_hit(AMEND_1, 0.8)]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert [r['id'] for r in grouped] == [AMEND_1], (
            f'A child whose parent lookup FAILED must survive as the only entry, got {grouped!r}'
        )
        entry = grouped[0]
        assert entry['content'] == 'a correction', 'The surviving child keeps its OWN content'
        assert entry[PARENT_UNAVAILABLE_KEY] is True, (
            f'A FAILED parent lookup must be its own marker, got {entry!r}'
        )
        assert entry['error_type'] == 'TimeoutError'
        assert PARENT_UNRESOLVED_KEY not in entry, (
            'A lookup that failed must NOT be reported as a confirmed miss — that '
            f'would fabricate a dangling-pointer fault, got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_resolvable_parent_does_not_stamp_parent_unresolved(self):
        """Fault-only loudness: the marker appears only on the fault path."""
        service = stub_service(
            two_amendments_three_sightings(),
            parents={CANONICAL_ID: parent_record()},
        )

        grouped = await group_search_results(service, PROJECT_ID, [child_search_hit(AMEND_1, 0.8)])

        assert 'parent_unresolved' not in grouped[0], (
            f'A resolvable parent must produce no marker, got {grouped[0]!r}'
        )

    @pytest.mark.asyncio
    async def test_failed_grouping_suppresses_nothing(self):
        """We never learned what that parent's children are — so we drop none of them."""
        service = stub_service(
            two_amendments_three_sightings(),
            count_errors={TOTAL_COUNT_KEY: TimeoutError('qdrant count timed out')},
        )
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'}),
            child_search_hit(AMEND_1, 0.8),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert [r['id'] for r in grouped] == [CANONICAL_ID, AMEND_1], (
            'A parent whose grouping FAILED must suppress nothing — suppressing on '
            'the strength of a grouping we never actually read would hide a child '
            f'behind a backend timeout, got {[r["id"] for r in grouped]!r}'
        )
        assert grouped[0]['grouped'] == {
            'children_unavailable': True,
            'error_type': 'TimeoutError',
        }, f'The parent must still carry the loud fault marker, got {grouped[0]!r}'

    # ---- fourth carve-out: NOT REPRESENTED -------------------------------
    #
    # ``_suppress_child`` claimed suppression happened "only when the child is
    # genuinely REPRESENTED by its parent's grouped document" but never checked
    # it.  These pin the claim as an ENFORCED precondition, behind the pinning
    # that makes it true on the normal path: a future edit to either mechanism
    # then degrades to keeping a child as a VISIBLE DUPLICATE rather than to
    # silently losing it as an invisible retrieval regression.

    @staticmethod
    def _resolvable_parent() -> MemoryResult:
        return search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'})

    @staticmethod
    def _block(**overrides) -> dict:
        block = {'amendments': [], 'amendment_count': 0, 'sighting_count': 0}
        block.update(overrides)
        return block

    def test_child_listed_as_an_amendment_is_represented(self):
        """The in-cap amendment case: present in `amendments` → suppressible."""
        block = self._block(
            amendments=[{'id': AMEND_1, 'content': 'a correction'}], amendment_count=1
        )

        assert _suppress_child(AMEND_1, {}, self._resolvable_parent(), block) is True

    def test_child_absent_from_the_block_is_never_suppressed(self):
        """The truncated-list case: a cap-sized sample listing only OTHER ids."""
        block = self._block(
            amendments=[{'id': AMEND_1, 'content': 'a correction'}],
            amendment_count=50,
            truncated=True,
        )

        assert _suppress_child(AMEND_2, {}, self._resolvable_parent(), block) is False, (
            'A child the block does not list must NOT be suppressed — dropping it '
            'would erase its text from the response entirely. '
            'RED: _suppress_child does not check representation yet.'
        )

    def test_a_pinned_child_counts_as_represented(self):
        """`matched_children` is representation too — that is what pinning buys."""
        block = self._block(
            matched_children=[{'id': SIGHT_1, 'content': 'seen again', 'matched': True}],
            sighting_count=4,
        )

        assert _suppress_child(SIGHT_1, {}, self._resolvable_parent(), block) is True
        assert _suppress_child(SIGHT_2, {}, self._resolvable_parent(), block) is False, (
            'A matched_children list naming only OTHER ids represents nothing '
            'about this child'
        )

    def test_block_carrying_neither_key_represents_nothing(self):
        """A block with no `amendments` and no `matched_children` suppresses nothing."""
        block = {'amendment_count': 0, 'sighting_count': 3}

        assert _suppress_child(SIGHT_1, {}, self._resolvable_parent(), block) is False

    def test_unusable_child_id_is_never_suppressed(self):
        """Neither pinnable nor verifiable → keep it, visibly."""
        block = self._block(
            amendments=[{'id': AMEND_1, 'content': 'a correction'}], amendment_count=1
        )

        for bad_id in ('', None, 123, {'id': AMEND_1}):
            assert _suppress_child(bad_id, {}, self._resolvable_parent(), block) is False, (
                f'A child whose id is {bad_id!r} cannot be pinned into the block nor '
                'checked against it, so it must survive rather than vanish'
            )

    def test_each_existing_carve_out_wins_over_a_representing_block(self):
        """Each of the three carve-outs returns False even when the block lists the child."""
        represented = self._block(
            amendments=[{'id': AMEND_1, 'content': 'a correction'}], amendment_count=1
        )

        assert _suppress_child(AMEND_1, {}, None, represented) is False, (
            'UNRESOLVABLE PARENT still wins even over a block that represents the child'
        )
        assert (
            _suppress_child(
                AMEND_1,
                {CONTESTED_METADATA_KEY: True},
                self._resolvable_parent(),
                represented,
            )
            is False
        ), 'CONTESTED still wins even over a block that represents the child'
        assert (
            _suppress_child(
                AMEND_1,
                {},
                self._resolvable_parent(),
                {CHILDREN_UNAVAILABLE_KEY: True, 'error_type': 'TimeoutError'},
            )
            is False
        ), 'A failed grouping still suppresses nothing'

    @pytest.mark.asyncio
    async def test_unpinnable_child_survives_as_a_top_level_hit(self):
        """End-to-end: the precondition keeps it visible instead of losing it."""
        service = stub_service(two_amendments_three_sightings())
        # An empty id defeats pinning (nothing to key the entry on) AND
        # verification — the child must therefore stay a hit in its own right.
        unpinnable = search_hit(
            '',
            'an unkeyed correction',
            0.8,
            metadata={'parent_id': CANONICAL_ID, 'kind': AMENDMENT_KIND},
        )
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'}),
            unpinnable,
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 2, (
            'A child that can be neither pinned nor verified must survive as a '
            f'TOP-LEVEL hit rather than vanishing, got {grouped!r}'
        )
        assert grouped[1]['content'] == 'an unkeyed correction'
        block = grouped[0]['grouped']
        assert not block.get('matched_children'), (
            f'An unkeyed child cannot be pinned, so nothing may be invented, got {block!r}'
        )


#: A matched child body deliberately LONGER than ``_LISTED_TEXT_CHARS``, so "the
#: pinned entry carries the FULL text" cannot pass by accident on a short body.
_MATCHED_TEXT = 'THE MATCHED TEXT — ' + ('the correction body says otherwise. ' * 20)

#: The same, for a match that lands INSIDE the list cap — distinct text so a
#: byte-for-byte comparison cannot be satisfied by the other child's body.
_IN_CAP_TEXT = 'THE IN-CAP MATCHED TEXT — ' + ('the in-cap correction runs long. ' * 20)

#: An ``amendment_text_chars`` shorter than both bodies above, so a listed entry
#: is cut while a matched one must still carry its FULL body.
_LISTED_TEXT_CHARS = 100


class TestSuppressionRequiresRepresentation:
    """A child is suppressed ONLY when its parent's block demonstrably represents it.

    Two live paths break the "represented" claim, and in BOTH the matched text
    and the matched id vanished from the response entirely — the
    "retrieval-regression branch of Option B" the PRD closes by decision:

    (a) TRUNCATED AMENDMENT LIST — the backend caps the scroll BEFORE this
        module sorts, so which cap-sized sample comes back is arbitrary and a
        matched amendment beyond the cap simply is not in ``amendments``;
    (b) SIGHTING-ONLY MATCH — ``build_grouped_document`` scrolls
        ``kind='amendment'`` only, so a matched sighting can never be listed;
    (c) IN-CAP MATCH WITH A LONG BODY — the child IS listed, but a listed
        entry's text is cut at ``amendment_text_chars``, so "it is in the
        list" still hands back less text than the ungrouped response carried.

    The fix keeps BOTH goals: the canonical still absorbs its children
    (esc-5541 stays closed) AND the matched text stays reachable (D6), by
    carrying the swallowed child's full body — from the hit already in hand, at
    zero extra backend reads — in a ``matched_children`` pin (a, b) or as the
    existing amendment entry's ``content`` in place of its cut text (c).
    """

    _FANOUT = 50
    _MATCHED_INDEX = 30  # beyond AMENDMENT_LIST_CAP: excluded from the scroll
    _IN_CAP_INDEX = 2  # inside the cap: listed, but with its text CUT

    @classmethod
    def _body(cls, index: int) -> str:
        if index == cls._MATCHED_INDEX:
            return _MATCHED_TEXT
        if index == cls._IN_CAP_INDEX:
            return _IN_CAP_TEXT
        return f'correction {index}'

    @classmethod
    def _fifty_amendments(cls) -> list[dict]:
        return [
            child_row(
                cls._amendment_id(index),
                CANONICAL_ID,
                AMENDMENT_KIND,
                cls._body(index),
                f'2026-08-01T00:00:{index:02d}+00:00',
            )
            for index in range(cls._FANOUT)
        ]

    @staticmethod
    def _amendment_id(index: int) -> str:
        return f'44444444-4444-4444-8444-{index:012d}'

    @classmethod
    def _matched_amendment_id(cls) -> str:
        return cls._amendment_id(cls._MATCHED_INDEX)

    @staticmethod
    def _canonical_hit(score: float = 0.9) -> MemoryResult:
        return search_hit(CANONICAL_ID, 'the canonical claim', score, metadata={'kind': 'canonical'})

    @staticmethod
    def _matched_hit(
        memory_id: str,
        kind: str,
        score: float,
        created_at: str,
        text: str = _MATCHED_TEXT,
    ) -> MemoryResult:
        return search_hit(
            memory_id,
            text,
            score,
            metadata={'parent_id': CANONICAL_ID, 'kind': kind},
            created_at=created_at,
        )

    @pytest.mark.asyncio
    async def test_matched_amendment_beyond_the_cap_is_swallowed_but_pinned(self):
        """(a) The cap-sized digest sample excludes the match — pin it, don't lose it."""
        service = stub_service(self._fifty_amendments())
        matched_id = self._matched_amendment_id()
        hits = [
            self._canonical_hit(0.9),
            self._matched_hit(matched_id, AMENDMENT_KIND, 0.8, '2026-08-01T00:00:30+00:00'),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        # (i) The collapse STILL happens — esc-5541 stays closed.
        assert [r['id'] for r in grouped] == [CANONICAL_ID], (
            'The canonical must still absorb its child and be emitted exactly '
            f'once, got {[r["id"] for r in grouped]!r}'
        )
        block = grouped[0]['grouped']
        assert matched_id not in {d['id'] for d in block['amendments']}, (
            'PRECONDITION: this test is only meaningful while the matched '
            'amendment is beyond the digest cap and therefore absent from the '
            f'sample the backend returned, got {block["amendments"]!r}'
        )
        # (ii) ...and the swallowed child is genuinely REPRESENTED.
        pinned = {e['id']: e for e in block.get('matched_children', [])}
        assert matched_id in pinned, (
            'A child suppressed into its parent must appear in the block that '
            f'replaced it, got matched_children={block.get("matched_children")!r}. '
            'RED: nothing pins the swallowed child yet, so its id AND its text '
            'vanish from the response entirely.'
        )
        entry = pinned[matched_id]
        assert entry['content'] == _MATCHED_TEXT, (
            'The pinned entry must carry the child FULL body: that text was in '
            'the response BEFORE grouping, so truncating it would itself be the '
            f'retrieval regression, got {entry!r}'
        )
        assert entry['kind'] == AMENDMENT_KIND
        assert entry['matched'] is True
        assert entry['created_at'] == '2026-08-01T00:00:30+00:00'

    @pytest.mark.asyncio
    async def test_pinning_an_amendment_does_not_corrupt_the_counts(self):
        """The exact-count API still owns amendment_count / sighting_count / truncated."""
        service = stub_service(
            self._fifty_amendments()
            + [child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-02T00:00:00+00:00')]
        )
        hits = [
            self._canonical_hit(0.9),
            self._matched_hit(
                self._matched_amendment_id(), AMENDMENT_KIND, 0.8, '2026-08-01T00:00:30+00:00'
            ),
        ]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        assert block['amendment_count'] == self._FANOUT, (
            'amendment_count must stay the EXACT count API value, not len(digests) '
            f'and not len(digests) + pins, got {block!r}'
        )
        assert len(block['amendments']) == AMENDMENT_LIST_CAP, (
            f'Pinning must not widen the bounded digest list, got {block["amendments"]!r}'
        )
        assert block.get('truncated') is True, (
            'truncated must still reflect count-vs-digests — a pin is not a digest, '
            f'got {block!r}'
        )
        assert block['sighting_count'] == 1, (
            f'The exact sighting count is unaffected by amendment pinning, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_matched_sighting_is_pinned_though_the_scroll_is_amendment_only(self):
        """(b) A sighting can NEVER appear in an amendment-only digest scroll."""
        sightings = [SIGHT_1, SIGHT_2, SIGHT_3, '33333333-3333-4333-8333-333333333334']
        service = stub_service(
            [child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a routine addendum', '2026-08-01T00:00:00+00:00')]
            + [
                child_row(sight_id, CANONICAL_ID, SIGHTING_KIND, 'seen again', f'2026-08-0{n + 2}T00:00:00+00:00')
                for n, sight_id in enumerate(sightings)
            ]
        )
        hits = [
            self._canonical_hit(0.9),
            self._matched_hit(SIGHT_2, SIGHTING_KIND, 0.8, '2026-08-03T00:00:00+00:00'),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert [r['id'] for r in grouped] == [CANONICAL_ID], (
            f'The collapse must still happen for a sighting, got {[r["id"] for r in grouped]!r}'
        )
        block = grouped[0]['grouped']
        assert SIGHT_2 not in {d['id'] for d in block['amendments']}, (
            'PRECONDITION: the digest scroll filters kind=amendment, so a sighting '
            f'is structurally unlistable there, got {block["amendments"]!r}'
        )
        pinned = {e['id']: e for e in block.get('matched_children', [])}
        assert SIGHT_2 in pinned, (
            'A matched SIGHTING is swallowed with nothing to represent it — it must '
            f'be pinned, got matched_children={block.get("matched_children")!r}'
        )
        assert pinned[SIGHT_2]['content'] == _MATCHED_TEXT
        assert pinned[SIGHT_2]['kind'] == SIGHTING_KIND, (
            'A sighting must be recorded AS a sighting, never misfiled as an '
            f'amendment, got {pinned[SIGHT_2]!r}'
        )
        assert pinned[SIGHT_2]['matched'] is True
        assert block['amendment_count'] == 1, (
            f'A pinned sighting must never inflate amendment_count, got {block!r}'
        )
        assert block['sighting_count'] == len(sightings), (
            f'sighting_count stays the exact count API value, got {block!r}'
        )
        assert 'truncated' not in block, (
            'The single amendment listed completely — pinning a sighting must not '
            f'invent a truncation marker, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_in_cap_matched_amendment_is_marked_in_place_not_duplicated(self):
        """Already in `amendments` → mark it there; do not copy it into matched_children."""
        service = stub_service(two_amendments_three_sightings())
        hits = [self._canonical_hit(0.9), child_search_hit(AMEND_1, 0.8)]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        by_id = {d['id']: d for d in block['amendments']}
        assert by_id[AMEND_1].get('matched') is True, (
            'An in-cap matched amendment must be marked matched: True IN PLACE, '
            f'got {by_id[AMEND_1]!r}'
        )
        assert 'matched' not in by_id[AMEND_2], (
            'Fault/signal-only loudness: an unmatched digest omits the key entirely, '
            f'got {by_id[AMEND_2]!r}'
        )
        assert 'matched_children' not in block, (
            'A child already represented by a digest must NOT be duplicated into a '
            f'second list, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_in_cap_matched_amendment_carries_its_full_body_not_its_cut_text(self):
        """(c) The COMMON case: in-cap, matched, and longer than the text cap.

        Marking the entry ``matched`` and stopping there leaves only
        ``amendment_text_chars`` of a body the UNGROUPED response returned in
        full — the grouped result would carry strictly less text than the one
        it replaces, which is the retrieval regression itself.
        """
        service = stub_service([
            child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, _MATCHED_TEXT, '2026-08-01T00:00:00+00:00'),
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'second correction', '2026-08-02T00:00:00+00:00'),
        ])
        hits = [
            self._canonical_hit(0.9),
            self._matched_hit(AMEND_1, AMENDMENT_KIND, 0.8, '2026-08-01T00:00:00+00:00'),
        ]

        assert amendment_text(_MATCHED_TEXT, _LISTED_TEXT_CHARS) != _MATCHED_TEXT, (
            'PRECONDITION: this test is only meaningful while the matched body '
            'exceeds the text cap and would therefore be CUT in the list'
        )

        grouped = await group_search_results(
            service, PROJECT_ID, hits, amendment_text_chars=_LISTED_TEXT_CHARS,
        )

        assert [r['id'] for r in grouped] == [CANONICAL_ID], (
            f'The collapse must still happen, got {[r["id"] for r in grouped]!r}'
        )
        block = grouped[0]['grouped']
        entry = {d['id']: d for d in block['amendments']}[AMEND_1]
        assert entry['matched'] is True
        assert entry['content'] == _MATCHED_TEXT, (
            'A matched entry must carry the child FULL body, not its cut text: '
            'that text was in the response BEFORE grouping, so grouping must '
            f'not shorten it, got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_the_same_child_hit_twice_is_pinned_once(self):
        """Pinning dedups by id — a duplicated hit must not duplicate the entry."""
        service = stub_service(self._fifty_amendments())
        matched_id = self._matched_amendment_id()
        hits = [
            self._canonical_hit(0.9),
            self._matched_hit(matched_id, AMENDMENT_KIND, 0.8, '2026-08-01T00:00:30+00:00'),
            self._matched_hit(matched_id, AMENDMENT_KIND, 0.7, '2026-08-01T00:00:30+00:00'),
        ]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        assert [e['id'] for e in block['matched_children']] == [matched_id], (
            f'The same swallowed child must be pinned exactly once, got '
            f'{block["matched_children"]!r}'
        )

    @pytest.mark.asyncio
    async def test_grouping_moves_a_childs_body_but_never_shortens_it(self):
        """DIFFERENTIAL: the grouped response vs. the UNGROUPED hits it replaces.

        Deliberately NOT phrased as "every suppressed child is in the
        represented set": ``_suppress_child`` gates suppression on exactly that
        set, so such a property holds by construction and can never fail.  This
        instead captures the child bodies the ungrouped result carried and
        requires each to reappear BYTE-FOR-BYTE inside its parent's block —
        checked by id and content, never by re-deriving the production
        represented-id helper.

        It has teeth in both directions.  Remove the pinning pass and the
        out-of-cap amendment and the sighting stop being represented, so they
        survive as top-level hits and the esc-5541 collapse assertion goes red.
        Keep pinning but leave the in-cap match with its cut text and the
        byte-for-byte comparison goes red.

        All three children are uncontested, with a resolvable parent and a
        successful grouping, so every carve-out in :func:`_suppress_child` is
        inapplicable by construction — the canonical must absorb all of them.
        """
        matched_id = self._matched_amendment_id()
        in_cap_id = self._amendment_id(self._IN_CAP_INDEX)
        service = stub_service(
            self._fifty_amendments()
            + [
                child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-02T00:00:00+00:00'),
                child_row(SIGHT_2, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-03T00:00:00+00:00'),
            ]
        )
        hits = [
            self._canonical_hit(0.95),
            self._matched_hit(matched_id, AMENDMENT_KIND, 0.9, '2026-08-01T00:00:30+00:00'),
            self._matched_hit(SIGHT_2, SIGHTING_KIND, 0.85, '2026-08-03T00:00:00+00:00'),
            self._matched_hit(
                in_cap_id, AMENDMENT_KIND, 0.8, '2026-08-01T00:00:02+00:00', text=_IN_CAP_TEXT
            ),
        ]
        # The BEFORE picture: what a caller would have received ungrouped.
        ungrouped = {
            hit.id: hit.content for hit in hits if (hit.metadata or {}).get('parent_id')
        }
        assert set(ungrouped) == {matched_id, SIGHT_2, in_cap_id}, (
            f'PRECONDITION: three distinct child hits, got {sorted(ungrouped)!r}'
        )
        assert all(len(body) > _LISTED_TEXT_CHARS for body in ungrouped.values()), (
            'PRECONDITION: every child body must exceed the text cap, or a '
            f'truncating regression could pass unnoticed, got {ungrouped!r}'
        )

        grouped = await group_search_results(
            service, PROJECT_ID, hits, amendment_text_chars=_LISTED_TEXT_CHARS,
        )

        by_id = {r['id']: r for r in grouped}
        assert set(by_id) == {CANONICAL_ID}, (
            'esc-5541: no carve-out applies to any of these children, so the '
            f'canonical must absorb all three and stand alone, got {sorted(by_id)!r}'
        )
        block = by_id[CANONICAL_ID]['grouped']
        carried: dict[str, list] = {}
        for entry in list(block.get('amendments') or []) + list(
            block.get('matched_children') or []
        ):
            carried.setdefault(entry['id'], []).append(entry.get('content'))
        for child_id, body in ungrouped.items():
            assert body in carried.get(child_id, []), (
                f'{child_id} was folded into its parent, but the block that '
                'replaced it does not carry its body verbatim — grouping handed '
                f'back LESS text than the ungrouped response did. Ungrouped body '
                f'({len(body)} chars): {body!r}. Block entries for that id: '
                f'{carried.get(child_id)!r}'
            )


class TestIsContestedChild:
    """The single home of the contested predicate (leaf γ's one constant to stamp)."""

    def test_truthy_flag_is_contested(self):
        assert is_contested_child({CONTESTED_METADATA_KEY: True}) is True
        assert is_contested_child({CONTESTED_METADATA_KEY: 'yes'}) is True

    def test_absent_or_falsy_flag_is_not_contested(self):
        assert is_contested_child({}) is False
        assert is_contested_child({CONTESTED_METADATA_KEY: False}) is False
        assert is_contested_child({CONTESTED_METADATA_KEY: None}) is False
        assert is_contested_child(None) is False


class TestChildParentId:
    """The definition of 'is this Mem0 record a child' (D5)."""

    @pytest.mark.parametrize('kind', sorted(CHILD_KINDS))
    def test_a_child_kind_with_a_str_parent_returns_the_parent(self, kind):
        assert child_parent_id({'kind': kind, PARENT_ID_KEY: 'p1'}) == 'p1'

    _NOT_A_CHILD = [
        ('no metadata', None),
        ('empty metadata', {}),
        ('parent without kind', {PARENT_ID_KEY: 'p1'}),
        ('kind outside CHILD_KINDS', {'kind': 'note', PARENT_ID_KEY: 'p1'}),
        ('kind None', {'kind': None, PARENT_ID_KEY: 'p1'}),
        ('parent absent', {'kind': SIGHTING_KIND}),
        ('parent None', {'kind': SIGHTING_KIND, PARENT_ID_KEY: None}),
        ('parent empty', {'kind': SIGHTING_KIND, PARENT_ID_KEY: ''}),
        ('parent int', {'kind': SIGHTING_KIND, PARENT_ID_KEY: 7}),
        ('parent list', {'kind': AMENDMENT_KIND, PARENT_ID_KEY: ['p1']}),
    ]

    @pytest.mark.parametrize(
        ('label', 'meta'), _NOT_A_CHILD, ids=[label for label, _ in _NOT_A_CHILD]
    )
    def test_anything_else_is_not_a_child(self, label, meta):
        assert child_parent_id(meta) is None, label


class TestChildReadFaultContainment:
    """A backend fault must never be reported as "this canonical has no children".

    ``Mem0Backend`` deliberately PROPAGATES a Qdrant read-timeout as
    ``TimeoutError`` rather than collapsing it to a falsy value, precisely so
    a caller can tell "genuinely absent" from "backend failed".  Collapsing it
    here would resurrect the silent-orphan class task 3197 exists to close.
    """

    @pytest.mark.asyncio
    async def test_total_probe_timeout_is_not_reported_as_childless(self):
        """A faulted TOTAL probe must not return None — None means "no children"."""
        service = stub_service(
            two_amendments_three_sightings(),
            count_errors={TOTAL_COUNT_KEY: TimeoutError('qdrant count timed out')},
        )

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None, (
            'A faulted child read must NOT return None — that is the wire shape '
            'for "this canonical genuinely has no children". '
            'RED: the fault escapes or collapses to None.'
        )
        assert block == {'children_unavailable': True, 'error_type': 'TimeoutError'}, (
            f'Expected the explicit unavailability marker, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_sighting_count_timeout_does_not_emit_a_fabricated_zero(self):
        """A faulted sighting count must not silently become sighting_count: 0."""
        service = stub_service(
            two_amendments_three_sightings(),
            count_errors={SIGHTING_KIND: TimeoutError('qdrant count timed out')},
        )

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert block.get('sighting_count') != 0, (
            f'A faulted sighting count must never be reported as 0, got {block!r}'
        )
        assert 'sighting_count' not in block, (
            'A fault block must carry NO count at all rather than a partial one a '
            f'consumer could read as complete, got {block!r}'
        )
        assert block['children_unavailable'] is True
        assert block['error_type'] == 'TimeoutError'

    @pytest.mark.asyncio
    async def test_amendment_scroll_timeout_yields_the_unavailability_marker(self):
        """A faulted digest scroll is loud, and carries no partial digest list."""
        service = stub_service(
            two_amendments_three_sightings(),
            scroll_error=TimeoutError('qdrant scroll timed out'),
        )

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert block == {'children_unavailable': True, 'error_type': 'TimeoutError'}, (
            f'Expected the explicit unavailability marker, got {block!r}'
        )
        assert 'amendments' not in block, (
            'A fault block must not carry a partial digest list a consumer could '
            f'read as exhaustive, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_fault_does_not_propagate_out_of_the_read_path(self):
        """A grouping fault must not escape and break an otherwise-working read."""
        service = stub_service(
            two_amendments_three_sightings(),
            scroll_error=RuntimeError('qdrant exploded'),
        )

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block == {'children_unavailable': True, 'error_type': 'RuntimeError'}, (
            'Any backend exception — not just TimeoutError — must be contained '
            f'and NAMED by type, got {block!r}'
        )


class TestBoundedListingHonesty:
    """A bounded digest listing must never read as exhaustive.

    ``get_memories_by_metadata`` is a single un-cursored scroll with no in-band
    truncation flag, so deriving a count from ``len(rows)`` would silently
    under-report a wide fan-out — the same honesty task 3197's
    ``DescendantScan.truncated`` provides on the delete path.
    """

    @staticmethod
    def _wide_amendment_fanout(extra: int = 5) -> list[dict]:
        total = AMENDMENT_LIST_CAP + extra
        return [
            child_row(
                f'44444444-4444-4444-8444-{index:012d}',
                CANONICAL_ID,
                AMENDMENT_KIND,
                f'correction {index}',
                f'2026-08-01T00:00:{index:02d}+00:00',
            )
            for index in range(total)
        ] + [
            child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-01T00:00:00+00:00'),
            child_row(SIGHT_2, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-01T00:00:01+00:00'),
            child_row(SIGHT_3, CANONICAL_ID, SIGHTING_KIND, 'seen', '2026-08-01T00:00:02+00:00'),
        ]

    @pytest.mark.asyncio
    async def test_wide_fanout_is_capped_and_marked_truncated(self):
        """More amendments than the cap → capped list + truncated + EXACT count."""
        service = stub_service(self._wide_amendment_fanout(extra=5))

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert len(block['amendments']) == AMENDMENT_LIST_CAP, (
            f'The amendment list must be bounded by AMENDMENT_LIST_CAP '
            f"({AMENDMENT_LIST_CAP}), got {len(block['amendments'])}"
        )
        assert block.get('truncated') is True, (
            'A capped listing must carry truncated: True so it is never read as '
            f'exhaustive, got {block!r}. RED: no truncation marker yet.'
        )
        assert block['amendment_count'] == AMENDMENT_LIST_CAP + 5, (
            'amendment_count must be the EXACT count from the count API, not '
            f"len(digests) ({len(block['amendments'])}), got "
            f"{block['amendment_count']}"
        )

    @pytest.mark.asyncio
    async def test_sighting_count_stays_exact_when_amendments_truncate(self):
        """The sighting count is a count-API read and is unaffected by the cap."""
        service = stub_service(self._wide_amendment_fanout(extra=5))

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert block['sighting_count'] == 3, (
            f"sighting_count must stay exact under truncation, got {block!r}"
        )
        sighting_filters = {'parent_id': CANONICAL_ID, 'kind': SIGHTING_KIND}
        issued = [c.kwargs['filters'] for c in service.count_memories_by_metadata.await_args_list]
        assert sighting_filters in issued, (
            f'sighting_count must come from count_memories_by_metadata, got {issued!r}'
        )

    @pytest.mark.asyncio
    async def test_concurrent_write_between_reads_is_marked_truncated(self):
        """count > len(scroll) below the cap (a race) is truncation too."""
        # Two amendment rows on disk, but the exact count says seven — the shape
        # a write landing between the count and the scroll produces.
        service = stub_service(
            two_amendments_three_sightings(),
            counts={AMENDMENT_KIND: 7},
        )

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert len(block['amendments']) == 2
        assert block['amendment_count'] == 7, (
            f'The exact count must win over len(digests), got {block!r}'
        )
        assert block.get('truncated') is True, (
            'Any count > len(digests) — cap OR concurrent write — must be marked '
            f'truncated, got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_complete_listing_omits_the_truncated_key(self):
        """Fault-only loudness: a complete listing carries no truncated key at all."""
        service = stub_service(two_amendments_three_sightings())

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        assert 'truncated' not in block, (
            "'truncated' must be OMITTED (not False) when the listing is "
            f'complete, matching the search tool degraded-key convention, got {block!r}'
        )
        assert block['amendment_count'] == 2


class TestChildRecordSchema:
    """The add-only child-record representation, pinned as a contract."""

    def test_child_kinds_are_landed_kind_registry_members(self):
        """This leaf's child kinds are already KIND_REGISTRY members (task 3195)."""
        for kind in CHILD_KINDS:
            assert kind in KIND_REGISTRY, (
                f'{kind!r} must be a landed KIND_REGISTRY member — this leaf adds '
                'no vocabulary of its own.'
            )

    def test_child_record_metadata_validates(self):
        """A child is an ordinary entry: parent_id (full UUID) + a child kind."""
        for kind in sorted(CHILD_KINDS):
            meta = {'parent_id': CANONICAL_ID, 'kind': kind}
            violations = validate_memory_metadata(meta)
            fatal = [v for v in violations if v.fatal]
            assert not fatal, (
                f'A well-formed {kind!r} child record must produce NO fatal '
                f'metadata violation, got {fatal!r}'
            )

    def test_short_hex_parent_id_is_rejected_by_shape_check(self):
        """parent_id must be a canonical full-UUID — the shape check is the schema."""
        meta = {'parent_id': 'deadbeef', 'kind': AMENDMENT_KIND}
        violations = validate_memory_metadata(meta)
        codes = {v.code for v in violations if v.fatal}
        assert 'invalid_parent_id_shape' in codes, (
            f'A non-UUID parent_id must be a FATAL shape violation, got {violations!r}'
        )

    @pytest.mark.asyncio
    async def test_grouped_read_never_edits_a_canonical(self):
        """Add-only: the read path issues no write/update/delete against the service."""
        service = stub_service(two_amendments_three_sightings())

        await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        for write_attr in ('add_memory', 'update_memory', 'delete_memory', 'add_episode'):
            called = getattr(service, write_attr).await_count
            assert called == 0, (
                f'build_grouped_document must never call {write_attr} — this leaf is '
                f'strictly add-only on the read path, got {called} call(s)'
            )

    # (Deliberately no test that AMENDMENT_LIST_CAP is a positive int:
    # asserting a module's own private constant against itself exercises no
    # behaviour and no regression can break it.  Its real behaviour is pinned
    # by TestBoundedListingHonesty's test_wide_fanout_is_capped_and_marked_truncated;
    # the text cap's is pinned in test_grouped_read_amendment_text.py.)


class TestIdLessHitsNeverCollapse:
    """An EMPTY id is an id-LESS hit, not a shared identity.

    ``services/memory_reads.py::MemoryReads._search_mem0`` builds every hit with ``id=item.get('id',
    '')``, so ``''`` is reachable on the live path.  Keying entries on it would
    make two distinct id-less hits the same entry — silently dropping a result
    and its content, which is the very retrieval regression this module exists
    to prevent.
    """

    @pytest.mark.asyncio
    async def test_two_id_less_hits_both_survive_as_separate_entries(self):
        service = stub_service([])
        hits = [
            search_hit('', 'first orphan text', 0.9),
            search_hit('', 'second orphan text', 0.8),
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == 2, (
            'Two hits carrying id="" are two DIFFERENT results, not one — '
            f'collapsing them silently drops a body, got {grouped!r}'
        )
        assert [r['content'] for r in grouped] == ['first orphan text', 'second orphan text'], (
            f'Both bodies must survive, in rank order, got {grouped!r}'
        )

    @pytest.mark.asyncio
    async def test_an_id_less_hit_costs_no_child_probe(self):
        """`''` cannot be a parent id, so probing it is a guaranteed-zero count."""
        service = stub_service([])

        await group_search_results(service, PROJECT_ID, [search_hit('', 'orphan', 0.9)])

        assert service.count_memories_by_metadata.await_count == 0, (
            "An empty id must never enter the groupable set — {'parent_id': ''} "
            'can match nothing, so the count is pure waste. Got '
            f'{service.count_memories_by_metadata.await_args_list!r}'
        )


class TestPromotedParentMetadataShape:
    """One canonical, one wire shape apart from ranking — however it was reached.

    A direct search hit is built from mem0's processed search item, while
    ``get_memory_by_id`` returns the FULL raw Qdrant payload.  An
    upward-resolved parent must not therefore leak mem0-owned keys
    (``hash``/``user_id``/``role`` …) or duplicate the body inside
    ``metadata``.  It differs from the direct hit only in the fields a store's
    ranking stamps, because a promoted parent was never ranked.
    """

    _CUSTOM = {'category': 'observations_and_summaries', 'kind': 'canonical', 'topic': 'merge-lane'}

    #: The stored Qdrant payload both arms read back.
    _PAYLOAD = {
        'data': 'the canonical claim',
        'hash': 'deadbeef',
        'user_id': 'dark_factory',
        'agent_id': 'claude-task-7',
        'created_at': '2026-08-01T00:00:00+00:00',
        'updated_at': '2026-08-02T00:00:00+00:00',
        'task_id': '3137',
        **_CUSTOM,
    }

    _CHILD_PAYLOAD = {
        'data': 'a correction',
        'hash': 'cafef00d',
        'user_id': 'dark_factory',
        'created_at': '2026-08-03T00:00:00+00:00',
        'category': 'observations_and_summaries',
        'parent_id': CANONICAL_ID,
        'kind': AMENDMENT_KIND,
    }

    def _raw_record(self) -> dict:
        """A parent record as ``get_memory_by_id`` really returns it."""
        return raw_record(self._PAYLOAD, memory_id=CANONICAL_ID)

    @pytest.fixture
    def service(self, mock_config, build_memory_service):
        """A real MemoryService whose Mem0 search returns what each test stores."""
        svc = build_memory_service(mock_config, graphiti=MagicMock(), mem0=MagicMock())
        backends = injected_backends(svc)
        backends.graphiti.search = AsyncMock(return_value=[])
        backends.graphiti.search_nodes = AsyncMock(return_value=[])
        install_identity_mocks(backends.graphiti)
        backends.mem0.scroll_by_metadata = AsyncMock(return_value=[])
        return svc

    @staticmethod
    async def _searched(service, items: list[tuple[str, dict, float]]) -> list[MemoryResult]:
        """``MemoryService.search`` over mem0 search items built from stored payloads."""
        injected_backends(service).mem0.search = AsyncMock(return_value={'results': [
            {**mem0_record(payload, memory_id=memory_id), 'score': score}
            for memory_id, payload, score in items
        ]})
        return await service.search(query='the claim', project_id=PROJECT_ID, stores=['mem0'])

    @pytest.mark.asyncio
    async def test_promoted_parent_metadata_matches_the_direct_hit_shape(self, service):
        child_item = (AMEND_1, self._CHILD_PAYLOAD, 0.81)
        direct_hits = await self._searched(
            service, [(CANONICAL_ID, self._PAYLOAD, 0.83), child_item]
        )
        upward_hits = await self._searched(service, [child_item])

        direct = (
            await group_search_results(
                stub_service(two_amendments_three_sightings()), PROJECT_ID, direct_hits
            )
        )[0]
        promoted = (
            await group_search_results(
                stub_service(
                    two_amendments_three_sightings(), parents={CANONICAL_ID: self._raw_record()}
                ),
                PROJECT_ID,
                upward_hits,
            )
        )[0]

        assert (direct['id'], promoted['id']) == (CANONICAL_ID, CANONICAL_ID), (
            'PRECONDITION: both arms must end in the canonical, reached once directly '
            f'and once upward, got {direct["id"]!r} and {promoted["id"]!r}'
        )
        assert _without_ranking(promoted) == _without_ranking(direct), (
            'An upward-resolved parent must carry the SAME wire shape as the same '
            'stored record arriving as a direct hit, apart from ranking fields, got '
            f'{_without_ranking(promoted)!r} vs {_without_ranking(direct)!r}'
        )

    @pytest.mark.asyncio
    async def test_mem0_managed_keys_never_leak_to_the_wire(self):
        service = stub_service(
            two_amendments_three_sightings(), parents={CANONICAL_ID: self._raw_record()}
        )

        promoted = (
            await group_search_results(service, PROJECT_ID, [child_search_hit(AMEND_1, 0.77)])
        )[0]

        leaked = MEM0_MANAGED_METADATA_KEYS & set(promoted['metadata'])
        assert not leaked, (
            'mem0-owned payload keys are internal and must be stripped by '
            f'split_managed_metadata, got {sorted(leaked)!r} in {promoted["metadata"]!r}'
        )
        assert promoted['content'] == 'the canonical claim'
        assert 'data' not in promoted['metadata'], (
            'The body must not be duplicated inside metadata — that is response '
            f'size proportional to content length, got {promoted["metadata"]!r}'
        )
        assert promoted['created_at'] == '2026-08-01T00:00:00+00:00', (
            'created_at lands in the MANAGED half and must still be read back '
            f'from it, got {promoted!r}'
        )

    @pytest.mark.asyncio
    async def test_promoted_parent_carries_writer_task_and_scope(self):
        """The writer, task and scope come from the stored payload, ``_PAYLOAD``."""
        service = stub_service(
            two_amendments_three_sightings(), parents={CANONICAL_ID: self._raw_record()}
        )

        promoted = (
            await group_search_results(service, PROJECT_ID, [child_search_hit(AMEND_1, 0.77)])
        )[0]

        assert promoted['id'] == CANONICAL_ID
        assert (promoted['agent_id'], promoted['task_id'], promoted['project_id']) == (
            self._PAYLOAD['agent_id'], self._PAYLOAD['task_id'], self._PAYLOAD['user_id'],
        )


class TestPointIdParentIsVerified:
    """``grouped.parent.id`` must never be an unverified pointer.

    ``group_search_results`` already stamps ``parent_unresolved`` for a dangling
    ``parent_id``; the point-id surface must not silently report the same
    dangling pointer as a real parent.  ``build_grouped_document`` cannot tell
    the difference on its own — "parent exists but is childless" and "parent does
    not exist" are both ``None`` — so existence is probed explicitly.
    """

    @staticmethod
    def _child_record() -> dict:
        return {
            'id': AMEND_1,
            'content': 'a correction',
            'metadata': {'data': 'a correction', 'parent_id': CANONICAL_ID, 'kind': AMENDMENT_KIND},
        }

    @pytest.mark.asyncio
    async def test_dangling_parent_is_marked_unresolved(self):
        # No parents registered → get_memory_by_id misses on the pointer.
        service = stub_service(two_amendments_three_sightings())

        grouped = await group_memory_document(
            service, PROJECT_ID, AMEND_1, self._child_record()
        )

        assert grouped is not None
        assert grouped[PARENT_UNRESOLVED_KEY] is True, (
            'A parent_id that resolves to nothing must be reported as UNRESOLVED, '
            f'not handed back as a real parent, got {grouped!r}'
        )
        assert grouped['parent']['id'] == CANONICAL_ID, (
            'The pointer itself is still reported — marked, not hidden'
        )

    @pytest.mark.asyncio
    async def test_resolvable_parent_carries_no_marker(self):
        service = stub_service(
            two_amendments_three_sightings(), parents={CANONICAL_ID: parent_record()}
        )

        grouped = await group_memory_document(
            service, PROJECT_ID, AMEND_1, self._child_record()
        )

        assert grouped is not None
        assert PARENT_UNRESOLVED_KEY not in grouped, (
            f'Fault-only loudness: a live parent gets no marker, got {grouped!r}'
        )
        assert PARENT_UNAVAILABLE_KEY not in grouped
        assert grouped['parent']['sighting_count'] == 3, 'The group itself still comes through'

    @pytest.mark.asyncio
    async def test_failed_probe_is_unavailable_not_unresolved(self):
        """Not knowing is a different claim from knowing the parent is absent."""
        service = stub_service(
            two_amendments_three_sightings(), parents={CANONICAL_ID: parent_record()}
        )
        service.get_memory_by_id = AsyncMock(side_effect=TimeoutError('qdrant timed out'))

        grouped = await group_memory_document(
            service, PROJECT_ID, AMEND_1, self._child_record()
        )

        assert grouped is not None
        assert grouped[PARENT_UNAVAILABLE_KEY] is True, (
            f'A FAILED existence probe must be its own marker, got {grouped!r}'
        )
        assert grouped['error_type'] == 'TimeoutError'
        assert PARENT_UNRESOLVED_KEY not in grouped, (
            'A probe that failed must NOT be reported as a confirmed miss — that '
            f'would fabricate a dangling-pointer fault, got {grouped!r}'
        )

    @pytest.mark.asyncio
    async def test_a_canonical_read_costs_no_parent_probe(self):
        """The verification is on the CHILD branch only."""
        service = stub_service(two_amendments_three_sightings())
        record = {
            'id': CANONICAL_ID,
            'content': 'the canonical claim',
            'metadata': {'data': 'the canonical claim', 'kind': 'canonical'},
        }

        await group_memory_document(service, PROJECT_ID, CANONICAL_ID, record)

        assert service.get_memory_by_id.await_count == 0, (
            'A canonical has no parent pointer to verify, so the point-id surface '
            f'must issue no extra read, got {service.get_memory_by_id.await_args_list!r}'
        )


class TestAmendmentEntryCarriesOriginProjectTag:
    """task 4008: an amendment entry carries its child's ORIGIN-project tag.

    A nested amendment entry is agent-visible content: ``group_search_results`` hangs it
    inside a KEPT parent entry at ``entry['grouped']['amendments']``, and the
    orchestrator briefing renders that sub-object verbatim into a dispatched
    agent's ``# Context`` block.  The briefing's cross-project safeguard
    (``orchestrator/src/orchestrator/agents/memory_recall.py::filter_foreign_project_results``)
    reads a project tag off each entry's
    ``metadata`` — so an entry that carries no ``metadata`` at all cannot be
    classified, and the deliberate keep-untagged policy keeps every one of
    them.  Emitting the tag here is what gives that safeguard a key to read.

    The leak shape this addresses is the task-2273 CGL-eta rehome: a record
    PHYSICALLY IN this project's collection whose ``src_project`` names a
    different origin project.  A child living in another project's collection
    cannot appear at all — ``_read_grouped_document`` scopes every child read
    by ``project_id``.
    """

    @pytest.mark.asyncio
    async def test_foreign_tagged_child_entry_carries_its_origin_tag(self):
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a rehomed correction',
                '2026-08-01T00:00:00+00:00', src_project='reify',
            ),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        entry = block['amendments'][0]
        assert entry.get('metadata') == {'src_project': 'reify'}, (
            'An entry built from a child carrying src_project must carry that '
            'origin tag, or the briefing filter has no key to read on it — '
            f'got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_native_tagged_child_entry_carries_its_tag_too(self):
        """The native case is tagged POSITIVELY, not left to keep-untagged."""
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a local correction',
                '2026-08-01T00:00:00+00:00', project_id=PROJECT_ID,
            ),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        entry = block['amendments'][0]
        assert entry.get('metadata') == {'project_id': 'dark_factory'}, (
            'A natively-tagged child must be classifiable as NATIVE rather than '
            f'falling through to the keep-untagged default, got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_untagged_child_entry_emits_no_metadata_key_at_all(self):
        """Omit-when-absent, as ``contested`` and ``truncated`` already do.

        The overwhelmingly common corpus carries no origin tag, and an empty
        ``metadata: {}`` on every entry would be pure wire cost for a key
        that says nothing.
        """
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'an untagged correction',
                '2026-08-01T00:00:00+00:00',
            ),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        entry = block['amendments'][0]
        assert 'metadata' not in entry, (
            'An untagged child must emit NO metadata key — never an empty dict '
            f'— per the module\'s omit-when-absent convention, got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_the_projection_is_narrow_and_never_leaks_managed_keys(self):
        """Only the projected keys ride along — not the body, not mem0's own keys.

        No member of ``MEM0_MANAGED_METADATA_KEYS`` may appear in the emitted
        projection: mem0's ``user_id`` scoping key in particular must never be
        readable as an origin-project tag, or a native record could be
        false-positive dropped by a filter that mistook it for one.
        """
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a noisy rehomed correction',
                '2026-08-01T00:00:00+00:00',
                src_project='reify', hash='abc', user_id='dark_factory',
            ),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        emitted = block['amendments'][0].get('metadata')
        assert emitted == {'src_project': 'reify'}, (
            f'The projection must carry ONLY origin-project tags, got {emitted!r}'
        )
        for noise in ('data', 'hash', 'user_id', 'kind', 'parent_id'):
            assert noise not in emitted, (
                f'{noise!r} must not ride along in the origin-tag projection — '
                f'got {emitted!r}'
            )
        assert not (MEM0_MANAGED_METADATA_KEYS & set(emitted)), (
            "No mem0-managed key may be emitted as an origin tag (mem0's own "
            f'user_id scoping key most of all), got {emitted!r}'
        )

    @pytest.mark.asyncio
    async def test_the_pre_existing_entry_fields_are_untouched(self):
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a rehomed correction',
                '2026-08-01T00:00:00+00:00', src_project='reify',
            ),
        ])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        entry = block['amendments'][0]
        assert entry['id'] == AMEND_1
        assert entry['content'] == 'a rehomed correction'
        assert entry['created_at'] == '2026-08-01T00:00:00+00:00'
        assert entry['kind'] == AMENDMENT_KIND


class TestPinnedChildCarriesOriginProjectTag:
    """task 4008: a PINNED matched child carries its origin-project tag too.

    ``matched_children`` is where a swallowed child's FULL body lands — the
    highest-value leak shape, since the briefing renders that body verbatim
    into a dispatched agent's ``# Context`` block, attached to a canonical
    that may itself be correctly tagged native.  Both branches of
    :func:`_pin_matched_child` are covered: the ``pinned.append`` branch (a
    matched sighting, or an amendment beyond the digest cap) and the in-place
    digest-marking branch (the common in-cap amendment).
    """

    @staticmethod
    def _canonical_hit(score: float = 0.9) -> MemoryResult:
        return search_hit(CANONICAL_ID, 'the canonical claim', score, metadata={'kind': 'canonical'})

    @pytest.mark.asyncio
    async def test_pinned_sighting_carries_its_origin_tag(self):
        """(a) The append branch: a sighting is structurally unlistable as a digest."""
        service = stub_service([
            child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a routine addendum', '2026-08-01T00:00:00+00:00'),
            child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'a rehomed sighting', '2026-08-02T00:00:00+00:00'),
        ])
        hits = [
            self._canonical_hit(),
            child_search_hit(SIGHT_1, 0.8, kind=SIGHTING_KIND, src_project='reify'),
        ]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        pinned = {e['id']: e for e in block.get('matched_children', [])}
        assert SIGHT_1 in pinned, (
            f'PRECONDITION: the matched sighting must be pinned, got {block!r}'
        )
        entry = pinned[SIGHT_1]
        assert entry.get('metadata') == {'src_project': 'reify'}, (
            'A pinned body is agent-visible content, so it must carry the origin '
            f'tag a cross-project filter needs to classify it — got {entry!r}'
        )
        # ...and the pre-existing pinned-entry fields are unchanged.
        assert entry['id'] == SIGHT_1
        assert entry['content'] == 'a correction'
        assert entry['created_at'] is None
        assert entry['kind'] == SIGHTING_KIND
        assert entry['matched'] is True

    @pytest.mark.asyncio
    async def test_in_place_marking_does_not_clobber_the_digests_origin_tag(self):
        """(b) The in-place branch: a full foreign body lands on a marked digest.

        Regression guard, not new behaviour — ``_amendment_entry`` already tagged
        this entry from the raw Qdrant payload.  Marking it ``matched`` and
        attaching the FULL body must not drop that tag, or the leakiest shape
        of all (a complete foreign body hanging off a native canonical) would
        go back to being unclassifiable.
        """
        service = stub_service([
            child_row(
                AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a rehomed correction',
                '2026-08-01T00:00:00+00:00', src_project='reify',
            ),
            child_row(AMEND_2, CANONICAL_ID, AMENDMENT_KIND, 'a local correction', '2026-08-02T00:00:00+00:00'),
        ])
        hits = [self._canonical_hit(), child_search_hit(AMEND_1, 0.8, src_project='reify')]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        by_id = {d['id']: d for d in block['amendments']}
        assert 'matched_children' not in block, (
            f'PRECONDITION: an in-cap amendment is marked in place, got {block!r}'
        )
        entry = by_id[AMEND_1]
        assert entry['matched'] is True
        assert entry['content'] == 'a correction', (
            f'PRECONDITION: the marked amendment entry gains the FULL body, got {entry!r}'
        )
        assert entry.get('metadata') == {'src_project': 'reify'}, (
            'In-place marking must not clobber the origin tag _amendment_entry set '
            f'— got {entry!r}'
        )

    @pytest.mark.asyncio
    async def test_an_untagged_pinned_child_emits_no_metadata_key(self):
        """(c) Omit-when-absent holds on the pinned path too."""
        service = stub_service([
            child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a routine addendum', '2026-08-01T00:00:00+00:00'),
            child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'an untagged sighting', '2026-08-02T00:00:00+00:00'),
        ])
        hits = [self._canonical_hit(), child_search_hit(SIGHT_1, 0.8, kind=SIGHTING_KIND)]

        block = (await group_search_results(service, PROJECT_ID, hits))[0]['grouped']

        pinned = {e['id']: e for e in block.get('matched_children', [])}
        assert SIGHT_1 in pinned, f'PRECONDITION: the sighting must be pinned, got {block!r}'
        assert 'metadata' not in pinned[SIGHT_1], (
            'An untagged pinned child must emit NO metadata key — never an empty '
            f'dict, got {pinned[SIGHT_1]!r}'
        )
