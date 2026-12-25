"""What grouping costs the hot read path."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from fused_memory.memory_metadata import AMENDMENT_KIND, SIGHTING_KIND
from fused_memory.models.memory import MemoryResult
from fused_memory.server.grouped_read import (
    _MAX_CONCURRENT_GROUP_READS,
    GROUPED_SEARCH_HIT_CEILING,
    build_grouped_document,
    group_search_reply,
    group_search_results,
    grouping_skipped_marker,
)
from server.grouped_read_doubles import (
    AMEND_1,
    AMEND_2,
    CANONICAL_ID,
    PROJECT_ID,
    child_search_hit,
    search_hit,
    stub_service,
    two_amendments_three_sightings,
)


class TestZeroChildCommonPath:
    """The childless-canonical path: a canonical with NO children.

    It must cost exactly one cheap exact count and emit NO ``grouped`` key at
    all — which is what keeps a childless canonical's search/get response
    byte-identical to its ungrouped shape.
    """

    @pytest.mark.asyncio
    async def test_childless_canonical_returns_none(self):
        """No children → None, so the caller emits no `grouped` key whatsoever."""
        service = stub_service([])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is None, (
            'A childless canonical must return None (no grouped key, response '
            f'byte-identical to today), got {block!r}'
        )

    @pytest.mark.asyncio
    async def test_childless_canonical_costs_exactly_one_count_and_no_scroll(self):
        """Count first; scroll only when it buys something a count cannot."""
        service = stub_service([])

        await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert service.get_memories_by_metadata.await_count == 0, (
            'A childless canonical must issue NO scroll — the amendment bodies '
            'a scroll buys cannot exist. RED: build_grouped_document scrolls '
            'unconditionally.'
        )
        assert service.count_memories_by_metadata.await_count == 1, (
            'A childless canonical must cost EXACTLY ONE exact count '
            f"({{'parent_id': cid}}), got "
            f'{service.count_memories_by_metadata.await_count} count call(s): '
            f'{service.count_memories_by_metadata.await_args_list!r}'
        )
        (only_call,) = service.count_memories_by_metadata.await_args_list
        assert only_call.kwargs['filters'] == {'parent_id': CANONICAL_ID}, (
            'The single probe must be the un-kinded TOTAL child count, not a '
            f"per-kind sub-count, got {only_call.kwargs['filters']!r}"
        )

    @pytest.mark.asyncio
    async def test_nonzero_total_proceeds_to_the_detail_reads(self):
        """A non-zero total is what unlocks the sighting count and the scroll."""
        service = stub_service(two_amendments_three_sightings())

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is not None
        issued = [c.kwargs['filters'] for c in service.count_memories_by_metadata.await_args_list]
        assert issued[0] == {'parent_id': CANONICAL_ID}, (
            f'The TOTAL child count must be the FIRST read issued, got {issued!r}'
        )
        assert {'parent_id': CANONICAL_ID, 'kind': SIGHTING_KIND} in issued, (
            f'The exact sighting count must be issued for a parented canonical, got {issued!r}'
        )
        assert service.get_memories_by_metadata.await_count == 1


class _InFlightPeak:
    """Counts reads in flight across ONE yield, and remembers the highest count.

    A zero sleep yields to the loop once.  Reads issued together are therefore
    all counted before any of them resumes, while serialized reads never
    overlap and peak at 1 — so the peak measures concurrency with no clock.
    """

    def __init__(self) -> None:
        self.peak = 0
        self._in_flight = 0

    async def hold(self) -> None:
        self._in_flight += 1
        self.peak = max(self.peak, self._in_flight)
        await asyncio.sleep(0)
        self._in_flight -= 1


class TestFanOutIsBounded:
    """The hot read path must not burst one Qdrant request per hit, unbounded.

    The ``search`` tool clamps ``limit`` to 1000, so the size of this module's
    fan-out is chosen by the CALLER: without a ceiling a single grouped search
    could put ~1000 concurrent counts into one gather, contending with the very
    client pool the search itself used.
    """

    @staticmethod
    def _peak_tracking_service(in_flight: _InFlightPeak) -> AsyncMock:
        async def _count(*, project_id: str, filters: dict):
            await in_flight.hold()
            return 0

        service = AsyncMock()
        service.count_memories_by_metadata = AsyncMock(side_effect=_count)
        return service

    @pytest.mark.asyncio
    async def test_child_probes_never_exceed_the_named_ceiling(self):
        in_flight = _InFlightPeak()
        service = self._peak_tracking_service(in_flight)
        hits = [
            search_hit(f'55555555-5555-4555-8555-{index:012d}', f'hit {index}', 0.9)
            for index in range(_MAX_CONCURRENT_GROUP_READS * 3)
        ]

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert len(grouped) == len(hits), 'Bounding concurrency must not drop results'
        assert in_flight.peak <= _MAX_CONCURRENT_GROUP_READS, (
            f'At most {_MAX_CONCURRENT_GROUP_READS} child probes may be in flight at '
            f'once, saw {in_flight.peak} — an unbounded gather over a 1000-hit search '
            'would saturate the Qdrant client pool'
        )
        assert in_flight.peak > 1, (
            f'The probes must still run CONCURRENTLY up to the ceiling, saw peak '
            f'{in_flight.peak} — a bound of one would serialize the whole search'
        )


class TestDetailReadsAreConcurrent:
    """The three detail reads share no data dependency, so they must not serialize."""

    @pytest.mark.asyncio
    async def test_sighting_count_amendment_count_and_scroll_overlap(self):
        in_flight = _InFlightPeak()
        children = two_amendments_three_sightings()

        async def _count(*, project_id: str, filters: dict):
            if 'kind' not in filters:
                return len(children)  # the TOTAL probe deliberately runs first
            await in_flight.hold()
            kind = filters['kind']
            return len([c for c in children if c['metadata']['kind'] == kind])

        async def _scroll(*, project_id: str, filters: dict, limit: int = 1000):
            await in_flight.hold()
            return [c for c in children if c['metadata']['kind'] == AMENDMENT_KIND][:limit]

        service = AsyncMock()
        service.count_memories_by_metadata = AsyncMock(side_effect=_count)
        service.get_memories_by_metadata = AsyncMock(side_effect=_scroll)

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert in_flight.peak == 3, (
            'The two counts and the digest scroll must be issued CONCURRENTLY — '
            f'a peak of {in_flight.peak} reads in flight means they were serialized'
        )
        assert block == {
            'amendments': [
                {
                    'id': AMEND_1,
                    'content': 'first correction',
                    'created_at': '2026-08-01T00:00:00+00:00',
                    'kind': AMENDMENT_KIND,
                },
                {
                    'id': AMEND_2,
                    'content': 'second correction',
                    'created_at': '2026-08-02T00:00:00+00:00',
                    'kind': AMENDMENT_KIND,
                },
            ],
            'amendment_count': 2,
            'sighting_count': 3,
        }, f'Issuing the reads together must not change the block, got {block!r}'

    @pytest.mark.asyncio
    async def test_the_total_probe_still_gates_the_detail_reads(self):
        """Concurrency must not leak upward: zero children still costs ONE count."""
        service = stub_service([])

        block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)

        assert block is None
        assert service.count_memories_by_metadata.await_count == 1, (
            'The TOTAL probe short-circuits BEFORE the detail reads — gathering '
            'them must not turn the zero-child common path into three reads, got '
            f'{service.count_memories_by_metadata.await_args_list!r}'
        )
        assert service.get_memories_by_metadata.await_count == 0


class TestSearchHitCeiling:
    """Above a named hit count, grouping is skipped rather than paid for.

    Grouping costs one child count per Mem0 hit, so the caller's ``limit`` sets
    its price.  Above the ceiling the hits come back UNGROUPED at zero backend
    reads: a superset of the grouped list, never a loss of content.
    """

    @staticmethod
    def _hits_with_a_foldable_pair(total: int) -> list[MemoryResult]:
        pair = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9, metadata={'kind': 'canonical'}),
            child_search_hit(AMEND_1, 0.8),
        ]
        filler = [
            search_hit(f'55555555-5555-4555-8555-{index:012d}', f'hit {index}', 0.5)
            for index in range(total - len(pair))
        ]
        return pair + filler

    @pytest.mark.asyncio
    async def test_above_the_ceiling_hits_are_returned_ungrouped_at_zero_reads(self):
        service = stub_service(two_amendments_three_sightings())
        hits = self._hits_with_a_foldable_pair(GROUPED_SEARCH_HIT_CEILING + 1)

        grouped = await group_search_results(service, PROJECT_ID, hits)

        assert grouped == [hit.model_dump() for hit in hits], (
            'Above the ceiling every hit must come back exactly as dumped — the '
            'child NOT folded and no grouped block anywhere'
        )
        for read in (
            service.count_memories_by_metadata,
            service.get_memories_by_metadata,
            service.get_memory_by_id,
        ):
            assert read.await_count == 0, (
                f'Skipped grouping must cost no backend read, got {read.await_args_list!r}'
            )

    @pytest.mark.asyncio
    async def test_at_the_ceiling_grouping_still_runs(self):
        service = stub_service(two_amendments_three_sightings())
        hits = self._hits_with_a_foldable_pair(GROUPED_SEARCH_HIT_CEILING)

        grouped = await group_search_results(service, PROJECT_ID, hits)

        ids = [entry['id'] for entry in grouped]
        assert AMEND_1 not in ids, f'At the ceiling the child must still fold, got {ids[:3]!r}'
        assert grouped[0]['id'] == CANONICAL_ID
        assert grouped[0]['grouped']['sighting_count'] == 3

    @pytest.mark.asyncio
    async def test_the_reply_carries_the_marker_only_when_it_skipped(self):
        """``group_search_reply`` decides the skip and reports it in one place."""
        service = stub_service(two_amendments_three_sightings())
        wide = self._hits_with_a_foldable_pair(GROUPED_SEARCH_HIT_CEILING + 1)
        narrow = self._hits_with_a_foldable_pair(GROUPED_SEARCH_HIT_CEILING)

        skipped = await group_search_reply(service, PROJECT_ID, wide)
        grouped = await group_search_reply(service, PROJECT_ID, narrow)

        assert skipped.grouping_skipped == grouping_skipped_marker(len(wide))
        assert skipped.results == [hit.model_dump() for hit in wide]
        assert grouped.grouping_skipped is None
        assert grouped.results == await group_search_results(service, PROJECT_ID, narrow)

    def test_the_marker_names_the_count_and_the_ceiling_only_above_it(self):
        assert grouping_skipped_marker(0) is None
        assert grouping_skipped_marker(GROUPED_SEARCH_HIT_CEILING) is None
        assert grouping_skipped_marker(GROUPED_SEARCH_HIT_CEILING + 1) == {
            'hit_count': GROUPED_SEARCH_HIT_CEILING + 1,
            'ceiling': GROUPED_SEARCH_HIT_CEILING,
        }
