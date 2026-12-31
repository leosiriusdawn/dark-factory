"""A disputed CHILD keeps its dispute mark wherever it is nested, and the mark never folds a record.

Grouping shows a child inside its parent's ``grouped`` block, so a mark that
rode only on top-level hits would vanish for every grouped child, and a reader
would take the disputed text as uncontested.

The last class pins the recorded reply the orchestrator renders from; see
``orchestrator/tests/fixtures/grouped_search_disputed_record/PROVENANCE.md``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from pydantic_core import to_jsonable_python

from fused_memory.memory_metadata import (
    AMENDMENT_KIND,
    DISPUTED_BY_METADATA_KEY,
    DISPUTES_METADATA_KEY,
    SIGHTING_KIND,
    SUPERSEDED_BY_METADATA_KEY,
)
from fused_memory.models.enums import MemoryCategory
from fused_memory.server.grouped_read import (
    MATCHED_CHILDREN_KEY,
    PARENT_UNRESOLVED_KEY,
    build_grouped_document,
    group_memory_document,
    group_search_results,
)
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.memory_reads import SearchResults
from server.grouped_read_doubles import (
    AMEND_1,
    CANONICAL_ID,
    PROJECT_ID,
    SIGHT_1,
    child_row,
    child_search_hit,
    parent_record,
    search_hit,
    stub_service,
)

pytestmark = [pytest.mark.whole_tree_guard]

DISPUTING_1 = '0f6c2a4e-8b1d-4c3e-9a7f-5d2e1b0c9a8f'
DISPUTING_2 = '0f6c2a4e-8b1d-4c3e-9a7f-5d2e1b0c9a90'
MARK: dict[str, Any] = {DISPUTED_BY_METADATA_KEY: [DISPUTING_1, DISPUTING_2]}


def _amendment_row(**metadata: Any) -> dict[str, Any]:
    return child_row(AMEND_1, CANONICAL_ID, AMENDMENT_KIND, 'a correction', **metadata)


async def _listed_amendment(service: AsyncMock) -> dict[str, Any]:
    block = await build_grouped_document(service, PROJECT_ID, CANONICAL_ID)
    assert block is not None
    [entry] = block['amendments']
    return entry


class TestNestedEntriesKeepTheDisputeMark:
    @pytest.mark.asyncio
    async def test_an_amendment_entry_carries_the_mark(self) -> None:
        entry = await _listed_amendment(stub_service([_amendment_row(**MARK)]))

        assert entry['metadata'] == MARK

    @pytest.mark.asyncio
    async def test_the_mark_rides_beside_an_origin_tag_and_a_supersession_mark(self) -> None:
        beside = {'src_project': 'reify', SUPERSEDED_BY_METADATA_KEY: DISPUTING_2}

        entry = await _listed_amendment(stub_service([_amendment_row(**beside, **MARK)]))

        assert entry['metadata'] == {**beside, **MARK}

    @pytest.mark.asyncio
    async def test_a_swallowed_sighting_is_pinned_with_its_mark(self) -> None:
        service = stub_service([child_row(SIGHT_1, CANONICAL_ID, SIGHTING_KIND, 'seen', **MARK)])
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9),
            child_search_hit(SIGHT_1, 0.8, SIGHTING_KIND, **MARK),
        ]

        [entry] = await group_search_results(service, PROJECT_ID, hits)

        [pinned] = entry['grouped'][MATCHED_CHILDREN_KEY]
        assert (pinned['id'], pinned['metadata']) == (SIGHT_1, MARK)

    @pytest.mark.asyncio
    async def test_a_matched_in_cap_amendment_keeps_its_mark(self) -> None:
        hits = [
            search_hit(CANONICAL_ID, 'the canonical claim', 0.9),
            child_search_hit(AMEND_1, 0.8, **MARK),
        ]

        [entry] = await group_search_results(
            stub_service([_amendment_row(**MARK)]), PROJECT_ID, hits,
        )

        [amendment] = entry['grouped']['amendments']
        assert amendment['matched'] is True
        assert amendment['metadata'] == MARK

    @pytest.mark.asyncio
    async def test_the_parents_point_read_carries_the_mark(self) -> None:
        block = await group_memory_document(
            stub_service([_amendment_row(**MARK)]), PROJECT_ID, CANONICAL_ID, parent_record(),
        )

        assert block is not None
        assert block['amendments'][0]['metadata'] == MARK

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'mark', [DISPUTING_1, [], ['', '  ']], ids=['str', 'empty-list', 'blanks'],
    )
    async def test_an_unreadable_mark_emits_no_metadata(self, mark) -> None:
        service = stub_service([_amendment_row(**{DISPUTED_BY_METADATA_KEY: mark})])

        assert 'metadata' not in await _listed_amendment(service)


class TestTheMarkNeverFoldsARecord:
    @pytest.mark.asyncio
    async def test_both_sides_of_a_dispute_stay_plain_top_level_results(self) -> None:
        hits = [
            search_hit(CANONICAL_ID, 'the disputed claim', 0.9, metadata=MARK),
            search_hit(
                DISPUTING_1, 'the disputing claim', 0.8,
                metadata={DISPUTES_METADATA_KEY: CANONICAL_ID},
            ),
        ]

        entries = await group_search_results(stub_service([]), PROJECT_ID, hits)

        assert [entry['id'] for entry in entries] == [CANONICAL_ID, DISPUTING_1]
        assert entries[0]['metadata'] == MARK
        for entry in entries:
            assert not {'contested', PARENT_UNRESOLVED_KEY, 'grouped'} & set(entry), entry


_RECORDING = (
    Path(__file__).resolve().parents[3]
    / 'orchestrator'
    / 'tests'
    / 'fixtures'
    / 'grouped_search_disputed_record'
    / 'disputed-records.json'
)


def _recorded_scenario_service() -> AsyncMock:
    """Parent P, a hit two records dispute, carries amendment A1, which one of them disputes."""
    service = stub_service([
        child_row(
            AMEND_1, CANONICAL_ID, AMENDMENT_KIND,
            'Coalesce-train verifies share the 600-second timeout.',
            '2026-08-10T00:00:00+00:00',
            **{DISPUTED_BY_METADATA_KEY: [DISPUTING_2]},
        ),
    ])
    hit = search_hit(
        CANONICAL_ID, 'Merge-lane verifies run under a 600-second timeout.', 0.9,
        metadata=MARK, created_at='2026-08-01T00:00:00+00:00',
    )
    hit.category = MemoryCategory.procedural_knowledge
    service.search = AsyncMock(return_value=SearchResults([hit]))
    return service


class TestTheRecordedDisputedReplyIsWhatSearchProduces:
    @pytest.mark.asyncio
    async def test_the_recorded_reply_is_what_search_produces(self) -> None:
        server = create_mcp_server(_recorded_scenario_service())

        result = await server._tool_manager.call_tool(
            'search', {'query': 'merge-lane verify timeout', 'project_id': PROJECT_ID},
        )

        produced = to_jsonable_python(result)
        recorded = json.loads(_RECORDING.read_text(encoding='utf-8')) if _RECORDING.is_file() else None
        assert produced == recorded, (
            f'{_RECORDING} is a recording of this producer and does not match it. '
            'Re-record it from the output below and fix the CONSUMER '
            '(orchestrator/src/orchestrator/agents/memory_recall.py); never '
            'hand-edit the fixture.\n'
            + json.dumps(produced, indent=2, ensure_ascii=False)
        )
