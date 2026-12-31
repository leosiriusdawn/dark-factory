"""No reader takes the dispute mark for a parent link or for a replacement.

``x_disputed_by`` says later records disagree with this one, and ``x_disputes``
names the record a standalone write disagrees with. Neither files a record
under another, and neither retires one, so link-heal, the rollout and the
readers that skip replaced records must see through both.
"""
from __future__ import annotations

import types
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _fm_helpers import FakeMemoryLookup
from _mem0_intent_fixtures import seed_mem0_intent

from fused_memory.maintenance.link_heal import LINK_KEYS, HealAction, LinkImage, change_for
from fused_memory.maintenance.overtaken_claim_candidates import QdrantDeclaringNotesCensus
from fused_memory.memory_metadata import (
    AMENDMENT_KIND,
    DISPUTED_BY_METADATA_KEY,
    DISPUTES_METADATA_KEY,
    PARENT_ID_KEY,
    SUPERSEDED_BY_METADATA_KEY,
    stamp_declaration,
)
from fused_memory.server.triage_controller import mem0_parent_reader
from fused_memory.services.consolidation_ops import group_declaration
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import Declaration, DeclaredLink

PROJECT = 'dark_factory'
DISPUTED = '11111111-2222-3333-4444-555555555555'
DISPUTING = '0f6c2a4e-8b1d-4c3e-9a7f-5d2e1b0c9a8f'
REPLACED = '66666666-7777-4888-9999-aaaaaaaaaaaa'
PARENT = '77777777-8888-4999-8aaa-bbbbbbbbbbbb'

MARKED = {DISPUTED_BY_METADATA_KEY: [DISPUTING]}
MARKING = {DISPUTES_METADATA_KEY: DISPUTED}
BOTH_SIDES = pytest.mark.parametrize('metadata', [MARKED, MARKING], ids=['disputed', 'disputing'])


def _declaring(task: str) -> dict[str, Any]:
    metadata: dict[str, Any] = {}
    links = (DeclaredLink(Referent(number=task), None),)
    stamp_declaration(metadata, Declaration(task_links=links), project_id=PROJECT)
    return metadata


class TestLinkHeal:
    @BOTH_SIDES
    def test_neither_side_of_a_dispute_shows_a_link(self, metadata) -> None:
        assert LinkImage.from_metadata(metadata).as_dict() == {}

    def test_detaching_a_disputed_child_leaves_its_mark(self) -> None:
        child = {PARENT_ID_KEY: PARENT, 'kind': AMENDMENT_KIND, **MARKED}

        change = change_for(HealAction.DETACH, LinkImage.from_metadata(child))

        assert change.patch is None
        assert set(change.delete_keys or ()) == {PARENT_ID_KEY, 'kind'}
        assert not {DISPUTED_BY_METADATA_KEY, DISPUTES_METADATA_KEY} & set(LINK_KEYS)


class TestTheRolloutReadsNoParentFromTheMark:
    @pytest.mark.asyncio
    async def test_a_disputing_writes_receipt_names_no_parent_and_no_earlier_record(
        self, tmp_path,
    ) -> None:
        journal = WriteJournal(tmp_path / 'journal')
        await journal.initialize()
        try:
            await seed_mem0_intent(journal, write_op_id='op-1', metadata=dict(MARKING))

            [intent] = (await journal.mem0_receipt('op-1')).intents
        finally:
            await journal.close()

        assert intent.parent_id is None
        assert intent.related_earlier_id is None

    @pytest.mark.asyncio
    @BOTH_SIDES
    async def test_the_parent_reader_gives_neither_side_a_parent(self, metadata) -> None:
        record = {'id': DISPUTED, 'content': 'text', 'metadata': metadata}

        read = mem0_parent_reader(FakeMemoryLookup({DISPUTED: record}))
        target = await read(PROJECT, DISPUTED)

        assert target is not None
        assert target.parent_id is None


class _Scroller:
    def __init__(self, points: dict[str, dict[str, Any]]) -> None:
        self._points = points

    async def scroll_collection_pages(self, collection_name: str, *, scroll_filter: Any = None):
        for memory_id, payload in self._points.items():
            yield types.SimpleNamespace(id=memory_id, payload=payload)


class TestADisputedRecordIsNotAReplacedOne:
    @pytest.mark.asyncio
    async def test_the_overtaken_claims_census_still_lists_it(self) -> None:
        created = {'created_at': '2026-11-01T00:00:00+00:00'}
        census = QdrantDeclaringNotesCensus(_Scroller({
            DISPUTED: {**created, **_declaring('12'), **MARKED},
            REPLACED: {**created, **_declaring('13'), SUPERSEDED_BY_METADATA_KEY: DISPUTING},
        }), 'fused')

        notes = await census.declaring_notes(PROJECT)

        assert [note.note_id for note in notes] == [DISPUTED]

    @pytest.mark.asyncio
    async def test_its_links_still_reach_a_consolidated_canonical(self) -> None:
        service = AsyncMock()
        service.get_memory_by_id.side_effect = FakeMemoryLookup({
            DISPUTED: {'metadata': {**_declaring('12'), **MARKED}},
            REPLACED: {'metadata': {**_declaring('13'), SUPERSEDED_BY_METADATA_KEY: DISPUTING}},
        }).get_memory_by_id

        merged = await group_declaration(
            service, project_id=PROJECT, member_ids=[DISPUTED, REPLACED],
        )

        assert [link.referent.number for link in merged.task_links] == ['12']
