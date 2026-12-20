"""Search hands the ids of the children it folded into their parents to the triage observer.

PRD ``plans/write-triage-shadow-prd.md`` §3, leaf δ (task 14597): the
pre-repair redirect count of ``server/triage_observer.py::TriageObserver.note_redirects``,
fed by ``server/grouped_read.py::matched_child_ids`` on the search reply. Moved
out of ``tests/test_related_notes.py``, whose subject is related notes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from _related_note_fixtures import (
    PROJECT,
    seed,
)
from _related_note_fixtures import journal_fixture as journal_fixture
from _related_note_fixtures import notes_fixture as notes_fixture
from _related_note_fixtures import service_fixture as service_fixture
from _triage_observer_fixtures import (
    CHILD_TEXT,
    PARENT_TEXT,
    ParentReader,
    SettableClock,
    capture,
    journal_intent,
    journal_write_op,
    shadow_store,
)
from mcp.server.fastmcp import FastMCP

from fused_memory.server.grouped_read import MATCHED_CHILDREN_KEY
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.triage_observer import TriageObserver
from fused_memory.services.triage_evidence import Tally
from fused_memory.services.write_journal import Mem0IntentStatus


async def _call(server: FastMCP, tool: str, **arguments: Any) -> dict[str, Any]:
    reply = await server._tool_manager.call_tool(tool, {'project_id': PROJECT, **arguments})
    assert 'error' not in reply, reply
    return reply



_REDIRECT_QUERY = 'velvet-heron redirect probe 14597'
_CHILD_CATEGORY = 'observations_and_summaries'
_PARENT_CATEGORY = 'procedural_knowledge'


@pytest_asyncio.fixture
async def triage_live(tmp_path):
    store, epoch = await shadow_store(tmp_path / 'triage')
    try:
        yield store, epoch
    finally:
        await store.close()


@pytest_asyncio.fixture
async def linked_trial(triage_live, journal, notes):
    """An observer holding one settled, linked trial whose stored id is child C of parent P."""
    store, epoch = triage_live
    observer = TriageObserver(
        store, parent_reader=ParentReader(), journal=journal,
        clock=SettableClock(datetime.now(UTC)), settle_grace=timedelta(minutes=10), read_deadline_s=3600,
    )
    try:
        parent_id = seed(notes, PARENT_TEXT, category=_PARENT_CATEGORY)
        child_id = seed(notes, CHILD_TEXT, category=_CHILD_CATEGORY, parent_id=parent_id, kind='amendment')
        op = observer.offer(capture())
        observer.start()
        await observer.drained()
        await journal_write_op(journal, op)
        await journal_intent(
            journal, op, status=Mem0IntentStatus.COMPLETED, memory_ids=(child_id,), parent_id=parent_id,
        )
        await observer.settle_offered(10)
        yield observer, store, epoch, parent_id, child_id
    finally:
        await observer.aclose()


class TestRedirectCount:
    @pytest.mark.asyncio
    async def test_a_folded_child_counts_one_redirect(self, service, journal, linked_trial):
        observer, store, epoch, parent_id, child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)
        before = (await store.tallies(epoch.epoch_id))[Tally.REDIRECT]

        reply = await _call(server, 'search', query=_REDIRECT_QUERY, stores=['mem0'])
        await observer.drained()

        [entry] = reply['results']
        assert entry['id'] == parent_id
        matched = [
            nested['id']
            for nested in [*entry['grouped'].get('amendments', []), *entry['grouped'].get(MATCHED_CHILDREN_KEY, [])]
            if nested.get('matched')
        ]
        assert matched == [child_id]
        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == before + 1

    @pytest.mark.asyncio
    async def test_a_search_folding_no_child_leaves_the_tally(self, service, journal, linked_trial):
        observer, store, epoch, parent_id, _child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)
        before = (await store.tallies(epoch.epoch_id))[Tally.REDIRECT]

        reply = await _call(
            server, 'search', query=_REDIRECT_QUERY, stores=['mem0'], categories=[_PARENT_CATEGORY],
        )
        await observer.drained()

        assert [entry['id'] for entry in reply['results']] == [parent_id]
        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] == before

    @pytest.mark.asyncio
    async def test_no_query_text_reaches_the_observer_or_its_store(
        self, service, journal, linked_trial, tmp_path, caplog,
    ):
        observer, store, epoch, _parent_id, _child_id = linked_trial
        server = create_mcp_server(service, write_journal=journal, triage_observer=observer)

        with caplog.at_level('DEBUG', logger='fused_memory.server.triage_observer'):
            await _call(server, 'search', query=_REDIRECT_QUERY, stores=['mem0'])
            await observer.drained()

        assert (await store.tallies(epoch.epoch_id))[Tally.REDIRECT] >= 1
        # The store keeps its database and WAL files directly in its data dir.
        held = b''.join(path.read_bytes() for path in (tmp_path / 'triage').iterdir() if path.is_file())
        assert held
        assert _REDIRECT_QUERY.encode() not in held
        assert all(_REDIRECT_QUERY not in record.getMessage() for record in caplog.records)
