"""Shared builders and fixtures for the related-note suites: ids, references and real stores.

Used by ``tests/test_related_note_lifecycle.py``, ``tests/test_related_notes.py``
and ``tests/test_search_redirect_count.py``.
The journal is a real ``WriteJournal`` over a caller's ``tmp_path``; the Mem0
double is ``tests/server/notes_store_harness.py::NotesStore``; the service is a
real ``MemoryService`` built through the conftest ``build_memory_service``
fixture factory.

The ``journal``, ``index_store``, ``notes`` and ``service`` fixtures are activated
by import, per module: ``from _related_note_fixtures import journal_fixture as
journal_fixture`` (and likewise ``index_store_fixture``, ``notes_fixture`` and
``service_fixture``); the redundant alias
marks an explicit re-export, so ruff does not report it as F401 and no
suppression is needed. Each attribute ends in ``_fixture`` while the
fixture NAME does not, because a module-level ``journal`` binding would be
shadowed by every ``journal`` test parameter, which ruff reports as F811
(the ``_fm_helpers.py::lease_dir_fixture`` precedent).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from mcp.server.fastmcp import FastMCP
from server.notes_store_harness import NotesStore

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.memory_metadata import RelatedNoteReference
from fused_memory.server.triage_prompts import PROMPTS_VERSION
from fused_memory.services.related_note_index import (
    IndexedRelatedNote,
    RelatedNoteIncident,
    RelatedNoteIndexStore,
)
from fused_memory.services.write_journal import WriteJournal

PROJECT = 'dark_factory'
OTHER_PROJECT = 'reify'
POLICY_VERSION = PROMPTS_VERSION

#: The earlier record's text and category: a search filtered to the category reads it alone.
EARLIER_TEXT = 'On 2026-12-20 the merge lane parked behind verify for an hour.'
EARLIER_CATEGORY = 'procedural_knowledge'
#: The source note's text and category.
SOURCE_TEXT = 'On 2026-12-20 the verify host was also short of disk; a separate cause.'
SOURCE_CATEGORY = 'observations_and_summaries'


def new_id() -> str:
    """A fresh canonical full-UUID string."""
    return str(uuid.uuid4())


def reference_for(
    *,
    earlier_id: str,
    earlier_text: str,
    source_text: str,
    scope: str = PROJECT,
    policy_version: str = POLICY_VERSION,
) -> RelatedNoteReference:
    """A reference binding a source note to *earlier_id*, digested by the server's text rule."""
    return RelatedNoteReference(
        earlier_id=earlier_id,
        scope=scope,
        source_digest=text_sha256(source_text),
        earlier_digest=text_sha256(earlier_text),
        policy_version=policy_version,
    )


async def open_journal(tmp_path: Path, name: str = 'related_notes_wj') -> WriteJournal:
    """A real, initialised ``WriteJournal`` over *tmp_path*; the caller closes it."""
    journal = WriteJournal(tmp_path / name)
    await journal.initialize()
    return journal


class RelatedNotesStore(NotesStore):
    """``NotesStore`` plus the two backend calls these suites also drive.

    ``add_system_record`` stores like ``add`` (the dedup exemption is the
    backend's, not this double's concern); ``count_by_metadata`` counts what
    the MatchValue scroll answers.
    """

    async def add_system_record(self, content: str, scope: Any, metadata: dict | None = None) -> dict:
        return await self.add(content, scope, metadata)

    async def count_by_metadata(self, scope: Any, filters: dict[str, Any]) -> int:
        return len(await self.scroll_by_metadata(scope, filters))


def new_notes() -> RelatedNotesStore:
    return RelatedNotesStore()


def seed(
    notes: NotesStore,
    text: str,
    *,
    project: str = PROJECT,
    created_at: str | None = None,
    memory_id: str | None = None,
    **metadata: Any,
) -> str:
    """Put one record straight into *notes*, bypassing every write seam; returns its id."""
    memory_id = memory_id or new_id()
    notes.put(memory_id, {
        'category': 'observations_and_summaries',
        **metadata,
        'project_id': project,
        'data': text,
        'created_at': created_at or datetime.now(UTC).isoformat(),
    })
    return memory_id


def seed_earlier(notes: NotesStore, *, project: str = PROJECT) -> str:
    """Seed one earlier record of :data:`EARLIER_TEXT` in :data:`EARLIER_CATEGORY`; returns its id."""
    return seed(notes, EARLIER_TEXT, project=project, category=EARLIER_CATEGORY)


async def write_source(service: Any, earlier_id: str, *, text: str = SOURCE_TEXT, **overrides: Any) -> str:
    """Write a source note of *text* through ``MemoryService.add_memory``, bound to *earlier_id*.

    *overrides* replace any ``add_memory`` argument, ``related_note`` included.
    Returns the one stored id.
    """
    arguments: dict[str, Any] = {
        'content': text,
        'category': SOURCE_CATEGORY,
        'project_id': PROJECT,
        'agent_id': 'claude-task-14597',
        'related_note': reference_for(earlier_id=earlier_id, earlier_text=EARLIER_TEXT, source_text=text),
    }
    arguments.update(overrides)
    written = await service.add_memory(**arguments)
    [memory_id] = written.memory_ids
    return memory_id


async def call_tool(server: FastMCP, tool: str, **arguments: Any) -> dict[str, Any]:
    """Call *tool* on *server* in :data:`PROJECT` unless *arguments* name another; the reply must carry no error."""
    reply = await server._tool_manager.call_tool(tool, {'project_id': PROJECT, **arguments})
    assert 'error' not in reply, reply
    return reply


class IndexSpy:
    """The journal's related-note index store, delegated; a test overrides the call it observes.

    Implements ``server/related_notes.py::RelatedNoteIndex`` explicitly, so a
    signature change there breaks every spy loudly.
    """

    def __init__(self, journal: WriteJournal) -> None:
        self.journal = journal
        self.store = journal.related_note_index_store()

    async def related_note_sources(
        self, project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
    ) -> Mapping[str, tuple[IndexedRelatedNote, ...]]:
        return await self.store.related_note_sources(project_id, earlier_ids, per_earlier=per_earlier)

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        return await self.store.open_related_note_incidents(incidents)

    async def related_note_index_page(self, *, after: int, limit: int) -> tuple[IndexedRelatedNote, ...]:
        return await self.store.related_note_index_page(after=after, limit=limit)

    async def erase_related_notes(self, source_ids: Sequence[str]) -> int:
        return await self.store.erase_related_notes(source_ids)


class FailingIncidentIndex(IndexSpy):
    """Every attempt to open an incident raises; ``attempts`` counts them."""

    def __init__(self, journal: WriteJournal) -> None:
        super().__init__(journal)
        self.attempts = 0

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        self.attempts += 1
        raise RuntimeError('incident table locked')


class CountingIncidentIndex(IndexSpy):
    """Counts the incidents each open call names, then opens them in the journal's store."""

    def __init__(self, journal: WriteJournal) -> None:
        super().__init__(journal)
        self.opened_calls: list[list[str]] = []

    async def open_related_note_incidents(self, incidents: Sequence[RelatedNoteIncident]) -> int:
        self.opened_calls.append([incident.source_id for incident in incidents])
        return await super().open_related_note_incidents(incidents)


class LookupCountingIndex(IndexSpy):
    """Counts the ``related_note_sources`` lookups, then answers them from the journal's store."""

    def __init__(self, journal: WriteJournal) -> None:
        super().__init__(journal)
        self.lookups = 0

    async def related_note_sources(
        self, project_id: str, earlier_ids: Sequence[str], *, per_earlier: int,
    ) -> Mapping[str, tuple[IndexedRelatedNote, ...]]:
        self.lookups += 1
        return await super().related_note_sources(project_id, earlier_ids, per_earlier=per_earlier)


@pytest_asyncio.fixture(name='journal')
async def journal_fixture(tmp_path: Path) -> AsyncIterator[WriteJournal]:
    opened = await open_journal(tmp_path)
    yield opened
    await opened.close()


@pytest.fixture(name='index_store')
def index_store_fixture(journal: WriteJournal) -> RelatedNoteIndexStore:
    return journal.related_note_index_store()


@pytest.fixture(name='notes')
def notes_fixture() -> RelatedNotesStore:
    return new_notes()


@pytest.fixture(name='service')
def service_fixture(mock_config: Any, build_memory_service: Any, journal: WriteJournal, notes: Any) -> Any:
    return build_memory_service(mock_config, mem0=notes, write_journal=journal)
