"""Shared builders for the related-note suites: ids, references and real stores.

Used by ``tests/test_related_note_lifecycle.py`` and ``tests/test_related_notes.py``.
The journal is a real ``WriteJournal`` over a caller's ``tmp_path``; the Mem0
double is ``tests/server/notes_store_harness.py::NotesStore``; the service is a
real ``MemoryService`` built through the conftest ``build_memory_service``
fixture factory.
"""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from server.notes_store_harness import NotesStore

from fused_memory.maintenance.link_heal_store import text_sha256
from fused_memory.memory_metadata import RelatedNoteReference
from fused_memory.server.triage_prompts import PROMPTS_VERSION
from fused_memory.services.write_journal import WriteJournal

PROJECT = 'dark_factory'
OTHER_PROJECT = 'reify'
POLICY_VERSION = PROMPTS_VERSION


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


def new_notes() -> NotesStore:
    return NotesStore()


def build_service(build_memory_service: Any, config: Any, *, notes: Any, journal: Any) -> Any:
    """A real ``MemoryService`` over *notes* and *journal* (never initialised)."""
    return build_memory_service(config, mem0=notes, write_journal=journal)
