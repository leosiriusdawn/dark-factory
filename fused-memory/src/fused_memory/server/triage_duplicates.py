"""Whether a standalone in the project already holds a note's text: the one duplicate rule (PRD write-triage-shadow §4).

The live writer (``server/triage_writer.py``) asks before it files a note
apart, and the background check (``server/triage_separation_checks.py``) asks
about what was there before a settled separation. The comparison covers the
whole project, whatever the category, and an answer the search could not give
is raised, never read as "no duplicate".
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from fused_memory.maintenance.triage_readers import normalized
from fused_memory.memory_metadata import child_parent_id
from fused_memory.models.memory import MemoryResult

#: The search hits one probe compares.
DUPLICATE_PROBE_LIMIT: Final = 5


class DuplicateProbeUnavailable(RuntimeError):
    """The search failed or came back without its store, so it is not known whether a duplicate exists."""


class DuplicateProbe(Protocol):
    async def __call__(
        self, project_id: str, content: str, *, before: datetime | None = None, excluding: str | None = None,
    ) -> bool:
        """Whether a standalone in *project_id* holds *content*, normalized.

        With *before*, only a record created earlier counts. *excluding* is a
        record id that never counts. Raises :class:`DuplicateProbeUnavailable`.
        """
        ...


def mem0_duplicate_probe(memory_service: Any) -> DuplicateProbe:
    """The production :class:`DuplicateProbe`, a Mem0 search through *memory_service*."""

    async def probe(
        project_id: str, content: str, *, before: datetime | None = None, excluding: str | None = None,
    ) -> bool:
        hits = await _search(memory_service, project_id, content)
        wanted = normalized(content)
        same = [hit for hit in hits if normalized(hit.content) == wanted]
        # A window full of the same text may hide a standalone past its end.
        if len(same) >= DUPLICATE_PROBE_LIMIT:
            return True
        return any(
            child_parent_id(hit.metadata) is None and hit.id != excluding and _already_there(hit, before)
            for hit in same
        )

    return probe


async def _search(memory_service: Any, project_id: str, content: str) -> Sequence[MemoryResult]:
    try:
        hits = await memory_service.search(
            query=content, project_id=project_id, stores=['mem0'], limit=DUPLICATE_PROBE_LIMIT,
            anchor_topics=False,
        )
    except Exception as exc:
        raise DuplicateProbeUnavailable(f'the duplicate search failed ({type(exc).__name__})') from exc
    if hits.degraded:
        raise DuplicateProbeUnavailable('the duplicate search came back degraded')
    return hits


def _already_there(hit: MemoryResult, before: datetime | None) -> bool:
    """Whether *hit* existed before *before*; a record with no readable creation time counts as already there."""
    if before is None or hit.created_at is None:
        return True
    try:
        created = datetime.fromisoformat(hit.created_at)
    except ValueError:
        return True
    return (created if created.tzinfo is not None else created.replace(tzinfo=UTC)) < before
