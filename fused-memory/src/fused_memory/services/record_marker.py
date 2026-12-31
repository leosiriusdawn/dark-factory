"""What a landed write needs before it can mark an earlier record: one Mem0 id to name, and a project to patch in.

Shared by ``services/supersession_mark.py`` and ``services/dispute_mark.py``.
Which records are marked, and what each patch holds, stays with them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fused_memory.services.consolidation_ops import MemoryUpdater, patch_memory_metadata

if TYPE_CHECKING:
    from fused_memory.services.mem0_add_outcome import Mem0AddOutcome

__all__ = ['MARK_RETRY_SOURCE', 'CannotMark', 'RecordMarker', 'marker_after_retry', 'marker_for']

#: The journal source of any mark the retry pass applies; the intent row does
#: not journal the original write's source.
MARK_RETRY_SOURCE = 'mem0_write_retry'


@dataclass(frozen=True)
class CannotMark:
    """A write that can mark nothing, because it did not land exactly one record or because it names no project."""

    #: The one Mem0 id of a write that names no project; ``None`` when there is no such one id.
    landed_id: str | None
    error: str


@dataclass(frozen=True)
class RecordMarker:
    """The record a write landed, and the project and attribution its marks are patched under."""

    landed_id: str
    project_id: str
    agent_id: str | None
    session_id: str | None
    causation_id: str | None
    source: str

    async def patch(
        self, memory_service: MemoryUpdater, memory_id: str, patch: dict[str, Any],
    ) -> str | None:
        """Merge *patch* into one record's metadata; the failure's text, never raised, or ``None``."""
        failure = await patch_memory_metadata(
            memory_service,
            memory_id=memory_id,
            project_id=self.project_id,
            patch=patch,
            agent_id=self.agent_id,
            session_id=self.session_id,
            causation_id=self.causation_id,
            source=self.source,
        )
        return None if failure is None else f"{failure['error_type']}: {failure['error']}"


def marker_for(
    landed_ids: Sequence[str],
    *,
    project_id: str | None,
    agent_id: str | None,
    session_id: str | None,
    causation_id: str | None,
    source: str,
) -> RecordMarker | CannotMark:
    """The marker of a write that landed *landed_ids*, or why it can mark nothing."""
    if len(landed_ids) != 1:
        return CannotMark(
            None, f'the write landed {len(landed_ids)} Mem0 ids; a mark needs exactly one',
        )
    [landed_id] = landed_ids
    if project_id is None:
        return CannotMark(landed_id, 'the write names no project to mark in')
    return RecordMarker(
        landed_id=landed_id,
        project_id=project_id,
        agent_id=agent_id,
        session_id=session_id,
        causation_id=causation_id,
        source=source,
    )


def marker_after_retry(
    intent: Mapping[str, Any], outcome: Mem0AddOutcome,
) -> RecordMarker | CannotMark:
    """:func:`marker_for` a deferred write, attributed as its journaled *intent* is, under :data:`MARK_RETRY_SOURCE`."""
    return marker_for(
        outcome.memory_ids,
        project_id=intent.get('project_id') or None,
        agent_id=intent.get('agent_id'),
        session_id=intent.get('session_id'),
        causation_id=intent.get('causation_id'),
        source=MARK_RETRY_SOURCE,
    )
