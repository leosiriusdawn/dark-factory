"""Appends a disputing record's id to the record it disputes, at add_memory or when a deferred write's retry lands.

Write triage's attach guard stores a refused contest standalone, so nothing
links the two records; this mark is what tells the disputed record's readers.
The text is never edited, and the record is not replaced. Like
``services/supersession_mark.py``, it runs after the write lands and never
raises: failing the call by then would invent a write failure.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Protocol

from shared.memory_dispute import disputing_record_ids

from fused_memory.backends.identity_lock import in_process_lock
from fused_memory.memory_metadata import DISPUTED_BY_METADATA_KEY, disputed_record_id
from fused_memory.models.memory import Mem0WriteState
from fused_memory.services.consolidation_ops import MemoryUpdater, patch_memory_metadata
from fused_memory.services.supersession_mark import MARK_RETRY_SOURCE
from fused_memory.services.write_journal import decode_mem0_intent_metadata

if TYPE_CHECKING:
    from fused_memory.models.memory import AddMemoryResponse
    from fused_memory.services.mem0_add_outcome import Mem0AddOutcome

__all__ = [
    'DISPUTE_ACK_KEY',
    'DisputeMark',
    'DisputeMarkStore',
    'DisputeStatus',
    'DisputeUnmarkedReason',
    'mark_disputed',
    'mark_disputed_after_retry',
]

logger = logging.getLogger(__name__)

DISPUTE_ACK_KEY = 'dispute'


class DisputeStatus(StrEnum):
    MARKED = 'marked'
    #: The write's Mem0 leg is queued for retry; the record is marked when it lands.
    PENDING_RETRY = 'pending_retry'
    UNMARKED = 'unmarked'


class DisputeUnmarkedReason(StrEnum):
    NO_DISPUTING_RECORD = 'no_disputing_mem0_record'
    NO_PROJECT_ID = 'no_project_id'
    READ_FAILED = 'read_failed'
    RECORD_GONE = 'record_gone'
    PATCH_FAILED = 'patch_failed'


@dataclass(frozen=True)
class DisputeMark:
    """What one write's dispute did to the record it disputes."""

    disputes: str
    #: The disputing record's Mem0 id; ``None`` when the write did not land exactly one.
    disputed_by: str | None
    status: DisputeStatus
    #: Set, with ``error``, exactly when ``status`` is ``UNMARKED``.
    reason: DisputeUnmarkedReason | None = None
    error: str | None = None

    def to_ack(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            'disputes': self.disputes,
            'disputed_by': self.disputed_by,
            'status': self.status.value,
        }
        if self.reason is not None:
            body.update(reason=self.reason.value, error=self.error)
        return {DISPUTE_ACK_KEY: body}


class DisputeMarkStore(MemoryUpdater, Protocol):
    """What a dispute mark reads and patches of the memory service."""

    async def get_memory_by_id(
        self, *, project_id: str, memory_id: str,
    ) -> dict[str, Any] | None: ...


async def mark_disputed(
    memory_service: DisputeMarkStore,
    *,
    metadata: Any,
    written: AddMemoryResponse,
    project_id: str,
    agent_id: str | None,
    session_id: str | None,
    causation_id: str | None,
    source: str,
) -> DisputeMark | None:
    """List the id *written* landed on the record *metadata* disputes; ``None`` when it disputes none."""
    disputed_id = disputed_record_id(metadata)
    if disputed_id is None:
        return None
    if written.mem0_write_state is Mem0WriteState.PENDING_RETRY:
        logger.info(
            'dispute_mark: the write is pending Mem0 retry; %s is marked when it lands',
            disputed_id,
        )
        return DisputeMark(disputed_id, None, DisputeStatus.PENDING_RETRY)
    return await _mark(
        memory_service,
        disputed_id,
        disputing_ids=written.memory_ids,
        project_id=project_id,
        agent_id=agent_id,
        session_id=session_id,
        causation_id=causation_id,
        source=source,
    )


async def mark_disputed_after_retry(
    memory_service: DisputeMarkStore,
    intent: Mapping[str, Any],
    outcome: Mem0AddOutcome,
) -> DisputeMark | None:
    """:func:`mark_disputed` for a deferred write's journaled *intent*, once it has landed.

    Attributed to the intent's project, agent, session and causation, under
    :data:`MARK_RETRY_SOURCE`. An intent naming no project marks nothing: the
    disputed record's project is unknown.
    """
    disputed_id = disputed_record_id(decode_mem0_intent_metadata(intent))
    if disputed_id is None:
        return None
    return await _mark(
        memory_service,
        disputed_id,
        disputing_ids=outcome.memory_ids,
        project_id=intent.get('project_id') or None,
        agent_id=intent.get('agent_id'),
        session_id=intent.get('session_id'),
        causation_id=intent.get('causation_id'),
        source=MARK_RETRY_SOURCE,
    )


@dataclass(frozen=True)
class _Failure:
    reason: DisputeUnmarkedReason
    error: str


async def _mark(
    memory_service: DisputeMarkStore,
    disputed_id: str,
    *,
    disputing_ids: Sequence[str],
    project_id: str | None,
    agent_id: str | None,
    session_id: str | None,
    causation_id: str | None,
    source: str,
) -> DisputeMark:
    disputing_id = disputing_ids[0] if len(disputing_ids) == 1 else None
    if disputing_id is None:
        failure = _Failure(
            DisputeUnmarkedReason.NO_DISPUTING_RECORD,
            f'the write landed {len(disputing_ids)} Mem0 ids; a mark needs exactly one',
        )
    elif project_id is None:
        failure = _Failure(
            DisputeUnmarkedReason.NO_PROJECT_ID, 'the write names no project to mark in',
        )
    else:
        failure = await _append(
            memory_service,
            disputed_id,
            disputing_id,
            project_id=project_id,
            agent_id=agent_id,
            session_id=session_id,
            causation_id=causation_id,
            source=source,
        )
    if failure is None:
        return DisputeMark(disputed_id, disputing_id, DisputeStatus.MARKED)
    logger.warning(
        'dispute_mark: disputing=%r left %s unmarked: %s (%s)',
        disputing_id, disputed_id, failure.reason.value, failure.error,
    )
    return DisputeMark(
        disputed_id, disputing_id, DisputeStatus.UNMARKED, failure.reason, failure.error,
    )


async def _append(
    memory_service: DisputeMarkStore,
    disputed_id: str,
    disputing_id: str,
    *,
    project_id: str,
    agent_id: str | None,
    session_id: str | None,
    causation_id: str | None,
    source: str,
) -> _Failure | None:
    """Add *disputing_id* to the record's list; ``None`` when it is listed.

    ``update_memory`` can only replace the list, so the read and the patch hold
    one lock, and a list that could not be read is never overwritten.
    """
    async with in_process_lock(DISPUTED_BY_METADATA_KEY, f'{project_id}/{disputed_id}'):
        try:
            record = await memory_service.get_memory_by_id(
                project_id=project_id, memory_id=disputed_id,
            )
        except Exception as exc:
            return _Failure(DisputeUnmarkedReason.READ_FAILED, f'{type(exc).__name__}: {exc}')
        if record is None:
            return _Failure(
                DisputeUnmarkedReason.RECORD_GONE, f'{disputed_id} is no longer in the store',
            )
        listed = disputing_record_ids(record.get('metadata'))
        if disputing_id in listed:
            return None
        failure = await patch_memory_metadata(
            memory_service,
            memory_id=disputed_id,
            project_id=project_id,
            patch={DISPUTED_BY_METADATA_KEY: [*listed, disputing_id]},
            agent_id=agent_id,
            session_id=session_id,
            causation_id=causation_id,
            source=source,
        )
    if failure is None:
        return None
    return _Failure(
        DisputeUnmarkedReason.PATCH_FAILED, f"{failure['error_type']}: {failure['error']}",
    )
