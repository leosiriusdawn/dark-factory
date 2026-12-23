"""Server-assigned ordinal for an ``add_memory`` write into a ``metadata.topic`` (task 5483).

Peers that numbered themselves in prose ("the FIFTH failure mode") by
eyeballing their topic claimed the same ordinal several times over; the server
numbers them instead, as structured metadata.

Invariant: an issued ordinal exceeds every live member's stamped ordinal and
the topic's live member count, so it is unique among live members and
increasing, but not dense.

Residual: the high-water covering writes allocated before they land is
per-process, which holds because the server is the only sanctioned writer, as
``server/topic_cluster_store.py`` notes for its own store. And only ordinals
issued here are covered: a peer re-homed by ``update_memory``'s
``metadata_patch`` keeps the ``x_topic_ordinal`` of its old topic, and
consolidation's ``extra_peer_meta`` can patch the key by hand, so either can
duplicate a live ordinal; allocations after it still exceed it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from fused_memory.memory_metadata import EXPERIMENTAL_KEY_PREFIX
from fused_memory.models.enums import MemoryCategory, routes_to_mem0
from fused_memory.topic_slug import is_valid_topic_slug

__all__ = [
    'TOPIC_ORDINAL_ACK_KEY',
    'TOPIC_ORDINAL_METADATA_KEY',
    'TopicMemberReader',
    'TopicOrdinal',
    'TopicOrdinalAllocator',
    'TopicOrdinalUnavailable',
    'TopicOrdinalUnavailableReason',
    'ordinal_topic',
]

logger = logging.getLogger(__name__)

#: Server-owned: ``add_memory`` discards any value a caller supplies.
TOPIC_ORDINAL_METADATA_KEY = f'{EXPERIMENTAL_KEY_PREFIX}topic_ordinal'
TOPIC_ORDINAL_ACK_KEY = 'topic_ordinal'

_MEMBER_SCAN_LIMIT = 1000

#: A read failing with one of these is a wiring bug, not a transient backend fault.
_WIRING_ERRORS = (TypeError, AttributeError, NameError)


class TopicOrdinalUnavailableReason(StrEnum):
    """Why a topic write went unnumbered; echoed as the ack's ``unavailable``."""

    READ_FAILED = 'read_failed'
    NOT_A_LIST = 'not_a_list'
    #: Persists for the topic until members leave it.
    WINDOW_FULL = 'window_full'


def ordinal_topic(
    metadata: Mapping[str, Any] | None, *, category: str | None, dual_write: bool,
) -> str | None:
    """The topic slug a write is numbered within, or ``None`` when it is not numbered.

    Only an explicit category is eligible, because a ``category=None`` write is
    classified below this seam; and only a write that reaches Mem0, because the
    membership an ordinal is allocated from is read from Mem0 alone.
    """
    if not isinstance(metadata, Mapping) or category is None:
        return None
    topic = metadata.get('topic')
    if not is_valid_topic_slug(topic):
        return None
    if not routes_to_mem0(MemoryCategory(category), dual_write=dual_write):
        return None
    return topic


class TopicMemberReader(Protocol):
    async def get_memories_by_metadata(
        self, *, project_id: str, filters: dict, limit: int,
    ) -> list[dict]: ...


@dataclass(frozen=True)
class TopicOrdinal:
    topic: str
    ordinal: int
    members_before: int

    def to_ack(self) -> dict[str, Any]:
        return {
            'topic': self.topic,
            'ordinal': self.ordinal,
            'members_before': self.members_before,
        }

    def stamped(self, metadata: Mapping[str, Any] | None) -> dict[str, Any]:
        return {**(metadata or {}), TOPIC_ORDINAL_METADATA_KEY: self.ordinal}


@dataclass(frozen=True)
class TopicOrdinalUnavailable:
    topic: str
    reason: TopicOrdinalUnavailableReason

    def to_ack(self) -> dict[str, Any]:
        return {'topic': self.topic, 'unavailable': self.reason.value}

    def stamped(self, metadata: Mapping[str, Any] | None) -> dict[str, Any]:
        return dict(metadata or {})


def _stamped_ordinal(row: object) -> int:
    metadata = row.get('metadata') if isinstance(row, Mapping) else None
    value = metadata.get(TOPIC_ORDINAL_METADATA_KEY) if isinstance(metadata, Mapping) else None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return 0


class TopicOrdinalAllocator:
    """Issues ordinals for one server; its high-water is keyed per (project, topic).

    Fails open: when the topic's membership cannot be read in full, no ordinal
    can be shown unique, so it returns :class:`TopicOrdinalUnavailable`, never
    raises, and the write it was asked for still lands. That holds for wiring
    bugs too, since a missing number never justifies refusing a write; they,
    and a topic's first full window, are logged at ERROR instead.
    """

    def __init__(self) -> None:
        self._issued: dict[tuple[str, str], int] = {}
        self._window_full_reported: set[tuple[str, str]] = set()

    async def allocate(
        self, reader: TopicMemberReader, *, project_id: str, topic: str,
    ) -> TopicOrdinal | TopicOrdinalUnavailable:
        try:
            rows = await reader.get_memories_by_metadata(
                project_id=project_id, filters={'topic': topic}, limit=_MEMBER_SCAN_LIMIT,
            )
        except Exception as exc:
            logger.log(
                logging.ERROR if isinstance(exc, _WIRING_ERRORS) else logging.WARNING,
                'topic_ordinal: membership read failed for project=%r topic=%r; '
                'the write lands unnumbered',
                project_id, topic, exc_info=True,
            )
            return TopicOrdinalUnavailable(
                topic=topic, reason=TopicOrdinalUnavailableReason.READ_FAILED,
            )
        if not isinstance(rows, list):
            logger.warning(
                'topic_ordinal: membership read for project=%r topic=%r returned %s, '
                'not a list; the write lands unnumbered',
                project_id, topic, type(rows).__name__,
            )
            return TopicOrdinalUnavailable(
                topic=topic, reason=TopicOrdinalUnavailableReason.NOT_A_LIST,
            )
        key = (project_id, topic)
        if len(rows) >= _MEMBER_SCAN_LIMIT:
            logger.log(
                logging.WARNING if key in self._window_full_reported else logging.ERROR,
                'topic_ordinal: project=%r topic=%r filled the %d-row membership window, '
                'so an ordinal could collide; its writes land unnumbered',
                project_id, topic, _MEMBER_SCAN_LIMIT,
            )
            self._window_full_reported.add(key)
            return TopicOrdinalUnavailable(
                topic=topic, reason=TopicOrdinalUnavailableReason.WINDOW_FULL,
            )
        floor = max(
            len(rows),
            max(map(_stamped_ordinal, rows), default=0),
            self._issued.get(key, 0),
        )
        ordinal = floor + 1
        self._issued[key] = ordinal
        return TopicOrdinal(topic=topic, ordinal=ordinal, members_before=len(rows))
