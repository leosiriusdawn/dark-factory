"""Server-assigned ordinal for an ``add_memory`` write into a ``metadata.topic`` (task 5483).

Peers that numbered themselves in prose ("the FIFTH failure mode") by
eyeballing their topic claimed the same ordinal several times over; the server
numbers them instead, as structured metadata.

Invariant: an issued ordinal exceeds every live member's stamped ordinal and
the topic's live member count, so it is unique among live members and
increasing, but not dense.

Residual: the high-water covering writes allocated before they land is
per-process, which holds because the server is the only sanctioned writer, as
``server/topic_cluster_store.py`` notes for its own store.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from fused_memory.memory_metadata import EXPERIMENTAL_KEY_PREFIX

__all__ = [
    'TOPIC_ORDINAL_ACK_KEY',
    'TOPIC_ORDINAL_METADATA_KEY',
    'TopicMemberReader',
    'TopicOrdinal',
    'TopicOrdinalAllocator',
]

#: Server-owned: ``add_memory`` discards any value a caller supplies.
TOPIC_ORDINAL_METADATA_KEY = f'{EXPERIMENTAL_KEY_PREFIX}topic_ordinal'
TOPIC_ORDINAL_ACK_KEY = 'topic_ordinal'

_MEMBER_SCAN_LIMIT = 1000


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


def _stamped_ordinal(row: object) -> int:
    metadata = row.get('metadata') if isinstance(row, Mapping) else None
    value = metadata.get(TOPIC_ORDINAL_METADATA_KEY) if isinstance(metadata, Mapping) else None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return 0


class TopicOrdinalAllocator:
    """Issues ordinals for one server; its high-water is keyed per (project, topic)."""

    def __init__(self) -> None:
        self._issued: dict[tuple[str, str], int] = {}

    async def allocate(
        self, reader: TopicMemberReader, *, project_id: str, topic: str,
    ) -> TopicOrdinal:
        rows = await reader.get_memories_by_metadata(
            project_id=project_id, filters={'topic': topic}, limit=_MEMBER_SCAN_LIMIT,
        )
        key = (project_id, topic)
        floor = max(
            len(rows),
            max(map(_stamped_ordinal, rows), default=0),
            self._issued.get(key, 0),
        )
        ordinal = floor + 1
        self._issued[key] = ordinal
        return TopicOrdinal(topic=topic, ordinal=ordinal, members_before=len(rows))
