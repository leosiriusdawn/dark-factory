"""A Mem0 double at the backend seam that keeps its points, for tests over a real MemoryService.

``NotesStore`` answers ``add``, ``get_point_by_id``, its batched sibling
``get_points_by_ids``, ``scroll_by_metadata``, ``search`` and the three payload primitives ``MemoryService.update_memory``
writes through: ``set_payload`` (merge), ``delete_payload`` and
``overwrite_payload`` (replace). A point's ``project_id`` stands in for the
Qdrant collection its scope names, so an overwrite keeps the point in its
scope's project, as a real point stays in its collection.

Its scroll applies Qdrant's MatchValue semantics: a filter value matches an
equal scalar or a member of a list payload (pinned against real Qdrant by
``tests/test_mem0_client.py::TestScrollByMetadataMatchesAListMember``).
``get_points_by_ids`` answers only points of the scope's project, as a real
per-project collection would, and counts its calls in ``batch_reads`` so a test
can bound hydration fanout.
Its search answers every point of the scope's project, in insertion order, in
the processed shape ``services/memory_reads.py::MemoryReads._search_mem0`` reads.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from fused_memory.backends.mem0_client import split_managed_metadata


def _matches(payload_value: Any, wanted: Any) -> bool:
    return payload_value == wanted or (isinstance(payload_value, list) and wanted in payload_value)


class NotesStore:
    """Mem0 at the backend seam: keeps points and serves a MatchValue payload-filter scroll."""

    def __init__(self) -> None:
        self.points: dict[str, dict[str, Any]] = {}
        self.batch_reads: int = 0

    def put(self, memory_id: str, payload: dict[str, Any]) -> None:
        self.points[memory_id] = payload

    async def add(self, content: str, scope: Any, metadata: dict[str, Any] | None = None) -> dict:
        memory_id = str(uuid.uuid4())
        self.put(memory_id, {
            **(metadata or {}),
            'project_id': scope.project_id,
            'data': content,
            'created_at': datetime.now(UTC).isoformat(),
        })
        return {'results': [{'id': memory_id, 'memory': content, 'event': 'ADD'}]}

    async def get_point_by_id(self, memory_id: str, scope: Any) -> dict | None:
        payload = self.points.get(memory_id)
        return None if payload is None else dict(payload)

    async def get_points_by_ids(self, memory_ids: Any, scope: Any) -> dict[str, dict[str, Any]]:
        self.batch_reads += 1
        return {
            memory_id: dict(self.points[memory_id])
            for memory_id in memory_ids
            if memory_id in self.points
            and self.points[memory_id].get('project_id') == scope.project_id
        }

    async def scroll_by_metadata(
        self, scope: Any, filters: dict[str, Any], limit: int = 1000, *, with_vectors: bool = False,
    ) -> list[dict[str, Any]]:
        rows = [
            {'id': memory_id, 'created_at': payload['created_at'], 'metadata': dict(payload)}
            for memory_id, payload in self.points.items()
            if payload['project_id'] == scope.project_id
            and all(_matches(payload.get(key), value) for key, value in filters.items())
        ]
        return rows[:limit]

    async def search(
        self, query: str, scope: Any, limit: int, categories: list[str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        results = []
        for memory_id, payload in self.points.items():
            if payload['project_id'] != scope.project_id:
                continue
            managed, custom = split_managed_metadata(payload)
            if categories and custom.get('category') not in categories:
                continue
            results.append({
                'id': memory_id,
                'memory': managed.get('data', ''),
                'score': 1.0,
                'metadata': custom,
                'created_at': managed.get('created_at'),
                'user_id': scope.project_id,
            })
        return {'results': results[:limit]}

    async def set_payload(self, memory_id: str, payload: dict[str, Any], scope: Any) -> bool:
        self.points[memory_id] = {**self.points[memory_id], **payload}
        return True

    async def delete_payload(self, memory_id: str, keys: list[str], scope: Any) -> bool:
        self.points[memory_id] = {
            key: value for key, value in self.points[memory_id].items() if key not in keys
        }
        return True

    async def overwrite_payload(self, memory_id: str, payload: dict[str, Any], scope: Any) -> bool:
        self.points[memory_id] = {**payload, 'project_id': scope.project_id}
        return True
