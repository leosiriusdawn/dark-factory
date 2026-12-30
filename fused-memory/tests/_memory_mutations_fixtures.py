"""Builders for driving services/memory_mutations.py::MemoryMutations directly."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.services.journaled_ops import EventSink
from fused_memory.services.memory_metadata_census import UnknownKeyStormDetector
from fused_memory.services.memory_mutations import MemoryMutations
from fused_memory.services.write_journal import WriteJournal

# A realistic stored Qdrant point payload: the mem0-owned keys mem0's own
# _update_memory recomputes-or-restores, plus this record's CUSTOM provenance
# keys (the ones a naive content amend silently destroys).
#
# 'category' is deliberately present: EVERY mem0 record carries it (both
# add_memory and add_system_record stamp it from the resolved MemoryCategory),
# and Mem0Backend.search pushes it down to Qdrant as a payload filter. A
# fixture that omitted it would model an unreal record and leave every
# replace-mode test blind to a delta that drops the key.
DEFAULT_POINT_PAYLOAD = {
    'data': 'original content',
    'hash': 'abc123hash',
    'created_at': '2026-01-01T00:00:00+00:00',
    'updated_at': '2026-01-02T00:00:00+00:00',
    'user_id': 'testproject',
    'category': 'observations_and_summaries',
    'kind': 'canonical',
    'src_project': 'dark_factory',
    'topic': 'docs-prd-landing',
}


def mem0_double() -> MagicMock:
    """A MagicMock Mem0 backend with the async surface every memory read and mutation awaits."""
    mem0 = MagicMock()
    mem0.search = AsyncMock(return_value={'results': []})
    mem0.add = AsyncMock(return_value={'results': [{'id': 'mem0-1'}]})
    mem0.get_all = AsyncMock(return_value={'results': []})
    mem0.delete = AsyncMock(return_value={'message': 'deleted'})
    # In-place update surface (task 3088). Without these the service's
    # update_memory path would reach bare non-awaitable MagicMocks and fail
    # with a confusing TypeError instead of a clean assertion.
    mem0.update = AsyncMock(return_value={'message': 'Memory updated successfully!'})
    mem0.redact = AsyncMock(return_value={'message': 'Memory updated successfully!'})
    mem0.set_payload = AsyncMock(return_value=True)
    mem0.delete_payload = AsyncMock(return_value=True)
    mem0.overwrite_payload = AsyncMock(return_value=True)
    # Default read payload carries BOTH mem0-owned keys and custom provenance
    # keys, so the preservation assertions have something to preserve.
    mem0.get_point_by_id = AsyncMock(return_value=dict(DEFAULT_POINT_PAYLOAD))
    # REQUIRED SETUP, not decoration — do not delete.  TWO independent
    # consumers need this deterministic read surface, which is why the
    # defaults are shared:
    #
    #  * leaf ε (task 3198) — `mem0` is a bare MagicMock, so the
    #    canonical-uniqueness re-check at
    #    `apply_memory_metadata_validation` would hit
    #    `await mem0.count_by_metadata(...)` → `TypeError: object
    #    MagicMock can't be used in 'await' expression`, breaking
    #    already-green tests that merely write `canonical: True` (e.g.
    #    TestMemoryMetadataValidationAtSeam::test_valid_metadata_round_trips_to_the_backend).
    #  * leaf δ (task 3197) — `delete_memory`'s child gate awaits
    #    `count_by_metadata` on EVERY mem0 delete, so without this every
    #    pre-existing delete test would fail the same confusing way.
    #
    # `0` / `[]` are the correct default for both: "no incumbent" for ε, and
    # CHILDLESS for δ — which also models the live corpus leaf α measured
    # (`metadata.parent_id` has zero footprint, so no existing record has
    # children).  `_mm_set_canonical_incumbent` and the child-gate tests
    # override them per-test.
    mem0.count_by_metadata = AsyncMock(return_value=0)
    mem0.scroll_by_metadata = AsyncMock(return_value=[])
    return mem0


class FakeMem0Points:
    """A stateful Mem0 point store: reads see what earlier deletes and updates left behind."""

    def __init__(self, points: Mapping[str, Mapping[str, Any]]) -> None:
        self.points = {point_id: dict(payload) for point_id, payload in points.items()}

    def _matching(self, filters: Mapping[str, Any]) -> list[str]:
        return [
            point_id for point_id, payload in self.points.items()
            if all(payload.get(key) == value for key, value in filters.items())
        ]

    async def get_point_by_id(self, memory_id: str, scope: Any) -> dict | None:
        payload = self.points.get(memory_id)
        return None if payload is None else dict(payload)

    async def count_by_metadata(self, scope: Any, filters: Mapping[str, Any]) -> int:
        return len(self._matching(filters))

    async def scroll_by_metadata(
        self, scope: Any, filters: Mapping[str, Any], limit: int = 1000,
    ) -> list[dict]:
        return [
            {'id': point_id, 'created_at': self.points[point_id].get('created_at'),
             'metadata': dict(self.points[point_id])}
            for point_id in self._matching(filters)[:limit]
        ]

    async def delete(self, memory_id: str, scope: Any) -> dict:
        self.points.pop(memory_id, None)
        return {'message': 'Memory deleted successfully!'}

    async def update(self, memory_id: str, content: str, scope: Any, *, metadata: Any = None) -> dict:
        self.points[memory_id] = {**self.points[memory_id], 'data': content}
        return {'message': 'Memory updated successfully!'}

    async def redact(self, memory_id: str, content: str, scope: Any, *, metadata: Any = None) -> dict:
        return await FakeMem0Points.update(self, memory_id, content, scope, metadata=metadata)


class RecordingStormEscalator:
    """Stands in for Mem0UpdateStormEscalator: records how it was built and every storm it was told of."""

    def __init__(self, **kwargs: Any) -> None:
        self.constructed_with = kwargs
        self.reports: list[dict] = []
        self.raise_on_report: Exception | None = None

    def report_storm(self, **kwargs: Any) -> str:
        self.reports.append(kwargs)
        if self.raise_on_report is not None:
            raise self.raise_on_report
        return 'esc-1'


def build_memory_mutations(
    config: FusedMemoryConfig,
    mem0: Any,
    *,
    graphiti: Any = None,
    write_journal: Any = None,
    known_projects: Mapping[str, str] | None = None,
    events: EventSink | None = None,
    metadata_storm: UnknownKeyStormDetector | None = None,
    update_storm_clock: Callable[[], float] = time.time,
) -> MemoryMutations:
    """MemoryMutations over *mem0*; graphiti defaults to a MagicMock, the journal to a spec'd AsyncMock, the projects to {}, the sink to an unwired one, the detector to a fresh one from *config*."""
    return MemoryMutations(
        mem0=mem0,
        graphiti=MagicMock() if graphiti is None else graphiti,
        write_journal=AsyncMock(spec=WriteJournal) if write_journal is None else write_journal,
        config=config,
        known_projects={} if known_projects is None else known_projects,
        events=EventSink() if events is None else events,
        metadata_storm=UnknownKeyStormDetector(
            threshold=config.memory_metadata.unknown_key_storm_threshold,
            window_seconds=config.memory_metadata.unknown_key_storm_window_seconds,
        ) if metadata_storm is None else metadata_storm,
        update_storm_clock=update_storm_clock,
    )
