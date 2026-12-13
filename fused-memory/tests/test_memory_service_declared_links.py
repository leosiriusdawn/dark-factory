"""Every notes write keeps its declared links (fused-recall plan 2 α, PRD C2; task 12464).

Drives ``MemoryService.add_memory`` and ``add_system_record`` on a real service
and asserts on the metadata the injected Mem0 backend receives.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from fused_memory.models.enums import MemoryCategory
from fused_memory.models.memory import ClassificationResult
from fused_memory.services.write_journal import WriteJournal

_PROJECT = 'dark_factory'
_DECLARED = [{'id': 3127, 'relation': 'blocker'}, {'kind': 'file', 'path': 'scripts/x.py'}]
_STAMPED = {
    'task_links': ['dark_factory:3127'],
    'task_link_relations': {'dark_factory:3127': 'blocker'},
    'file_links': ['scripts/x.py'],
}
_LINK_KEYS = frozenset(_STAMPED)


class _RecordingMem0:
    """The ``Mem0Backend`` write seam: keeps the metadata each write method received."""

    def __init__(self) -> None:
        self.received: list[tuple[str, dict[str, Any]]] = []

    def _record(self, method: str, metadata: dict[str, Any]) -> dict[str, Any]:
        self.received.append((method, dict(metadata)))
        return {'results': [{'id': f'mem0-{len(self.received)}', 'event': 'ADD'}]}

    async def add(self, *, content: str, scope: Any, metadata: dict[str, Any]) -> dict[str, Any]:
        return self._record('add', metadata)

    async def add_system_record(
        self, *, content: str, scope: Any, metadata: dict[str, Any],
    ) -> dict[str, Any]:
        return self._record('add_system_record', metadata)


@pytest_asyncio.fixture
async def write_journal(tmp_path):
    journal = WriteJournal(tmp_path / 'wj_declared_links')
    await journal.initialize()
    yield journal
    await journal.close()


@pytest.fixture
def mem0() -> _RecordingMem0:
    return _RecordingMem0()


@pytest.fixture
def service(build_memory_service, mock_config, write_journal, mem0):
    svc = build_memory_service(
        mock_config, graphiti=MagicMock(), mem0=mem0, write_journal=write_journal,
    )
    svc.durable_queue = MagicMock()
    svc.durable_queue.enqueue = AsyncMock(return_value=1)
    return svc


def _classify_as(service, category: MemoryCategory) -> None:
    service.classifier.classify = AsyncMock(
        return_value=ClassificationResult(primary=category, confidence=0.95),
    )


def _only_metadata(mem0: _RecordingMem0, method: str = 'add') -> dict[str, Any]:
    [(received_method, metadata)] = mem0.received
    assert received_method == method
    return metadata


def _links(metadata: dict[str, Any]) -> dict[str, Any]:
    return {key: metadata[key] for key in _LINK_KEYS if key in metadata}


@pytest.mark.asyncio
async def test_an_explicit_notes_write_keeps_its_links(service, mem0):
    await service.add_memory(
        content='On 2026-12-13 task 3127 kept the merge lane parked.',
        category='observations_and_summaries',
        project_id=_PROJECT,
        declared_referents=_DECLARED,
    )

    assert _links(_only_metadata(mem0)) == _STAMPED


@pytest.mark.asyncio
async def test_a_write_classified_to_notes_keeps_its_links(service, mem0):
    _classify_as(service, MemoryCategory.procedural_knowledge)

    await service.add_memory(
        content='Run scripts/x.py before task 3127 lands.',
        project_id=_PROJECT,
        declared_referents=_DECLARED,
    )

    assert _links(_only_metadata(mem0)) == _STAMPED


@pytest.mark.asyncio
async def test_the_notes_copy_of_a_dual_write_keeps_its_links(service, mem0):
    response = await service.add_memory(
        content='Task 3127 chose to park the merge lane.',
        category='decisions_and_rationale',
        project_id=_PROJECT,
        dual_write=True,
        declared_referents=_DECLARED,
    )

    assert _links(_only_metadata(mem0)) == _STAMPED
    assert response.file_links_not_recorded == []


@pytest.mark.asyncio
async def test_a_caller_supplied_link_key_is_not_stored(service, mem0):
    await service.add_memory(
        content='The merge lane parked overnight.',
        category='observations_and_summaries',
        project_id=_PROJECT,
        metadata={'task_links': ['dark_factory:1'], 'file_links': ['forged.py']},
    )

    assert _links(_only_metadata(mem0)) == {}


@pytest.mark.asyncio
async def test_a_caller_supplied_link_key_is_replaced_by_the_declaration(service, mem0):
    await service.add_memory(
        content='On 2026-12-13 task 3127 kept the merge lane parked.',
        category='observations_and_summaries',
        project_id=_PROJECT,
        metadata={'task_links': ['dark_factory:1']},
        declared_referents=_DECLARED,
    )

    assert _links(_only_metadata(mem0)) == _STAMPED


@pytest.mark.asyncio
async def test_a_system_record_strips_a_caller_supplied_link_key(service, mem0):
    await service.add_system_record(
        'a deterministic cycle summary for the merge lane',
        project_id=_PROJECT,
        agent_id='recon-stage-9',
        category='observations_and_summaries',
        metadata={'task_links': ['dark_factory:1'], 'task_link_relations': {'dark_factory:1': 'fix'}},
    )

    assert _links(_only_metadata(mem0, 'add_system_record')) == {}


@pytest.mark.asyncio
async def test_a_write_classified_to_the_graph_reports_its_unrecorded_file_link(service, mem0):
    _classify_as(service, MemoryCategory.decisions_and_rationale)

    response = await service.add_memory(
        content='Task 3127 chose to park the merge lane.',
        project_id=_PROJECT,
        declared_referents=_DECLARED,
    )

    assert mem0.received == []
    assert response.file_links_not_recorded == ['scripts/x.py']
    assert 'not recorded' in response.message
    assert 'scripts/x.py' in response.message


@pytest.mark.asyncio
async def test_a_notes_write_reports_no_unrecorded_file_link(service, mem0):
    response = await service.add_memory(
        content='On 2026-12-13 task 3127 kept the merge lane parked.',
        category='observations_and_summaries',
        project_id=_PROJECT,
        declared_referents=_DECLARED,
    )

    assert response.file_links_not_recorded == []
    assert 'not recorded' not in response.message
