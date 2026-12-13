"""Every write keeps its declared links (fused-recall plan 2 α, PRD C2; task 12464).

Drives ``MemoryService.add_memory`` and ``add_system_record`` on a real service
and asserts on the metadata the injected Mem0 backend receives. A graph write
keeps its task links in the declared link registry, under the uuid of the
episode graphiti_core actually minted; those rows run the queued write through
a real backend over the stateful ``FakeGraphitiClient``, as
``tests/test_add_episode_uuid_identity.py`` does.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _fm_helpers import mock_memory_backends
from _graphiti_fake import FakeGraphitiClient

from fused_memory.models.enums import MemoryCategory
from fused_memory.models.memory import ClassificationResult
from fused_memory.services.declared_link_registry import DeclaredLinkRegistry
from fused_memory.services.queued_writes import QueuedEpisodeWrite, QueuedGraphitiMemoryWrite
from fused_memory.services.write_journal import WriteJournal
from fused_memory.utils.canonical_labels import Referent
from fused_memory.utils.referent_resolution import DeclaredLink, Relation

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


# ---------------------------------------------------------------------------
# A graph write's task links, kept under its episode (B2, registry half)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def link_registry(tmp_path):
    registry = DeclaredLinkRegistry(data_dir=tmp_path / 'declared-links')
    await registry.initialize()
    yield registry
    await registry.close()


class _FailingRegistry:
    """A registry whose every record fails, as a full disk would."""

    async def record(self, *args: Any, **kwargs: Any) -> None:
        raise OSError('disk full')


def _graph_service(build_memory_service, config, journal, registry, make_backend_over_fake_graphiti):
    fake = FakeGraphitiClient()
    svc = build_memory_service(
        config,
        graphiti=make_backend_over_fake_graphiti(config, fake),
        mem0=MagicMock(),
        write_journal=journal,
        declared_link_registry=registry,
    )
    svc.durable_queue = MagicMock()
    svc.durable_queue.enqueue = AsyncMock(return_value=1)
    return svc, fake


@pytest.fixture
def graph_service(
    build_memory_service, mock_config, write_journal, link_registry, make_backend_over_fake_graphiti,
):
    return _graph_service(
        build_memory_service, mock_config, write_journal, link_registry,
        make_backend_over_fake_graphiti,
    )


def _enqueued(svc) -> QueuedEpisodeWrite | QueuedGraphitiMemoryWrite:
    svc.durable_queue.enqueue.assert_called_once()
    value = svc.durable_queue.enqueue.call_args.args[0]
    assert isinstance(value, QueuedEpisodeWrite | QueuedGraphitiMemoryWrite)
    return value


async def _execute(svc, fake) -> tuple[str, QueuedEpisodeWrite | QueuedGraphitiMemoryWrite]:
    """Run the enqueued write; the uuid graphiti_core minted, and the value run."""
    value = _enqueued(svc)
    await svc._execute_graphiti_write(value)
    [episode_uuid] = fake.episodes
    return episode_uuid, value


@pytest.mark.asyncio
async def test_a_graph_memory_keeps_its_link_under_the_minted_episode(graph_service, link_registry):
    svc, fake = graph_service

    await svc.add_memory(
        content='Task 3127 chose retries in the caller.',
        category='decisions_and_rationale',
        project_id=_PROJECT,
        declared_referents=[{'id': 3127, 'relation': 'fix'}],
    )
    episode_uuid, _ = await _execute(svc, fake)

    assert await link_registry.links_for_episodes([episode_uuid]) == {
        episode_uuid: (DeclaredLink(Referent(number='3127', project_id=_PROJECT), Relation.FIX),),
    }


@pytest.mark.asyncio
async def test_an_episode_with_a_bare_declaration_records_no_relation(graph_service, link_registry):
    svc, fake = graph_service

    await svc.add_episode(
        content='Task 3127 parked the merge lane overnight.',
        project_id=_PROJECT,
        declared_referents=[{'id': 3127}],
    )
    episode_uuid, _ = await _execute(svc, fake)

    assert await link_registry.links_for_episodes([episode_uuid]) == {
        episode_uuid: (DeclaredLink(Referent(number='3127', project_id=_PROJECT), None),),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'metadata',
    [pytest.param({'task_id': '3127'}, id='metadata-task-id'), pytest.param(None, id='content-scan')],
)
async def test_only_a_declaration_is_a_declared_link(graph_service, link_registry, metadata):
    svc, fake = graph_service

    await svc.add_memory(
        content='Task 3127 chose retries in the caller.',
        category='decisions_and_rationale',
        project_id=_PROJECT,
        metadata=metadata,
    )
    episode_uuid, value = await _execute(svc, fake)

    assert value.referents.refs, 'the write resolved no referent; this row tests nothing'
    assert await link_registry.links_for_episodes([episode_uuid]) == {episode_uuid: ()}


@pytest.mark.asyncio
async def test_a_failing_registry_costs_the_links_not_the_write(
    build_memory_service, mock_config, write_journal, make_backend_over_fake_graphiti,
):
    svc, fake = _graph_service(
        build_memory_service, mock_config, write_journal, _FailingRegistry(),
        make_backend_over_fake_graphiti,
    )

    await svc.add_memory(
        content='Task 3127 chose retries in the caller.',
        category='decisions_and_rationale',
        project_id=_PROJECT,
        declared_referents=[{'id': 3127, 'relation': 'fix'}],
    )
    value = _enqueued(svc)
    await svc._execute_graphiti_write(value)

    assert len(fake.episodes) == 1
    assert value.envelope.write_op_id is not None
    ops = await write_journal.get_backend_ops_for_write_op(value.envelope.write_op_id)
    registry_ops = [op for op in ops if op['backend'] == 'declared_link_registry']
    assert [op['success'] for op in registry_ops] == [0]
    assert 'disk full' in registry_ops[0]['error']
    assert any(op['backend'] == 'graphiti' and op['success'] == 1 for op in ops)


@pytest.mark.asyncio
async def test_initialize_opens_a_registry_when_none_is_injected(build_memory_service, mock_config):
    svc = build_memory_service(mock_config, **mock_memory_backends())
    try:
        assert svc.declared_link_registry is None

        await svc.initialize()

        registry = svc.declared_link_registry
        assert isinstance(registry, DeclaredLinkRegistry)
        await registry.record('ep-1', [DeclaredLink(Referent(number='7'))], project_id=_PROJECT)
        assert await registry.links_for_episodes(['ep-1']) == {
            'ep-1': (DeclaredLink(Referent(number='7', project_id=_PROJECT), None),),
        }
    finally:
        await svc.close()


@pytest.mark.asyncio
async def test_close_closes_the_registry(build_memory_service, mock_config, link_registry):
    svc = build_memory_service(
        mock_config, **mock_memory_backends(), declared_link_registry=link_registry,
    )

    await svc.close()

    with pytest.raises(RuntimeError):
        await link_registry.links_for_episodes(['ep-1'])
