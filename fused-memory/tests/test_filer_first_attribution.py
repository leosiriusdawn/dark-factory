"""Acceptance: a path under the filing project's own root never makes its task cross-repo.

Task 7515. Drives the real ``TaskInterceptor.submit_task`` against tmp_path
project roots laid out like the stream_touch incident
(``_filer_first_layout.stale_snapshot_registry``).
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
import yaml
from _filer_first_layout import FILER_PROJECT, TASK_27_FILES, stale_snapshot_registry

from fused_memory.middleware.project_prefix_registry import ProjectPrefixRegistry
from fused_memory.middleware.scope_violation_escalator import ScopeViolationEscalator
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.models.scope import ORCHESTRATOR_CONFIG_NAME
from fused_memory.reconciliation.event_buffer import EventBuffer

PROSE = (
    'Record the starter plan into sessions/plans/lp-starter-v1.toml and the '
    'trace into corpus/fixtures/a.trace.toml'
)


class _RecordingEscalator(ScopeViolationEscalator):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[dict[str, Any]] = []

    def report_rejection(self, **kwargs: Any) -> str | None:
        self.calls.append(kwargs)
        return None


class _Stack:
    def __init__(
        self, interceptor: TaskInterceptor, store: TicketStore,
        escalator: _RecordingEscalator, filer_root: str,
    ) -> None:
        self.interceptor = interceptor
        self.store = store
        self.escalator = escalator
        self.filer_root = filer_root

    async def submitted_metadata(self, **kwargs: Any) -> dict[str, Any]:
        result = await self.interceptor.submit_task(
            project_root=self.filer_root, **kwargs,
        )
        assert 'error_type' not in result, result
        assert result['ticket'].startswith('tkt_')
        row = await self.store.get(result['ticket'])
        assert row is not None
        return json.loads(row['candidate_json'])['metadata'] or {}


@asynccontextmanager
async def _interceptor_stack(
    tmp_path: Path, registry: ProjectPrefixRegistry, filer_root: str,
) -> AsyncIterator[_Stack]:
    buffer = EventBuffer(db_path=tmp_path / 'events.db', buffer_size_threshold=100)
    await buffer.initialize()
    store = TicketStore(tmp_path / 'tickets.db')
    await store.initialize()
    escalator = _RecordingEscalator()
    taskmaster = AsyncMock()
    taskmaster.add_task = AsyncMock(return_value={'id': '1'})
    interceptor = TaskInterceptor(
        taskmaster, AsyncMock(), buffer,
        ticket_store=store,
        prefix_registry=registry,
        scope_violation_escalator=escalator,
    )
    try:
        yield _Stack(interceptor, store, escalator, filer_root)
    finally:
        await interceptor.close()
        await buffer.close()


@pytest_asyncio.fixture
async def stack(tmp_path):
    projects = tmp_path / 'projects'
    projects.mkdir()
    registry = stale_snapshot_registry(projects)
    filer_root = registry.root_for_project(FILER_PROJECT)
    assert filer_root is not None
    async with _interceptor_stack(tmp_path, registry, filer_root) as wired:
        yield wired


@pytest_asyncio.fixture
async def declaring_stack(tmp_path):
    projects = tmp_path / 'projects'
    some_dir = projects / 'some-dir'
    (some_dir / 'tools').mkdir(parents=True)
    (some_dir / ORCHESTRATOR_CONFIG_NAME).write_text(
        yaml.safe_dump({'project_id': 'declared_x'}), encoding='utf-8',
    )
    dark_factory = projects / 'dark-factory'
    (dark_factory / 'orchestrator').mkdir(parents=True)
    registry = ProjectPrefixRegistry.from_roots([str(some_dir), str(dark_factory)])
    async with _interceptor_stack(
        tmp_path, registry, str(some_dir.resolve()),
    ) as wired:
        yield wired


@pytest.mark.asyncio
async def test_task_27_shape_is_neither_cross_repo_nor_a_scope_mismatch(stack):
    metadata = await stack.submitted_metadata(
        title='Starter session plan', description=PROSE,
        metadata={'files': TASK_27_FILES},
    )
    assert 'cross_repo' not in metadata
    assert 'cross_repo_project' not in metadata
    assert 'possible_scope_mismatch' not in metadata
    assert stack.escalator.calls == []


@pytest.mark.asyncio
async def test_fileless_prose_citing_own_dirs_is_not_a_scope_mismatch(stack):
    metadata = await stack.submitted_metadata(
        title='Starter session plan', description=PROSE,
    )
    assert 'possible_scope_mismatch' not in metadata
    assert stack.escalator.calls == []


@pytest.mark.asyncio
async def test_files_only_another_project_has_stay_cross_repo(stack):
    metadata = await stack.submitted_metadata(
        title='Harness change', description='Adjust the harness.',
        metadata={'files': [
            'orchestrator/src/orchestrator/x.py', 'orchestrator/tests/test_x.py',
        ]},
    )
    assert metadata['cross_repo'] is True
    assert metadata['cross_repo_project'] == 'dark_factory'


@pytest.mark.asyncio
async def test_a_root_declaring_another_id_files_its_own_dir_without_a_scope_violation(
    declaring_stack,
):
    metadata = await declaring_stack.submitted_metadata(
        title='Tooling change', description='Adjust the tool.',
        metadata={'files': ['tools/x.py']},
    )
    assert 'cross_repo' not in metadata
    assert declaring_stack.escalator.calls == []
