"""The plan-tools defect surface: ``reproduces`` and ``added_at`` on steps (task 7052, defect-tests ε)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastmcp import Client
from shared.defects import mint_human_ref

from orchestrator.artifacts import TaskArtifacts
from orchestrator.mcp import plan_tools

REF = mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes')
SECOND_REF = mint_human_ref(datetime(2026, 12, 1, 11, 30, tzinfo=UTC), 'greeting drops a comma')

pytestmark = pytest.mark.asyncio


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    artifacts = TaskArtifacts(tmp_path)
    artifacts.init('42', 'X', 'desc', base_commit='base')
    return artifacts


async def _call(artifacts: TaskArtifacts, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    async with Client(plan_tools.create_server(artifacts)) as client:
        result = await client.call_tool(name, arguments, raise_on_error=False)
    assert result.structured_content is not None
    return result.structured_content


async def _create_plan(artifacts: TaskArtifacts) -> None:
    created = await _call(artifacts, 'create_plan', {
        'task_id': '42', 'title': 'X', 'analysis': 'a', 'files': ['x.py'],
    })
    assert created['status'] == 'ok'


async def _add_step(artifacts: TaskArtifacts, step_id: str = 'step-1', **extra: Any) -> dict[str, Any]:
    return await _call(artifacts, 'add_plan_step', {
        'step_id': step_id, 'step_type': 'test', 'description': 'd', **extra,
    })


def _steps(artifacts: TaskArtifacts) -> list[dict[str, Any]]:
    return artifacts.read_plan()['steps']


def _step(artifacts: TaskArtifacts, step_id: str = 'step-1') -> dict[str, Any]:
    (step,) = [step for step in _steps(artifacts) if step['id'] == step_id]
    return step


class TestReproduces:
    async def test_add_plan_step_stores_the_refs(self, artifacts):
        await _create_plan(artifacts)

        assert (await _add_step(artifacts, reproduces=[REF]))['status'] == 'ok'

        assert _step(artifacts)['reproduces'] == [REF]

    async def test_an_omitted_reproduces_is_stored_empty(self, artifacts):
        await _create_plan(artifacts)

        await _add_step(artifacts)

        assert _step(artifacts)['reproduces'] == []

    async def test_duplicates_collapse_in_first_seen_order(self, artifacts):
        await _create_plan(artifacts)

        await _add_step(artifacts, reproduces=[SECOND_REF, REF, SECOND_REF])

        assert _step(artifacts)['reproduces'] == [SECOND_REF, REF]

    async def test_a_malformed_ref_is_refused_and_no_step_is_added(self, artifacts):
        await _create_plan(artifacts)

        result = await _add_step(artifacts, reproduces=[REF, 'not-a-ref'])

        assert result['status'] == 'error'
        assert 'not-a-ref' in result['message']
        assert _steps(artifacts) == []

    async def test_replace_plan_step_overwrites_the_refs(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        replaced = await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd2', 'reproduces': [SECOND_REF],
        })

        assert replaced['status'] == 'ok'
        assert _step(artifacts)['reproduces'] == [SECOND_REF]

    async def test_a_replacement_without_reproduces_is_a_new_step_with_none(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'impl', 'description': 'd2',
        })

        assert _step(artifacts)['reproduces'] == []

    async def test_replace_plan_step_refuses_a_malformed_ref_and_keeps_the_step(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts, reproduces=[REF])

        result = await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'test', 'description': 'd2', 'reproduces': ['bogus'],
        })

        assert result['status'] == 'error'
        assert 'bogus' in result['message']
        assert _step(artifacts)['reproduces'] == [REF]
        assert _step(artifacts)['description'] == 'd'


class TestAddedAt:
    async def test_add_plan_step_stamps_an_aware_utc_time_of_the_call(self, artifacts):
        await _create_plan(artifacts)
        before = datetime.now(UTC)

        await _add_step(artifacts)

        after = datetime.now(UTC)
        added_at = datetime.fromisoformat(_step(artifacts)['added_at'])
        offset = added_at.utcoffset()
        assert offset is not None
        assert offset.total_seconds() == 0
        assert before <= added_at <= after

    async def test_replace_plan_step_restamps_it(self, artifacts):
        await _create_plan(artifacts)
        await _add_step(artifacts)
        original = datetime.fromisoformat(_step(artifacts)['added_at'])

        await _call(artifacts, 'replace_plan_step', {
            'step_id': 'step-1', 'step_type': 'impl', 'description': 'd2',
        })

        restamped = datetime.fromisoformat(_step(artifacts)['added_at'])
        assert restamped >= original
        assert restamped.utcoffset() is not None
