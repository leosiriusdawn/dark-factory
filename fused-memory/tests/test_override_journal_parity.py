"""The MCP override tools journal exactly what the orchestrator's own store writes journal.

Both processes write scheduler_overrides.db through
shared.scheduler_overrides.OverrideStore, so one sequence of pin changes must
leave row-for-row identical pin_transitions whichever process made it; the
tools' rows are attributed to fused-memory.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from shared.project_layout import scheduler_overrides_db
from shared.scheduler_overrides import OverrideStore

from fused_memory.server.tools import create_mcp_server


@pytest.fixture(autouse=True)
def passthrough_main_checkout(monkeypatch):
    """Pass tmp_path project roots through the git-worktree validator unchanged."""
    monkeypatch.setattr(
        'fused_memory.server.tools.resolve_main_checkout', lambda p: str(p),
    )


@pytest.fixture
def mcp_server():
    memory_service = AsyncMock()
    task_interceptor = AsyncMock()
    task_interceptor.set_task_status = AsyncMock(return_value={'success': True})
    return create_mcp_server(memory_service, task_interceptor=task_interceptor)


async def _call(mcp_server, tool: str, root: str, **kwargs) -> dict:
    result = await mcp_server._tool_manager.call_tool(tool, {'project_root': root, **kwargs})
    return result


def _journal(root: str) -> list:
    store = OverrideStore(scheduler_overrides_db(root))
    return [e.transition for e in store.journal.pending(root, after_seq=0, limit=100).entries]


def _shape(transition) -> tuple:
    return (
        transition.task_id, transition.kind, transition.before_source, transition.after_source,
        transition.before_order, transition.after_order, transition.reason,
    )


@pytest.mark.asyncio
async def test_tool_and_store_writes_journal_alike(tmp_path: Path, mcp_server) -> None:
    p1, p2 = str(tmp_path / 'p1'), str(tmp_path / 'p2')

    for tid in ('A', 'B'):
        assert 'error' not in await _call(mcp_server, 'set_task_priority_override', p1, task_id=tid, pinned=True)
    assert 'error' not in await _call(mcp_server, 'reorder_pin_queue', p1, ordered_task_ids=['B', 'A'])
    revisions_before_boost = OverrideStore(scheduler_overrides_db(p1)).revisions(p1)
    assert 'error' not in await _call(mcp_server, 'set_task_priority_override', p1, task_id='A', boost_tier='high')
    revisions_after_boost = OverrideStore(scheduler_overrides_db(p1)).revisions(p1)
    assert 'error' not in await _call(
        mcp_server, 'clear_task_priority_override', p1, task_id='A', field='pinned',
    )

    store = OverrideStore(scheduler_overrides_db(p2))
    for tid in ('A', 'B'):
        store.set_override(p2, tid, pinned=True)
    store.reorder_pin_queue(p2, ['B', 'A'])
    store.set_override(p2, 'A', boost_tier='high')
    store.clear_override(p2, 'A', field='pinned')

    tool_rows, store_rows = _journal(p1), _journal(p2)
    assert len(tool_rows) == 5
    assert [_shape(r) for r in tool_rows] == [_shape(r) for r in store_rows]
    assert {r.actor.value for r in tool_rows} == {'fused-memory'}
    assert revisions_after_boost.pin_revision == revisions_before_boost.pin_revision
    assert revisions_after_boost.override_revision == revisions_before_boost.override_revision + 1


@pytest.mark.asyncio
async def test_a_refused_call_writes_no_journal_and_no_db(tmp_path: Path, mcp_server) -> None:
    root = str(tmp_path / 'p')
    result = await _call(mcp_server, 'set_task_priority_override', root, task_id='A', pin_order=2)
    assert 'error' in result
    assert not scheduler_overrides_db(root).exists()
