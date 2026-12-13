"""The briefing's task-store reads and their blocks, driven through orchestrator.agents.related_tasks' public seam."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from _related_tasks_helpers import (
    as_text,
    fact_entry,
    task_facts_reply,
    tool_error_reply,
)

from orchestrator.agents.live_task_status import TITLE_LIMIT
from orchestrator.agents.memory_recall import MemoryFailure
from orchestrator.agents.related_tasks import (
    Caller,
    RelatedTaskReads,
    dependency_refs,
    render_dependency_line,
)

PROJECT = 'dark_factory'
CALLER = Caller(agent_id='claude-task-9000-architect', task_id='9000')
NOW = datetime(2026, 12, 13, 15, 4, 30, tzinfo=UTC)


class FakeCallTool:
    """An injected ``call_tool``: records each call and answers by tool name."""

    def __init__(self, replies: dict[str, str | MemoryFailure] | None = None):
        self.replies = dict(replies or {})
        self.calls: list[tuple[str, dict, str]] = []

    async def __call__(self, tool_name: str, arguments: dict, subject: str) -> str | MemoryFailure:
        self.calls.append((tool_name, arguments, subject))
        return self.replies[tool_name]

    def calls_to(self, tool_name: str) -> list[dict]:
        return [arguments for name, arguments, _ in self.calls if name == tool_name]


def _reads(call_tool: FakeCallTool, project_root: Path) -> RelatedTaskReads:
    return RelatedTaskReads(call_tool, project_id=PROJECT, project_root=project_root, clock=lambda: NOW)


async def _dependency_line(reply: str | MemoryFailure, tmp_path: Path, refs=('7403', '7404')) -> str:
    call_tool = FakeCallTool({'get_task_facts': reply})
    facts = await _reads(call_tool, tmp_path).dependency_facts(refs, CALLER)
    return render_dependency_line(refs, facts, PROJECT)


class TestDependencyLine:
    def test_refs_are_read_as_strings_in_order(self):
        task = {'dependencies': [{'id': 7403}, '7404', 'reify:132']}
        assert dependency_refs(task) == ('7403', '7404', 'reify:132')

    @pytest.mark.parametrize('task', [{}, {'dependencies': []}, {'dependencies': None}])
    def test_no_dependencies_give_no_refs(self, task):
        assert dependency_refs(task) == ()

    @pytest.mark.asyncio
    async def test_one_get_task_facts_call_names_refs_project_and_caller(self, tmp_path):
        call_tool = FakeCallTool({'get_task_facts': as_text(task_facts_reply())})
        await _reads(call_tool, tmp_path).dependency_facts(('7403', '7404', 'reify:132'), CALLER)
        assert [name for name, _, _ in call_tool.calls] == ['get_task_facts']
        assert call_tool.calls_to('get_task_facts') == [{
            'refs': ['7403', '7404', 'reify:132'],
            'project_id': PROJECT,
            'caller_agent_id': 'claude-task-9000-architect',
            'caller_task_id': '9000',
        }]

    @pytest.mark.asyncio
    async def test_caller_without_a_task_sends_no_caller_task_id(self, tmp_path):
        call_tool = FakeCallTool({'get_task_facts': as_text(task_facts_reply())})
        await _reads(call_tool, tmp_path).dependency_facts(('7403',), Caller('claude-steward', None))
        assert 'caller_task_id' not in call_tool.calls_to('get_task_facts')[0]

    @pytest.mark.asyncio
    async def test_no_refs_make_no_call(self, tmp_path):
        call_tool = FakeCallTool()
        assert await _reads(call_tool, tmp_path).dependency_facts((), CALLER) is None
        assert call_tool.calls == []

    @pytest.mark.asyncio
    async def test_found_entries_render_title_and_status(self, tmp_path):
        reply = task_facts_reply(
            fact_entry('dark_factory:7403', status='done', title='Short title'),
            fact_entry('dark_factory:7404', status='pending', title='Other title'),
        )
        line = await _dependency_line(as_text(reply), tmp_path)
        assert line == '**Dependencies:** 7403 "Short title" (done) · 7404 "Other title" (pending)'

    @pytest.mark.asyncio
    async def test_foreign_ref_keeps_its_project(self, tmp_path):
        reply = task_facts_reply(fact_entry('reify:132', status='in-progress', title='Reify work'))
        line = await _dependency_line(as_text(reply), tmp_path, refs=('reify:132',))
        assert line == '**Dependencies:** reify:132 "Reify work" (in-progress)'

    @pytest.mark.asyncio
    async def test_long_title_is_fitted_and_double_quotes_become_single(self, tmp_path):
        long_title = 'x' * (TITLE_LIMIT + 20)
        reply = task_facts_reply(
            fact_entry('dark_factory:7403', title=long_title),
            fact_entry('dark_factory:7404', title='Say "hi"'),
        )
        line = await _dependency_line(as_text(reply), tmp_path)
        fitted = 'x' * (TITLE_LIMIT - 1) + '…'
        assert line == f'**Dependencies:** 7403 "{fitted}" (done) · 7404 "Say \'hi\'" (done)'

    @pytest.mark.asyncio
    async def test_unanswered_entries_say_why(self, tmp_path):
        reply = task_facts_reply(
            fact_entry('dark_factory:7405', lookup='no_such_task'),
            fact_entry('reify:132', lookup='could_not_check', reason='project not registered'),
        )
        line = await _dependency_line(as_text(reply), tmp_path, refs=('7405', 'reify:132'))
        assert line == (
            '**Dependencies:** 7405 (no such task) · reify:132 (could not check: project not registered)'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('reply', 'reason'), [
        (MemoryFailure.TIMEOUT, 'timeout'),
        (MemoryFailure.TRANSPORT, 'transport'),
        (as_text(tool_error_reply('refs must be ids', 'ValidationError')), 'ValidationError: refs must be ids'),
    ])
    async def test_failed_read_keeps_ids_and_names_the_reason(self, tmp_path, reply, reason):
        line = await _dependency_line(reply, tmp_path)
        assert line == f'**Dependencies:** 7403, 7404 (title and status could not be read: {reason})'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('text', [
        'not json at all',
        '{"read_at": "2026-11-13T15:04:05+00:00"}',
        '{"read_at": "2026-11-13T15:04:05+00:00", "tasks": [{"ref": "7403", "lookup": "found"}]}',
        '{"read_at": "2026-11-13T15:04:05+00:00", "tasks": [{"ref": "dark_factory:7403", "lookup": "bogus"}]}',
        '[1, 2]',
    ])
    async def test_malformed_reply_is_a_one_line_reason(self, tmp_path, text):
        line = await _dependency_line(text, tmp_path)
        prefix = '**Dependencies:** 7403, 7404 (title and status could not be read: malformed reply'
        assert line.startswith(prefix)
        assert '\n' not in line

    def test_nothing_read_renders_bare_ids(self):
        assert render_dependency_line(('7403', '7404'), None, PROJECT) == '**Dependencies:** 7403, 7404'

    def test_no_refs_render_nothing(self):
        assert render_dependency_line((), None, PROJECT) == ''
