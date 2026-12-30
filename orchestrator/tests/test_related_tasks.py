"""The briefing's task-store reads and their blocks, driven through orchestrator.agents.related_tasks' public seam."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _related_tasks_helpers import (
    as_text,
    degraded_search_reply,
    fact_entry,
    landed_files_reply,
    landed_task,
    no_stored_vector_reply,
    similar_hit,
    similar_tasks_reply,
    task_facts_reply,
    tool_error_reply,
)
from _task_facts_helpers import task_facts_field

from orchestrator.agents.live_task_status import (
    TITLE_LIMIT,
    FactsUnavailable,
    LiveTaskFacts,
    Lookup,
    lookup_fields_defect,
    parse_task_facts,
    parse_task_ref,
    short_commit,
)
from orchestrator.agents.memory_recall import MemoryFailure
from orchestrator.agents.related_tasks import (
    LANDED_TASKS_LIMIT,
    LANDED_WINDOW,
    SIMILAR_TASKS_LIMIT,
    Caller,
    DependencyFacts,
    ReadFailed,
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
    async def test_ref_the_reply_leaves_out_is_marked_not_answered(self, tmp_path):
        reply = task_facts_reply(
            fact_entry('dark_factory:7403', title='Short title'),
            fact_entry('reify:132', status='in-progress', title='Reify work'),
        )
        line = await _dependency_line(as_text(reply), tmp_path, refs=('7403', '7404', 'reify:132'))
        assert line == (
            '**Dependencies:** 7403 "Short title" (done) · reify:132 "Reify work" (in-progress)'
            ' · 7404 (not answered)'
        )

    @pytest.mark.asyncio
    async def test_qualified_ref_in_the_own_project_counts_as_answered(self, tmp_path):
        reply = task_facts_reply(fact_entry('dark_factory:7403', title='Short title'))
        line = await _dependency_line(as_text(reply), tmp_path, refs=('dark_factory:7403',))
        assert line == '**Dependencies:** 7403 "Short title" (done)'

    @pytest.mark.asyncio
    async def test_reply_without_read_at_still_titles_the_line(self, tmp_path):
        reply = {'tasks': [fact_entry('dark_factory:7403', title='Short title')]}
        line = await _dependency_line(as_text(reply), tmp_path, refs=('7403',))
        assert line == '**Dependencies:** 7403 "Short title" (done)'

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


SIMILAR_HEADER = (
    '**Most similar other tasks** (by task text; status read from the task store at 15:04Z)'
)


async def _similar_section(reply: str | MemoryFailure, tmp_path: Path) -> str:
    call_tool = FakeCallTool({'search_tasks': reply})
    return await _reads(call_tool, tmp_path).related_section((), CALLER)


class TestSimilarTasks:
    @pytest.mark.asyncio
    async def test_one_search_tasks_call_by_similar_to(self, tmp_path):
        call_tool = FakeCallTool({'search_tasks': as_text(similar_tasks_reply())})
        await _reads(call_tool, tmp_path).related_section((), CALLER)
        assert [name for name, _, _ in call_tool.calls] == ['search_tasks']
        assert call_tool.calls_to('search_tasks') == [{
            'project_root': str(tmp_path),
            'similar_to': '9000',
            'limit': SIMILAR_TASKS_LIMIT,
            'caller_agent_id': 'claude-task-9000-architect',
            'caller_task_id': '9000',
        }]
        assert SIMILAR_TASKS_LIMIT == 5

    @pytest.mark.asyncio
    async def test_hits_render_in_server_order_with_titles_and_status(self, tmp_path):
        reply = similar_tasks_reply(
            similar_hit(7701, 'Per-lane fault guard', 'cancelled', score=0.9),
            similar_hit(3894, 'Extend the write-set helper', 'pending', score=0.7),
            similar_hit(1200, 'Gone task', None, score=0.6),
        )
        assert await _similar_section(as_text(reply), tmp_path) == '\n'.join([
            '# Related tasks',
            '',
            SIMILAR_HEADER,
            '- 7701 "Per-lane fault guard" (cancelled)',
            '- 3894 "Extend the write-set helper" (pending)',
            '- 1200 "Gone task" (no such task)',
        ])

    @pytest.mark.asyncio
    async def test_long_hit_title_is_fitted(self, tmp_path):
        reply = similar_tasks_reply(similar_hit(7701, 'y' * (TITLE_LIMIT + 5), 'done'))
        section = await _similar_section(as_text(reply), tmp_path)
        assert section.endswith(f'- 7701 "{"y" * (TITLE_LIMIT - 1)}…" (done)')

    @pytest.mark.asyncio
    async def test_healthy_empty_read_says_none_found(self, tmp_path):
        section = await _similar_section(as_text(similar_tasks_reply()), tmp_path)
        assert section == '# Related tasks\n\n**Most similar other tasks**: none found'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('reply', 'reason'), [
        (as_text(no_stored_vector_reply(9000)), 'NoStoredVector: task 9000 has no stored vector'),
        (as_text(degraded_search_reply('qdrant unreachable')), 'EmbedderUnavailable: qdrant unreachable'),
        (MemoryFailure.TRANSPORT, 'transport'),
        ('not json', 'malformed reply'),
    ])
    async def test_failed_read_is_one_line_naming_the_reason(self, tmp_path, reply, reason):
        section = await _similar_section(reply, tmp_path)
        heading, blank, block = section.split('\n')
        assert (heading, blank) == ('# Related tasks', '')
        assert block.startswith(f'**Most similar other tasks** could not be read: {reason}')

    @pytest.mark.asyncio
    async def test_degraded_reply_without_an_error_is_not_none_found(self, tmp_path):
        section = await _similar_section(as_text({'results': [], 'degraded': True}), tmp_path)
        assert section == (
            '# Related tasks\n\n**Most similar other tasks** could not be read: '
            'the task corpus could not be searched (degraded reply)'
        )

    @pytest.mark.asyncio
    async def test_no_task_makes_no_call(self, tmp_path):
        call_tool = FakeCallTool()
        assert await _reads(call_tool, tmp_path).related_section((), Caller('claude-steward', None)) == ''
        assert call_tool.calls == []


LANDED_PATHS = ('scripts/readout.py', 'scripts/x.py')
LANDED_LABEL = '**Tasks that recently landed changes to your files**'
COMMIT_8374 = '0a1b2c3d1e' + 'f' * 30
COMMIT_8380 = '9e8d7c6b5a4f3e2d1c0b' + 'a' * 20


def _landed_call_tool(landed_reply: str | MemoryFailure) -> FakeCallTool:
    return FakeCallTool({
        'search_tasks': as_text(similar_tasks_reply()),
        'find_tasks_by_landed_files': landed_reply,
    })


async def _landed_section(landed_reply: str | MemoryFailure, tmp_path: Path) -> str:
    return await _reads(_landed_call_tool(landed_reply), tmp_path).related_section(LANDED_PATHS, CALLER)


def _landed_block(section: str) -> str:
    """The changed-files block: everything after the similar-tasks block."""
    heading, similar, *rest = section.split('\n\n')
    assert heading == '# Related tasks'
    assert similar == '**Most similar other tasks**: none found'
    return '\n\n'.join(rest)


class TestLandedChanges:
    @pytest.mark.asyncio
    async def test_one_find_tasks_by_landed_files_call(self, tmp_path):
        call_tool = _landed_call_tool(as_text(landed_files_reply()))
        await _reads(call_tool, tmp_path).related_section(LANDED_PATHS, CALLER)
        assert call_tool.calls_to('find_tasks_by_landed_files') == [{
            'paths': ['scripts/readout.py', 'scripts/x.py'],
            'project_root': str(tmp_path),
            'since': '2026-11-29T15:04:30+00:00',
            'exclude_task_ids': ['9000'],
            'limit': LANDED_TASKS_LIMIT,
            'caller_agent_id': 'claude-task-9000-architect',
            'caller_task_id': '9000',
        }]
        assert (LANDED_TASKS_LIMIT, LANDED_WINDOW.days) == (5, 14)

    @pytest.mark.asyncio
    async def test_landed_tasks_render_in_tool_order_with_every_matched_path(self, tmp_path):
        reply = landed_files_reply(
            landed_task(8374, 'Readout script', COMMIT_8374, '2026-11-28T09:12:44.123Z', ['scripts/readout.py']),
            landed_task(8380, 'Other', COMMIT_8380, '2026-12-01T23:59:00.000Z', list(LANDED_PATHS), score=0.5),
            omitted=17,
        )
        assert _landed_block(await _landed_section(as_text(reply), tmp_path)) == '\n'.join([
            f'{LANDED_LABEL} (last 14 days)',
            '- 8374 "Readout script" (landed 11-28, 0a1b2c3d1e): scripts/readout.py',
            f'- 8380 "Other" (landed 12-01, {short_commit(COMMIT_8380)}): scripts/readout.py, scripts/x.py',
            '- and 17 more',
        ])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('unindexed', 'line'), [
        (3, '- 3 merged tasks are not in the index yet, so this list may be incomplete'),
        (1, '- 1 merged task is not in the index yet, so this list may be incomplete'),
    ])
    async def test_unindexed_merges_are_named(self, tmp_path, unindexed, line):
        reply = landed_files_reply(
            landed_task(8374, 'Readout script', COMMIT_8374, '2026-11-28T09:12:44.123Z', ['scripts/readout.py']),
            unindexed_merged_tasks=unindexed,
        )
        block = _landed_block(await _landed_section(as_text(reply), tmp_path))
        assert block.splitlines()[-1] == line

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('unindexed', 'line'), [
        (0, f'{LANDED_LABEL}: no landing has been recorded yet'),
        (3, f'{LANDED_LABEL}: no landing has been recorded yet; 3 merged tasks are not in the index yet'),
    ])
    async def test_nothing_ever_indexed_is_not_none(self, tmp_path, unindexed, line):
        reply = landed_files_reply(indexed_through=None, unindexed_merged_tasks=unindexed)
        assert _landed_block(await _landed_section(as_text(reply), tmp_path)) == line

    @pytest.mark.asyncio
    async def test_healthy_empty_read_says_none(self, tmp_path):
        block = _landed_block(await _landed_section(as_text(landed_files_reply()), tmp_path))
        assert block == f'{LANDED_LABEL} (last 14 days): none'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('reply', 'reason'), [
        (as_text(tool_error_reply('paths must be strings', 'ValidationError')), 'ValidationError: paths must be strings'),
        (MemoryFailure.TIMEOUT, 'timeout'),
        ('not json', 'malformed reply'),
        (as_text({**landed_files_reply(), 'omitted': -1}), 'malformed reply'),
    ])
    async def test_failed_read_costs_only_its_own_block(self, tmp_path, reply, reason):
        block = _landed_block(await _landed_section(reply, tmp_path))
        assert block.startswith(f'{LANDED_LABEL} could not be read: {reason}')
        assert '\n' not in block

    @pytest.mark.asyncio
    async def test_no_paths_make_no_landed_call(self, tmp_path):
        call_tool = _landed_call_tool(as_text(landed_files_reply()))
        section = await _reads(call_tool, tmp_path).related_section((), CALLER)
        assert call_tool.calls_to('find_tasks_by_landed_files') == []
        assert LANDED_LABEL not in section

    @pytest.mark.asyncio
    async def test_the_two_reads_run_concurrently(self, tmp_path):
        in_flight = 0
        most_in_flight = 0
        replies = {
            'search_tasks': as_text(similar_tasks_reply()),
            'find_tasks_by_landed_files': as_text(landed_files_reply()),
        }

        async def call_tool(tool_name, arguments, subject):
            nonlocal in_flight, most_in_flight
            in_flight += 1
            most_in_flight = max(most_in_flight, in_flight)
            for _ in range(3):
                await asyncio.sleep(0)
            in_flight -= 1
            return replies[tool_name]

        reads = RelatedTaskReads(call_tool, project_id=PROJECT, project_root=tmp_path, clock=lambda: NOW)
        await reads.related_section(LANDED_PATHS, CALLER)
        assert most_in_flight == 2


def _raw_entry(*, ref: object = 'dark_factory:7403', lookup: Lookup = Lookup.FOUND,
               status: str | None = 'done', reason: str | None = None) -> dict:
    return {
        'ref': ref, 'lookup': lookup.value, 'status': status, 'title': 'Short title',
        'reason': reason, 'waits_on': [], 'finished': None,
    }


async def _both_parsers(entry: dict, tmp_path: Path):
    call_tool = FakeCallTool({'get_task_facts': as_text(task_facts_reply(entry))})
    dependency = await _reads(call_tool, tmp_path).dependency_facts(('7403',), CALLER)
    live = parse_task_facts(task_facts_field({**entry, 'binding': 'structural', 'result_ids': ['1']}))
    return dependency, live


def _ref_is_well_formed(ref: object) -> bool:
    try:
        parse_task_ref(ref, 'ref')
    except ValueError:
        return False
    return True


class TestDependencyEntriesFollowTheC3EntryRules:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('reason', [None, 'project not registered'])
    @pytest.mark.parametrize('status', [None, 'done'])
    @pytest.mark.parametrize('lookup', list(Lookup))
    async def test_both_parsers_accept_the_same_lookup_fields(self, lookup, status, reason, tmp_path):
        dependency, live = await _both_parsers(_raw_entry(lookup=lookup, status=status, reason=reason), tmp_path)
        defect = lookup_fields_defect(lookup, status, reason)

        if defect is None:
            assert isinstance(dependency, DependencyFacts), dependency
            (fact,) = dependency.facts
            assert (fact.lookup, fact.status, fact.reason) == (lookup, status, reason)
            assert isinstance(live, LiveTaskFacts), live
        else:
            assert isinstance(dependency, ReadFailed), dependency
            assert dependency.reason.startswith('malformed reply')
            assert defect.split(' (')[0] in dependency.reason
            assert isinstance(live, FactsUnavailable), live
            assert live.malformed

    @pytest.mark.asyncio
    @pytest.mark.parametrize('ref', ['dark_factory:7403', 'reify:12', '7403', ':7403', 'dark_factory:', 7403])
    async def test_both_parsers_accept_the_same_ref_forms(self, ref, tmp_path):
        dependency, live = await _both_parsers(_raw_entry(ref=ref), tmp_path)
        well_formed = _ref_is_well_formed(ref)

        assert isinstance(dependency, DependencyFacts) is well_formed, dependency
        assert isinstance(live, LiveTaskFacts) is well_formed, live
