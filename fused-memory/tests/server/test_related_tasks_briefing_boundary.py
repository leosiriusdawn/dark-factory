"""The briefing prints what the task reads return (plans/fused-recall-relations-and-routes-prd.md C6, rows B21, B22 and B23).

A real fused-memory server over a hermetic task store, rooted at a real git
repository whose tasks land by real ``--no-ff`` merges, answers
``get_task_facts``, ``search_tasks`` and ``find_tasks_by_landed_files``. The
orchestrator's production ``BriefingAssembler`` reads them through
``orchestrator.agents.memory_recall.mcp_call``, the network boundary every
briefing read crosses, and renders them. Memory recall gets empty replies:
these rows are about the task reads. Full row index:
plans/fused-recall-relations-and-routes-prd.evidence/OMEGA-2026-12-15.md.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _curator_helpers import in_memory_corpus_curator, keyed_embedder
from _fm_git_repos import _init_git_repo
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack
from _merged_branch_repo import merge_branch_writing
from _out_of_band_task_writes import write_task_out_of_band
from orchestrator.agents import memory_recall
from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.live_task_status import short_commit
from orchestrator.agents.related_tasks import (
    DEPENDENCIES_LABEL,
    LANDED_CHANGES_LABEL,
    LANDED_TASKS_LIMIT,
    LANDED_WINDOW,
    RELATED_TASKS_HEADING,
    SIMILAR_TASKS_LABEL,
)
from orchestrator.config import GitConfig, OrchestratorConfig

from fused_memory.services.write_journal import WriteJournal

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

PROJECT = 'dark_factory'
KEYWORD = 'kwBriefing'
TASK_READS = frozenset({'get_task_facts', 'search_tasks', 'find_tasks_by_landed_files'})


def _title(words: str) -> str:
    """A task title the curator's keyed embedder can embed: every filed task is similar to every other."""
    return f'{words} {KEYWORD}'


@dataclass
class BriefingBoundary:
    stack: HermeticTaskStack
    journal: WriteJournal
    repo: Path
    assembler: BriefingAssembler

    async def call(self, tool: str, **arguments: Any) -> dict[str, Any]:
        return await self.stack.call(tool, {'project_root': self.stack.root, **arguments})

    async def file(self, words: str) -> str:
        return str(await self.stack.file_task(_title(words)))

    async def land(self, task_id: str, paths: Sequence[str]) -> str:
        """Merge a branch writing *paths* into main and close *task_id* done through set_task_status; the merge."""
        merge = merge_branch_writing(self.repo, f'task/{task_id}', paths, tag_text=task_id)
        closed = await self.call(
            'set_task_status', id=task_id, status='done',
            done_provenance={'kind': 'merged', 'commit': merge}, agent_id='orchestrator',
        )
        assert 'error' not in closed, closed
        return merge

    def close_merged_out_of_band(self, task_id: str, merge: str) -> None:
        """Mark *task_id* done by *merge* behind the server's back, so no landing is recorded."""
        write_task_out_of_band(
            self.stack.root, task_id, status='done',
            metadata=json.dumps({'done_provenance': {'kind': 'merged', 'commit': merge}}),
        )

    async def answer(self, url: str, method: str, params: dict[str, Any], **_options: Any) -> dict[str, Any]:
        """The fused-memory wire: a task read reaches the real server, a memory recall finds nothing."""
        name = params['name']
        payload = await self.stack.call(name, params['arguments']) if name in TASK_READS else {'results': []}
        return {'result': {'content': [{'type': 'text', 'text': json.dumps(payload)}]}}

    async def search_tasks_rows(self) -> list[dict[str, Any]]:
        return [
            {**row, 'params': json.loads(row['params'])}
            for row in await self.journal.get_stored_ops_since('', kind='read')
            if row['operation'] == 'search_tasks'
        ]


@asynccontextmanager
async def briefing_boundary(tmp_path: Path) -> AsyncIterator[BriefingBoundary]:
    repo = tmp_path / 'dark-factory'
    _init_git_repo(repo)
    root = repo.resolve()
    journal = WriteJournal(tmp_path / 'wj')
    await journal.initialize()
    async with hermetic_task_stack(
        root,
        curator=in_memory_corpus_curator(keyed_embedder({KEYWORD: [1.0]})),
        write_journal=journal,
        known_projects={PROJECT: str(root)},
    ) as stack:
        assembler = BriefingAssembler(OrchestratorConfig(
            project_root=root,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        ))
        assert assembler.project_id == PROJECT
        boundary = BriefingBoundary(stack, journal, root, assembler)
        with patch.object(memory_recall, 'mcp_call', boundary.answer):
            yield boundary


def _plan(task_id: str, files: Sequence[str]) -> dict[str, Any]:
    return {'task_id': task_id, 'title': _title('Use the parser'), 'files': list(files), 'steps': []}


def _block(prompt: str, label: str) -> str:
    """The one paragraph of *prompt* that opens with *label*."""
    [block] = [paragraph for paragraph in prompt.split('\n\n') if paragraph.startswith(label)]
    return block


def _listed_ids(block: str) -> list[str]:
    return [line.removeprefix('- ').split(' ', 1)[0] for line in block.splitlines()[1:] if line.startswith('- ')]


async def test_b23_the_architect_reads_its_dependency_and_its_neighbours(tmp_path):
    async with briefing_boundary(tmp_path) as boundary:
        dependency = await boundary.file('Ship the parser')
        await boundary.land(dependency, ['src/parser.py'])
        neighbour = await boundary.file('Tune the parser')
        dispatched = await boundary.file('Use the parser')
        linked = await boundary.call('add_dependency', id=dispatched, depends_on=dependency)
        assert 'error' not in linked, linked
        task = await boundary.call('get_task', id=dispatched)

        prompt = await boundary.assembler.build_architect_prompt(task)
        rows = await boundary.search_tasks_rows()

    assert f'{DEPENDENCIES_LABEL} {dependency} "{_title("Ship the parser")}" (done)' in prompt.splitlines()
    assert RELATED_TASKS_HEADING in prompt.splitlines()
    similar = _block(prompt, SIMILAR_TASKS_LABEL)
    assert f'- {neighbour} "{_title("Tune the parser")}" (pending)' in similar.splitlines()
    assert dispatched not in _listed_ids(similar)
    assert LANDED_CHANGES_LABEL not in prompt
    [row] = rows
    assert (row['params']['caller_agent_id'], row['params']['caller_task_id']) == (
        f'claude-task-{dispatched}-architect', dispatched,
    )


async def test_b23_the_implementer_reads_who_landed_on_its_files(tmp_path):
    async with briefing_boundary(tmp_path) as boundary:
        landed = await boundary.file('Rewrite the lexer')
        merge = await boundary.land(landed, ['src/lexer.py'])
        dispatched = await boundary.file('Use the lexer')

        prompt = await boundary.assembler.build_implementer_prompt(_plan(dispatched, ['src/lexer.py']))

    header, *items = _block(prompt, LANDED_CHANGES_LABEL).splitlines()
    assert header == f'{LANDED_CHANGES_LABEL} (last {LANDED_WINDOW.days} days)'
    [item] = items
    assert item.startswith(f'- {landed} "{_title("Rewrite the lexer")}" (landed '), item
    assert item.endswith(f', {short_commit(merge)}): src/lexer.py'), item
    similar = _block(prompt, SIMILAR_TASKS_LABEL)
    assert f'- {landed} "{_title("Rewrite the lexer")}" (done)' in similar.splitlines()
    assert dispatched not in _listed_ids(similar)


async def test_b22_the_briefing_says_when_nothing_or_not_everything_is_indexed(tmp_path):
    async with briefing_boundary(tmp_path) as boundary:
        dispatched = await boundary.file('Use the lexer')
        plan = _plan(dispatched, ['src/lexer.py'])
        before = await boundary.assembler.build_implementer_prompt(plan)
        unindexed = await boundary.file('Merged before the index')
        boundary.close_merged_out_of_band(
            unindexed, merge_branch_writing(boundary.repo, f'task/{unindexed}', ['src/lexer.py']),
        )

        after = await boundary.assembler.build_implementer_prompt(plan)

    never = f'{LANDED_CHANGES_LABEL}: no landing has been recorded yet'
    assert _block(before, LANDED_CHANGES_LABEL) == never
    assert _block(after, LANDED_CHANGES_LABEL) == f'{never}; 1 merged task is not in the index yet'


@contextmanager
def _committed_at(instant: datetime) -> Iterator[None]:
    """Every commit git makes inside the block carries *instant* as its committer date."""
    with patch.dict(os.environ, {'GIT_COMMITTER_DATE': instant.isoformat(timespec='seconds')}):
        yield


async def test_b21_a_busy_files_tasks_rank_below_a_lone_landing(tmp_path):
    """The lone task has the highest id and the oldest landing, so only its score can list it first."""
    async with briefing_boundary(tmp_path) as boundary:
        busy = [await boundary.file(f'Busy change {n}') for n in range(10)]
        lone = await boundary.file('Lone change')
        with _committed_at(datetime.now(UTC) - timedelta(hours=1)):
            await boundary.land(lone, ['y_only.py'])
        for n, task in enumerate(busy):
            await boundary.land(task, ['busy.py'] if n == 0 else ['busy.py', f'other_{n}.py'])
        dispatched = await boundary.file('Touch both files')

        prompt = await boundary.assembler.build_implementer_prompt(_plan(dispatched, ['busy.py', 'y_only.py']))

    header, *lines = _block(prompt, LANDED_CHANGES_LABEL).splitlines()
    *items, more = lines
    first, *below = _listed_ids('\n'.join([header, *items]))
    assert first == lone
    assert set(below) <= set(busy)
    assert len(items) == LANDED_TASKS_LIMIT
    assert more == f'- and {len(busy) + 1 - LANDED_TASKS_LIMIT} more'
