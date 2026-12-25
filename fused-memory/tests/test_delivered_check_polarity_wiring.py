"""The delivered_check polarity gate at every MCP write path (task 6035).

update_task, submit_task, set_task_status (deferred -> pending) and
commit_planning all judge the delivered_checks a write introduces against
``main`` of the project root. These tests drive the tools through their
public seam over a real store and a real git root; the gate's own rules are
pinned in test_delivered_check_polarity_gate.py.
"""

from __future__ import annotations

import contextlib
import copy
import json
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _fastmcp_tool_result import tool_result_dict
from _polarity_check_builders import SEEDED, SEEDED_REL, VACUOUS, grep_check, script_check
from _real_git_task_stack import RealGitTaskStack, git_init_root
from shared.delivered_check import DEFAULT_SWEEP_CHECK_TIMEOUT_SECS

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_FILES = [SEEDED_REL]

_ALERTS_PANEL_FILE = 'frontend/src/components/AlertsPanel.tsx'


def _git(root: str, *args: str) -> None:
    subprocess.run(['git', '-C', root, *args], check=True, capture_output=True)


def _seed_main(root: str, files: dict[str, str]) -> None:
    """Commit *files* on ``main`` so the gate ref resolves."""
    _git(root, 'checkout', '-q', '-B', 'main')
    for rel, body in files.items():
        target = Path(root) / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(body, encoding='utf-8')
    _git(root, 'add', '-A')
    _git(
        root, '-c', 'user.name=Polarity', '-c', 'user.email=polarity@example.com',
        '-c', 'commit.gpgsign=false', 'commit', '-q', '--no-verify', '-m', 'seed main',
    )


def _metadata(*checks: dict, files: list[str] | None = None) -> str:
    return json.dumps({'files': _FILES if files is None else files, 'delivered_checks': list(checks)})


@contextlib.asynccontextmanager
async def _writable_stack(tmp_path: Path) -> AsyncIterator[RealGitTaskStack]:
    """``real_git_task_stack`` with an initialized event buffer and a ticket
    store, so status and metadata writes go through."""
    root = git_init_root(tmp_path / 'project')
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    event_buffer = EventBuffer(db_path=tmp_path / 'events.db', buffer_size_threshold=100)
    await event_buffer.initialize()
    ticket_store = TicketStore(tmp_path / 'tickets.db')
    await ticket_store.initialize()
    interceptor = TaskInterceptor(backend, None, event_buffer, ticket_store=ticket_store)
    try:
        yield RealGitTaskStack(
            root, backend, interceptor,
            create_mcp_server(AsyncMock(), task_interceptor=interceptor),
        )
    finally:
        await interceptor.close()
        await ticket_store.close()
        await event_buffer.close()
        await backend.close()


@pytest_asyncio.fixture
async def stack(tmp_path: Path) -> AsyncIterator[RealGitTaskStack]:
    async with _writable_stack(tmp_path) as built:
        _seed_main(built.root, {SEEDED_REL: SEEDED})
        yield built


@pytest_asyncio.fixture
async def unseeded_stack(tmp_path: Path) -> AsyncIterator[RealGitTaskStack]:
    """A git root where ``main`` does not resolve: every check is unevaluable."""
    async with _writable_stack(tmp_path) as built:
        yield built


async def _stored_metadata(stack: RealGitTaskStack, task_id: int) -> dict[str, Any]:
    task = await stack.interceptor.get_task(str(task_id), stack.root)
    return task['metadata']


class TestUpdateTask:
    @pytest.mark.asyncio
    async def test_adding_a_vacuous_check_is_rejected_and_nothing_is_written(self, stack):
        task_id = await stack.seed('pending', metadata=_metadata(grep_check()))
        before = await _stored_metadata(stack, task_id)

        result = await stack.call(
            'update_task', id=str(task_id), metadata={'delivered_checks': [grep_check(), VACUOUS]}, metadata_mode='merge'
        )

        assert result.get('error_type') == 'DeliveredCheckPolarityViolation', result
        assert f'(task {task_id})' in result['error']
        assert await _stored_metadata(stack, task_id) == before

    @pytest.mark.asyncio
    async def test_adding_a_forward_looking_check_succeeds(self, stack):
        task_id = await stack.seed('pending', metadata=_metadata())

        result = await stack.call(
            'update_task', id=str(task_id), metadata={'delivered_checks': [grep_check()]}, metadata_mode='merge'
        )

        assert 'error' not in result, result
        assert 'delivered_check_warnings' not in result
        assert (await _stored_metadata(stack, task_id))['delivered_checks'] == [grep_check()]

    @pytest.mark.asyncio
    async def test_an_unevaluable_root_succeeds_with_an_errored_warning(self, unseeded_stack):
        task_id = await unseeded_stack.seed('pending', metadata=_metadata())

        result = await unseeded_stack.call(
            'update_task', id=str(task_id), metadata={'delivered_checks': [grep_check()]}, metadata_mode='merge'
        )

        assert 'error' not in result, result
        assert [
            (w['task_id'], w['name'], w['severity']) for w in result['delivered_check_warnings']
        ] == [(str(task_id), 'cap', 'errored')]

    @pytest.mark.asyncio
    async def test_a_replace_echoing_a_done_tasks_vacuous_check_succeeds(self, stack):
        task_id = await stack.seed('done', metadata=_metadata(VACUOUS))

        result = await stack.call(
            'update_task',
            id=str(task_id),
            metadata_mode='replace',
            metadata={'files': _FILES, 'delivered_checks': [VACUOUS]},
        )

        assert 'error' not in result, result

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'mode_args', [{'metadata_mode': 'merge'}, {'metadata_mode': 'replace'}], ids=['merge', 'replace']
    )
    async def test_echoing_a_pending_tasks_stored_vacuous_check_succeeds(self, stack, mode_args):
        """The echo filter compares against metadata that has been through the
        store's round trip, so an unchanged entry is still never re-judged."""
        task_id = await stack.seed('pending', metadata=_metadata(VACUOUS))

        result = await stack.call(
            'update_task',
            id=str(task_id),
            metadata={'files': _FILES, 'delivered_checks': [VACUOUS], 'note': 'unrelated'},
            **mode_args,
        )

        assert 'error' not in result, result
        stored = await _stored_metadata(stack, task_id)
        assert (stored['delivered_checks'], stored['note']) == ([VACUOUS], 'unrelated')


class TestSetTaskStatus:
    @pytest.mark.asyncio
    async def test_releasing_a_deferred_task_with_a_vacuous_check_is_rejected(self, stack):
        task_id = await stack.seed('deferred', metadata=_metadata(VACUOUS))

        result = await stack.call('set_task_status', id=str(task_id), status='pending')

        assert result.get('error_type') == 'DeliveredCheckPolarityViolation', result
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'deferred'

    @pytest.mark.asyncio
    async def test_releasing_a_deferred_task_with_a_sound_check_succeeds(self, stack):
        task_id = await stack.seed('deferred', metadata=_metadata(grep_check()))

        result = await stack.call('set_task_status', id=str(task_id), status='pending')

        assert 'error' not in result, result
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'pending'

    @pytest.mark.asyncio
    async def test_a_descriptor_git_refuses_is_rejected_on_release(self, stack):
        task_id = await stack.seed('deferred', metadata=_metadata(grep_check('bad-ere', 'foo(')))

        result = await stack.call('set_task_status', id=str(task_id), status='pending')

        assert result.get('error_type') == 'DeliveredCheckPolarityViolation', result
        assert [c['code'] for c in result['checks']] == ['unevaluable_descriptor']

    @pytest.mark.asyncio
    async def test_an_unknown_id_in_a_batch_gets_the_interceptors_own_error(self, stack):
        """The gate cannot read an unknown id, so it leaves that id unjudged
        and the reply is the interceptor's own: it flips the sound id, then
        raises for the unknown one."""
        task_id = await stack.seed('deferred', metadata=_metadata(grep_check()))

        result = await stack.call('set_task_status', id=f'{task_id},999999', status='pending')

        assert result == {
            'error': 'TASKMASTER_TOOL_ERROR: No tasks found for ID(s): 999999',
            'error_type': 'TaskNotFoundError',
        }
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'pending'


class TestSubmitTask:
    @pytest.mark.asyncio
    async def test_a_curator_submission_with_a_vacuous_check_is_rejected(self, stack):
        result = await stack.call(
            'submit_task',
            title='vacuous producer',
            description='declares a check already green at main',
            metadata=_metadata(VACUOUS),
        )

        assert result.get('error_type') == 'DeliveredCheckPolarityViolation', result
        assert 'ticket' not in result


@pytest.fixture
def mocked_submit(monkeypatch):
    """A server whose interceptor accepts every submission with a ticket."""
    monkeypatch.setattr('fused_memory.server.tools.resolve_main_checkout', lambda p: str(p))
    interceptor = AsyncMock()
    interceptor.submit_task = AsyncMock(return_value={'ticket': 'tkt_1'})
    return create_mcp_server(AsyncMock(), task_interceptor=interceptor)


async def _submit(server: Any, root: Path, metadata: str) -> dict[str, Any]:
    return tool_result_dict(
        await server._tool_manager.call_tool(
            'submit_task',
            {
                'project_root': str(root),
                'title': 'producer',
                'description': 'declares a forward-looking check',
                'metadata': metadata,
            },
        )
    )


class TestSubmitTaskWarnings:
    @pytest.mark.asyncio
    async def test_an_unevaluable_root_attaches_an_errored_warning(self, mocked_submit, tmp_path):
        not_a_repo = tmp_path / 'not-a-repo'
        not_a_repo.mkdir()

        result = await _submit(mocked_submit, not_a_repo, _metadata(grep_check()))

        assert result['ticket'] == 'tkt_1'
        assert [
            (w['task_id'], w['name'], w['severity']) for w in result['delivered_check_warnings']
        ] == [(None, 'cap', 'errored')]

    @pytest.mark.asyncio
    async def test_a_clean_check_attaches_nothing(self, mocked_submit, tmp_path):
        root = tmp_path / 'repo'
        root.mkdir()
        _git(str(root), 'init', '-q')
        _seed_main(str(root), {SEEDED_REL: SEEDED})

        result = await _submit(mocked_submit, root, _metadata(grep_check()))

        assert result == {'ticket': 'tkt_1'}


class TestCommitPlanning:
    @pytest.mark.asyncio
    async def test_a_self_scoped_filename_check_commits_with_a_warning(self, stack):
        """Item 5's acceptance through commit_planning."""
        check = {
            'name': 'alerts-panel',
            'kind': 'grep',
            'pattern': 'AlertsPanel',
            'expect': 'present',
            'paths': [_ALERTS_PANEL_FILE],
        }
        task_id = await stack.seed(
            'deferred', metadata=_metadata(check, files=[_ALERTS_PANEL_FILE])
        )

        result = await stack.call('commit_planning', task_ids=str(task_id))

        assert 'error' not in result, result
        assert [(w['name'], w['code']) for w in result['delivered_check_warnings']] == [
            ('alerts-panel', 'filename_self_scoped')
        ]
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'pending'


class TestCommitPlanningWarnings:
    @pytest.mark.asyncio
    async def test_a_failed_batch_reply_carries_no_warnings(self, monkeypatch, tmp_path):
        """commit_planning attaches warnings by the same rule as the other
        three tools: never to a reply that is not a successful write."""
        monkeypatch.setattr('fused_memory.server.tools.resolve_main_checkout', lambda p: str(p))
        not_a_repo = tmp_path / 'not-a-repo'
        not_a_repo.mkdir()
        interceptor = AsyncMock()
        interceptor.get_task = AsyncMock(
            return_value={'id': '50', 'status': 'deferred', 'metadata': json.loads(_metadata(grep_check()))}
        )
        failed = {'success': False, 'results': [{'task_id': '50', 'result': {'error': 'refused'}}]}
        interceptor.set_task_status = AsyncMock(return_value=copy.deepcopy(failed))
        server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)

        result = tool_result_dict(
            await server._tool_manager.call_tool(
                'commit_planning', {'project_root': str(not_a_repo), 'task_ids': '50'}
            )
        )

        interceptor.set_task_status.assert_awaited_once()
        assert result == failed, result


_SIBLING_TREE = {'src/owned.py': 'legacy_token = 1\n', 'src/doomed.py': 'legacy_token = 2\n'}

_DOOMED_GONE = {'name': 'doomed-gone', 'kind': 'path', 'expect': 'absent', 'paths': ['src/doomed.py']}

#: Over-broad for a task declaring only src/owned.py: it also matches src/doomed.py.
_LEGACY_GONE = grep_check('legacy-gone', 'legacy_token', expect='absent')


@pytest_asyncio.fixture
async def sibling_stack(tmp_path: Path) -> AsyncIterator[RealGitTaskStack]:
    async with _writable_stack(tmp_path) as built:
        _seed_main(built.root, _SIBLING_TREE)
        yield built


class TestCommitPlanningSiblings:
    """commit_planning judges a batch against the project's other open tasks'
    expect=absent descriptors (task 7150)."""

    @staticmethod
    def _codes(result: dict[str, Any]) -> list[tuple[str, str]]:
        return [(w['name'], w['code']) for w in result.get('delivered_check_warnings', [])]

    @pytest.mark.asyncio
    async def test_an_open_sibling_deleting_the_outside_match_is_named(self, sibling_stack):
        sibling = await sibling_stack.seed(
            'pending', metadata=_metadata(_DOOMED_GONE, files=['src/doomed.py'])
        )
        task = await sibling_stack.seed(
            'deferred', metadata=_metadata(_LEGACY_GONE, files=['src/owned.py'])
        )

        result = await sibling_stack.call('commit_planning', task_ids=str(task))

        assert 'error' not in result, result
        assert self._codes(result) == [('legacy-gone', 'absent_overbroad_sibling')]
        assert str(sibling) in result['delivered_check_warnings'][0]['message']
        statuses = await sibling_stack.interceptor.get_statuses(sibling_stack.root)
        assert statuses[str(task)] == 'pending'

    @pytest.mark.asyncio
    async def test_a_terminal_task_is_no_sibling(self, sibling_stack):
        await sibling_stack.seed('done', metadata=_metadata(_DOOMED_GONE, files=['src/doomed.py']))
        task = await sibling_stack.seed(
            'deferred', metadata=_metadata(_LEGACY_GONE, files=['src/owned.py'])
        )

        result = await sibling_stack.call('commit_planning', task_ids=str(task))

        assert 'error' not in result, result
        assert self._codes(result) == [('legacy-gone', 'absent_overbroad')]

    @pytest.mark.asyncio
    async def test_batch_members_are_siblings_of_each_other_not_of_themselves(self, sibling_stack):
        task = await sibling_stack.seed(
            'deferred', metadata=_metadata(_LEGACY_GONE, files=['src/owned.py'])
        )
        sibling = await sibling_stack.seed(
            'deferred', metadata=_metadata(_DOOMED_GONE, files=['src/doomed.py'])
        )

        result = await sibling_stack.call('commit_planning', task_ids=f'{task},{sibling}')

        assert 'error' not in result, result
        warnings = result['delivered_check_warnings']
        assert [(w['task_id'], w['code']) for w in warnings] == [
            (str(task), 'absent_overbroad_sibling')
        ]
        assert str(sibling) in warnings[0]['message']


_SWEEP_BOUND_CASES = pytest.mark.parametrize(
    ('timeout_secs', 'expected_codes'),
    [
        (DEFAULT_SWEEP_CHECK_TIMEOUT_SECS + 1, ['timeout_above_sweep_bound']),
        (DEFAULT_SWEEP_CHECK_TIMEOUT_SECS, []),
    ],
    ids=['above-the-bound', 'at-the-bound'],
)


def _warning_codes(result: dict[str, Any]) -> list[str]:
    return [w['code'] for w in result.get('delivered_check_warnings', [])]


class TestSweepTimeoutWarning:
    """A script check whose ``timeout_secs`` the scheduler sweep can never
    reach is reported at every authoring entry point, and the write still
    lands (task 15423)."""

    @pytest.mark.asyncio
    @_SWEEP_BOUND_CASES
    async def test_update_task(self, stack, timeout_secs, expected_codes):
        task_id = await stack.seed('pending', metadata=_metadata())

        result = await stack.call(
            'update_task',
            id=str(task_id),
            metadata={'delivered_checks': [script_check(timeout_secs=timeout_secs)]},
            metadata_mode='merge',
        )

        assert 'error' not in result, result
        assert _warning_codes(result) == expected_codes
        for warning in result.get('delivered_check_warnings', []):
            assert (warning['task_id'], warning['severity']) == (str(task_id), 'warn')
        stored = await _stored_metadata(stack, task_id)
        assert stored['delivered_checks'] == [script_check(timeout_secs=timeout_secs)]

    @pytest.mark.asyncio
    @_SWEEP_BOUND_CASES
    async def test_commit_planning(self, stack, timeout_secs, expected_codes):
        task_id = await stack.seed(
            'deferred', metadata=_metadata(script_check(timeout_secs=timeout_secs))
        )

        result = await stack.call('commit_planning', task_ids=str(task_id))

        assert 'error' not in result, result
        assert _warning_codes(result) == expected_codes
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'pending'

    @pytest.mark.asyncio
    @_SWEEP_BOUND_CASES
    async def test_set_task_status_release(self, stack, timeout_secs, expected_codes):
        task_id = await stack.seed(
            'deferred', metadata=_metadata(script_check(timeout_secs=timeout_secs))
        )

        result = await stack.call('set_task_status', id=str(task_id), status='pending')

        assert 'error' not in result, result
        assert _warning_codes(result) == expected_codes
        statuses = await stack.interceptor.get_statuses(stack.root)
        assert statuses[str(task_id)] == 'pending'

    @pytest.mark.asyncio
    @_SWEEP_BOUND_CASES
    async def test_submit_task(self, mocked_submit, tmp_path, timeout_secs, expected_codes):
        """A script-only batch makes no git call, so the root need not be a repo."""
        root = tmp_path / 'project'
        root.mkdir()

        result = await _submit(mocked_submit, root, _metadata(script_check(timeout_secs=timeout_secs)))

        assert result['ticket'] == 'tkt_1'
        assert _warning_codes(result) == expected_codes
        for warning in result.get('delivered_check_warnings', []):
            assert warning['task_id'] is None
