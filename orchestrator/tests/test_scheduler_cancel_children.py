"""The scheduler's cancel-with-children surface, over a real MCP socket.

Scheduler.set_task_status forwards children / superseded_by / co_cancelled and raises
CancelChildrenRejection for a cancel_children_* refusal; Scheduler.get_cancel_children
reads one task's view. Contract: plans/cancel-with-children-prd.md §4.12 steps 4-5.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from escalation.abandon_children import ViewUnavailable
from shared.cancel_dispositions import (
    CancelChildrenRefusalCode,
    CancelChildrenView,
    ChildRelation,
    ChildRow,
    rows_to_json,
)
from shared.mcp_session import McpSession
from shared.task_statuses import TaskStatus
from shared.testing_mcp_stub import StubMcpServer

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import (
    CancelChildrenRejection,
    Scheduler,
    SetTaskStatusRejected,
    cancel_call_timeout,
)

pytestmark = [pytest.mark.real_mcp_session, pytest.mark.medium]

TASK = 5869
CHILDREN = {'12': {'action': 'repoint', 'onto': [30], 'reason': None}}
_NEW_ARGUMENTS = ('children', 'superseded_by', 'co_cancelled')
_LANDED = {'success': True, 'task_id': str(TASK)}


def _scheduler(server: StubMcpServer, project_root: Path, **kwargs: Any) -> Scheduler:
    session = McpSession(server.url, client_name='orchestrator')
    config = OrchestratorConfig(max_per_module=1, project_root=project_root)
    return Scheduler(config, mcp_session=session, **kwargs)


def _answering(payload: Mapping[str, Any]):
    def tools(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        return payload

    return tools


def _tool_calls(server: StubMcpServer) -> list[tuple[str, dict[str, Any]]]:
    return [
        (r.body['params']['name'], r.body['params']['arguments'])
        for r in server.requests
        if isinstance(r.body, dict) and r.body.get('method') == 'tools/call'
    ]


def _row(task_id: int) -> ChildRow:
    return ChildRow(
        id=task_id, project_id='dark_factory', title=f'child {task_id}',
        status=TaskStatus.PENDING, relation=ChildRelation.DEPENDENT, declared_files_total=0,
        declared_files_missing_from_main=(), declared_files_missing_from_main_total=0,
        depends_on_superseder=False, named_superseder=False, has_live_children=False,
    )


def _view() -> CancelChildrenView:
    return CancelChildrenView(
        task_id=TASK, project_id='dark_factory', status=TaskStatus.BLOCKED,
        children=(_row(12),), superseded_by=(30,), external_dependents_checked=True,
        enforce=True,
    )


@pytest.mark.asyncio
class TestSetTaskStatusForwardsTheCancelArguments:
    async def test_the_three_arguments_are_sent(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(
                str(TASK), 'cancelled', children=CHILDREN, superseded_by=[30], co_cancelled=[12],
            )
            [(name, arguments)] = _tool_calls(server)

        assert name == 'set_task_status'
        assert arguments['children'] == CHILDREN
        assert arguments['superseded_by'] == [30]
        assert arguments['co_cancelled'] == [12]

    async def test_a_plain_cancel_sends_none_of_them(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(str(TASK), 'cancelled')
            [(_, arguments)] = _tool_calls(server)

        assert not set(_NEW_ARGUMENTS) & set(arguments)


class TestCancelCallTimeout:
    def test_a_single_row_write_keeps_the_default(self):
        assert cancel_call_timeout(0) == 15

    def test_it_grows_with_the_map(self):
        timeouts = [cancel_call_timeout(size) for size in (0, 1, 10, 100)]

        assert timeouts == sorted(set(timeouts))

    def test_the_scheduler_answers_the_same(self, tmp_path):
        scheduler = Scheduler(OrchestratorConfig(max_per_module=1, project_root=tmp_path))

        assert scheduler.cancel_call_timeout(7) == cancel_call_timeout(7)


def _refusal(code: CancelChildrenRefusalCode, **fields: Any) -> dict[str, Any]:
    return {
        'success': False, 'error': code.value, 'error_type': code.error_type,
        'task_id': str(TASK), **fields, 'hint': 'decide the children',
    }


_ROWS = (_row(12), _row(13))
_REFUSALS = [
    pytest.param(
        code,
        _refusal(code, **{field: rows_to_json(_ROWS)} if field else {}),
        _ROWS if field else (),
        id=code.value,
    )
    for code, field in (
        (CancelChildrenRefusalCode.UNDISPOSITIONED, 'children'),
        (CancelChildrenRefusalCode.UNKNOWN, 'children'),
        (CancelChildrenRefusalCode.NESTED, 'grandchildren'),
        (CancelChildrenRefusalCode.INVALID, None),
        (CancelChildrenRefusalCode.EXECUTION_FAILED, None),
        (CancelChildrenRefusalCode.PARENT_TERMINAL, None),
        (CancelChildrenRefusalCode.UNVERIFIED, None),
    )
]


@pytest.mark.asyncio
class TestCancelChildrenRejection:
    def test_every_refusal_code_is_covered(self):
        assert {param.values[0] for param in _REFUSALS} == set(CancelChildrenRefusalCode)

    @pytest.mark.parametrize(('code', 'payload', 'rows'), _REFUSALS)
    async def test_a_refusal_raises_with_its_payload_and_rows(
        self, tmp_path, code, payload, rows
    ):
        with (
            StubMcpServer(stateful=False, tools=_answering(payload)) as server,
            pytest.raises(CancelChildrenRejection) as raised,
        ):
            await _scheduler(server, tmp_path).set_task_status(
                str(TASK), 'cancelled', children=CHILDREN,
            )

        rejection = raised.value
        assert isinstance(rejection, SetTaskStatusRejected)
        assert rejection.code is code
        assert rejection.error_code == code.value
        assert dict(rejection.payload) == payload
        assert rejection.rows == rows

    async def test_a_terminal_cancel_still_returns(self, tmp_path):
        payload = {'error': 'terminal_exit_rejected', 'from_status': 'cancelled'}
        with StubMcpServer(stateful=False, tools=_answering(payload)) as server:
            await _scheduler(server, tmp_path).set_task_status(str(TASK), 'cancelled')


@pytest.mark.asyncio
class TestGetCancelChildren:
    async def test_the_view_is_read(self, tmp_path):
        view = _view()
        answer = _answering(view.model_dump(mode='json'))
        with StubMcpServer(stateful=False, tools=answer) as server:
            read = await _scheduler(server, tmp_path).get_cancel_children(TASK, superseded_by=[30])
            [(name, arguments)] = _tool_calls(server)

        assert read == view
        assert name == 'get_cancel_children'
        assert arguments['id'] == str(TASK)
        assert arguments['project_root'] == str(tmp_path)
        assert arguments['superseded_by'] == [30]

    @pytest.mark.parametrize(
        'payload',
        [
            {'error': 'task 5869 not found', 'error_type': 'TaskNotFoundError'},
            {'task_id': 'not a view'},
        ],
        ids=['error', 'unparseable'],
    )
    async def test_an_unreadable_answer_is_a_view_unavailable(self, tmp_path, payload):
        with StubMcpServer(stateful=False, tools=_answering(payload)) as server:
            read = await _scheduler(server, tmp_path).get_cancel_children(TASK, superseded_by=None)

        assert isinstance(read, ViewUnavailable)
        assert read.task_id == TASK
        assert read.reason

    async def test_a_non_task_id_is_answered_locally(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_view().model_dump())) as server:
            scheduler = _scheduler(server, tmp_path, is_task_id=lambda _: False)
            read = await scheduler.get_cancel_children(TASK, superseded_by=None)
            calls = _tool_calls(server)

        assert isinstance(read, ViewUnavailable)
        assert calls == []
