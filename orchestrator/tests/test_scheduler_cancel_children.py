"""The scheduler's cancel-with-children surface, over a real MCP socket.

Scheduler.set_task_status forwards children / superseded_by / co_cancelled and raises
CancelChildrenRejection for a cancel_children_* refusal; Scheduler.get_cancel_children
reads one task's view. Contract: plans/cancel-with-children-prd.md §4.12 steps 4-5.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from escalation.abandon_children import ViewUnavailable
from shared.cancel_dispositions import (
    CancelChildrenRefusalCode,
    CancelChildrenView,
    rows_to_json,
)
from shared.mcp_session import McpSession
from shared.task_statuses import TaskStatus
from shared.testing_cancel_children import child_row, family_view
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


def _view() -> CancelChildrenView:
    return family_view(TASK, child_row(12), superseded_by=(30,))


@pytest.mark.asyncio
class TestSetTaskStatusForwardsTheCancelArguments:
    async def test_the_three_arguments_are_sent(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(
                str(TASK), TaskStatus.CANCELLED, children=CHILDREN, superseded_by=[30], co_cancelled=[12],
            )
            [(name, arguments)] = _tool_calls(server)

        assert name == 'set_task_status'
        assert arguments['children'] == CHILDREN
        assert arguments['superseded_by'] == [30]
        assert arguments['co_cancelled'] == [12]

    async def test_a_plain_cancel_sends_none_of_them(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(str(TASK), TaskStatus.CANCELLED)
            [(_, arguments)] = _tool_calls(server)

        assert not set(_NEW_ARGUMENTS) & set(arguments)

    async def test_a_cancel_reason_is_sent(self, tmp_path):
        reason = {'kind': 'moot', 'note': 'n'}
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(
                str(TASK), TaskStatus.CANCELLED, cancel_reason=reason,
            )
            [(_, arguments)] = _tool_calls(server)

        assert arguments['cancel_reason'] == reason

    async def test_an_omitted_cancel_reason_is_not_sent(self, tmp_path):
        with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
            await _scheduler(server, tmp_path).set_task_status(str(TASK), TaskStatus.CANCELLED)
            [(_, arguments)] = _tool_calls(server)

        assert 'cancel_reason' not in arguments


class TestCancelCallTimeout:
    def test_a_single_row_write_keeps_the_default(self):
        assert cancel_call_timeout(0) == 15

    def test_it_grows_with_the_map(self):
        timeouts = [cancel_call_timeout(size) for size in (0, 1, 10, 100)]

        assert timeouts == sorted(set(timeouts))

    def test_the_scheduler_answers_the_same(self, tmp_path):
        scheduler = Scheduler(OrchestratorConfig(max_per_module=1, project_root=tmp_path))

        assert scheduler.cancel_call_timeout(7) == cancel_call_timeout(7)


async def _dispatched_timeout(tmp_path: Path, **cancel_args: Any) -> float:
    """The timeout set_task_status hands Scheduler.dispatch_tool for one landed cancel."""
    with StubMcpServer(stateful=False, tools=_answering(_LANDED)) as server:
        scheduler = _scheduler(server, tmp_path)
        with patch.object(scheduler, 'dispatch_tool', wraps=scheduler.dispatch_tool) as dispatch:
            await scheduler.set_task_status(str(TASK), TaskStatus.CANCELLED, **cancel_args)
    assert dispatch.await_args is not None
    return dispatch.await_args.kwargs['timeout']


@pytest.mark.asyncio
class TestEachAttemptIsBoundedByItsMap:
    async def test_a_plain_write_keeps_the_default(self, tmp_path):
        assert await _dispatched_timeout(tmp_path) == 15

    async def test_children_and_co_cancels_scale_the_bound(self, tmp_path):
        timeout = await _dispatched_timeout(tmp_path, children=CHILDREN, co_cancelled=[40, 41])

        assert timeout == cancel_call_timeout(len(CHILDREN) + 2)
        assert timeout > 15


def _refusal(code: CancelChildrenRefusalCode, **fields: Any) -> dict[str, Any]:
    return {
        'success': False, 'error': code.value, 'error_type': code.error_type,
        'task_id': str(TASK), **fields, 'hint': 'decide the children',
    }


_ROWS = (child_row(12), child_row(13))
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


def test_every_refusal_code_is_covered():
    assert {param.values[0] for param in _REFUSALS} == set(CancelChildrenRefusalCode)


@pytest.mark.asyncio
class TestCancelChildrenRejection:
    @pytest.mark.parametrize(('code', 'payload', 'rows'), _REFUSALS)
    async def test_a_refusal_raises_with_its_payload_and_rows(
        self, tmp_path, code, payload, rows
    ):
        with (
            StubMcpServer(stateful=False, tools=_answering(payload)) as server,
            pytest.raises(CancelChildrenRejection) as raised,
        ):
            await _scheduler(server, tmp_path).set_task_status(
                str(TASK), TaskStatus.CANCELLED, children=CHILDREN,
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
            await _scheduler(server, tmp_path).set_task_status(str(TASK), TaskStatus.CANCELLED)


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
