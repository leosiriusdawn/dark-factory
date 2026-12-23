"""scripts/mcp_servers.py: finding and calling the fleet's escalation and fused-memory MCP servers.

URL resolution reads explicit env mappings and tmp_path projects, never the live environment.
"""

from __future__ import annotations

import argparse
import functools
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import mcp_servers
import pytest
from dashboard.config import DEFAULT_FUSED_MEMORY_URLS
from escalation.models import Escalation
from shared.mcp_session import McpCallError
from shared.testing_mcp_stub import RecordedRequest, StubAnswer, StubMcpServer
from shared.testing_sockets import refused_port
from sitting_escalation_servers import serve_project_queue

pytestmark = pytest.mark.whole_tree_guard

# The httpx bound on each loopback call to an in-process stub. No test here is about a timeout, so it
# is the production default, wide enough that a server thread starved under xdist load cannot fail one.
_LOOPBACK_CALL_TIMEOUT_SECS = 30.0

# ---------------------------------------------------------------------------
# Where the servers are.


def test_an_override_wins_over_the_environment() -> None:
    env = {mcp_servers.FUSED_MEMORY_URL_ENV: 'http://x:1'}

    assert mcp_servers.fused_memory_url(env, override='http://y:2') == 'http://y:2'


def test_the_environment_wins_over_the_default() -> None:
    assert mcp_servers.fused_memory_url({'FUSED_MEMORY_MCP_URL': 'http://x:1'}) == 'http://x:1'


def test_with_neither_the_url_is_the_dashboard_default() -> None:
    assert mcp_servers.fused_memory_url({}) == DEFAULT_FUSED_MEMORY_URLS[0]


def test_the_fused_memory_url_argument_parses_into_args() -> None:
    parser = argparse.ArgumentParser()
    mcp_servers.add_fused_memory_url_argument(parser)

    assert parser.parse_args(['--fused-memory-url', 'http://x:1']).fused_memory_url == 'http://x:1'
    assert parser.parse_args([]).fused_memory_url is None


def test_the_escalation_url_is_the_projects_configured_port(tmp_path: Path) -> None:
    root = tmp_path / 'proj'
    root.mkdir()
    (root / 'dark-factory-orchestrator.yaml').write_text('escalation:\n  port: 8102\n', encoding='utf-8')

    assert mcp_servers.escalation_url(root) == 'http://127.0.0.1:8102/mcp'


def test_a_project_with_no_escalation_config_is_unconfigured(tmp_path: Path) -> None:
    with pytest.raises(mcp_servers.EscalationUnconfigured) as excinfo:
        mcp_servers.escalation_url(tmp_path)

    assert str(tmp_path) in str(excinfo.value)
    assert 'escalation.port' in str(excinfo.value)


# ---------------------------------------------------------------------------
# Calling a tool.


def _requests_for(server: StubMcpServer, method: str) -> list[RecordedRequest]:
    return [
        request for request in server.requests
        if isinstance(request.body, dict) and request.body.get('method') == method
    ]


@pytest.mark.medium
@pytest.mark.parametrize('suffix', ['', '/mcp', '/mcp/'])  # mcp-url-sweep: allow input the code under test must normalise; the stub asserts it reached /mcp
def test_a_tool_call_reaches_the_endpoint_from_the_base_or_the_endpoint_url(suffix: str) -> None:
    with StubMcpServer(stateful=False, payload={'tasks': []}) as stub:
        call = mcp_servers.tool_call(f'{stub.url}{suffix}', client_name='probe', timeout=_LOOPBACK_CALL_TIMEOUT_SECS)

        assert call('get_tasks', {'project_root': '/r'}) == {'tasks': []}
        assert {request.path for request in stub.requests} == {'/mcp'}


@pytest.mark.medium
def test_each_tool_call_opens_its_own_session_under_the_client_name() -> None:
    with StubMcpServer(stateful=True, payload={'result': []}) as stub:
        call = mcp_servers.tool_call(stub.url, client_name='probe', timeout=_LOOPBACK_CALL_TIMEOUT_SECS)

        call('get_pending_escalations', {})
        call('get_pending_escalations', {})

        initializes = _requests_for(stub, 'initialize')
        assert len(initializes) == 2
        assert [request.body['params']['clientInfo']['name'] for request in initializes] == ['probe', 'probe']


@pytest.mark.medium
def test_call_tool_with_a_client_name_bound_is_a_post_callable() -> None:
    post = functools.partial(mcp_servers.call_tool, client_name='x')

    with StubMcpServer(stateful=False, payload={'tasks': []}) as stub:
        assert post(stub.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS) == {'tasks': []}


@pytest.mark.medium
def test_a_tool_error_reply_raises_the_mcp_call_error_unchanged() -> None:
    with StubMcpServer(stateful=False, answer=StubAnswer.IS_ERROR) as stub, pytest.raises(McpCallError):
        mcp_servers.call_tool(stub.url, 'get_tasks', {'project_root': '/r'}, client_name='probe', timeout=_LOOPBACK_CALL_TIMEOUT_SECS)


@pytest.mark.medium
def test_a_real_escalation_servers_list_reads_come_out_as_lists(tmp_path: Path) -> None:
    """The wire truth every ToolCall script reads: fastmcp unwraps a list-annotated tool's list.

    get_pending_escalations and get_task_escalations are annotated
    ``list[dict] | dict``, so fastmcp serves their list as ``structuredContent
    {'result': [...]}`` flagged ``wrap_result``; the port hands back the list.
    """
    with serve_project_queue(tmp_path, 'probe') as served:
        call = mcp_servers.tool_call(served.base_url, client_name='probe', timeout=_LOOPBACK_CALL_TIMEOUT_SECS)

        assert call('get_pending_escalations', {'compact': True}) == []

        seeded = Escalation(
            id='esc-4242-1', task_id='4242', agent_role='implementer', severity='blocking',
            category='design_concern', summary='a seeded record',
        )
        (served.queue_dir / f'{seeded.id}.json').write_text(seeded.to_json(), encoding='utf-8')

        pending = call('get_pending_escalations', {'compact': True})
        assert isinstance(pending, list)
        assert [row['task_id'] for row in pending] == ['4242']

        filed = call('get_task_escalations', {'task_id': '4242', 'compact': True})
        assert isinstance(filed, list)
        assert [row['id'] for row in filed] == ['esc-4242-1']


# ---------------------------------------------------------------------------
# The store error boundary.

_ARGUMENTS: Mapping[str, Any] = {'project_root': '/r', 'id': '7'}


def _answering(reply: object) -> mcp_servers.Post:
    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> object:
        return reply

    return post


def _store_reply(post: mcp_servers.Post, parse: Callable[[Any], object] = lambda reply: reply) -> object:
    return mcp_servers.store_reply(post, 'http://fm', 'get_tasks', dict(_ARGUMENTS), parse, timeout=7)


def _store_answer(reply: object, parse: Callable[[Any], object] = lambda reply: reply) -> object:
    return mcp_servers.store_answer(_answering(reply), 'http://fm', 'get_tasks', dict(_ARGUMENTS), parse, timeout=7)


def test_store_reply_posts_the_url_tool_arguments_and_timeout() -> None:
    received: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def post(*args: object, **kwargs: object) -> object:
        received.append((args, kwargs))
        return {'tasks': []}

    assert _store_reply(post) == {'tasks': []}
    assert received == [(('http://fm', 'get_tasks', dict(_ARGUMENTS)), {'timeout': 7})]


def test_a_raising_post_is_store_unreachable_naming_the_call_and_chaining_the_cause() -> None:
    refusal = ConnectionError('refused')

    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> object:
        raise refusal

    with pytest.raises(mcp_servers.StoreUnreachable) as excinfo:
        _store_reply(post)

    text = str(excinfo.value)
    assert all(part in text for part in ('get_tasks', '/r', 'ConnectionError', 'refused'))
    assert excinfo.value.__cause__ is refusal


def test_a_failed_call_without_a_project_root_is_still_store_unreachable() -> None:
    def post(url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> object:
        raise ConnectionError('refused')

    with pytest.raises(mcp_servers.StoreUnreachable, match='get_tasks for None.*refused'):
        mcp_servers.store_reply(post, 'http://fm', 'get_tasks', {'id': '7'}, lambda reply: reply, timeout=7)


def test_a_parse_value_error_is_a_malformed_reply() -> None:
    def parse(reply: object) -> object:
        raise ValueError('bad')

    with pytest.raises(mcp_servers.StoreUnreachable, match='malformed reply: bad'):
        _store_reply(_answering({}), parse)


def test_a_parse_raising_store_unreachable_propagates_as_the_same_object() -> None:
    raised = mcp_servers.StoreUnreachable('already explained')

    def parse(reply: object) -> object:
        raise raised

    with pytest.raises(mcp_servers.StoreUnreachable) as excinfo:
        _store_reply(_answering({}), parse)

    assert excinfo.value is raised


def test_an_error_reply_is_store_unreachable_naming_its_type_text_and_root() -> None:
    with pytest.raises(mcp_servers.StoreUnreachable) as excinfo:
        _store_answer({'error': 'store exploded', 'error_type': 'BoomError'})

    text = str(excinfo.value)
    assert all(part in text for part in ('BoomError', 'store exploded', '/r'))


def test_a_success_false_reply_is_store_unreachable() -> None:
    with pytest.raises(mcp_servers.StoreUnreachable):
        _store_answer({'success': False})


def test_a_reply_that_is_not_an_object_is_a_malformed_reply() -> None:
    with pytest.raises(mcp_servers.StoreUnreachable, match='malformed reply'):
        _store_answer(['not', 'an', 'object'])


def test_a_good_reply_is_parsed() -> None:
    assert _store_answer({'tasks': [1]}, lambda reply: reply['tasks']) == [1]


# ---------------------------------------------------------------------------
# One session for a whole block.


def _requests_for_http_method(server: StubMcpServer, http_method: str) -> list[RecordedRequest]:
    return [request for request in server.requests if request.http_method == http_method]


@pytest.mark.medium
def test_a_session_post_block_carries_every_call_over_one_session() -> None:
    with StubMcpServer(stateful=True, payload={'tasks': []}) as stub:
        with mcp_servers.session_post(client_name='probe') as post:
            replies = [post(stub.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS) for _ in range(3)]
            deletes_inside = _requests_for_http_method(stub, 'DELETE')

        assert replies == [{'tasks': []}] * 3
        assert len(_requests_for(stub, 'initialize')) == 1
        assert deletes_inside == []
        assert len(_requests_for_http_method(stub, 'DELETE')) == 1


@pytest.mark.medium
def test_entering_a_session_post_block_sends_nothing() -> None:
    with StubMcpServer(stateful=True) as stub, mcp_servers.session_post(client_name='probe'):
        assert stub.requests == ()


@pytest.mark.medium
def test_an_unreachable_server_fails_the_call_not_the_block_entry() -> None:
    # pytest.raises is entered last, so a raise on entering the block escapes it and fails the test.
    with refused_port() as port, mcp_servers.session_post(client_name='probe') as post, pytest.raises(McpCallError):
        post(f'http://127.0.0.1:{port}', 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS)


@pytest.mark.medium
def test_a_failed_call_drops_the_session_and_the_next_call_handshakes_afresh() -> None:
    with StubMcpServer(stateful=True, payload={'tasks': []}, unavailable_tool_calls=1) as stub:
        with mcp_servers.session_post(client_name='probe') as post:
            with pytest.raises(McpCallError):
                post(stub.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS)

            assert post(stub.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS) == {'tasks': []}

        assert len(_requests_for(stub, 'initialize')) == 2


@pytest.mark.medium
def test_a_call_naming_another_server_than_the_open_session_is_refused() -> None:
    with (
        StubMcpServer(stateful=False) as first,
        StubMcpServer(stateful=False) as second,
        mcp_servers.session_post(client_name='probe') as post,
    ):
        post(first.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS)

        with pytest.raises(ValueError):
            post(second.url, 'get_tasks', {'project_root': '/r'}, timeout=_LOOPBACK_CALL_TIMEOUT_SECS)
