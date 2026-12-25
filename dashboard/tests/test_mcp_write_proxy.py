"""Every MCP-write route validates a typed body, then proxies one tool call identically.

Driven through the public HTTP seam: each route is posted a body while
``mcp_client.mcp_tool_call`` is scripted to answer that route's tool. The one
exception reads no route: it ties ``ClearableField`` to the override store's
own clearable-field vocabulary. Two halves:

* The typed-body contract. Each route's body is a pydantic model, so every
  refusal is FastAPI's one 422 shape, ``{'detail': [{'loc': ..., 'msg': ...}]}``,
  and is answered before fused-memory is dialed. A scheduler write must name a
  project root this dashboard is configured to serve.
* The proxy contract. A valid body's tool result and failures render
  identically on every route, and a write is failed over to the next
  fused-memory URL only when the failure proves it never reached the server.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from shared.scheduler_overrides import VALID_CLEAR_FIELDS
from shared.task_priorities import PRIORITY_TIERS

from dashboard.api.write_proxy import ClearableField

_PATCH_TARGET = 'dashboard.data.mcp_client.mcp_tool_call'

_CANCEL = '/api/v2/dashboard/curator/cancel'
_OVERRIDE = '/api/v2/dashboard/scheduler/override'
_CLEAR = '/api/v2/dashboard/scheduler/clear-override'
_REORDER = '/api/v2/dashboard/scheduler/reorder-pin-queue'
_EVICT = '/api/v2/dashboard/scheduler/evict-park'

# A request body built over the client's configured project root.
BodyBuilder = Callable[[str], dict[str, object]]


def _task(root: str, **fields: object) -> dict[str, object]:
    """A scheduler body naming task T1 under *root*, plus *fields* (which may override either)."""
    return {'task_id': 'T1', 'project_root': root, **fields}


_WRITE_ROUTES = [
    pytest.param(
        _CANCEL,
        lambda _root: {'ticket_id': 'tkt_abc'},
        'cancel_ticket',
        id='curator-cancel',
    ),
    pytest.param(
        _OVERRIDE,
        lambda root: _task(root),
        'set_task_priority_override',
        id='scheduler-override',
    ),
    pytest.param(
        _CLEAR,
        lambda root: _task(root),
        'clear_task_priority_override',
        id='scheduler-clear-override',
    ),
    pytest.param(
        _REORDER,
        lambda root: {'task_ids': ['T1'], 'project_root': root},
        'reorder_pin_queue',
        id='scheduler-reorder-pin-queue',
    ),
    pytest.param(
        _EVICT,
        lambda root: _task(root),
        'request_park_eviction',
        id='scheduler-evict-park',
    ),
]

# The four routes that act on one project's scheduler, so name its root.
_SCHEDULER_ROUTES = [param for param in _WRITE_ROUTES if param.id != 'curator-cancel']


def _configured_root(client) -> str:
    """The project root the client's dashboard is configured to serve."""
    return str(client.app.state.config.project_root)


def _field_errors(resp: httpx.Response) -> set[tuple[object, ...]]:
    """The ``loc`` of every error in a 422 response's ``detail``."""
    return {tuple(err['loc']) for err in resp.json()['detail']}


def _messages_at(resp: httpx.Response, loc: tuple[object, ...]) -> list[str]:
    """The ``msg`` of every error in a 422 response's ``detail`` located at *loc*."""
    return [err['msg'] for err in resp.json()['detail'] if tuple(err['loc']) == loc]


def _refused(
    client, path: str, body: object = None, *, raw: bytes | None = None
) -> httpx.Response:
    """POST *body* (or *raw* bytes) to *path*; assert a 422 that never dialed fused-memory."""
    with patch(_PATCH_TARGET, new=AsyncMock()) as mock_mcp:
        if raw is not None:
            resp = client.post(path, content=raw, headers={'Content-Type': 'application/json'})
        else:
            resp = client.post(path, json=body)
    assert resp.status_code == 422, f'{path} answered {resp.status_code}: {resp.text}'
    assert mock_mcp.call_count == 0, f'refused body was proxied: {mock_mcp.call_args_list}'
    return resp


def _proxied(
    client, path: str, body: dict[str, object], result: object = None
) -> tuple[httpx.Response, list[tuple[str, dict[str, object]]]]:
    """POST *body* to *path*; return the response and every ``(tool, arguments)`` dialed."""
    answer = {'status': 'ok'} if result is None else result
    with patch(_PATCH_TARGET, new=AsyncMock(return_value=answer)) as mock_mcp:
        resp = client.post(path, json=body)
    return resp, [(call.args[2], call.args[3]) for call in mock_mcp.call_args_list]


_DETAIL_CAUSE_CHAR_CAP = 200


def _http_status_error(message: str) -> httpx.HTTPStatusError:
    request = httpx.Request('POST', 'http://x')
    return httpx.HTTPStatusError(
        message, request=request, response=httpx.Response(500, request=request)
    )


_RENDERED_FAILURES = [
    pytest.param(httpx.ConnectError('refused'), 'ConnectError: refused', id='ConnectError'),
    pytest.param(
        httpx.TimeoutException('timed out'),
        'TimeoutException: timed out',
        id='TimeoutException',
    ),
    pytest.param(
        _http_status_error('server error'), 'HTTPStatusError: server error', id='HTTPStatusError'
    ),
    pytest.param(ValueError('X' * 300), 'ValueError: ' + 'X' * 300, id='long-ValueError'),
    pytest.param(
        _http_status_error('X' * 300),
        'HTTPStatusError: ' + 'X' * 300,
        id='long-HTTPStatusError',
    ),
]


def _scripted_per_url(
    tool_name: str, outcome_for: Callable[[str], object], dialed: list[str]
) -> Callable[..., Awaitable[object]]:
    """Answer *tool_name* at *url* with ``outcome_for(url)`` (raised if an exception).

    Each URL *tool_name* is dialed at is appended to *dialed*. Each write route
    dials only its own tool (``dashboard/src/dashboard/api/write_proxy.py::_mcp_write_proxy``),
    so a dial of any other tool fails the test.
    """

    async def _scripted_mcp_tool_call(
        client: object, url: str, called_tool: str, arguments: object, **kwargs: object
    ) -> object:
        assert called_tool == tool_name, f'route dialed {called_tool!r}, expected only {tool_name!r}'
        dialed.append(url)
        outcome = outcome_for(url)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    return _scripted_mcp_tool_call


def _scripted(tool_name: str, outcome: object) -> Callable[..., Awaitable[object]]:
    return _scripted_per_url(tool_name, lambda _url: outcome, dialed=[])


def _post_with_tool_outcome(
    client, path: str, make_body: BodyBuilder, tool_name: str, outcome: object
) -> httpx.Response:
    body = make_body(_configured_root(client))
    with patch(_PATCH_TARGET, new=AsyncMock(side_effect=_scripted(tool_name, outcome))):
        return client.post(path, json=body)


def _call_site_warnings(caplog: pytest.LogCaptureFixture, tool_name: str) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == 'dashboard.api.write_proxy'
        and r.levelno == logging.WARNING
        and r.getMessage().startswith(f'{tool_name} failed for ')
    ]


def _only_fused_memory_url(client) -> str:
    (url,) = client.app.state.config.fused_memory_urls
    return url


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_non_dict_tool_result_is_forwarded_verbatim(client, path, make_body, tool_name):
    resp = _post_with_tool_outcome(client, path, make_body, tool_name, ['unexpected', 'list'])

    assert resp.status_code == 200
    assert resp.json() == ['unexpected', 'list']


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_failure_with_empty_message_names_the_exception_type(
    client, caplog, path, make_body, tool_name
):
    url = _only_fused_memory_url(client)
    with caplog.at_level(logging.DEBUG):
        resp = _post_with_tool_outcome(client, path, make_body, tool_name, httpx.PoolTimeout(''))

    assert resp.status_code == 502
    assert resp.json()['error'] == 'fused_memory_unreachable'
    assert resp.json()['detail'] == f'{url}: PoolTimeout'
    assert _call_site_warnings(caplog, tool_name) == [f'{tool_name} failed for {url}: PoolTimeout']
    assert not [
        r
        for r in caplog.records
        if r.name == 'dashboard.data.mcp_fanout' and tool_name in r.getMessage()
    ], 'log_failures=False must leave reporting entirely to the call site'


@pytest.mark.parametrize(('exc', 'rendered_cause'), _RENDERED_FAILURES)
@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_failure_names_its_type_once_capped_in_the_502_detail_but_whole_in_the_warning(
    client, caplog, path, make_body, tool_name, exc, rendered_cause
):
    url = _only_fused_memory_url(client)
    with caplog.at_level(logging.WARNING, logger='dashboard.api.write_proxy'):
        resp = _post_with_tool_outcome(client, path, make_body, tool_name, exc)

    assert resp.status_code == 502
    assert resp.json()['detail'] == f'{url}: {rendered_cause[:_DETAIL_CAUSE_CHAR_CAP]}'
    assert _call_site_warnings(caplog, tool_name) == [
        f'{tool_name} failed for {url}: {rendered_cause}'
    ]


def _two_fused_memory_urls(client) -> tuple[str, str]:
    first, second = client.app.state.config.fused_memory_urls
    return first, second


def _post_with_per_url_outcomes(
    client, path: str, make_body: BodyBuilder, tool_name: str, outcomes: dict[str, object]
) -> tuple[httpx.Response, list[str]]:
    dialed: list[str] = []
    scripted = _scripted_per_url(tool_name, outcomes.__getitem__, dialed)
    body = make_body(_configured_root(client))
    with patch(_PATCH_TARGET, new=AsyncMock(side_effect=scripted)):
        resp = client.post(path, json=body)
    return resp, dialed


@pytest.mark.parametrize(
    'exc',
    [
        pytest.param(httpx.ReadTimeout('read timed out'), id='ReadTimeout'),
        pytest.param(httpx.WriteTimeout('write timed out'), id='WriteTimeout'),
        pytest.param(_http_status_error('server error'), id='HTTPStatusError'),
        pytest.param(ValueError('bad payload'), id='ValueError'),
        pytest.param(TimeoutError('slow'), id='TimeoutError'),
    ],
)
@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_ambiguous_failure_on_the_first_url_is_never_repeated_on_the_next(
    two_url_client, path, make_body, tool_name, exc
):
    first, second = _two_fused_memory_urls(two_url_client)
    resp, dialed = _post_with_per_url_outcomes(
        two_url_client, path, make_body, tool_name, {first: exc, second: {'ok': True}}
    )

    assert dialed == [first]
    assert resp.status_code == 502
    assert resp.json()['error'] == 'fused_memory_outcome_unknown'
    assert resp.json()['detail'].startswith(f'{first}: ')
    assert second not in resp.json()['detail']


@pytest.mark.parametrize(
    'exc',
    [
        pytest.param(httpx.ConnectError('refused'), id='ConnectError'),
        pytest.param(httpx.ConnectTimeout('connect timed out'), id='ConnectTimeout'),
        pytest.param(httpx.PoolTimeout(''), id='PoolTimeout'),
    ],
)
@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_undelivered_failure_on_the_first_url_fails_over_to_the_next(
    two_url_client, path, make_body, tool_name, exc
):
    first, second = _two_fused_memory_urls(two_url_client)
    resp, dialed = _post_with_per_url_outcomes(
        two_url_client, path, make_body, tool_name, {first: exc, second: {'ok': True}}
    )

    assert dialed == [first, second]
    assert resp.status_code == 200
    assert resp.json() == {'ok': True}


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_undelivered_failure_on_every_url_is_unreachable(two_url_client, path, make_body, tool_name):
    first, second = _two_fused_memory_urls(two_url_client)
    refused = httpx.ConnectError('refused')
    resp, dialed = _post_with_per_url_outcomes(
        two_url_client, path, make_body, tool_name, {first: refused, second: refused}
    )

    assert dialed == [first, second]
    assert resp.status_code == 502
    assert resp.json()['error'] == 'fused_memory_unreachable'


# --- the typed-body contract: every refusal is one 422 shape ---------------


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _WRITE_ROUTES)
def test_an_undeclared_body_field_is_refused(client, path, make_body, tool_name):
    resp = _refused(client, path, {**make_body(_configured_root(client)), 'bogus': 1})

    assert ('body', 'bogus') in _field_errors(resp)


_UNCONFIGURED_ROOT = '/not/a/configured/root'


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _SCHEDULER_ROUTES)
def test_a_project_root_the_dashboard_does_not_serve_is_refused(
    client, path, make_body, tool_name
):
    resp = _refused(client, path, make_body(_UNCONFIGURED_ROOT))

    messages = _messages_at(resp, ('body', 'project_root'))
    assert any(_UNCONFIGURED_ROOT in msg for msg in messages), resp.json()


def _serve_a_second_project(client, tmp_path: Path) -> str:
    """Make the client's dashboard also serve a project beside its primary one; return its root."""
    config = client.app.state.config
    client.app.state.config = dataclasses.replace(
        config, known_project_roots=[tmp_path / 'second-project'],
    )
    (second,) = client.app.state.config.known_project_roots
    assert second != config.project_root
    return str(second)


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _SCHEDULER_ROUTES)
def test_a_known_project_root_beside_the_primary_one_is_proxied(
    client, tmp_path, path, make_body, tool_name
):
    """Every root in ``all_project_roots`` is served, not only ``project_root``.

    The scheduler tab shows every known project's rows, and a write from one
    of them names that project's own root.
    """
    second = _serve_a_second_project(client, tmp_path)
    resp, dialed = _proxied(client, path, make_body(second))

    assert resp.status_code == 200, resp.text
    assert [(tool, args['project_root']) for tool, args in dialed] == [(tool_name, second)]


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _SCHEDULER_ROUTES)
def test_a_configured_root_with_a_trailing_slash_is_accepted(client, path, make_body, tool_name):
    resp, dialed = _proxied(client, path, make_body(f'{_configured_root(client)}/'))

    assert resp.status_code == 200, resp.text
    assert [tool for tool, _args in dialed] == [tool_name]


@pytest.mark.parametrize(('path', 'make_body', 'tool_name'), _SCHEDULER_ROUTES)
def test_an_empty_project_root_is_refused(client, path, make_body, tool_name):
    resp = _refused(client, path, make_body(''))

    assert ('body', 'project_root') in _field_errors(resp)


@pytest.mark.parametrize('path', [_CANCEL, _OVERRIDE, _CLEAR, _REORDER, _EVICT])
def test_a_body_that_is_not_json_is_refused(client, path):
    resp = _refused(client, path, raw=b'not json')

    assert {err['type'] for err in resp.json()['detail']} == {'json_invalid'}


# --- POST /scheduler/override ---------------------------------------------

_OVERRIDE_INVALID_BODIES = [
    pytest.param(lambda root: {'project_root': root}, ('body', 'task_id'), id='missing-task_id'),
    pytest.param(lambda root: _task(root, task_id=123), ('body', 'task_id'), id='task_id-not-string'),
    pytest.param(lambda root: _task(root, task_id=''), ('body', 'task_id'), id='task_id-empty'),
    pytest.param(
        lambda root: _task(root, boost_tier='invalid_tier'), ('body', 'boost_tier'), id='bad-boost_tier',
    ),
    pytest.param(lambda root: _task(root, pinned='yes'), ('body', 'pinned'), id='pinned-not-bool'),
    pytest.param(lambda root: _task(root, reserve_now=1), ('body', 'reserve_now'), id='reserve_now-not-bool'),
    pytest.param(
        lambda root: _task(root, pinned=True, pin_order='5'), ('body', 'pin_order'), id='pin_order-not-int',
    ),
    pytest.param(lambda root: _task(root, ttl_minutes=0), ('body', 'ttl_minutes'), id='ttl_minutes-zero'),
    pytest.param(lambda root: _task(root, ttl_minutes=-5), ('body', 'ttl_minutes'), id='ttl_minutes-negative'),
    pytest.param(
        lambda root: _task(root, ttl_minutes=1441), ('body', 'ttl_minutes'), id='ttl_minutes-too-large',
    ),
    pytest.param(
        lambda root: _task(root, ttl_minutes='one-hour'), ('body', 'ttl_minutes'), id='ttl_minutes-string',
    ),
]


@pytest.mark.parametrize(('make_body', 'loc'), _OVERRIDE_INVALID_BODIES)
def test_override_endpoint_rejects_invalid_body(client, make_body, loc):
    resp = _refused(client, _OVERRIDE, make_body(_configured_root(client)))

    assert loc in _field_errors(resp)


def test_override_endpoint_refuses_pin_order_without_pinned_naming_both(client):
    resp = _refused(client, _OVERRIDE, _task(_configured_root(client), pin_order=5))

    messages = [err['msg'] for err in resp.json()['detail']]
    assert any('pin_order' in msg and 'pinned=True' in msg for msg in messages), messages


def test_override_endpoint_refuses_pinned_boost_tier_naming_pinned_true(client):
    resp = _refused(client, _OVERRIDE, _task(_configured_root(client), boost_tier='pinned'))

    messages = _messages_at(resp, ('body', 'boost_tier'))
    assert any('set_task_priority_override(pinned=True)' in msg for msg in messages), messages


@pytest.mark.parametrize('tier', PRIORITY_TIERS)
def test_override_endpoint_accepts_every_shared_priority_tier(client, tier):
    root = _configured_root(client)
    resp, dialed = _proxied(client, _OVERRIDE, _task(root, boost_tier=tier))

    assert resp.status_code == 200, resp.text
    assert dialed == [
        ('set_task_priority_override', {'task_id': 'T1', 'project_root': root, 'boost_tier': tier}),
    ]


def test_override_endpoint_forwards_only_the_fields_it_was_sent(client):
    root = _configured_root(client)
    mcp_result = {'status': 'ok', 'task_id': 'T1'}
    resp, dialed = _proxied(client, _OVERRIDE, _task(root, boost_tier='high'), mcp_result)

    assert resp.status_code == 200
    assert resp.json() == mcp_result
    ((tool, args),) = dialed
    assert tool == 'set_task_priority_override'
    assert set(args) == {'task_id', 'project_root', 'boost_tier'}


def test_override_endpoint_accepts_ttl_minutes_and_translates_to_ttl_secs(client):
    """The drawer sends ttl_minutes; the tool takes ttl_secs, and the drawer's name never leaks."""
    root = _configured_root(client)
    resp, dialed = _proxied(client, _OVERRIDE, _task(root, pinned=True, ttl_minutes=60))

    assert resp.status_code == 200, resp.text
    assert dialed == [
        (
            'set_task_priority_override',
            {'task_id': 'T1', 'project_root': root, 'pinned': True, 'ttl_secs': 3600},
        ),
    ]


def test_override_endpoint_treats_a_null_ttl_minutes_as_absent(client):
    root = _configured_root(client)
    resp, dialed = _proxied(client, _OVERRIDE, _task(root, pinned=True, ttl_minutes=None))

    assert resp.status_code == 200, resp.text
    assert dialed == [
        ('set_task_priority_override', {'task_id': 'T1', 'project_root': root, 'pinned': True}),
    ]


# --- POST /scheduler/clear-override ---------------------------------------

_CLEAR_INVALID_BODIES = [
    pytest.param(lambda root: {'project_root': root}, ('body', 'task_id'), id='missing-task_id'),
    pytest.param(lambda root: _task(root, task_id=''), ('body', 'task_id'), id='empty-task_id'),
    pytest.param(lambda root: _task(root, fields='not-a-list'), ('body', 'fields'), id='fields-not-list'),
    pytest.param(lambda root: _task(root, fields=['bad_field']), ('body', 'fields', 0), id='invalid-field'),
    pytest.param(lambda root: _task(root, fields=[]), ('body', 'fields'), id='fields-empty'),
    # The dashboard boundary speaks the row's 'ttl_until'; fused-memory's own
    # 'ttl' spelling is not accepted here.
    pytest.param(lambda root: _task(root, fields=['ttl']), ('body', 'fields', 0), id='fused-memory-ttl'),
]


@pytest.mark.parametrize(('make_body', 'loc'), _CLEAR_INVALID_BODIES)
def test_clear_override_rejects_invalid_body(client, make_body, loc):
    resp = _refused(client, _CLEAR, make_body(_configured_root(client)))

    assert loc in _field_errors(resp)


def test_clear_override_offers_exactly_the_fields_the_override_store_clears():
    """The dashboard spells the store's ``ttl`` as the row's ``ttl_until``; every other name is the store's."""
    assert {field.tool_field for field in ClearableField} == VALID_CLEAR_FIELDS


def test_clear_override_translates_ttl_until_to_mcp_ttl(client):
    root = _configured_root(client)
    resp, dialed = _proxied(client, _CLEAR, _task(root, fields=['ttl_until']))

    assert resp.status_code == 200, resp.text
    assert dialed == [
        ('clear_task_priority_override', {'task_id': 'T1', 'project_root': root, 'field': 'ttl'}),
    ]


def test_clear_override_clears_each_named_field_by_its_own_call(client):
    """The tool declares one ``field`` per call; a 'fields' key would be refused."""
    root = _configured_root(client)
    resp, dialed = _proxied(client, _CLEAR, _task(root, fields=['pinned', 'boost_tier']))

    assert resp.status_code == 200, resp.text
    assert [args for _tool, args in dialed] == [
        {'task_id': 'T1', 'project_root': root, 'field': 'pinned'},
        {'task_id': 'T1', 'project_root': root, 'field': 'boost_tier'},
    ]


def test_clear_override_without_fields_clears_the_whole_row(client):
    root = _configured_root(client)
    resp, dialed = _proxied(client, _CLEAR, _task(root))

    assert resp.status_code == 200, resp.text
    assert dialed == [('clear_task_priority_override', {'task_id': 'T1', 'project_root': root})]


def test_clear_override_returns_404_on_not_found(client):
    not_found = {'error': 'not_found', 'task_id': 'T1'}
    resp, _dialed = _proxied(client, _CLEAR, _task(_configured_root(client)), not_found)

    assert resp.status_code == 404
    assert resp.json() == not_found


def test_clear_override_stops_at_the_first_field_that_is_not_found(client):
    not_found = {'error': 'not_found', 'task_id': 'T1'}
    resp, dialed = _proxied(
        client, _CLEAR, _task(_configured_root(client), fields=['pinned', 'ttl_until']), not_found,
    )

    assert resp.status_code == 404
    assert len(dialed) == 1


# --- POST /scheduler/reorder-pin-queue ------------------------------------

_REORDER_INVALID_BODIES = [
    pytest.param(lambda root: {'project_root': root}, ('body', 'task_ids'), id='missing-task_ids'),
    pytest.param(
        lambda root: {'task_ids': 'not-a-list', 'project_root': root}, ('body', 'task_ids'),
        id='task_ids-not-list',
    ),
    pytest.param(
        lambda root: {'task_ids': [1, '1'], 'project_root': root}, ('body', 'task_ids', 0),
        id='task_ids-non-string-element',
    ),
    pytest.param(
        lambda root: {'task_ids': [None], 'project_root': root}, ('body', 'task_ids', 0),
        id='task_ids-null-element',
    ),
    pytest.param(
        lambda root: {'task_ids': [''], 'project_root': root}, ('body', 'task_ids', 0),
        id='task_ids-empty-element',
    ),
    pytest.param(
        lambda root: {'task_ids': [{}, []], 'project_root': root}, ('body', 'task_ids', 0),
        id='task_ids-junk-elements',
    ),
]


@pytest.mark.parametrize(('make_body', 'loc'), _REORDER_INVALID_BODIES)
def test_reorder_pin_queue_rejects_invalid_body(client, make_body, loc):
    resp = _refused(client, _REORDER, make_body(_configured_root(client)))

    assert loc in _field_errors(resp)


def test_reorder_pin_queue_refuses_a_repeated_task_id_naming_it(client):
    resp = _refused(
        client, _REORDER, {'task_ids': ['T1', 'T1'], 'project_root': _configured_root(client)},
    )

    messages = _messages_at(resp, ('body', 'task_ids'))
    assert any('T1' in msg for msg in messages), resp.json()


def test_reorder_pin_queue_forwards_the_ordered_task_ids(client):
    root = _configured_root(client)
    resp, dialed = _proxied(client, _REORDER, {'task_ids': ['T1', 'T2'], 'project_root': root})

    assert resp.status_code == 200, resp.text
    assert dialed == [
        ('reorder_pin_queue', {'ordered_task_ids': ['T1', 'T2'], 'project_root': root}),
    ]


# --- POST /scheduler/evict-park -------------------------------------------

_EVICT_PARK_INVALID_BODIES = [
    pytest.param(lambda root: {'project_root': root}, ('body', 'task_id'), id='missing-task_id'),
    pytest.param(lambda root: _task(root, task_id=''), ('body', 'task_id'), id='empty-task_id'),
    pytest.param(lambda root: _task(root, task_id=123), ('body', 'task_id'), id='task_id-not-string'),
    pytest.param(lambda _root: {'task_id': 'T1'}, ('body', 'project_root'), id='missing-project_root'),
    pytest.param(lambda root: _task(root, project_root=''), ('body', 'project_root'), id='empty-project_root'),
    pytest.param(
        lambda root: _task(root, project_root=42), ('body', 'project_root'), id='project_root-not-string',
    ),
]


@pytest.mark.parametrize(('make_body', 'loc'), _EVICT_PARK_INVALID_BODIES)
def test_evict_park_endpoint_rejects_invalid_body(client, make_body, loc):
    resp = _refused(client, _EVICT, make_body(_configured_root(client)))

    assert loc in _field_errors(resp)


def test_evict_park_endpoint_forwards_task_id_and_project_root(client):
    root = _configured_root(client)
    mcp_result = {'requested': True, 'task_id': '42'}
    resp, dialed = _proxied(client, _EVICT, _task(root, task_id='42'), mcp_result)

    assert resp.status_code == 200, resp.text
    assert resp.json() == mcp_result
    assert dialed == [('request_park_eviction', {'task_id': '42', 'project_root': root})]
