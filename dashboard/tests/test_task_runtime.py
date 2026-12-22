"""Tests for dashboard.data.task_runtime — the get_task_runtime_state projector."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
from _dashboard_helpers import (
    PerPortMcpHandler,
    escalation_urls,
    mcp_init_response,
    mcp_notify_response,
)
from shared.task_runtime_state import TaskRuntimeEntry, TaskRuntimeSnapshot
from shared.testing_virtual_clock import virtual_clock_test

pytestmark = pytest.mark.medium


def _handler(responses: dict[int, object] | None = None, **knobs) -> PerPortMcpHandler:
    """Escalation servers answering get_task_runtime_state with the port's snapshot."""
    return PerPortMcpHandler(
        replies=responses, default_reply=TaskRuntimeSnapshot().model_dump(mode='json'), **knobs,
    )


@pytest.fixture(autouse=True)
def _clean_sessions():
    from dashboard.data.mcp_client import reset_sessions
    reset_sessions()
    yield
    reset_sessions()


_PROBE_DEADLINE_SECONDS = 0.05
_HOST_STALL_SECONDS = 2 * _PROBE_DEADLINE_SECONDS


def _entry_kwargs(task_id: int | str = 1, **overrides) -> dict:
    """Valid TaskRuntimeEntry constructor kwargs, with overrides applied.

    ``task_id`` accepts ``str`` too so callers can deliberately build an
    out-of-contract wire payload (e.g. ``task_id='not-an-int'``) to exercise
    the malformed-payload decode path — this dict is a raw JSON-shaped
    payload, not passed through TaskRuntimeEntry's own validation until the
    code under test decodes it.
    """
    base = dict(
        task_id=task_id,
        has_worktree=True,
        loops=3,
        attempts=1,
        started='2026-07-16T10:00:00+00:00',
        lane='_lane-1',
        phase='EXECUTE',
        lane_state='assigned',
        error=None,
    )
    base.update(overrides)
    return base


class TestFetchTaskRuntime:
    """End-to-end tests for the fan-out helper fetch_task_runtime."""

    async def test_empty_urls_returns_empty(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        async with httpx.AsyncClient() as client:
            assert await fetch_task_runtime(client, {}) == {}

    async def test_a_reply_with_unknown_task_fields_still_decodes(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        wire = TaskRuntimeSnapshot(
            tasks=[TaskRuntimeEntry(**_entry_kwargs(task_id=7))],
        ).model_dump(mode='json')
        wire['tasks'][0]['a_field_from_a_newer_server'] = 'kept'
        handler = _handler({8201: wire})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8201))

        assert result['proj8201'].offline is False
        assert result['proj8201'].tasks[0].task_id == 7

    async def test_all_succeed_decodes_snapshot_and_survives_task_fields(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        snapshot = TaskRuntimeSnapshot(
            tasks=[TaskRuntimeEntry(**_entry_kwargs(task_id=7))],
        )
        handler = _handler({8200: snapshot.model_dump(mode='json')})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8200))

        assert set(result) == {'proj8200'}
        got = result['proj8200']
        assert isinstance(got, TaskRuntimeSnapshot)
        assert got.offline is False
        assert len(got.tasks) == 1
        entry = got.tasks[0]
        assert entry.task_id == 7
        assert entry.loops == 3
        assert entry.attempts == 1
        assert entry.lane == '_lane-1'
        assert entry.phase == 'EXECUTE'
        assert entry.lane_state == 'assigned'

    async def test_connect_error_yields_offline_snapshot_others_unaffected(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        snapshot = TaskRuntimeSnapshot(tasks=[TaskRuntimeEntry(**_entry_kwargs())])
        handler = _handler(
            {8100: snapshot.model_dump(mode='json')},
            fail_ports={8102},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8100, 8102))

        assert result['proj8100'].offline is False
        assert len(result['proj8100'].tasks) == 1
        assert result['proj8102'] == TaskRuntimeSnapshot(
            offline=True, offline_reason='unreachable',
        )

    @virtual_clock_test
    async def test_timeout_yields_offline_snapshot_for_slow_project_only(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(
            {8100: TaskRuntimeSnapshot().model_dump(mode='json')},
            slow_ports={8105: 0.5},
            stall_ports={8100: _HOST_STALL_SECONDS},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(
                client, escalation_urls(8100, 8105), per_call_timeout=_PROBE_DEADLINE_SECONDS,
            )

        assert result['proj8100'].offline is False
        assert result['proj8105'] == TaskRuntimeSnapshot(
            offline=True, offline_reason='deadline_exceeded',
        )

    async def test_malformed_payload_degrades_only_that_project(self):
        """An out-of-contract payload (task_id not coercible to int) degrades
        just that project to offline=True; the other project still decodes
        normally."""
        from dashboard.data.task_runtime import fetch_task_runtime
        good = TaskRuntimeSnapshot(tasks=[TaskRuntimeEntry(**_entry_kwargs(task_id=1))])
        bad = {'offline': False, 'tasks': [_entry_kwargs(task_id='not-an-int')]}
        handler = _handler({8100: good.model_dump(mode='json'), 8103: bad})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8100, 8103))

        assert result['proj8100'].offline is False
        assert result['proj8103'] == TaskRuntimeSnapshot(
            offline=True, offline_reason='unreachable',
        )

    async def test_all_known_projects_present_on_mixed_failures(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(
            {8100: TaskRuntimeSnapshot().model_dump(mode='json')},
            fail_ports={8102, 8105},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8100, 8102, 8105))

        assert set(result) == {'proj8100', 'proj8102', 'proj8105'}


class TestProbeReasonDiscriminator:
    """fetch_task_runtime must name the FAULT DOMAIN of a failed probe (task 3517).

    ``offline=True`` alone cannot tell an operator whether the orchestrator
    is down or the dashboard was too starved to ask within its own deadline
    — the two demand opposite responses. The 2026-07-30 event was
    misdiagnosed as an orchestrator outage for exactly this reason.
    """

    @virtual_clock_test
    async def test_timeout_is_deadline_exceeded_not_unreachable(self):
        """A fired probe deadline is the DASHBOARD's budget expiring — it says
        nothing about the orchestrator's health."""
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(slow_ports={8105: 0.5})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(
                client, escalation_urls(8105), per_call_timeout=_PROBE_DEADLINE_SECONDS,
            )

        assert result['proj8105'].offline is True
        assert result['proj8105'].offline_reason == 'deadline_exceeded'

    async def test_connect_error_is_unreachable(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(fail_ports={8102})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8102))

        assert result['proj8102'].offline is True
        assert result['proj8102'].offline_reason == 'unreachable'

    async def test_http_error_status_is_unreachable(self):
        """The orchestrator answered, but with a 500 — still its fault domain."""
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(error_status_ports={8104: 500})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8104))

        assert result['proj8104'].offline is True
        assert result['proj8104'].offline_reason == 'unreachable'

    async def test_malformed_payload_is_unreachable(self):
        """Malformed payload shares the 'unreachable' member: same fault
        domain, same operator next-action."""
        from dashboard.data.task_runtime import fetch_task_runtime
        bad = {'offline': False, 'tasks': [_entry_kwargs(task_id='not-an-int')]}
        handler = _handler({8103: bad})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8103))

        assert result['proj8103'].offline is True
        assert result['proj8103'].offline_reason == 'unreachable'

    async def test_healthy_project_has_no_reason(self):
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler({8100: TaskRuntimeSnapshot().model_dump(mode='json')})
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8100))

        assert result['proj8100'].offline is False
        assert result['proj8100'].offline_reason is None


class TestTransportErrorFamilyIsContained:
    """No wire failure may escape fetch_task_runtime.

    An escaped exception propagates through ``collect_tasks_with_counts`` and
    500s the whole tasks endpoint, losing EVERY project's rows. A connection
    reset mid-response is exactly what an orchestrator restart on the
    fleet-redeploy path produces.
    """

    @pytest.mark.parametrize(
        'exc',
        [
            httpx.ReadError('connection reset by peer'),
            httpx.RemoteProtocolError('server disconnected without response'),
            httpx.WriteError('broken pipe'),
            OSError('network is unreachable'),
            RuntimeError('session state went sideways'),
        ],
        ids=['read_error', 'remote_protocol_error', 'write_error', 'os_error', 'runtime_error'],
    )
    async def test_transport_error_degrades_only_that_project(self, exc):
        from dashboard.data.task_runtime import fetch_task_runtime
        good = TaskRuntimeSnapshot(tasks=[TaskRuntimeEntry(**_entry_kwargs())])
        handler = _handler(
            {8100: good.model_dump(mode='json')},
            raise_ports={8108: exc},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8100, 8108))

        # The healthy project's rows survive — that is the whole point.
        assert result['proj8100'].offline is False
        assert len(result['proj8100'].tasks) == 1
        assert result['proj8108'] == TaskRuntimeSnapshot(
            offline=True, offline_reason='unreachable',
        )

    async def test_deadline_still_wins_over_the_widened_transport_bucket(self):
        """``httpx.TimeoutException`` IS a ``TransportError``: a connect-timeout
        must still land in the deadline bucket, not be swallowed as 'unreachable'."""
        from dashboard.data.task_runtime import fetch_task_runtime
        handler = _handler(
            raise_ports={8109: httpx.ConnectTimeout('handshake took too long')},
        )
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await fetch_task_runtime(client, escalation_urls(8109))

        assert result['proj8109'].offline_reason == 'deadline_exceeded'


class TestSilentOrchestratorSessionEviction:
    """A probe whose tools/call goes silent must not leave its session cached.

    Composition guard over task 4958: whether the hang surfaces as a
    cancellation or as ``httpx.ReadTimeout``, the next poll re-handshakes.
    """

    async def test_silent_orchestrator_is_reinitialised_on_the_next_poll(self):
        from dashboard.data.task_runtime import fetch_task_runtime

        handshakes = 0

        async def silent_after_handshake(request: httpx.Request) -> httpx.Response:
            nonlocal handshakes
            body = json.loads(request.content)
            method = body.get('method', '')
            if method == 'initialize':
                handshakes += 1
                return mcp_init_response(body.get('id', 1))
            if method.startswith('notifications/'):
                return mcp_notify_response()
            await asyncio.sleep(request.extensions['timeout']['read'])
            raise httpx.ReadTimeout('')

        transport = httpx.MockTransport(silent_after_handshake)
        async with httpx.AsyncClient(transport=transport) as client:
            polls = [
                await fetch_task_runtime(
                    client, escalation_urls(8120), per_call_timeout=_PROBE_DEADLINE_SECONDS,
                )
                for _ in range(2)
            ]

        assert [p['proj8120'].offline_reason for p in polls] == [
            'deadline_exceeded', 'deadline_exceeded',
        ]
        assert handshakes == 2, (
            'the second poll must re-initialise rather than reuse the session '
            f'whose tools/call went silent; saw {handshakes} initialize request(s)'
        )
