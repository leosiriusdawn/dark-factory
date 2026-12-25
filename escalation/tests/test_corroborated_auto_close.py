"""The stale_task_scoped close of an L2 is authorised by the task store's read, over real HTTP.

Task 9765, boundary row 19 of ``plans/review-all-s2-typed-escalation-record-facts-prd.md``
(ε2, D10, sitting ruling S2-1). The auto-watcher's carve-out
(``escalation/src/escalation/authority.py::l2_auto_close_class``) and the executor's
door (``authority.py::executor_refusal``) both call
``authority.py::corroboration_refusal``: the record's task and every pending member's
task must read done or cancelled, whatever the resolution text quotes, and a store that
cannot answer refuses. The server reads the store through the async lookup it is served
with, from FastMCP's worker thread (``escalation/src/escalation/task_status.py``).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any, Unpack

import pytest
from _close_refusal_http import STALE, level_and_status, promote_l2, resolve
from _escalation_http import WATCHER_CAPABILITY, CapabilityKwargs, escalation_http_call
from _escalation_seed import seed_escalation

from escalation.authority import EXECUTOR_IDENTITY, ClassSwitch
from escalation.models import Escalation
from escalation.policy_state import set_class_state
from escalation.queue import EscalationQueue

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_SUBJECT = '604'
_DONE_TEXT = f'get_task {_SUBJECT} -> status: done'
_CITED = '9001'
_CITED_TEXT = f'get_task {_CITED} -> status: done'


class _Store:
    """An async task-status lookup over *statuses* that records every task id it is asked."""

    def __init__(self, statuses: dict[str, str | None], *, raises: bool = False) -> None:
        self._statuses = statuses
        self._raises = raises
        self.asked: list[str] = []

    async def __call__(self, task_id: str) -> str | None:
        self.asked.append(task_id)
        if self._raises:
            raise RuntimeError(f'task store unreachable reading {task_id}')
        return self._statuses.get(task_id)


# The lookup each test's server is served with, named by the test's indirect ``store`` param.
_STORES: dict[str, Callable[[], _Store | None]] = {
    'pending': lambda: _Store({_SUBJECT: 'pending'}),
    'done': lambda: _Store({_SUBJECT: 'done'}),
    'raises': lambda: _Store({}, raises=True),
    'unwired': lambda: None,
    'member_on_open_task': lambda: _Store({_SUBJECT: 'done', '701': 'pending'}),
    'cited_done_subject_pending': lambda: _Store({_SUBJECT: 'pending', _CITED: 'done'}),
    'cited_and_subject_done': lambda: _Store({_SUBJECT: 'done', _CITED: 'done'}),
}


@pytest.fixture
def store(request: pytest.FixtureRequest) -> _Store | None:
    return _STORES[request.param]()


@pytest.fixture
def served(
    tmp_path: Path, serve_escalation_mcp: Any, store: _Store | None,
) -> tuple[str, EscalationQueue]:
    """A served escalation MCP whose task-status lookup is *store*.

    A sync fixture because the serve factory completes its readiness handshake
    with ``asyncio.run``, which cannot run inside the test's own event loop.
    """
    base_url, _port, queue = serve_escalation_mcp(
        tmp_path / 'escalations', task_status_lookup=store,
    )
    return base_url, queue


def _seed_l2(queue: EscalationQueue, *, task_id: str = _SUBJECT) -> Escalation:
    return seed_escalation(queue, level=2, task_id=task_id, category='task_failure')


def _claim_for_the_executor(queue: EscalationQueue, escalation_id: str) -> None:
    set_class_state(queue.queue_dir, STALE, ClassSwitch.LIVE)
    queue.claim_policy_class(
        escalation_id, policy_class=STALE, claimed_by=EXECUTOR_IDENTITY, refuse=lambda _: None,
    )


def _assert_dismissed_close_only(queue: EscalationQueue, escalation_id: str) -> None:
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    assert record.status == 'dismissed', record
    assert record.resolution_action == 'close_only', record


@pytest.mark.parametrize('store', ['done'], indirect=True)
async def test_the_watchers_stale_close_closes_when_the_store_reads_the_task_done(served, store):
    base_url, queue = served
    record = _seed_l2(queue)

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, **WATCHER_CAPABILITY)

    assert 'error' not in result, result
    _assert_dismissed_close_only(queue, record.id)
    assert store.asked == [_SUBJECT]


@pytest.mark.parametrize('store', ['pending', 'raises'], indirect=True)
async def test_the_watchers_stale_close_is_refused_unless_the_store_reads_the_task_done(
    served, store,
):
    base_url, queue = served
    record = _seed_l2(queue)

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, **WATCHER_CAPABILITY)

    assert result.get('code') == 'level_forbidden', result
    assert level_and_status(queue, record.id) == (2, 'pending')
    assert store.asked == [_SUBJECT]


@pytest.mark.parametrize('store', ['done'], indirect=True)
@pytest.mark.parametrize(
    ('category', 'agent_role'),
    [('design_concern', 'implementer'), ('task_failure', 'orchestrator-deterministic')],
)
async def test_the_denylist_refuses_the_watchers_stale_close_before_the_store_is_read(
    served, store, category, agent_role,
):
    """A born-at-L2 human gate stays level_forbidden though the store reads its task done."""
    base_url, queue = served
    record = seed_escalation(
        queue, level=2, task_id=_SUBJECT, category=category, agent_role=agent_role,
    )

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, **WATCHER_CAPABILITY)

    assert result.get('code') == 'level_forbidden', result
    assert level_and_status(queue, record.id) == (2, 'pending')
    assert store.asked == []


@pytest.mark.parametrize('store', ['done'], indirect=True)
async def test_the_executors_stale_close_closes_when_the_store_reads_the_task_done(served, store):
    base_url, queue = served
    record = _seed_l2(queue)
    _claim_for_the_executor(queue, record.id)

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, identity=EXECUTOR_IDENTITY)

    assert 'error' not in result, result
    _assert_dismissed_close_only(queue, record.id)
    # One read: the identity gate's re-check under the record's lock replays it (task 8477).
    assert store.asked == [_SUBJECT]


@pytest.mark.parametrize(
    ('store', 'policy_refusal'),
    [('pending', 'not_corroborated'), ('raises', 'corroboration_unavailable')],
    indirect=['store'],
)
async def test_the_executors_stale_close_is_refused_unless_the_store_reads_the_task_done(
    served, policy_refusal,
):
    base_url, queue = served
    record = _seed_l2(queue)
    _claim_for_the_executor(queue, record.id)

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, identity=EXECUTOR_IDENTITY)

    assert result.get('code') == 'level_forbidden', result
    assert result.get('policy_refusal') == policy_refusal, result
    assert level_and_status(queue, record.id) == (2, 'pending')


@pytest.mark.parametrize('store', ['unwired'], indirect=True)
async def test_a_server_with_no_task_status_lookup_refuses_the_watchers_stale_close(served):
    base_url, queue = served
    record = _seed_l2(queue)

    result = await resolve(base_url, record.id, resolution=_DONE_TEXT, **WATCHER_CAPABILITY)

    assert result.get('code') == 'level_forbidden', result
    assert level_and_status(queue, record.id) == (2, 'pending')


@pytest.mark.parametrize('store', ['member_on_open_task'], indirect=True)
async def test_a_cluster_with_a_member_on_an_open_task_is_not_auto_closed(served, store):
    """The close cascades to every pending member, so each member's own task must read terminal."""
    base_url, queue = served
    on_done = seed_escalation(queue, level=1, task_id=_SUBJECT, category='task_failure')
    on_pending = seed_escalation(queue, level=1, task_id='701', category='task_failure')
    l2_id = await promote_l2(
        base_url, [on_done, on_pending], category='task_failure',
        root_cause=f'stale:{_SUBJECT}', evidence=f'Task {_SUBJECT} reads status=done.',
        options=['A: close_only as stale_task_scoped', 'B: leave for the human'],
        summary=f'stale subject: task {_SUBJECT}',
    )

    result = await resolve(base_url, l2_id, resolution=_DONE_TEXT, **WATCHER_CAPABILITY)

    assert result.get('code') == 'level_forbidden', result
    assert level_and_status(queue, l2_id) == (2, 'pending')
    assert level_and_status(queue, on_done.id)[1] == 'pending'
    assert level_and_status(queue, on_pending.id)[1] == 'pending'
    assert '701' in store.asked


@pytest.mark.parametrize('store', ['raises'], indirect=True)
async def test_an_uncorroborable_class_closes_on_its_evidence_without_reading_the_store(
    served, store,
):
    """D10: self_cleared_infra keeps presence-only evidence, so a broken store cannot refuse it."""
    base_url, queue = served
    record = seed_escalation(queue, level=2, task_id=_SUBJECT, category='infra_issue')

    result = await resolve(
        base_url, record.id, resolution='live unit probe: ActiveState=active', **WATCHER_CAPABILITY,
    )

    assert 'error' not in result, result
    _assert_dismissed_close_only(queue, record.id)
    assert store.asked == []


async def _resolve_citing(
    base_url: str, escalation_id: str, **capability: Unpack[CapabilityKwargs],
) -> dict[str, Any]:
    """A stale close quoting task 9001's done read and naming it as ``cited_task_id``."""
    return await escalation_http_call(
        base_url, 'resolve_issue', **capability,
        escalation_id=escalation_id, action='close_only', resolution=_CITED_TEXT,
        resolution_class='benign', cited_task_id=_CITED,
    )


@pytest.mark.parametrize('store', ['cited_done_subject_pending'], indirect=True)
async def test_a_cited_terminal_task_does_not_authorise_the_watchers_close(served, store):
    """cited_task_id is an audit annotation: the store is asked the record's own task."""
    base_url, queue = served
    record = _seed_l2(queue)

    result = await _resolve_citing(base_url, record.id, **WATCHER_CAPABILITY)

    assert result.get('code') == 'level_forbidden', result
    assert level_and_status(queue, record.id) == (2, 'pending')
    assert store.asked == [_SUBJECT]


@pytest.mark.parametrize('store', ['cited_done_subject_pending'], indirect=True)
async def test_a_cited_terminal_task_does_not_authorise_the_executors_close(served, store):
    base_url, queue = served
    record = _seed_l2(queue)
    _claim_for_the_executor(queue, record.id)

    result = await _resolve_citing(base_url, record.id, identity=EXECUTOR_IDENTITY)

    assert result.get('code') == 'level_forbidden', result
    assert result.get('policy_refusal') == 'not_corroborated', result
    assert level_and_status(queue, record.id) == (2, 'pending')
    assert store.asked == [_SUBJECT]


@pytest.mark.parametrize('store', ['cited_and_subject_done'], indirect=True)
async def test_cited_task_id_is_accepted_beside_a_close_the_store_authorises(served):
    base_url, queue = served
    record = _seed_l2(queue)

    result = await _resolve_citing(base_url, record.id, **WATCHER_CAPABILITY)

    assert 'error' not in result, result
    _assert_dismissed_close_only(queue, record.id)


@pytest.mark.parametrize('store', ['cited_done_subject_pending'], indirect=True)
async def test_cited_task_id_is_logged_naming_the_record_its_task_and_the_cited_task(
    served, caplog: pytest.LogCaptureFixture,
):
    """The annotation's whole effect is one INFO line, logged whether or not the close succeeds."""
    base_url, queue = served
    record = _seed_l2(queue)

    with caplog.at_level(logging.INFO, logger='escalation.server'):
        await _resolve_citing(base_url, record.id, **WATCHER_CAPABILITY)

    cites = [
        r.getMessage() for r in caplog.records
        if r.name == 'escalation.server' and 'cites task' in r.getMessage()
    ]
    assert len(cites) == 1, cites
    for fragment in (record.id, f'(task {_SUBJECT})', f'cites task {_CITED}'):
        assert fragment in cites[0], (fragment, cites[0])
