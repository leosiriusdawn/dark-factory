"""A resumed held pure gate's runner runs at resolution time, on the production resume route.

That run closes the gate or re-holds it (task 3638).

Every test seeds a gate and dispatches it once, leaving it blocked behind one
pending born-at-L2 record with both gate stamps. It then resolves a record via
``Harness._on_escalation_resolved`` and does NOT dispatch again: whatever the
store says afterwards is what the resolution alone delivered.

A resume that callback could not deliver (the status unreadable, a live
claimant on the row) is delivered by the next
``Harness._run_deterministic_recon_sweep`` pass, unless a later ruling on the
task was something other than a resume (task 15840).
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _escalation_events import deliver
from _orch_helpers import LIVE_CLAIMANT
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from test_deterministic_task import _build_harness, _dispatch, _gate_task, _StoreScheduler

from orchestrator.deterministic_runner import (
    CURATOR_ADJUDICATION_MISSING_CATEGORY,
    DETERMINISTIC_AGENT_ROLE,
    MILESTONE_GATE_CATEGORY,
)
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.run_store import RunStore
from orchestrator.scheduler import ProvenanceValidationRejection

pytestmark = pytest.mark.asyncio


class _RejectingDoneStoreScheduler(_StoreScheduler):
    """Refuses every ``done`` write the way the real provenance validator can."""

    async def set_task_status(
        self, task_id: str, status: str, *, done_provenance: dict | None = None,
    ) -> None:
        if status == 'done':
            raise ProvenanceValidationRejection(
                task_id=str(task_id),
                error_code='done_provenance_invalid',
                raw='done_provenance rejected by the test store',
            )
        await super().set_task_status(task_id, status, done_provenance=done_provenance)


class _SeveredDoneStoreScheduler(_StoreScheduler):
    """Loses every ``done`` write the way ``set_task_status``'s exhausted transient retry does."""

    async def set_task_status(
        self, task_id: str, status: str, *, done_provenance: dict | None = None,
    ) -> None:
        if status == 'done':
            raise RuntimeError(f'set_task_status({task_id!r}, done) failed after every retry')
        await super().set_task_status(task_id, status, done_provenance=done_provenance)


@pytest.fixture
def det_harness(tmp_path: Path, mock_orch_config) -> Harness:
    return _build_harness(mock_orch_config, tmp_path / 'queue', _StoreScheduler())


def _store(h: Harness) -> _StoreScheduler:
    store = h.scheduler
    assert isinstance(store, _StoreScheduler)
    return store


def _queue(h: Harness) -> EscalationQueue:
    queue = h._escalation_queue
    assert queue is not None
    return queue


async def _blocked_gate(h: Harness, task_id: str, **metadata) -> Escalation:
    """Seed a pure gate, dispatch it once, and return its pending gate record."""
    _store(h).seed(_gate_task(task_id=task_id, **metadata))
    await _dispatch(h, task_id)
    pending = _queue(h).get_by_task(task_id, status='pending')
    assert len(pending) == 1, pending
    assert await _store(h).get_status(task_id) == 'blocked'
    assert _store(h)._tasks[task_id]['metadata'].get('gate_escalated_at')
    return pending[0]


def _close(h: Harness, esc_id: str, action: str) -> Escalation:
    """Resolve the record without delivering the resolution to the harness."""
    esc = _queue(h).resolve(esc_id, 'proceed', resolution_action=action, resolution_class='actionable')
    assert esc is not None
    return esc


async def _resolve(h: Harness, esc_id: str, action: str = 'resume') -> Escalation:
    esc = _close(h, esc_id, action)
    deliver(h, esc)
    await asyncio.gather(*list(h._background_tasks))
    return esc


def _pending(h: Harness, task_id: str) -> list[Escalation]:
    return _queue(h).get_by_task(task_id, status='pending')


async def _resolve_with_unreadable_status(
    h: Harness, monkeypatch: pytest.MonkeyPatch, esc_id: str,
) -> Escalation:
    """Resolve with ``resume`` while the store cannot answer the task's status."""
    with monkeypatch.context() as patched:
        patched.setattr(_store(h), 'get_status', AsyncMock(return_value=None))
        return await _resolve(h, esc_id)


def _claim(h: Harness, task_id: str, heartbeat_at: datetime) -> None:
    _store(h)._tasks[task_id].update(
        claimant_run_id=LIVE_CLAIMANT, heartbeat_at=heartbeat_at.isoformat(),
    )


def _clear_claim(h: Harness, task_id: str) -> None:
    _store(h)._tasks[task_id].update(claimant_run_id=None, heartbeat_at=None)


def _submit_other_role_record(
    h: Harness, task_id: str, *, severity: str = 'blocking',
) -> Escalation:
    """File an open record on *task_id* that is not the gate's own."""
    other = Escalation(
        id=_queue(h).make_id(task_id),
        task_id=task_id,
        agent_role='workflow',
        severity=severity,
        category='infra_issue',
        summary='an unrelated record on the gate task',
        level=1,
    )
    _queue(h).submit(other)
    return other


async def _block_on_external_dep(
    h: Harness, task_id: str, category: str = 'dependency_discovered',
) -> Escalation:
    """Block the gate the way the scheduler does on a failed external dependency."""
    await h._block_and_escalate_external_dep(
        task_id, summary='external dependency failed', detail='other_project:1', category=category,
    )
    [l1] = _pending(h, task_id)
    return l1


async def _resume_until_reblock_guard_asks(h: Harness, task_id: str) -> Escalation:
    """Resume every re-ask of an unadjudicated curator gate until the re-block guard files its L2."""
    for _ in range(10):
        [record] = _pending(h, task_id)
        if record.agent_role == 'harness-reblock-guard':
            return record
        await _resolve(h, record.id)
    raise AssertionError(f'the re-block guard never asked about {task_id}')


def _operator_lines_naming(
    caplog: pytest.LogCaptureFixture, task_id: str, esc_id: str,
) -> list[str]:
    """The harness's messages at INFO or above naming both ids; *esc_id* itself contains *task_id*."""
    messages = [
        record.getMessage() for record in caplog.records
        if record.name == 'orchestrator.harness' and record.levelno >= logging.INFO
    ]
    return [m for m in messages if esc_id in m and task_id in m.replace(esc_id, '')]


async def _sweep(h: Harness) -> None:
    await h._run_deterministic_recon_sweep()


@pytest.mark.defect('review:4691:e5238849e9ca')
async def test_resume_closes_a_dependency_free_gate_without_a_dispatch(
    det_harness: Harness,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-2864')

    await _resolve(det_harness, record.id)

    store = _store(det_harness)
    assert await store.get_status('gate-2864') == 'done'
    provenance = store._tasks['gate-2864']['metadata']['done_provenance']
    assert provenance['kind'] == 'deterministic-gate'
    assert provenance['note'] == 'pure gate resolved'
    assert provenance['escalation_id'] == record.id
    history = store._status_history['gate-2864']
    assert 'pending' not in history[history.index('blocked'):], history
    assert _pending(det_harness, 'gate-2864') == []


async def test_an_inline_close_is_recorded_in_task_results(
    det_harness: Harness, tmp_path: Path,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-m')
    det_harness.config.fused_memory.project_id = 'dark_factory'
    det_harness._run_id = 'run-3638'
    det_harness._run_store = RunStore(tmp_path / 'runs.db')
    events = EventStore(tmp_path / 'events.db', run_id='run-3638')
    det_harness.event_store = events

    await _resolve(det_harness, record.id)

    with sqlite3.connect(tmp_path / 'runs.db') as conn:
        results = conn.execute(
            'SELECT task_id, outcome FROM task_results WHERE run_id = ?', ('run-3638',),
        ).fetchall()
    assert results == [('gate-m', 'done')]
    assert events.fetch_events_by_type(EventType.task_completed) == []


async def test_resume_after_an_unsatisfied_hold_re_pends(det_harness: Harness) -> None:
    store = _store(det_harness)
    store.seed({'id': 'hold-b', 'title': 'hold', 'metadata': {}, 'status': 'pending'})
    record = await _blocked_gate(det_harness, 'gate-b')
    store._tasks['gate-b']['dependencies'] = [{'id': 'hold-b'}]

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-b') == 'pending'
    assert _pending(det_harness, 'gate-b') == []


async def test_resume_after_a_hold_that_already_landed_re_files_inline(
    det_harness: Harness,
) -> None:
    store = _store(det_harness)
    store.seed({'id': 'hold-c', 'title': 'hold', 'metadata': {}, 'status': 'done'})
    record = await _blocked_gate(det_harness, 'gate-c')
    store._tasks['gate-c']['dependencies'] = [{'id': 'hold-c'}]

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-c') == 'blocked'
    refiled = _pending(det_harness, 'gate-c')
    assert [esc.category for esc in refiled] == [MILESTONE_GATE_CATEGORY]
    assert refiled[0].id != record.id


async def test_resume_with_an_unfired_milestone_re_pends(det_harness: Harness) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-d')
    tomorrow = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    store._tasks['gate-d']['metadata']['milestone'] = {'mode': 'dated', 'at': tomorrow}

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-d') == 'pending'
    assert _pending(det_harness, 'gate-d') == []


async def test_resume_with_a_fired_milestone_closes_inline(det_harness: Harness) -> None:
    yesterday = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    record = await _blocked_gate(
        det_harness, 'gate-j', milestone={'mode': 'dated', 'at': yesterday},
    )

    await _resolve(det_harness, record.id)

    assert await _store(det_harness).get_status('gate-j') == 'done'
    assert _pending(det_harness, 'gate-j') == []


async def test_resume_of_a_deferred_watch_gate_re_pends(det_harness: Harness) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-k')
    store._tasks['gate-k']['metadata']['deferred_watch'] = True

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-k') == 'pending'
    assert _pending(det_harness, 'gate-k') == []


async def test_resume_of_a_deferred_watch_gate_whose_trigger_met_closes_inline(
    det_harness: Harness,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-l')
    store._tasks['gate-l']['metadata'].update(deferred_watch=True, trigger_met=True)

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-l') == 'done'


async def test_resume_with_an_external_dependency_re_pends(det_harness: Harness) -> None:
    record = await _blocked_gate(det_harness, 'gate-e', external_deps=['other_project:1'])

    await _resolve(det_harness, record.id)

    assert await _store(det_harness).get_status('gate-e') == 'pending'


async def test_resume_of_an_unadjudicated_curator_gate_asks_again(
    det_harness: Harness,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-f', human_curator_gate=True)

    await _resolve(det_harness, record.id)

    assert await _store(det_harness).get_status('gate-f') == 'blocked'
    assert [esc.category for esc in _pending(det_harness, 'gate-f')] == [
        CURATOR_ADJUDICATION_MISSING_CATEGORY,
    ]


async def test_resuming_another_record_leaves_the_held_gate_blocked(
    det_harness: Harness,
) -> None:
    gate_record = await _blocked_gate(det_harness, 'gate-g')
    other = _submit_other_role_record(det_harness, 'gate-g')

    await _resolve(det_harness, other.id)

    assert await _store(det_harness).get_status('gate-g') == 'blocked'
    assert [esc.id for esc in _pending(det_harness, 'gate-g')] == [gate_record.id]
    assert len(_queue(det_harness).get_by_task('gate-g')) == 2


async def test_a_failed_inline_close_falls_back_to_the_re_pend(
    tmp_path: Path, mock_orch_config,
) -> None:
    h = _build_harness(mock_orch_config, tmp_path / 'queue', _SeveredDoneStoreScheduler())
    record = await _blocked_gate(h, 'gate-h')

    await _resolve(h, record.id)

    assert await _store(h).get_status('gate-h') == 'pending'


async def test_a_refused_inline_close_stays_blocked_behind_one_escalation(
    tmp_path: Path, mock_orch_config,
) -> None:
    h = _build_harness(mock_orch_config, tmp_path / 'queue', _RejectingDoneStoreScheduler())
    record = await _blocked_gate(h, 'gate-r')

    await _resolve(h, record.id)

    assert await _store(h).get_status('gate-r') == 'blocked'
    pending = _pending(h, 'gate-r')
    assert len(pending) == 1, pending
    assert 'done_provenance_invalid' in pending[0].detail


async def test_a_predicate_gate_keeps_the_re_pend(det_harness: Harness) -> None:
    store = _store(det_harness)
    task = _gate_task(
        task_id='gate-i',
        before_done={
            'kind': 'predicate',
            'script': 'scripts/does-not-exist-3638.sh',
            'timeout_secs': 5,
        },
        gate_escalated_at='2026-08-02T19:07:41.617308+00:00',
    )
    task['status'] = 'blocked'
    store.seed(task)
    queue = _queue(det_harness)
    record = Escalation(
        id=queue.make_id('gate-i'),
        task_id='gate-i',
        agent_role=DETERMINISTIC_AGENT_ROLE,
        severity='blocking',
        category=MILESTONE_GATE_CATEGORY,
        summary='a predicate gate record',
        level=2,
    )
    queue.submit(record)

    await _resolve(det_harness, record.id)

    assert await store.get_status('gate-i') == 'pending'


@pytest.mark.defect('explore:20270101T022320:1')
async def test_sweep_delivers_a_resume_skipped_on_an_unreadable_status(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-s1')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)
    assert await store.get_status('gate-s1') == 'blocked'

    await _sweep(det_harness)

    assert await store.get_status('gate-s1') == 'done'
    provenance = store._tasks['gate-s1']['metadata']['done_provenance']
    assert provenance['kind'] == 'deterministic-gate'
    assert provenance['escalation_id'] == record.id
    assert _pending(det_harness, 'gate-s1') == []


@pytest.mark.defect('explore:20270101T022320:1')
async def test_sweep_delivers_a_resume_skipped_on_a_live_claimant_once_it_is_gone(
    det_harness: Harness,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-s2')
    _claim(det_harness, 'gate-s2', datetime.now(UTC))
    await _resolve(det_harness, record.id)
    assert await store.get_status('gate-s2') == 'blocked'

    await _sweep(det_harness)
    assert await store.get_status('gate-s2') == 'blocked'

    _clear_claim(det_harness, 'gate-s2')
    await _sweep(det_harness)
    assert await store.get_status('gate-s2') == 'done'


async def test_sweep_leaves_a_gate_closed_with_close_only_blocked(det_harness: Harness) -> None:
    record = await _blocked_gate(det_harness, 'gate-s3')
    await _resolve(det_harness, record.id, action='close_only')

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-s3') == 'blocked'
    assert _pending(det_harness, 'gate-s3') == []


async def test_sweep_sends_a_skipped_resume_to_wait_on_an_unfinished_dependency(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _store(det_harness)
    store.seed({'id': 'hold-s4', 'title': 'hold', 'metadata': {}, 'status': 'pending'})
    record = await _blocked_gate(det_harness, 'gate-s4')
    store._tasks['gate-s4']['dependencies'] = [{'id': 'hold-s4'}]
    await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)
    assert await store.get_status('gate-s4') == 'blocked'

    await _sweep(det_harness)

    assert await store.get_status('gate-s4') == 'pending'
    assert _pending(det_harness, 'gate-s4') == []


async def test_sweep_follows_the_newest_ruling_on_the_gate(det_harness: Harness) -> None:
    record = await _blocked_gate(det_harness, 'gate-s5', human_curator_gate=True)
    await _resolve(det_harness, record.id)
    [re_ask] = _pending(det_harness, 'gate-s5')
    assert re_ask.category == CURATOR_ADJUDICATION_MISSING_CATEGORY
    await _resolve(det_harness, re_ask.id, action='close_only')

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-s5') == 'blocked'
    assert _pending(det_harness, 'gate-s5') == []


async def test_sweep_delivers_a_skipped_resume_only_once_an_older_open_record_is_closed(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-s6')
    other = _submit_other_role_record(det_harness, 'gate-s6')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-s6') == 'blocked'
    assert [esc.id for esc in _pending(det_harness, 'gate-s6')] == [other.id]

    await _resolve(det_harness, other.id, action='close_only')
    await _sweep(det_harness)
    assert await _store(det_harness).get_status('gate-s6') == 'done'


@pytest.mark.defect('review:15840:f0b55db3cfbd')
async def test_sweep_obeys_a_close_only_of_a_block_filed_after_the_resume(
    det_harness: Harness,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-r1', external_deps=['other_project:1'])
    await _resolve(det_harness, record.id)
    assert await store.get_status('gate-r1') == 'pending'
    l1 = await _block_on_external_dep(det_harness, 'gate-r1')
    await _resolve(det_harness, l1.id, action='close_only')

    await _sweep(det_harness)

    assert await store.get_status('gate-r1') == 'blocked'
    assert _pending(det_harness, 'gate-r1') == []


@pytest.mark.defect('review:15840:f0b55db3cfbd')
async def test_sweep_obeys_a_close_only_of_the_reblock_guard(det_harness: Harness) -> None:
    await _blocked_gate(det_harness, 'gate-r2', human_curator_gate=True)
    guard_l2 = await _resume_until_reblock_guard_asks(det_harness, 'gate-r2')
    await _resolve(det_harness, guard_l2.id, action='close_only')

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-r2') == 'blocked'
    assert _pending(det_harness, 'gate-r2') == []


@pytest.mark.defect('review:15840:f0b55db3cfbd')
async def test_sweep_delivers_the_skipped_resume_of_the_reblock_guard(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _blocked_gate(det_harness, 'gate-r3', human_curator_gate=True)
    guard_l2 = await _resume_until_reblock_guard_asks(det_harness, 'gate-r3')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, guard_l2.id)
    assert _pending(det_harness, 'gate-r3') == []

    await _sweep(det_harness)

    assert [esc.category for esc in _pending(det_harness, 'gate-r3')] == [
        CURATOR_ADJUDICATION_MISSING_CATEGORY,
    ]


async def test_sweep_delivers_a_skipped_resume_that_follows_a_close_only(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-r4', external_deps=['other_project:1'])
    await _resolve(det_harness, record.id)
    first = await _block_on_external_dep(det_harness, 'gate-r4')
    await _resolve(det_harness, first.id, action='close_only')
    second = await _block_on_external_dep(det_harness, 'gate-r4', category='infra_issue')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, second.id)
    assert await store.get_status('gate-r4') == 'blocked'

    await _sweep(det_harness)

    assert await store.get_status('gate-r4') == 'pending'
    assert _pending(det_harness, 'gate-r4') == []


async def test_sweep_ignores_the_closure_of_an_info_record(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-r5')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)
    note = _submit_other_role_record(det_harness, 'gate-r5', severity='info')
    await _resolve(det_harness, note.id, action='close_only')

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-r5') == 'done'


async def test_sweep_delivers_a_skipped_resume_past_an_open_info_record(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-r6')
    note = _submit_other_role_record(det_harness, 'gate-r6', severity='info')
    await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)
    assert await _store(det_harness).get_status('gate-r6') == 'blocked'

    await _sweep(det_harness)

    assert await _store(det_harness).get_status('gate-r6') == 'done'
    assert [esc.id for esc in _pending(det_harness, 'gate-r6')] == [note.id]


async def test_two_overlapping_deliveries_of_one_resume_ask_the_human_once(
    det_harness: Harness,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-o1', human_curator_gate=True)
    resumed = _close(det_harness, record.id, 'resume')

    deliver(det_harness, resumed)
    deliver(det_harness, resumed)
    await asyncio.gather(*list(det_harness._background_tasks))

    assert [esc.category for esc in _pending(det_harness, 'gate-o1')] == [
        CURATOR_ADJUDICATION_MISSING_CATEGORY,
    ]


async def test_a_sweep_overlapping_the_callback_asks_the_human_once(
    det_harness: Harness,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-o2', human_curator_gate=True)
    resumed = _close(det_harness, record.id, 'resume')

    deliver(det_harness, resumed)
    await asyncio.gather(_sweep(det_harness), *list(det_harness._background_tasks))

    assert [esc.category for esc in _pending(det_harness, 'gate-o2')] == [
        CURATOR_ADJUDICATION_MISSING_CATEGORY,
    ]


async def test_a_resume_skipped_on_an_unreadable_status_is_visible_at_info(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-v1')

    with caplog.at_level(logging.INFO, logger='orchestrator.harness'):
        caplog.clear()
        await _resolve_with_unreadable_status(det_harness, monkeypatch, record.id)

    assert _operator_lines_naming(caplog, 'gate-v1', record.id)


async def test_a_gate_resume_skipped_on_a_live_claimant_is_visible_at_info(
    det_harness: Harness, caplog: pytest.LogCaptureFixture,
) -> None:
    record = await _blocked_gate(det_harness, 'gate-v2')
    _claim(det_harness, 'gate-v2', datetime.now(UTC))

    with caplog.at_level(logging.INFO, logger='orchestrator.harness'):
        caplog.clear()
        await _resolve(det_harness, record.id)

    assert _operator_lines_naming(caplog, 'gate-v2', record.id)


async def test_a_gate_resume_skipped_on_a_late_claimant_is_visible_at_info(
    det_harness: Harness, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    store = _store(det_harness)
    record = await _blocked_gate(det_harness, 'gate-v3')
    persist = store.update_task

    async def _claimed_after_the_reblock_guard_persists(task_id: str, *args, **kwargs):
        written = await persist(task_id, *args, **kwargs)
        _claim(det_harness, task_id, datetime.now(UTC))
        return written

    monkeypatch.setattr(store, 'update_task', _claimed_after_the_reblock_guard_persists)

    with caplog.at_level(logging.INFO, logger='orchestrator.harness'):
        caplog.clear()
        await _resolve(det_harness, record.id)

    assert await store.get_status('gate-v3') == 'blocked'
    assert any(LIVE_CLAIMANT in line for line in _operator_lines_naming(caplog, 'gate-v3', record.id))
