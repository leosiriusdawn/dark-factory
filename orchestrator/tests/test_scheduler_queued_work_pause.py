"""Faults in a row pause starts on queued work, with one escalation (plans/start-on-queued-work-prd.md section 5.4).

Row 44's scheduler half.  A fault is an abandoned start that should not have
happened (a git or ledger failure); after ``early_start.refusal_streak_pause``
of them in a row, across tasks, the scheduler stops building starts on queued
work until an operator switches the feature off for a pass and on again, or
restarts it.  Ordinary starts are unaffected.
"""

from __future__ import annotations

from enum import StrEnum

import pytest
from _queued_work_rig import Rig, build_rig, offer, pending, running
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from escalation.queue import EscalationQueue

from orchestrator.event_store import EventType
from orchestrator.lock_table import EdgeKind
from orchestrator.queued_work_claim import QueuedWorkRefusal, pause_sentinel

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]


class Fault(StrEnum):
    GIT_FAILED = 'git_failed'
    LEDGER_FAILED = 'ledger_failed'


def _rig(schedulers: Schedulers, tmp_path, monkeypatch) -> Rig:
    rig = build_rig(schedulers, tmp_path, monkeypatch, escalations=tmp_path / 'escalations')
    rig.scheduler.config.early_start.refusal_streak_pause = 3
    rig.sealed('S', 'f.py')
    return rig


def _pause_escalations(rig: Rig) -> list:
    queue = rig.scheduler.escalation_queue
    assert queue is not None
    return [esc for esc in queue.get_pending() if esc.task_id == pause_sentinel()]


def _paused_events(rig: Rig) -> list[dict]:
    return [event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_paused)]


def _faults(rig: Rig, *tasks: str, reason: StrEnum = Fault.LEDGER_FAILED) -> None:
    for task_id in tasks:
        rig.scheduler.note_queued_work_fault(task_id, reason)


async def test_faults_in_a_row_across_tasks_pause_starts_on_queued_work_only(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)

    _faults(rig, 'A', 'B')
    rig.scheduler.note_queued_work_fault('C', Fault.GIT_FAILED)

    offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))
    assert await rig.scheduler.acquire_next() is None
    assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.EARLY_START_PAUSED

    offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'), pending('O', 'o.py', priority='low'))
    assignment = await rig.scheduler.acquire_next()
    assert assignment is not None and assignment.task_id == 'O'

    assert _paused_events(rig) == [
        {'streak': 3, 'threshold': 3, 'reasons': ['ledger_failed', 'ledger_failed', 'git_failed']},
    ]
    assert len(_pause_escalations(rig)) == 1

    _faults(rig, 'D')
    assert len(_pause_escalations(rig)) == 1
    assert len(_paused_events(rig)) == 1


async def test_a_launched_start_restarts_the_row(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)

    _faults(rig, 'A', 'B')
    rig.scheduler.note_queued_work_launched()
    _faults(rig, 'C', 'D')

    assert _paused_events(rig) == []
    assert _pause_escalations(rig) == []


async def test_without_a_fault_nothing_is_counted(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)

    offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))
    assignment = await rig.scheduler.acquire_next()

    assert assignment is not None and assignment.task_id == 'N'
    assert _paused_events(rig) == []


async def test_switching_off_for_a_pass_and_on_again_resumes(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)
    _faults(rig, 'A', 'B', 'C')
    assert len(_pause_escalations(rig)) == 1

    rig.scheduler.config.early_start.enabled = False
    offer(rig.scheduler, running('S', 'f.py'), pending('N', 'f.py'))
    assert await rig.scheduler.acquire_next() is None
    rig.scheduler.config.early_start.enabled = True

    assignment = await rig.scheduler.acquire_next()

    assert assignment is not None and assignment.task_id == 'N'
    assert [(edge.built_on.task_id, edge.kind) for edge in rig.scheduler.lock_table.built_on_of('N')] == [
        ('S', EdgeKind.LOCK),
    ]
    assert _pause_escalations(rig) == []


async def test_a_pass_with_nothing_to_claim_and_the_switch_off_ends_the_pause(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)
    _faults(rig, 'A', 'B', 'C')
    assert len(_pause_escalations(rig)) == 1

    rig.scheduler.config.early_start.enabled = False
    offer(rig.scheduler, running('S', 'f.py'))
    assert await rig.scheduler.acquire_next() is None

    assert _pause_escalations(rig) == []


async def test_a_fresh_scheduler_resolves_the_pause_escalation_a_restart_orphaned(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)
    _faults(rig, 'A', 'B', 'C')
    assert len(_pause_escalations(rig)) == 1

    (tmp_path / 'fresh').mkdir()
    fresh = build_rig(schedulers, tmp_path / 'fresh', monkeypatch, escalations=tmp_path / 'escalations')

    queue = EscalationQueue(tmp_path / 'escalations')
    assert [esc for esc in queue.get_pending() if esc.task_id == pause_sentinel()] == []
    assert _pause_escalations(fresh) == []


async def test_a_reload_of_the_threshold_applies_on_the_next_fault(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = _rig(schedulers, tmp_path, monkeypatch)
    _faults(rig, 'A')

    rig.scheduler.config.early_start.refusal_streak_pause = 2
    _faults(rig, 'B')

    assert _paused_events(rig) == [{'streak': 2, 'threshold': 2, 'reasons': ['ledger_failed', 'ledger_failed']}]
