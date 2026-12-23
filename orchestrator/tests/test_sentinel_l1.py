"""The sentinel-L1 lifecycle: filed once per episode, resolved by the filer when its condition clears."""

from __future__ import annotations

import logging

import pytest
from escalation.models import Escalation, EvidenceEntry, TaskMetaGcFailureFacts
from escalation.queue import EscalationQueue

from orchestrator.sentinel_l1 import (
    SENTINEL_L1_ROLE,
    SentinelL1,
    file_sentinel_l1,
    open_sentinel_l1s,
    resolve_sentinel_l1,
)


@pytest.fixture
def queue(tmp_path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _l1(sentinel: str) -> SentinelL1:
    return SentinelL1(
        sentinel=sentinel,
        category='infra_issue',
        summary=f'{sentinel} condition holds',
        detail='The condition this sentinel watches is holding.',
        suggested_action='none',
    )


def _pending_ids(queue: EscalationQueue, sentinel: str) -> list[str]:
    return [esc.id for esc in queue.get_by_task(sentinel, status='pending')]


class _DownQueue(EscalationQueue):
    def get_by_task(self, task_id, status=None, level=None, agent_role=None):
        raise RuntimeError('escalation queue is down')

    def get_pending(self):
        raise RuntimeError('escalation queue is down')


def _submit(queue: EscalationQueue, sentinel: str, *, agent_role: str, level: int) -> str:
    return queue.submit(Escalation(
        id=queue.make_id(sentinel),
        task_id=sentinel,
        agent_role=agent_role,
        severity='blocking',
        category='infra_issue',
        summary=f'a level-{level} {agent_role} record on {sentinel}',
        detail='Not an open scheduler sentinel L1.',
        suggested_action='none',
        level=level,
    ))


def _warnings(caplog) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.name == 'orchestrator.sentinel_l1' and r.levelno == logging.WARNING
    ]


def test_resolves_the_open_l1_filed_under_its_sentinel(queue):
    file_sentinel_l1(queue, _l1('__s__'))
    [first_id] = _pending_ids(queue, '__s__')

    resolve_sentinel_l1(queue, '__s__', 'condition cleared')

    resolved = queue.get(first_id)
    assert resolved is not None
    assert resolved.status == 'resolved'
    assert resolved.resolution == 'condition cleared'
    assert resolved.resolved_by == 'orchestrator-scheduler'
    assert not queue.has_open_l1('__s__')

    file_sentinel_l1(queue, _l1('__s__'))
    [second_id] = _pending_ids(queue, '__s__')
    assert second_id != first_id


def test_leaves_other_sentinels_and_other_roles_open(queue):
    file_sentinel_l1(queue, _l1('__a__'))
    file_sentinel_l1(queue, _l1('__b__'))
    [scheduler_b] = _pending_ids(queue, '__b__')
    steward_a = queue.submit(Escalation(
        id=queue.make_id('__a__'),
        task_id='__a__',
        agent_role='steward',
        severity='blocking',
        category='infra_issue',
        summary='a steward L1 on the same sentinel',
        detail='Filed by another role; not the scheduler’s to resolve.',
        suggested_action='none',
        level=1,
    ))

    resolve_sentinel_l1(queue, '__a__', 'condition cleared')

    still_pending = {esc.id for esc in queue.get_pending()}
    assert still_pending == {scheduler_b, steward_a}


def test_without_a_queue_it_is_a_no_op():
    assert resolve_sentinel_l1(None, '__s__', 'x') is None


def test_a_failing_queue_is_logged_and_swallowed(tmp_path, caplog):
    caplog.set_level(logging.WARNING, logger='orchestrator.sentinel_l1')

    resolve_sentinel_l1(_DownQueue(tmp_path / 'esc'), '__s__', 'condition cleared')

    assert any('__s__' in r.getMessage() for r in _warnings(caplog))


class TestOpenSentinelL1s:
    def test_lists_the_sentinel_of_every_open_l1(self, queue):
        file_sentinel_l1(queue, _l1('__a__'))
        file_sentinel_l1(queue, _l1('__b__'))

        assert open_sentinel_l1s(queue) == frozenset({'__a__', '__b__'})

    def test_lists_only_what_resolve_sentinel_l1_would_close(self, queue):
        file_sentinel_l1(queue, _l1('__open__'))
        file_sentinel_l1(queue, _l1('__resolved__'))
        resolve_sentinel_l1(queue, '__resolved__', 'condition cleared')
        _submit(queue, '__steward__', agent_role='steward', level=1)
        _submit(queue, '__level_0__', agent_role=SENTINEL_L1_ROLE, level=0)
        _submit(queue, '__level_2__', agent_role=SENTINEL_L1_ROLE, level=2)

        assert open_sentinel_l1s(queue) == frozenset({'__open__'})

    def test_without_a_queue_it_lists_nothing(self):
        assert open_sentinel_l1s(None) == frozenset()

    def test_a_failing_queue_lists_nothing_and_is_logged(self, tmp_path, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.sentinel_l1')

        assert open_sentinel_l1s(_DownQueue(tmp_path / 'esc')) == frozenset()
        assert _warnings(caplog)


_GC_FACTS: TaskMetaGcFailureFacts = {
    'reclaimed': 1,
    'consecutive_failed_passes': 3,
    'threshold': 3,
    'failed_total': 1,
    'failed': [{'kind': 'remove', 'path': '/b/.task-meta/task-5', 'errno': 13, 'reason': 'denied'}],
}


def test_task_meta_gc_failure_facts_persist_on_the_filed_record(tmp_path):
    esc_dir = tmp_path / 'esc'
    l1 = SentinelL1(
        sentinel='__gc__',
        category='infra_issue',
        summary='gc failing',
        detail='The gc sweep is failing.',
        suggested_action='none',
        task_meta_gc_failure=_GC_FACTS,
    )

    file_sentinel_l1(EscalationQueue(esc_dir), l1)

    [record] = EscalationQueue(esc_dir).get_by_task('__gc__', status='pending')
    assert record.task_meta_gc_failure == _GC_FACTS


def test_a_sentinel_without_gc_facts_files_none(queue):
    file_sentinel_l1(queue, _l1('__s__'))

    [record] = queue.get_by_task('__s__', status='pending')
    assert record.task_meta_gc_failure is None


def test_a_sentinel_target_is_refused_at_construction():
    with pytest.raises(ValueError, match='__scheduler__'):
        SentinelL1(
            sentinel='__progress_stall__42',
            category='workflow_progress_stalled',
            summary='no progress',
            detail='The task makes no progress.',
            suggested_action='none',
            target_task_id='__scheduler__',
        )


def test_the_target_task_persists_on_the_filed_record(tmp_path):
    esc_dir = tmp_path / 'esc'
    l1 = SentinelL1(
        sentinel='__progress_stall__42',
        category='workflow_progress_stalled',
        summary='no progress',
        detail='The task makes no progress.',
        suggested_action='none',
        target_task_id='42',
    )

    file_sentinel_l1(EscalationQueue(esc_dir), l1)

    [record] = EscalationQueue(esc_dir).get_by_task('__progress_stall__42', status='pending')
    assert record.target_task_id == '42'


def test_a_sentinel_without_a_target_files_none(queue):
    file_sentinel_l1(queue, _l1('__s__'))

    [record] = queue.get_by_task('__s__', status='pending')
    assert record.target_task_id is None


class TestAnotherFilingRole:
    ROLE = 'orchestrator-x'
    EVIDENCE: EvidenceEntry = {
        'observation': 'no event for 13h',
        'measured_at': '2026-12-07T09:30:00+00:00',
        'ref': 'run-1',
    }

    def _role_l1(self, sentinel: str) -> SentinelL1:
        return SentinelL1(
            sentinel=sentinel,
            category='infra_issue',
            summary=f'{sentinel} condition holds',
            detail='The condition this sentinel watches is holding.',
            suggested_action='none',
            agent_role=self.ROLE,
            workflow_state='escalated',
            evidence=(self.EVIDENCE,),
        )

    def test_the_role_state_and_evidence_persist_on_the_filed_record(self, tmp_path):
        esc_dir = tmp_path / 'esc'

        file_sentinel_l1(EscalationQueue(esc_dir), self._role_l1('__x__'))

        [record] = EscalationQueue(esc_dir).get_by_task('__x__', status='pending')
        assert record.agent_role == self.ROLE
        assert record.workflow_state == 'escalated'
        assert record.evidence == [self.EVIDENCE]

    def test_without_them_a_record_files_as_before(self, queue):
        file_sentinel_l1(queue, _l1('__s__'))

        [record] = queue.get_by_task('__s__', status='pending')
        assert record.agent_role == SENTINEL_L1_ROLE
        assert record.workflow_state is None
        assert record.evidence == []

    def test_resolving_for_a_role_leaves_the_scheduler_l1_on_that_sentinel_open(self, queue):
        role_id = _submit(queue, '__shared__', agent_role=self.ROLE, level=1)
        scheduler_id = _submit(queue, '__shared__', agent_role=SENTINEL_L1_ROLE, level=1)

        resolve_sentinel_l1(queue, '__shared__', 'condition cleared', agent_role=self.ROLE)

        resolved = queue.get(role_id)
        assert resolved is not None
        assert resolved.status == 'resolved'
        assert resolved.resolved_by == self.ROLE
        assert {esc.id for esc in queue.get_pending()} == {scheduler_id}

    def test_listing_for_a_role_names_only_that_roles_sentinels(self, queue):
        file_sentinel_l1(queue, self._role_l1('__x__'))
        file_sentinel_l1(queue, _l1('__scheduler__'))
        _submit(queue, '__x_level_0__', agent_role=self.ROLE, level=0)

        assert open_sentinel_l1s(queue, agent_role=self.ROLE) == frozenset({'__x__'})
        assert open_sentinel_l1s(queue) == frozenset({'__scheduler__'})
