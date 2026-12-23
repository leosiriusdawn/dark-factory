"""PremiseRecheckWarner: one info L0 per overdue delivered_check premise, never a verdict change (task 4700).

Driven through its public seam against a real ``EscalationQueue`` on
``tmp_path``, so the durable dedupe reads the same archive a restart would.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pytest
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.delivered_check_premise_warn import (
    PREMISE_RECHECK_ROLE,
    PremiseRecheckWarner,
    premise_recheck_fingerprint,
)

TODAY = date(2026, 11, 28)
THRESHOLD = 14
MAIN_SHA = 'abc123def456'


def _as_of(age_days: int) -> str:
    return (TODAY - timedelta(days=age_days)).isoformat()


def _check(name: str, *, age_days: int | None, stated: str = 'neither legacy file exists') -> dict:
    check: dict = {'name': name, 'kind': 'path', 'expect': 'absent', 'paths': ['legacy.py']}
    if age_days is not None:
        check['premise'] = {'stated': stated, 'as_of': _as_of(age_days)}
    return check


def _deps(**checks_by_dep: list[dict]) -> dict[str, dict]:
    return {
        dep_id: {'id': dep_id, 'metadata': {'delivered_checks': checks}}
        for dep_id, checks in checks_by_dep.items()
    }


def _warn(warner: PremiseRecheckWarner, queue: EscalationQueue | None, deps: dict[str, dict]):
    return warner.warn(
        queue, deps, today=TODAY, recheck_after_days=THRESHOLD, main_sha=MAIN_SHA
    )


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _premise_records(queue: EscalationQueue, dep_id: str) -> list[Escalation]:
    return queue.get_by_task(dep_id, agent_role=PREMISE_RECHECK_ROLE)


class TestFilesOneWarning:
    def test_an_overdue_premise_files_one_info_l0_against_the_declaring_task(self, queue):
        deps = _deps(**{'20': [_check('no-legacy-file', age_days=30)]})

        filed = _warn(PremiseRecheckWarner(), queue, deps)

        assert len(filed) == 1
        (record,) = queue.get_by_task('20')
        assert record.id == filed[0]
        assert record.task_id == '20'
        assert record.agent_role == PREMISE_RECHECK_ROLE == 'orchestrator-delivered-check-premise'
        assert record.severity == 'info'
        assert record.level == 0
        assert record.category == 'risk_identified'
        assert record.status == 'pending'
        assert 'no-legacy-file' in record.summary
        assert '30 days' in record.summary
        assert 'neither legacy file exists' in record.detail
        assert _as_of(30) in record.detail
        assert f'{THRESHOLD} days' in record.detail
        assert MAIN_SHA in record.detail
        assert 'NOT changed' in record.detail
        assert record.dedupe_fingerprint == premise_recheck_fingerprint(
            '20', 'no-legacy-file', _as_of(30)
        )


class TestDedupe:
    def test_a_second_call_files_nothing(self, queue):
        warner = PremiseRecheckWarner()
        deps = _deps(**{'20': [_check('no-legacy-file', age_days=30)]})
        _warn(warner, queue, deps)

        assert _warn(warner, queue, deps) == ()
        assert len(_premise_records(queue, '20')) == 1

    def test_a_restarted_warner_files_nothing(self, queue):
        deps = _deps(**{'20': [_check('no-legacy-file', age_days=30)]})
        _warn(PremiseRecheckWarner(), queue, deps)

        assert _warn(PremiseRecheckWarner(), queue, deps) == ()
        assert len(_premise_records(queue, '20')) == 1

    def test_a_resolved_warning_is_not_refiled_after_a_restart(self, queue):
        deps = _deps(**{'20': [_check('no-legacy-file', age_days=30)]})
        (filed,) = _warn(PremiseRecheckWarner(), queue, deps)
        queue.resolve(filed, 'rechecked', resolved_by='interactive')

        assert _warn(PremiseRecheckWarner(), queue, deps) == ()
        assert len(_premise_records(queue, '20')) == 1

    def test_a_re_dated_premise_still_overdue_files_one_more(self, queue):
        warner = PremiseRecheckWarner()
        _warn(warner, queue, _deps(**{'20': [_check('no-legacy-file', age_days=30)]}))

        re_dated = _deps(**{'20': [_check('no-legacy-file', age_days=20)]})
        assert len(_warn(warner, queue, re_dated)) == 1
        assert len(_warn(warner, queue, re_dated)) == 0
        assert len(_premise_records(queue, '20')) == 2

    def test_only_the_unwarned_check_of_a_dep_is_filed(self, queue):
        warner = PremiseRecheckWarner()
        _warn(warner, queue, _deps(**{'20': [_check('first', age_days=30)]}))

        filed = _warn(
            warner, queue, _deps(**{'20': [_check('first', age_days=30), _check('second', age_days=40)]})
        )

        assert len(filed) == 1
        record = queue.get(filed[0])
        assert record is not None
        assert record.dedupe_fingerprint == premise_recheck_fingerprint('20', 'second', _as_of(40))


class _CountingQueue(EscalationQueue):
    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.lookups: list[str] = []

    def get_by_task(self, task_id, status=None, level=None, agent_role=None):
        self.lookups.append(task_id)
        return super().get_by_task(task_id, status=status, level=level, agent_role=agent_role)


class TestDurableLookup:
    """The archive-wide lookup is paid once per task per call, and never for a memoised key."""

    def test_one_lookup_per_dep_whatever_its_overdue_check_count(self, tmp_path):
        queue = _CountingQueue(tmp_path / 'esc')
        deps = _deps(**{
            '20': [_check('a', age_days=30), _check('b', age_days=40), _check('c', age_days=50)],
            '21': [_check('d', age_days=30)],
        })

        filed = _warn(PremiseRecheckWarner(), queue, deps)

        assert len(filed) == 4
        assert sorted(queue.lookups) == ['20', '21']

    def test_a_restarted_warner_dedupes_every_check_of_a_dep_from_one_lookup(self, tmp_path):
        queue = _CountingQueue(tmp_path / 'esc')
        deps = _deps(**{'20': [_check('a', age_days=30), _check('b', age_days=40)]})
        _warn(PremiseRecheckWarner(), queue, deps)
        queue.lookups.clear()

        assert _warn(PremiseRecheckWarner(), queue, deps) == ()
        assert queue.lookups == ['20']

    def test_memoised_keys_cost_no_lookup(self, tmp_path):
        queue = _CountingQueue(tmp_path / 'esc')
        warner = PremiseRecheckWarner()
        deps = _deps(**{'20': [_check('a', age_days=30), _check('b', age_days=40)]})
        _warn(warner, queue, deps)
        queue.lookups.clear()

        assert _warn(warner, queue, deps) == ()
        assert queue.lookups == []


class TestFilesNothing:
    def test_a_fresh_premise_files_nothing(self, queue):
        assert _warn(PremiseRecheckWarner(), queue, _deps(**{'20': [_check('c', age_days=3)]})) == ()
        assert queue.get_by_task('20') == []

    def test_a_check_without_a_premise_files_nothing(self, queue):
        assert _warn(PremiseRecheckWarner(), queue, _deps(**{'20': [_check('c', age_days=None)]})) == ()
        assert queue.get_by_task('20') == []


class _FailingQueue(EscalationQueue):
    def submit(self, escalation: Escalation) -> str:
        raise OSError('disk full')


class TestNeverRaises:
    def test_no_queue_files_nothing(self):
        deps = _deps(**{'20': [_check('c', age_days=30)]})
        assert _warn(PremiseRecheckWarner(), None, deps) == ()

    def test_a_failed_lookup_files_nothing_for_that_dep_only(self, tmp_path):
        class _UnreadableTaskQueue(EscalationQueue):
            def get_by_task(self, task_id, status=None, level=None, agent_role=None):
                if task_id == '20':
                    raise OSError('archive unreadable')
                return super().get_by_task(task_id, status=status, level=level, agent_role=agent_role)

        queue = _UnreadableTaskQueue(tmp_path / 'esc')
        deps = _deps(**{'20': [_check('a', age_days=30)], '21': [_check('b', age_days=30)]})

        (filed,) = _warn(PremiseRecheckWarner(), queue, deps)

        record = queue.get(filed)
        assert record is not None
        assert record.task_id == '21'

    def test_a_failed_filing_is_not_memoised(self, tmp_path, queue):
        warner = PremiseRecheckWarner()
        deps = _deps(**{'20': [_check('c', age_days=30)]})

        assert _warn(warner, _FailingQueue(tmp_path / 'broken'), deps) == ()
        assert len(_warn(warner, queue, deps)) == 1
        assert len(_premise_records(queue, '20')) == 1
