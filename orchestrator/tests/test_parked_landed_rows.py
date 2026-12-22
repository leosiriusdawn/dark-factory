"""Tests for orchestrator.parked_landed_rows (task 4646).

RC-3 keeps a landed-outbox row for a parked task.  The startup summary shows
each kept row's age, and one deduplicated blocking L1, keyed on a sentinel
rather than any task, lists the rows kept past the bound.  Exercised through
the public surface only, with real LandedRow values and a real
EscalationQueue; ``now`` is an argument, so no clock is involved.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.merge_lane.landed_outbox import LandedRow
from orchestrator.parked_landed_rows import (
    AGENT_ROLE,
    SENTINEL,
    ParkedRowsQueue,
    file_overdue_parked_rows,
    parked_row_ages,
)

pytestmark = pytest.mark.medium

_NOW = 1_800_000_000.0
_DAY = 86400.0
_CATEGORY = 'landed_row_parked_overdue'


def _row(task_id: str, *, age_secs: float, sha_char: str = 'a') -> LandedRow:
    return LandedRow(
        task_id=task_id,
        branch_tip_sha=sha_char * 40,
        advanced_sha=sha_char.upper() * 8 + sha_char * 32,
        landed_at=_NOW - age_secs,
    )


_OLD = _row('9001', age_secs=30 * 3600, sha_char='b')
_NEW = _row('9002', age_secs=2 * 3600, sha_char='c')


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _file(rows: tuple[LandedRow, ...], queue: ParkedRowsQueue | None) -> str | None:
    return file_overdue_parked_rows(
        rows, now=_NOW, max_age_secs=_DAY, escalation_queue=queue,
    )


class TestParkedRowAges:
    def test_each_row_renders_its_task_id_and_age_in_hours(self) -> None:
        rows = (_row('P', age_secs=3 * 3600), _row('Q', age_secs=90 * 60))

        assert parked_row_ages(rows, now=_NOW) == 'P=3.0h Q=1.5h'

    def test_no_rows_render_as_none(self) -> None:
        assert parked_row_ages((), now=_NOW) == 'none'


class TestFileOverdueParkedRows:
    def test_one_sentinel_l1_lists_only_the_overdue_row(self, queue: EscalationQueue) -> None:
        filed = _file((_OLD, _NEW), queue)

        pending = queue.get_pending()
        assert [esc.id for esc in pending] == [filed]
        esc = pending[0]
        assert esc.task_id == SENTINEL
        assert esc.task_id not in (_OLD.task_id, _NEW.task_id)
        assert esc.category == _CATEGORY
        assert esc.severity == 'blocking'
        assert esc.level == 1
        assert esc.agent_role == AGENT_ROLE
        assert _OLD.task_id in esc.detail
        assert '30.0h' in esc.detail
        assert _OLD.advanced_sha in esc.detail
        assert '4651' in esc.detail
        assert _NEW.task_id not in esc.detail
        assert _NEW.advanced_sha not in esc.detail

    def test_no_row_past_the_bound_files_nothing(self, queue: EscalationQueue) -> None:
        assert _file((_NEW,), queue) is None
        assert queue.get_pending() == []

    def test_no_rows_files_nothing(self, queue: EscalationQueue) -> None:
        assert _file((), queue) is None
        assert queue.get_pending() == []

    def test_no_queue_files_nothing(self) -> None:
        assert _file((_OLD,), None) is None

    def test_an_open_l1_is_not_filed_twice(self, queue: EscalationQueue) -> None:
        first = _file((_OLD,), queue)

        assert first is not None
        assert _file((_OLD,), queue) is None
        assert [esc.id for esc in queue.get_pending()] == [first]

    def test_a_queue_that_fails_to_submit_is_swallowed(self) -> None:
        assert _file((_OLD,), _RaisingQueue()) is None

    def test_the_l1_does_not_hold_the_parked_task_itself(self, queue: EscalationQueue) -> None:
        assert _file((_OLD,), queue) is not None

        assert queue.has_open_l1(_OLD.task_id) is False


class _RaisingQueue:
    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return False

    def make_id(self, key: str) -> str:
        return f'esc-{key}-1'

    def submit(self, escalation: Escalation) -> object:
        raise OSError('disk full')
