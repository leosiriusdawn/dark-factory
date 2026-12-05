"""The task_results spend classifier: what became of each row's spend (task 8265)."""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.run_store import TaskResultRecord
from orchestrator.task_spend import (
    SpendClass,
    TaskSpend,
    classify_task_spend,
    needs_task_status,
    spend_class,
)
from orchestrator.workflow_types import SHUTDOWN_DRAIN_CANCEL_REASON, WorkflowOutcome
from shared.task_statuses import TaskStatus

_NON_DONE_OUTCOMES = tuple(o for o in WorkflowOutcome if o is not WorkflowOutcome.DONE)
_UNLANDED_LIVE_STATUSES = (TaskStatus.IN_PROGRESS, TaskStatus.PENDING, TaskStatus.BLOCKED)


def _row(
    task_id: str,
    outcome: WorkflowOutcome,
    *,
    cost: float = 1.0,
    steward: float = 0.0,
    block_reason: str | None = '',
) -> TaskResultRecord:
    return TaskResultRecord(
        run_id='run-1',
        project_id='dark_factory',
        task_id=task_id,
        title=None,
        outcome=outcome,
        cost_usd=cost,
        steward_cost_usd=steward,
        steward_invocations=0,
        duration_ms=0,
        agent_invocations=0,
        execute_iterations=0,
        verify_attempts=0,
        review_cycles=0,
        completed_at=None,
        block_reason=block_reason,
        block_phase=None,
        charter_class=None,
    )


def _drain_cancel(task_id: str, **kwargs) -> TaskResultRecord:
    return _row(
        task_id, WorkflowOutcome.CANCELLED, block_reason=SHUTDOWN_DRAIN_CANCEL_REASON, **kwargs
    )


class TestSpendClass:
    @pytest.mark.parametrize('status', [None, *TaskStatus])
    def test_a_done_row_landed_whatever_the_status(self, status: TaskStatus | None):
        assert spend_class(_row('1', WorkflowOutcome.DONE), status) is SpendClass.LANDED

    @pytest.mark.parametrize('status', [None, TaskStatus.DONE, TaskStatus.CANCELLED, TaskStatus.PENDING])
    def test_a_drain_cancel_is_restart_overhead_whatever_the_status(
        self, status: TaskStatus | None
    ):
        assert spend_class(_drain_cancel('1'), status) is SpendClass.RESTART_OVERHEAD

    def test_a_merge_deferred_row_of_a_task_now_done_landed_later(self):
        row = _row('1', WorkflowOutcome.MERGE_DEFERRED)

        assert spend_class(row, TaskStatus.DONE) is SpendClass.MERGE_DEFERRED_THEN_LANDED

    @pytest.mark.parametrize(
        'row',
        [
            _row('1', WorkflowOutcome.REQUEUED),
            _row('1', WorkflowOutcome.CANCELLED, block_reason='terminal_status_cancel'),
            _row('1', WorkflowOutcome.BLOCKED, block_reason='verify_failed'),
        ],
        ids=['requeued', 'non-drain-cancel', 'blocked'],
    )
    def test_any_other_non_done_row_of_a_task_now_done_is_an_earlier_attempt(
        self, row: TaskResultRecord
    ):
        assert spend_class(row, TaskStatus.DONE) is SpendClass.EARLIER_ATTEMPT_OF_LANDED

    @pytest.mark.parametrize('status', _UNLANDED_LIVE_STATUSES)
    @pytest.mark.parametrize('outcome', [WorkflowOutcome.MERGE_DEFERRED, WorkflowOutcome.REQUEUED])
    def test_a_row_of_a_task_still_live_has_not_landed_yet(
        self, outcome: WorkflowOutcome, status: TaskStatus
    ):
        assert spend_class(_row('1', outcome), status) is SpendClass.NOT_LANDED_YET

    @pytest.mark.parametrize('outcome', _NON_DONE_OUTCOMES)
    def test_a_non_done_row_of_a_cancelled_task_is_discarded(self, outcome: WorkflowOutcome):
        assert spend_class(_row('1', outcome), TaskStatus.CANCELLED) is SpendClass.DISCARDED

    @pytest.mark.parametrize('outcome', _NON_DONE_OUTCOMES)
    def test_a_non_done_row_of_a_task_gone_from_the_store_is_discarded(
        self, outcome: WorkflowOutcome
    ):
        assert spend_class(_row('1', outcome), None) is SpendClass.DISCARDED

    def test_a_pre_3068_row_with_no_block_reason_is_classified_by_status(self):
        row = _row('1', WorkflowOutcome.CANCELLED, block_reason=None)

        assert spend_class(row, TaskStatus.DONE) is SpendClass.EARLIER_ATTEMPT_OF_LANDED
        assert spend_class(row, TaskStatus.CANCELLED) is SpendClass.DISCARDED


class TestNeedsTaskStatus:
    def test_a_done_row_needs_no_status(self):
        assert needs_task_status(_row('1', WorkflowOutcome.DONE)) is False

    def test_a_drain_cancel_needs_no_status(self):
        assert needs_task_status(_drain_cancel('1')) is False

    @pytest.mark.parametrize(
        'row',
        [
            _row('1', WorkflowOutcome.MERGE_DEFERRED),
            _row('1', WorkflowOutcome.REQUEUED),
            _row('1', WorkflowOutcome.CANCELLED, block_reason='terminal_status_cancel'),
            _row('1', WorkflowOutcome.CANCELLED, block_reason=None),
        ],
        ids=['merge-deferred', 'requeued', 'non-drain-cancel', 'pre-3068-cancel'],
    )
    def test_every_other_row_needs_its_task_status(self, row: TaskResultRecord):
        assert needs_task_status(row) is True


class TestClassifyTaskSpend:
    def _spend(self) -> TaskSpend:
        rows = [
            _row('d1', WorkflowOutcome.DONE, cost=3.0, steward=1.0),
            _drain_cancel('r1', cost=1.0, steward=1.0),
            _row('md', WorkflowOutcome.MERGE_DEFERRED, cost=1.0),
            _row('rq', WorkflowOutcome.REQUEUED, cost=0.5),
            _row('rq', WorkflowOutcome.DONE, cost=0.5),
            _row('live', WorkflowOutcome.REQUEUED, cost=1.0),
            _row('gone', WorkflowOutcome.BLOCKED, cost=1.0),
        ]
        statuses = {
            'md': TaskStatus.DONE,
            'rq': TaskStatus.DONE,
            'live': TaskStatus.IN_PROGRESS,
        }
        return classify_task_spend(rows, statuses)

    def test_each_class_sums_agent_and_steward_spend(self):
        spend = self._spend()

        assert spend.spend(SpendClass.LANDED) == pytest.approx(4.5)
        assert spend.spend(SpendClass.RESTART_OVERHEAD) == pytest.approx(2.0)
        assert spend.spend(SpendClass.MERGE_DEFERRED_THEN_LANDED) == pytest.approx(1.0)
        assert spend.spend(SpendClass.EARLIER_ATTEMPT_OF_LANDED) == pytest.approx(0.5)
        assert spend.spend(SpendClass.NOT_LANDED_YET) == pytest.approx(1.0)
        assert spend.spend(SpendClass.DISCARDED) == pytest.approx(1.0)

    def test_total_and_row_count_cover_every_row(self):
        spend = self._spend()

        assert spend.total_usd == pytest.approx(10.0)
        assert spend.row_count == 7

    def test_share_is_spend_over_total(self):
        spend = self._spend()

        assert spend.share(SpendClass.RESTART_OVERHEAD) == pytest.approx(0.2)
        assert spend.share(SpendClass.LANDED) == pytest.approx(0.45)

    def test_non_done_covers_every_class_but_landed(self):
        spend = self._spend()

        assert spend.non_done_usd == pytest.approx(5.5)
        assert spend.non_done_share == pytest.approx(0.55)

    def test_every_class_is_present_in_enum_order(self):
        spend = self._spend()

        assert tuple(cls for cls, _usd in spend.by_class) == tuple(SpendClass)

    def test_no_rows_give_a_zero_total_and_no_shares(self):
        spend = classify_task_spend([], {})

        assert spend.total_usd == 0
        assert spend.row_count == 0
        assert spend.share(SpendClass.DISCARDED) is None
        assert spend.non_done_share is None

    def test_the_breakdown_is_immutable(self):
        spend = self._spend()

        pytest.raises(dataclasses.FrozenInstanceError, setattr, spend, 'row_count', 0)
