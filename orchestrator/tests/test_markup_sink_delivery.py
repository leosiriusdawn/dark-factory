"""The markup sink's two halves: the shell every record passes through, and where it goes.

``markup_sink.make_record_sink`` is the shell: subject, thread hop,
never-raises floor and loss accounting. It gates nothing: an eval-lane record is
handed to the delivery like any other, and the filing door contains it
(``escalation/src/escalation/filing.py::EscalationFiler``). ``markup_sink.queue_delivery`` is
one place a record can go, the main checkout's escalation queue. A sandboxed
plan-tools spools to a task-root outbox through the same shell, and the
orchestrator relays that outbox through the same delivery (task 7927), so both
halves are pinned here on their own.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
from _git_checkouts import main_checkout_with_lane
from _markup_helpers import closer
from _markup_records import residue_record, storm_record
from _markup_sink_rig import LossRecorder, RefusingQueue
from escalation.filing import EscalationFiler
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import SpooledResidue
from shared.project_layout import escalation_queue_dir

from orchestrator.mcp import markup_sink, plan_tools

pytestmark = pytest.mark.medium

SPEC = plan_tools.MARKUP_SINK_SPEC
SUBJECT = '7927'
RAW = 'the caller payload ' + closer('parameter') + ' and its tail'


class RememberingRefusal(RefusingQueue):
    """A queue whose ``submit`` fails, keeping the exception it raised."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.raised: list[BaseException] = []

    def submit(self, escalation: Escalation) -> str:
        try:
            return super().submit(escalation)
        except OSError as exc:
            self.raised.append(exc)
            raise


@pytest.fixture
def checkout_and_lane(tmp_path: Path) -> tuple[Path, Path]:
    return main_checkout_with_lane(tmp_path)


def main_queue(checkout: Path) -> EscalationQueue:
    return EscalationQueue(escalation_queue_dir(checkout))


class TestQueueDeliveryFiles:
    def test_a_residue_lands_in_the_main_queue_under_its_anchor(self, checkout_and_lane):
        checkout, lane = checkout_and_lane
        deliver = markup_sink.queue_delivery(spec=SPEC)

        esc_id = deliver(lane, SUBJECT, residue_record(RAW))

        assert isinstance(esc_id, str)
        filed = main_queue(checkout).get(esc_id)
        assert filed is not None
        assert filed.task_id == SPEC.residue_anchor_task_id
        assert filed.summary.startswith(f'[{SUBJECT}] ')
        assert filed.worktree == str(lane)
        assert RAW in filed.detail

    def test_a_second_storm_from_the_same_subject_folds_into_the_open_alarm(
        self, checkout_and_lane,
    ):
        checkout, lane = checkout_and_lane
        deliver = markup_sink.queue_delivery(spec=SPEC)

        first = deliver(lane, SUBJECT, storm_record())
        second = deliver(lane, SUBJECT, storm_record())

        assert isinstance(first, str)
        assert second == first
        (alarm,) = main_queue(checkout).get_by_task(SPEC.storm_anchor_task_id, status='pending')
        assert alarm.id == first


class TestQueueDeliveryAnswersALossAsAValue:
    def test_an_unresolved_root(self, tmp_path):
        deliver = markup_sink.queue_delivery(spec=SPEC, resolve_root=lambda _wt: None)

        assert deliver(tmp_path, SUBJECT, residue_record(RAW)) == markup_sink.RecordLost(
            cause=markup_sink.LossCause.ROOT_UNRESOLVED, error=None,
        )

    def test_an_unopened_queue(self, tmp_path):
        deliver = markup_sink.queue_delivery(
            spec=SPEC, resolve_root=lambda wt: wt, open_channel=lambda _root: None,
        )

        assert deliver(tmp_path, SUBJECT, residue_record(RAW)) == markup_sink.RecordLost(
            cause=markup_sink.LossCause.QUEUE_UNOPENED, error=None,
        )

    def test_a_refused_submit_carries_the_queues_exception(self, tmp_path):
        queue = RememberingRefusal(tmp_path / 'queue')
        deliver = markup_sink.queue_delivery(
            spec=SPEC, resolve_root=lambda wt: wt, open_channel=lambda _root: EscalationFiler(queue),
        )

        lost = deliver(tmp_path, SUBJECT, residue_record(RAW))

        assert isinstance(lost, markup_sink.RecordLost)
        assert lost.cause is markup_sink.LossCause.SUBMIT_FAILED
        (raised,) = queue.raised
        assert lost.error is raised

    def test_a_refused_storm_is_tried_once_and_not_called_unreadable(self, tmp_path, caplog):
        """A write the queue refused is the loss it is: one attempt, so no duplicate alarm and one report."""
        queue = RememberingRefusal(tmp_path / 'queue')
        deliver = markup_sink.queue_delivery(
            spec=SPEC, resolve_root=lambda wt: wt, open_channel=lambda _root: EscalationFiler(queue),
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.mcp.markup_sink'):
            lost = deliver(tmp_path, SUBJECT, storm_record())

        assert isinstance(lost, markup_sink.RecordLost)
        assert lost.cause is markup_sink.LossCause.SUBMIT_FAILED
        (raised,) = queue.raised
        assert lost.error is raised
        assert [
            r.getMessage() for r in caplog.records
            if r.name == 'orchestrator.mcp.markup_sink' and r.levelno >= logging.ERROR
        ] == []

    def test_a_raising_resolver_propagates_to_the_shell(self, tmp_path):
        def exploding_root(worktree: Path) -> Path | None:
            raise RuntimeError('the resolver blew up')

        deliver = markup_sink.queue_delivery(spec=SPEC, resolve_root=exploding_root)

        with pytest.raises(RuntimeError, match='the resolver blew up'):
            deliver(tmp_path, SUBJECT, residue_record(RAW))


class FakeDelivery:
    """A delivery that records every call and answers one fixed value."""

    def __init__(self, answer: Any) -> None:
        self.answer = answer
        self.calls: list[tuple[Path, str, dict[str, Any]]] = []

    def __call__(self, worktree: Path, subject: str, record: dict[str, Any]) -> Any:
        self.calls.append((worktree, subject, record))
        return self.answer


def record_sink(lane: Path, deliver: FakeDelivery, loss_sink: LossRecorder, subject: str = 'T'):
    return markup_sink.make_record_sink(
        worktree=lane, subject_task_id=lambda: subject, loss_sink=loss_sink, deliver=deliver,
    )


class TestTheRecordSinkShell:
    @pytest.mark.asyncio
    async def test_a_lost_record_is_logged_once_and_handed_to_the_loss_sink(
        self, tmp_path, caplog,
    ):
        cause = OSError('disk')
        losses = LossRecorder()
        sink = record_sink(
            tmp_path,
            FakeDelivery(markup_sink.RecordLost(markup_sink.LossCause.OUTBOX_UNWRITABLE, cause)),
            losses,
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.mcp.markup_sink'):
            assert await sink(residue_record(RAW)) is None

        (loss,) = losses.records
        assert loss['cause'] == 'outbox_unwritable'
        assert loss['tool'] == 'add_design_decision'
        assert loss['param'] == 'decision'
        assert loss['raw_value_chars'] == len(RAW)
        assert 'raw_value' not in loss
        (error,) = [
            r for r in caplog.records
            if r.name == 'orchestrator.mcp.markup_sink' and r.levelno >= logging.ERROR
        ]
        assert error.exc_info is not None
        assert error.exc_info[1] is cause

    @pytest.mark.asyncio
    async def test_a_spooled_residue_is_returned_unchanged(self, tmp_path):
        spooled = SpooledResidue('/x/e.json')
        losses = LossRecorder()
        sink = record_sink(tmp_path, FakeDelivery(spooled), losses)

        assert await sink(residue_record(RAW)) == spooled
        assert losses.records == []

    @pytest.mark.asyncio
    async def test_a_queued_id_is_returned_unchanged(self, tmp_path):
        losses = LossRecorder()
        sink = record_sink(tmp_path, FakeDelivery('esc-1'), losses)

        assert await sink(residue_record(RAW)) == 'esc-1'
        assert losses.records == []

    @pytest.mark.asyncio
    async def test_the_delivery_receives_the_worktree_subject_and_record(self, tmp_path):
        deliver = FakeDelivery('esc-1')
        record = residue_record(RAW)
        sink = record_sink(tmp_path, deliver, LossRecorder())

        await sink(record)

        assert deliver.calls == [(tmp_path, 'T', record)]

    @pytest.mark.asyncio
    async def test_an_eval_lane_record_reaches_the_delivery_like_any_other(self, tmp_path):
        """Containment is the filing door's, not the shell's."""
        deliver = FakeDelivery('esc-1')
        losses = LossRecorder()
        record = residue_record(RAW)
        sink = record_sink(tmp_path, deliver, losses, subject='df_task_2430_adv_plan')

        assert await sink(record) == 'esc-1'
        assert deliver.calls == [(tmp_path, 'df_task_2430_adv_plan', record)]
        assert losses.records == []
