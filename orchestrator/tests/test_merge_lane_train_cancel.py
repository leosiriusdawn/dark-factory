"""When an operator may cancel a declared merge train, and how its merge says where it stopped (task 7309).

Unit tests for ``merge_lane/train_cancel.py``, driven only through its public
names.  A declared train is cancellable while it is queued, or merging before
its CAS; once its CAS is in progress or its outcome is decided, a cancel could
abandon a merge that still lands, so it is refused as a finalize window.
"""
from __future__ import annotations

import asyncio
import dataclasses

import pytest

from orchestrator.merge_lane.train_cancel import (
    TrainAbandoned,
    TrainAbandonPoint,
    TrainLandingWindow,
    TrainMergeAbandoned,
    declared_train_refusal,
    train_cancel_cause,
)
from orchestrator.merge_lane.types import (
    ItemLifecycleState,
    MergeCancelRefusal,
    OperatorMergeCancel,
)

_CANCELLABLE = (
    ItemLifecycleState.QUEUED,
    ItemLifecycleState.LANE_BUFFERED,
    ItemLifecycleState.MERGING,
)
_DECIDED = (
    ItemLifecycleState.AWAITING_VERIFY,
    ItemLifecycleState.REDISPATCH_PARKED,
    ItemLifecycleState.DISPATCHING,
    ItemLifecycleState.VERIFYING,
    ItemLifecycleState.GATE_REVERIFY,
    ItemLifecycleState.FINALIZING,
)


class TestTrainLandingWindow:
    def test_a_fresh_window_holds_nothing(self) -> None:
        assert not TrainLandingWindow().holds('mr-t')

    def test_entering_holds_only_that_request(self) -> None:
        window = TrainLandingWindow()
        window.enter('mr-t')
        assert window.holds('mr-t')
        assert not window.holds('mr-other')

    def test_leaving_another_request_keeps_it_held(self) -> None:
        window = TrainLandingWindow()
        window.enter('mr-t')
        window.leave('mr-other')
        assert window.holds('mr-t')

    def test_leaving_the_held_request_clears_it(self) -> None:
        window = TrainLandingWindow()
        window.enter('mr-t')
        window.leave('mr-t')
        assert not window.holds('mr-t')


class TestDeclaredTrainRefusal:
    @pytest.mark.parametrize('state', _CANCELLABLE)
    def test_an_undecided_train_outside_its_landing_window_is_cancellable(
        self, state: ItemLifecycleState,
    ) -> None:
        window = TrainLandingWindow()
        window.enter('mr-other')
        assert declared_train_refusal('mr-t', state, window) is None

    def test_a_merging_train_in_its_landing_window_is_refused(self) -> None:
        window = TrainLandingWindow()
        window.enter('mr-t')
        assert (
            declared_train_refusal('mr-t', ItemLifecycleState.MERGING, window)
            is MergeCancelRefusal.FINALIZE_WINDOW
        )

    @pytest.mark.parametrize('held', [False, True])
    @pytest.mark.parametrize('state', _DECIDED)
    def test_a_train_whose_outcome_is_decided_is_refused(
        self, state: ItemLifecycleState, held: bool,
    ) -> None:
        window = TrainLandingWindow()
        if held:
            window.enter('mr-t')
        assert (
            declared_train_refusal('mr-t', state, window)
            is MergeCancelRefusal.FINALIZE_WINDOW
        )


class TestAbandonVocabulary:
    def test_the_exception_carries_its_point(self) -> None:
        error = TrainMergeAbandoned(TrainAbandonPoint.DURING_VERIFY)
        assert error.point is TrainAbandonPoint.DURING_VERIFY

    def test_the_outcome_carries_its_point(self) -> None:
        assert TrainAbandoned(TrainAbandonPoint.BEFORE_CAS).point is TrainAbandonPoint.BEFORE_CAS

    def test_the_outcome_is_frozen(self) -> None:
        abandoned = TrainAbandoned(TrainAbandonPoint.BEFORE_CAS)
        attribute = 'point'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(abandoned, attribute, TrainAbandonPoint.BEFORE_MERGE)


@pytest.mark.asyncio
class TestTrainCancelCause:
    async def test_an_operator_cancel_is_named_with_its_request(self) -> None:
        result = asyncio.get_running_loop().create_future()
        result.cancel(OperatorMergeCancel('mr-t'))
        assert train_cancel_cause(result) == OperatorMergeCancel('mr-t').describe()

    async def test_a_plain_cancel_is_not_blamed_on_an_operator(self) -> None:
        result = asyncio.get_running_loop().create_future()
        result.cancel()
        cause = train_cancel_cause(result)
        assert "not by an operator's merge_cancel" in cause
        assert cause != OperatorMergeCancel('mr-t').describe()

    async def test_the_cause_is_read_without_consuming_the_cancel(self) -> None:
        result = asyncio.get_running_loop().create_future()
        result.cancel(OperatorMergeCancel('mr-t'))
        train_cancel_cause(result)
        assert train_cancel_cause(result) == OperatorMergeCancel('mr-t').describe()
