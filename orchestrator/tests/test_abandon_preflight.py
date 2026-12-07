"""An abandon's pre-flight, through the real server and a real Harness's probe.

Contract: plans/cancel-with-children-prd.md §4.12 step 2 (rows 20, 22 and 33, and the
fail-closed cancel_children_unverified refusal). resolve_issue is called through
fastmcp.Client, whose threadpool runs the sync tool, so the probe can wait on the
orchestrator loop. The rig is orchestrator/tests/_abandon_rig.py.
The server seam with a stub probe is escalation/tests/test_resolve_issue_cancel_children.py.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _abandon_rig import build_abandon_harness, wire_abandon_rig
from _orch_helpers import wait_responsive
from escalation.abandon_children import (
    AbandonDispositions,
    Refused,
    UnverifiedCause,
    ViewUnavailable,
)
from shared.cancel_dispositions import CancelChildrenRefusalCode
from shared.task_statuses import TaskStatus
from shared.testing_cancel_children import child_row, family_view

from orchestrator import abandon_cascade
from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

P, Q, C2, D1, UNLISTED = 5100, 5200, 5101, 5201, 5999


@pytest.fixture
def harness(tmp_path: Path, mock_orch_config) -> Harness:
    return build_abandon_harness(mock_orch_config)


@pytest.mark.asyncio
class TestRefusedBeforeAnyWrite:
    async def test_an_undispositioned_live_child_refuses_under_enforce(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P, child_row(C2))})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert result['error'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert result['undispositioned'] == [str(C2)]
        assert rig.status(head.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_a_key_no_cascade_task_lists_is_unknown(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P, child_row(C2)), Q: family_view(Q, child_row(D1))})
        member_p = rig.submit(P, level=1)
        member_q = rig.submit(Q, level=1)
        head = rig.submit(P, level=2, members=[member_p.id, member_q.id])

        result = await rig.abandon(
            head.id,
            children={
                str(C2): {'action': 'keep'},
                str(D1): {'action': 'keep'},
                str(UNLISTED): {'action': 'keep'},
            },
        )

        assert result['code'] == CancelChildrenRefusalCode.UNKNOWN.value
        assert result['unknown'] == [str(UNLISTED)]
        assert rig.status(head.id) == 'pending'
        assert rig.status(member_q.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_a_parent_already_cancelled_refuses_its_dispositions(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P, status=TaskStatus.CANCELLED)})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id, children={str(C2): {'action': 'keep'}})

        assert result['code'] == CancelChildrenRefusalCode.PARENT_TERMINAL.value
        assert result['status'] == TaskStatus.CANCELLED.value
        assert rig.status(head.id) == 'pending'
        rig.set_task_status.assert_not_awaited()

    async def test_the_probe_reads_each_view_with_the_superseders(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P, child_row(C2))})
        head = rig.submit(P, level=2)

        await rig.abandon(head.id, superseded_by=[30])

        [call] = rig.get_cancel_children.await_args_list
        assert call.args == (P,)
        assert list(call.kwargs['superseded_by']) == [30]


@pytest.mark.asyncio
class TestObserveMode:
    async def test_an_undispositioned_child_is_reported_and_the_parent_cancelled(
        self, harness, tmp_path,
    ):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P, child_row(C2), enforce=False)})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert 'code' not in result
        would_refuse = result['cancel_children_would_refuse']
        assert would_refuse['error'] == CancelChildrenRefusalCode.UNDISPOSITIONED.value
        assert would_refuse['undispositioned'] == [str(C2)]
        assert rig.status(head.id) == 'dismissed'
        await wait_responsive(rig.written.wait(), label="the observe-mode parent's cancel")
        rig.set_task_status.assert_awaited_once_with(str(P), 'cancelled')


@pytest.mark.asyncio
class TestFailsClosed:
    @pytest.mark.timing(reason="the pre-flight's wait on the loop expires, failing closed")
    async def test_a_view_that_never_arrives_is_unverified(self, harness, tmp_path):
        never = asyncio.Event()
        rig = wire_abandon_rig(harness, tmp_path, {P: never.wait})

        verdict = await asyncio.to_thread(
            abandon_cascade.preflight_from_worker_thread,
            asyncio.get_running_loop(), harness.scheduler, [str(P)], AbandonDispositions(),
            timeout=0.05,
        )

        assert isinstance(verdict, Refused)
        assert verdict.payload['error'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert verdict.payload['cause'] == UnverifiedCause.TIMED_OUT.value
        assert verdict.payload['task_id'] == str(P)
        rig.set_task_status.assert_not_awaited()

    async def test_an_unreadable_view_is_unverified(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: ViewUnavailable(P, 'fused-memory down')})
        head = rig.submit(P, level=2)

        result = await rig.abandon(head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert result['cause'] == UnverifiedCause.VIEW_UNAVAILABLE.value
        assert rig.status(head.id) == 'pending'

    async def test_a_call_on_the_loop_thread_refuses_without_blocking(self, harness, tmp_path):
        rig = wire_abandon_rig(harness, tmp_path, {P: family_view(P)})

        verdict = harness.cancel_children_blocker([str(P)], AbandonDispositions())

        assert isinstance(verdict, Refused)
        assert verdict.payload['error'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert verdict.payload['cause'] == UnverifiedCause.ON_LOOP.value
        rig.get_cancel_children.assert_not_awaited()


def test_a_harness_without_a_loop_is_unverified(harness):
    harness._loop = None

    verdict = harness.cancel_children_blocker([str(P)], AbandonDispositions())

    assert isinstance(verdict, Refused)
    assert verdict.payload['error'] == CancelChildrenRefusalCode.UNVERIFIED.value
    assert verdict.payload['cause'] == UnverifiedCause.NO_LOOP.value
