"""The release-and-retry vocabulary of ``Harness.evict_workflow`` (task 5153), without a harness."""

from __future__ import annotations

import pytest
from escalation.categories import EscalationCategory
from shared.task_statuses import TaskStatus

from orchestrator.slot_lease import SuspendedTask
from orchestrator.workflow_eviction import (
    EvictionCause,
    EvictionRefusal,
    EvictionResult,
    EvictionStage,
    EvictionTarget,
    evicted_slot_escalation,
    parks_for_a_human,
    wedged_l1_due,
)

TID = '5153'

_STUCK = (
    SuspendedTask('slot-5153', ('/x/harness.py:10 in _run_slot',)),
    SuspendedTask('slot-5153/body', ('/x/workflow.py:20 in run', '/x/agent.py:30 in invoke')),
)


def _evicted(
    *,
    target: EvictionTarget = EvictionTarget.RETRY,
    cause: EvictionCause = EvictionCause.IDLE,
    cleared_by: EvictionStage | None = EvictionStage.SOFT,
    stuck: tuple[SuspendedTask, ...] = _STUCK,
) -> EvictionResult:
    return EvictionResult(
        task_id=TID,
        evicted=True,
        target=target,
        cause=cause,
        cleared_by=cleared_by,
        modules=('lib', 'orchestrator'),
        refusal=None,
        observed_status='in-progress',
        stuck=stuck,
    )


class TestVocabulary:
    def test_targets_are_the_two_non_terminal_task_statuses(self) -> None:
        assert EvictionTarget.RETRY == TaskStatus.PENDING
        assert EvictionTarget.HOLD == TaskStatus.INFRA_HOLD

    def test_causes_are_the_hard_cancel_reasons(self) -> None:
        assert EvictionCause.IDLE.value == 'idle_eviction'
        assert EvictionCause.OPERATOR.value == 'operator_eviction'


class TestEvictionResult:
    def test_a_refusal_evicts_nothing_and_names_no_target_or_stage(self) -> None:
        result = EvictionResult.refused(
            TID, EvictionRefusal.STATUS_NOT_IN_PROGRESS, observed_status='merge-deferred'
        )
        assert result.evicted is False
        assert result.target is None
        assert result.cleared_by is None
        assert result.refusal is EvictionRefusal.STATUS_NOT_IN_PROGRESS
        assert result.observed_status == 'merge-deferred'
        assert result.culprit is None

    def test_as_dict_renders_enum_values_and_keeps_none(self) -> None:
        assert _evicted(cleared_by=EvictionStage.HARD).as_dict() == {
            'task_id': TID,
            'evicted': True,
            'target': 'pending',
            'cleared_by': 'hard',
            'modules': ['lib', 'orchestrator'],
            'refusal': None,
            'observed_status': 'in-progress',
            'culprit': 'slot-5153/body at /x/agent.py:30 in invoke',
        }

    def test_as_dict_of_a_refusal(self) -> None:
        refused = EvictionResult.refused(TID, EvictionRefusal.NO_LIVE_WORKFLOW).as_dict()
        assert refused == {
            'task_id': TID,
            'evicted': False,
            'target': None,
            'cleared_by': None,
            'modules': [],
            'refusal': 'no_live_workflow',
            'observed_status': None,
            'culprit': None,
        }

    def test_culprit_is_the_slot_lease_culprit_with_its_frame(self) -> None:
        assert _evicted().culprit == 'slot-5153/body at /x/agent.py:30 in invoke'

    def test_no_stuck_tasks_means_no_culprit(self) -> None:
        assert _evicted(stuck=()).culprit is None

    def test_refusal_values_are_snake_case(self) -> None:
        assert {r.value for r in EvictionRefusal} == {
            'no_live_workflow',
            'status_not_in_progress',
            'status_write_rejected',
            'invalid_target',
        }


class TestWedgedL1Due:
    @pytest.mark.parametrize('cause', list(EvictionCause))
    @pytest.mark.parametrize('target', list(EvictionTarget))
    def test_a_forced_release_always_files(self, cause: EvictionCause, target: EvictionTarget) -> None:
        assert wedged_l1_due(_evicted(target=target, cause=cause, cleared_by=EvictionStage.FORCED))

    @pytest.mark.parametrize('stage', [EvictionStage.SOFT, EvictionStage.HARD])
    def test_an_idle_hold_files_however_the_slot_cleared(self, stage: EvictionStage) -> None:
        assert wedged_l1_due(_evicted(target=EvictionTarget.HOLD, cause=EvictionCause.IDLE, cleared_by=stage))

    @pytest.mark.parametrize('stage', [EvictionStage.SOFT, EvictionStage.HARD])
    def test_an_operator_hold_cleared_by_a_cancel_does_not_file(self, stage: EvictionStage) -> None:
        assert not wedged_l1_due(
            _evicted(target=EvictionTarget.HOLD, cause=EvictionCause.OPERATOR, cleared_by=stage)
        )

    @pytest.mark.parametrize('cause', list(EvictionCause))
    @pytest.mark.parametrize('stage', [EvictionStage.SOFT, EvictionStage.HARD])
    def test_a_retry_cleared_by_a_cancel_does_not_file(self, cause: EvictionCause, stage: EvictionStage) -> None:
        assert not wedged_l1_due(_evicted(target=EvictionTarget.RETRY, cause=cause, cleared_by=stage))

    @pytest.mark.parametrize('refusal', list(EvictionRefusal))
    def test_a_refusal_never_files(self, refusal: EvictionRefusal) -> None:
        assert not wedged_l1_due(EvictionResult.refused(TID, refusal))


class TestParksForAHuman:
    def test_only_the_idle_hold_parks_for_a_human(self) -> None:
        parked = {
            (target, cause)
            for target in EvictionTarget
            for cause in EvictionCause
            if parks_for_a_human(target, cause)
        }
        assert parked == {(EvictionTarget.HOLD, EvictionCause.IDLE)}


class TestEvictedSlotEscalation:
    def _escalation(self, result: EvictionResult, cause: EvictionCause = EvictionCause.IDLE):
        return evicted_slot_escalation(
            escalation_id='esc-5153-1',
            result=result,
            cause=cause,
            idle_secs=64800.0,
            filing_claimant_run_id=None,
        )

    def test_a_blocking_wedged_slot_l1_on_the_real_task_id(self) -> None:
        esc = self._escalation(_evicted(cleared_by=EvictionStage.FORCED))
        assert esc.id == 'esc-5153-1'
        assert esc.level == 1
        assert esc.severity == 'blocking'
        assert esc.category == EscalationCategory.WORKFLOW_SLOT_WEDGED
        assert esc.suggested_action == 'investigate_wedged_workflow'
        assert esc.task_id == TID
        assert esc.agent_role == 'orchestrator'
        assert esc.filing_claimant_run_id is None
        assert len(esc.summary) <= 200

    def test_the_detail_opens_with_the_culprit_line(self) -> None:
        esc = self._escalation(_evicted(cleared_by=EvictionStage.FORCED))
        assert esc.detail.splitlines()[0] == 'Culprit: slot-5153/body at /x/agent.py:30 in invoke'

    def test_the_detail_names_target_stage_modules_and_the_release_path(self) -> None:
        esc = self._escalation(
            _evicted(target=EvictionTarget.HOLD, cleared_by=EvictionStage.SOFT)
        )
        assert "'infra-hold'" in esc.detail
        assert "'soft'" in esc.detail
        assert "['lib', 'orchestrator']" in esc.detail
        assert 're-pends' in esc.detail
        assert 'slot-5153/body:' in esc.detail

    def test_an_l1_filed_before_the_clear_names_no_stage(self) -> None:
        esc = self._escalation(_evicted(target=EvictionTarget.HOLD, cleared_by=None))
        assert 'slot being cleared' in esc.summary
        assert 'None' not in esc.summary
        assert 'filed before the slot was cleared' in esc.detail
        assert "'None'" not in esc.detail
        assert 're-pends' in esc.detail
