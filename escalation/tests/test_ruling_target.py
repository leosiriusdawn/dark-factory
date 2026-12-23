"""Which store task a restart, park or abandon ruled on a record acts on (task 14098).

A progress-stall record is filed under the sentinel ``__progress_stall__<id>``,
which names no task-store task. ``ruling_target`` maps a teardown ruling on it
to the real task carried in ``Escalation.target_task_id``, or to None when the
ruling can reach no task.
"""

from __future__ import annotations

import pytest

from escalation.action_effects import (
    WORKFLOW_ABANDON,
    WORKFLOW_NONE,
    WORKFLOW_PARK,
    WORKFLOW_RESTART,
    WORKFLOW_RESUME,
)
from escalation.models import Escalation, is_sentinel_subject
from escalation.ruling_target import ruled_task_ids, ruling_target

TEARDOWNS = (WORKFLOW_RESTART, WORKFLOW_ABANDON, WORKFLOW_PARK)


def _record(task_id: str, target_task_id: str | None = None) -> Escalation:
    return Escalation(
        id=f'esc-{task_id}-1',
        task_id=task_id,
        agent_role='orchestrator-progress-age',
        severity='blocking',
        category='workflow_progress_stalled',
        summary='no progress',
        level=1,
        target_task_id=target_task_id,
    )


class TestIsSentinelSubject:
    @pytest.mark.parametrize('task_id', ['__progress_stall__4482', '__scheduler__'])
    def test_a_dunder_id_is_a_sentinel(self, task_id):
        assert is_sentinel_subject(task_id) is True

    def test_a_numeric_task_id_is_not(self):
        assert is_sentinel_subject('4482') is False


class TestTargetTaskIdField:
    def test_a_legacy_dict_reads_none(self):
        legacy = _record('__progress_stall__4482').to_dict()
        del legacy['target_task_id']
        assert Escalation.from_dict(legacy).target_task_id is None

    def test_a_target_round_trips(self):
        rec = _record('__progress_stall__4482', target_task_id='4482')
        assert Escalation.from_dict(rec.to_dict()).target_task_id == '4482'


class TestRulingTarget:
    @pytest.mark.parametrize('disposition', TEARDOWNS)
    def test_a_task_subject_record_acts_on_its_own_task(self, disposition):
        assert ruling_target(_record('4482'), disposition) == '4482'

    @pytest.mark.parametrize('disposition', [WORKFLOW_RESTART, WORKFLOW_ABANDON])
    def test_a_targeted_sentinel_record_acts_on_its_target(self, disposition):
        rec = _record('__progress_stall__4482', target_task_id='4482')
        assert ruling_target(rec, disposition) == '4482'

    def test_a_park_on_a_targeted_sentinel_record_acts_on_no_task(self):
        rec = _record('__progress_stall__4482', target_task_id='4482')
        assert ruling_target(rec, WORKFLOW_PARK) is None

    @pytest.mark.parametrize('disposition', TEARDOWNS)
    def test_an_untargeted_sentinel_record_acts_on_no_task(self, disposition):
        assert ruling_target(_record('__progress_stall__4482'), disposition) is None

    @pytest.mark.parametrize('disposition', TEARDOWNS)
    def test_a_sentinel_target_acts_on_no_task(self, disposition):
        rec = _record('__progress_stall__4482', target_task_id='__scheduler__')
        assert ruling_target(rec, disposition) is None

    @pytest.mark.parametrize('disposition', [WORKFLOW_RESUME, WORKFLOW_NONE])
    def test_a_non_teardown_disposition_is_refused(self, disposition):
        with pytest.raises(ValueError, match=disposition):
            ruling_target(_record('4482'), disposition)


def _rec(esc_id: str, task_id: str, *, level: int = 1, target_task_id: str | None = None) -> Escalation:
    return Escalation(
        id=esc_id,
        task_id=task_id,
        agent_role='orchestrator-progress-age',
        severity='blocking',
        category='workflow_progress_stalled',
        summary='no progress',
        level=level,
        target_task_id=target_task_id,
    )


class TestRuledTaskIds:
    """The tasks a teardown ruled on a head acts on: the head's own, then each pending member's."""

    M5787 = _rec('esc-5787-12', '5787')
    M42 = _rec('esc-__progress_stall__42-1', '__progress_stall__42', target_task_id='42')

    def test_a_real_task_l2_with_a_stall_member_acts_on_both(self):
        head = _rec('esc-5787-13', '5787', level=2)
        candidates = [head, self.M5787, self.M42]
        assert ruled_task_ids(WORKFLOW_RESTART, head, candidates) == ['5787', '42']

    def test_the_answer_does_not_depend_on_the_member_the_l2_was_minted_under(self):
        real_head = _rec('esc-5787-13', '5787', level=2)
        stall_head = _rec('esc-__progress_stall__42-2', '__progress_stall__42', level=2)
        from_real = ruled_task_ids(WORKFLOW_RESTART, real_head, [real_head, self.M5787, self.M42])
        from_stall = ruled_task_ids(WORKFLOW_RESTART, stall_head, [stall_head, self.M5787, self.M42])
        assert set(from_stall) == set(from_real) == {'5787', '42'}

    def test_a_real_task_l2_over_real_tasks_acts_on_each(self):
        head = _rec('esc-5787-13', '5787', level=2)
        m6000 = _rec('esc-6000-1', '6000')
        assert ruled_task_ids(WORKFLOW_RESTART, head, [head, self.M5787, m6000]) == ['5787', '6000']

    def test_an_untargeted_stall_member_contributes_nothing(self):
        head = _rec('esc-5787-13', '5787', level=2)
        legacy = _rec('esc-__progress_stall__42-1', '__progress_stall__42')
        assert ruled_task_ids(WORKFLOW_RESTART, head, [head, legacy]) == ['5787']

    def test_a_lone_record_acts_on_its_own_task(self):
        head = _rec('esc-5787-12', '5787')
        assert ruled_task_ids(WORKFLOW_RESTART, head, [head]) == ['5787']
