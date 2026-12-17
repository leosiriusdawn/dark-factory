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
from escalation.ruling_target import ruling_target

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
