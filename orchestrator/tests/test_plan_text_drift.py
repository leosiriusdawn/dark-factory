"""Unit tests for orchestrator.plan_text_drift: comparing a plan's task-text stamp with a task's text (tasks 4031, 7119)."""

from __future__ import annotations

import dataclasses

import pytest
from shared.task_text_fingerprint import TaskTextDrift, task_text_fingerprint

from orchestrator.artifacts import PLAN_TASK_TEXT_FP_KEY, Plan
from orchestrator.plan_text_drift import (
    PlanTextDriftFinding,
    PlanTextDriftSite,
    find_plan_text_drift,
)
from orchestrator.workflow_types import WorkflowState

_DESCRIPTION = 'Re-check the task text at merge submission.'
_DETAILS = 'Compare the live text with the plan stamp.'
_STAMP = task_text_fingerprint(_DESCRIPTION, _DETAILS)


def _task(description: str = _DESCRIPTION, details: str = _DETAILS) -> dict:
    return {'id': 7119, 'description': description, 'details': details}


def _plan(**lifecycle: object) -> Plan:
    return Plan.from_json({'task_id': '7119', 'steps': [], **lifecycle})


def _stamped_plan(stamp: object = _STAMP, **lifecycle: object) -> Plan:
    return _plan(**{PLAN_TASK_TEXT_FP_KEY: stamp}, **lifecycle)


@pytest.mark.parametrize('site', list(PlanTextDriftSite))
def test_current_text_is_no_finding(site):
    assert find_plan_text_drift(_stamped_plan(), _task(), site=site) is None


def test_whitespace_reflow_is_no_finding():
    reflowed = _task(description='  Re-check the task text\n\tat merge   submission.  ')
    assert find_plan_text_drift(_stamped_plan(), reflowed, site=PlanTextDriftSite.REVALIDATION) is None


def test_amended_description_is_an_amended_finding():
    task = _task(description='Re-check the task text at merge submission, and on recovery.')
    finding = find_plan_text_drift(
        _stamped_plan(_session_id='7119-abc'), task, site=PlanTextDriftSite.MERGE_SUBMISSION,
    )
    assert finding == PlanTextDriftFinding(
        site=PlanTextDriftSite.MERGE_SUBMISSION,
        drift=TaskTextDrift.AMENDED,
        plan_text_fp=_STAMP,
        task_text_fp=task_text_fingerprint(task['description'], task['details']),
        plan_session_id='7119-abc',
    )


def test_absent_session_id_reads_as_empty():
    finding = find_plan_text_drift(_stamped_plan(), _task(description='amended'), site=PlanTextDriftSite.REVALIDATION)
    assert finding is not None
    assert finding.plan_session_id == ''


def test_amended_details_alone_is_detected():
    task = _task(details='Compare the live text with the plan stamp, then requeue.')
    finding = find_plan_text_drift(_stamped_plan(), task, site=PlanTextDriftSite.RECOVERED_PLAN)
    assert finding is not None
    assert finding.drift is TaskTextDrift.AMENDED
    assert finding.task_text_fp == task_text_fingerprint(_DESCRIPTION, task['details'])


@pytest.mark.parametrize(
    'plan',
    [
        pytest.param(_plan(), id='missing'),
        pytest.param(_stamped_plan(''), id='empty-string'),
        pytest.param(_stamped_plan(123), id='non-str'),
    ],
)
def test_unstamped_plan_is_an_unstamped_finding(plan):
    finding = find_plan_text_drift(plan, _task(), site=PlanTextDriftSite.RECOVERED_PLAN)
    assert finding is not None
    assert finding.drift is TaskTextDrift.UNSTAMPED
    assert finding.plan_text_fp is None
    assert finding.task_text_fp == _STAMP


def test_event_data_is_the_plain_emitted_shape():
    task = _task(description='amended')
    finding = find_plan_text_drift(
        _stamped_plan(_session_id='7119-abc'), task, site=PlanTextDriftSite.MERGE_SUBMISSION,
    )
    assert finding is not None
    assert finding.event_data() == {
        'site': 'merge_submission',
        'drift': 'amended',
        'plan_text_fp': _STAMP,
        'task_text_fp': task_text_fingerprint('amended', _DETAILS),
        'plan_session_id': '7119-abc',
    }


@pytest.mark.parametrize(
    ('site', 'phase'),
    [
        (PlanTextDriftSite.REVALIDATION, WorkflowState.PLAN.value),
        (PlanTextDriftSite.RECOVERED_PLAN, WorkflowState.PLAN.value),
        (PlanTextDriftSite.MERGE_SUBMISSION, WorkflowState.MERGE.value),
    ],
)
def test_each_site_files_its_event_under_a_workflow_phase(site, phase):
    assert site.phase == phase


def test_site_values_are_the_event_vocabulary():
    assert [site.value for site in PlanTextDriftSite] == ['revalidation', 'recovered_plan', 'merge_submission']


def test_finding_is_frozen():
    finding = find_plan_text_drift(_plan(), _task(), site=PlanTextDriftSite.REVALIDATION)
    assert finding is not None
    pytest.raises(dataclasses.FrozenInstanceError, setattr, finding, 'drift', TaskTextDrift.CURRENT)
