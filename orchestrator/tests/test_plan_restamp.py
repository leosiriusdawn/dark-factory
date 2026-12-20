"""The per-iteration re-stamp after an agent may have edited plan.json (PRD S9 D3, rows 5c and 5d).

``restamp_after_agent_edit`` re-stamps the plan the implementer left. A plan
whose lifecycle a raw edit stripped gets the lifecycle captured before the
iteration put back, onto the post-iteration steps and body; a plan a raw
edit left unconfirmed is left alone for the architect; anything not
confirmable is never stamped.

Plans are built through the real plan-tools functions on a real TaskArtifacts;
a "raw edit" is a direct rewrite of plan.json, as a model editing the file
itself would leave it.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _plan_model_helpers import read_model

from orchestrator.artifacts import Plan, PlanConfirmation, PlanState, TaskArtifacts
from orchestrator.mcp.plan_tools import _add_plan_step, _confirm_plan, _create_plan, _mark_step_done
from orchestrator.plan_restamp import PlanRestamp, restamp_after_agent_edit

_TASK_ID = '9175'
_AUTHORED_FP = 'fp-authored'
_AUTHORED_BASE = 'base-authored'
_PLANNING_SESSION = 'planning-session'
_IMPLEMENTER_SESSION = 'implementer-session'


def _ok(envelope: dict[str, Any]) -> None:
    assert envelope.get('status') == 'ok', envelope


@pytest.fixture
def artifacts(tmp_path: Path) -> TaskArtifacts:
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    artifacts = TaskArtifacts(worktree)
    artifacts.init(_TASK_ID, 'T', 'd', base_commit='dispatchbase')
    return artifacts


def _build_partial(artifacts: TaskArtifacts) -> None:
    _ok(_create_plan(artifacts, _TASK_ID, 'T', 'analysis', ['mod_a/x.py']))
    _ok(_add_plan_step(artifacts, 'step-1', 'test', 'step-1 work'))
    _ok(_add_plan_step(artifacts, 'step-2', 'impl', 'step-2 work'))


@pytest.fixture
def pre(artifacts: TaskArtifacts) -> Plan:
    """A STAMPED plan the architect confirmed, carrying a fingerprint and a base."""
    _build_partial(artifacts)
    _ok(_confirm_plan(artifacts))
    artifacts.stamp_plan_provenance(
        _PLANNING_SESSION, task_text_fp=_AUTHORED_FP, base_commit=_AUTHORED_BASE,
    )
    plan = read_model(artifacts)
    assert plan.state is PlanState.STAMPED
    assert plan.lifecycle.confirmation is PlanConfirmation.ARCHITECT
    return plan


def _plan_path(artifacts: TaskArtifacts) -> Path:
    return artifacts.artifact_path('plan.json')


def _raw_rewrite(artifacts: TaskArtifacts, *, drop: set[str], **changes: Any) -> None:
    """Rewrite plan.json directly, without *drop*'s keys and with *changes* applied."""
    document = json.loads(_plan_path(artifacts).read_text())
    document = {key: value for key, value in document.items() if key not in drop}
    document.update(changes)
    _plan_path(artifacts).write_text(json.dumps(document, indent=2))


def _strip_lifecycle(artifacts: TaskArtifacts, pre: Plan, **changes: Any) -> None:
    _raw_rewrite(artifacts, drop=set(pre.lifecycle.markers_present()), **changes)


def _restamp(artifacts: TaskArtifacts, pre: Plan | None) -> PlanRestamp:
    return restamp_after_agent_edit(artifacts, pre, session_id=_IMPLEMENTER_SESSION)


@pytest.mark.medium  # _mark_step_done probes the branch with git
def test_a_plan_tools_edit_keeps_the_lifecycle_and_is_restamped(artifacts: TaskArtifacts, pre: Plan):
    _ok(_mark_step_done(artifacts, 'step-1', 'a' * 40))

    assert _restamp(artifacts, pre) is PlanRestamp.STAMPED

    plan = read_model(artifacts)
    assert plan.state is PlanState.STAMPED
    assert plan.lifecycle.session_id == _IMPLEMENTER_SESSION
    assert (plan.lifecycle.task_text_fp, plan.lifecycle.base_commit) == (_AUTHORED_FP, _AUTHORED_BASE)
    assert plan.steps[0]['status'] == 'done'


def test_a_raw_edit_that_strips_the_lifecycle_gets_pre_s_lifecycle_back(artifacts: TaskArtifacts, pre: Plan):
    _strip_lifecycle(artifacts, pre, notes='kept by the implementer')
    assert read_model(artifacts).lifecycle.markers_present() == ()

    assert _restamp(artifacts, pre) is PlanRestamp.RESTORED

    plan = read_model(artifacts)
    assert plan.state is PlanState.STAMPED
    assert plan.lifecycle.session_id == _IMPLEMENTER_SESSION
    restored = (
        plan.lifecycle.confirmed_at, plan.lifecycle.confirmed_by,
        plan.lifecycle.task_text_fp, plan.lifecycle.base_commit,
    )
    assert restored == (
        pre.lifecycle.confirmed_at, pre.lifecycle.confirmed_by, _AUTHORED_FP, _AUTHORED_BASE,
    )
    assert plan.body['notes'] == 'kept by the implementer'


def test_a_restore_keeps_the_post_iteration_steps_never_pre_s(artifacts: TaskArtifacts, pre: Plan):
    steps = [dict(step) for step in pre.to_json()['steps']]
    steps[0]['status'] = 'done'
    _strip_lifecycle(artifacts, pre, steps=steps)

    assert _restamp(artifacts, pre) is PlanRestamp.RESTORED

    plan = read_model(artifacts)
    assert plan.steps[0]['status'] == 'done'
    assert pre.steps[0]['status'] == 'pending'


def test_a_post_whose_only_lifecycle_key_is_the_schema_version_counts_as_stripped(
    artifacts: TaskArtifacts, pre: Plan,
):
    _raw_rewrite(artifacts, drop=set(pre.lifecycle.markers_present()) - {'_schema_version'})
    assert read_model(artifacts).lifecycle.markers_present() == ('_schema_version',)

    assert _restamp(artifacts, pre) is PlanRestamp.RESTORED

    assert read_model(artifacts).state is PlanState.STAMPED


def test_a_raw_edit_that_drops_only_the_confirmation_is_left_unconfirmed(artifacts: TaskArtifacts, pre: Plan):
    _raw_rewrite(artifacts, drop={'_finalized_at'})
    before = _plan_path(artifacts).read_bytes()

    assert _restamp(artifacts, pre) is PlanRestamp.UNCONFIRMED

    assert _plan_path(artifacts).read_bytes() == before
    assert read_model(artifacts).state is PlanState.PARTIAL


def _no_plan(artifacts: TaskArtifacts, pre: Plan) -> Plan | None:
    _plan_path(artifacts).unlink()
    return pre


def _shell_post(artifacts: TaskArtifacts, pre: Plan) -> Plan | None:
    _ok(_create_plan(artifacts, _TASK_ID, 'T', 'analysis', ['mod_a/x.py']))
    return pre


def _stripped_over_a_partial_pre(artifacts: TaskArtifacts, pre: Plan) -> Plan | None:
    _ok(_create_plan(artifacts, _TASK_ID, 'T', 'analysis', ['mod_a/x.py']))
    _ok(_add_plan_step(artifacts, 'step-1', 'test', 'step-1 work'))
    partial = read_model(artifacts)
    assert partial.state is PlanState.PARTIAL
    _strip_lifecycle(artifacts, partial)
    return partial


def _stripped_with_no_pre(artifacts: TaskArtifacts, pre: Plan) -> Plan | None:
    _strip_lifecycle(artifacts, pre)
    return None


@pytest.mark.parametrize('arrange', [
    pytest.param(_no_plan, id='absent'),
    pytest.param(_shell_post, id='shell_post'),
    pytest.param(_stripped_over_a_partial_pre, id='stripped_over_a_partial_pre'),
    pytest.param(_stripped_with_no_pre, id='no_pre'),
])
def test_a_plan_that_is_not_confirmable_is_never_stamped(artifacts: TaskArtifacts, pre: Plan, arrange):
    captured = arrange(artifacts, pre)
    path = _plan_path(artifacts)
    before = path.read_bytes() if path.exists() else None

    assert _restamp(artifacts, captured) is PlanRestamp.NOT_STAMPED

    assert (path.read_bytes() if path.exists() else None) == before
