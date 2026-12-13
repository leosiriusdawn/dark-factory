"""Task-text re-checks after planning: at merge submission and on a crash-recovered plan (task 7119).

``plans/task-amendment-delivery-prd.md`` gap (a): an amendment landing while a
task runs reached the merge unseen. Gap (b): a crash-recovered plan was
adopted verbatim, whatever the task text had become. Both are closed by
routing the run into 4031's revalidation, never by stamping today's text.

Every row runs over the ``_amendment_delivery_scene.AmendmentScene`` rig: one
real worktree, a real EventStore, the real plan tools, and a live ``get_task``
over the stored task text. Only the agent subprocess and the merge queue are
stand-ins.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _amendment_delivery_scene import (
    PLAN_FILE,
    AmendmentScene,
    MergeEntry,
    Step,
    confirm,
)
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.artifacts import PLAN_TASK_TEXT_FP_KEY
from orchestrator.event_store import EventType
from orchestrator.requeue_cause import RequeueCause
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_ORIGINAL = 'Greet the caller by name.\nKeep the reply under foo words.'
_AMENDED = 'Greet the caller by name and title.\nKeep the reply under foo words.'
_REFLOWED = 'Greet the caller   by name.  Keep the\nreply under foo words.'

_FP_ORIGINAL = task_text_fingerprint(_ORIGINAL, None)
_FP_AMENDED = task_text_fingerprint(_AMENDED, None)
_MERGE_SITE = 'merge_submission'


async def _planned_with_work(tmp_path: Path) -> AmendmentScene:
    """A plan authored and confirmed at ``_ORIGINAL``, its one step done at a real branch commit."""
    scene = AmendmentScene(tmp_path)
    work = scene.commit({PLAN_FILE: 'def greet(name):\n    return f"Hello, {name}"\n'}, 'step-1: greet by name')
    await scene.seed_plan(_ORIGINAL, [Step('step-1', 'impl', work)])
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_ORIGINAL
    return scene


def _assert_reached_the_queue(entry: MergeEntry) -> None:
    assert entry.enqueued is not None, entry
    assert entry.put_calls == 1


def _assert_requeued(entry: MergeEntry, cause: RequeueCause) -> None:
    assert entry.outcome is WorkflowOutcome.REQUEUED, entry
    assert entry.requeue_cause is cause
    assert entry.enqueued is None
    assert entry.put_calls == 0
    assert entry.statuses == ['pending']


async def test_amended_mid_run_requeues_without_minting(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)

    entry = await scene.merge(_ORIGINAL, stored=(_AMENDED, None))

    _assert_requeued(entry, RequeueCause.TASK_TEXT_AMENDED)
    assert scene.events(EventType.plan_text_drift) == [{
        'site': _MERGE_SITE,
        'drift': 'amended',
        'plan_text_fp': _FP_ORIGINAL,
        'task_text_fp': _FP_AMENDED,
        'plan_session_id': scene.plan()['_session_id'],
    }]
    assert scene.event_phases(EventType.plan_text_drift) == ['merge']
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_ORIGINAL


async def test_requeued_amendment_revalidates_then_merges(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)
    requeued = await scene.merge(_ORIGINAL, stored=(_AMENDED, None))
    assert requeued.outcome is WorkflowOutcome.REQUEUED

    redispatch = await scene.dispatch(_AMENDED, architect=[confirm()])

    assert redispatch.outcome is WorkflowOutcome.PLANNED
    assert len(redispatch.prompts) == 1
    assert _AMENDED in redispatch.prompts[0]
    assert scene.count(EventType.plan_text_drift, site='revalidation', drift='amended') == 1
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_AMENDED

    _assert_reached_the_queue(await scene.merge(_AMENDED))
    assert scene.count(EventType.plan_text_drift, site=_MERGE_SITE) == 1


async def test_whitespace_reflow_mid_run_reaches_the_queue(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)

    _assert_reached_the_queue(await scene.merge(_ORIGINAL, stored=(_REFLOWED, None)))
    assert scene.events(EventType.plan_text_drift) == []


async def test_unstamped_plan_requeues_as_unstamped(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)
    scene.strip_fingerprint()

    entry = await scene.merge(_ORIGINAL)

    _assert_requeued(entry, RequeueCause.TASK_TEXT_AMENDED)
    assert scene.count(EventType.plan_text_drift, site=_MERGE_SITE, drift='unstamped', plan_text_fp=None) == 1


async def test_unreadable_live_task_requeues_without_a_drift_event(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)

    entry = await scene.merge(_ORIGINAL, live_unreadable=True)

    _assert_requeued(entry, RequeueCause.TASK_TEXT_UNREADABLE)
    assert scene.events(EventType.plan_text_drift) == []


@pytest.mark.parametrize(
    'flag',
    [
        pytest.param('plan_text_merge_gate_enabled', id='merge-gate-off'),
        pytest.param('plan_text_fp_gate_enabled', id='revalidation-gate-off'),
    ],
)
async def test_gate_off_merges_despite_an_amendment(tmp_path: Path, flag: str):
    scene = await _planned_with_work(tmp_path)
    setattr(scene.config, flag, False)

    _assert_reached_the_queue(await scene.merge(_ORIGINAL, stored=(_AMENDED, None)))
    assert scene.count(EventType.plan_text_drift, site=_MERGE_SITE) == 0


async def test_unamended_text_reaches_the_queue(tmp_path: Path):
    scene = await _planned_with_work(tmp_path)

    _assert_reached_the_queue(await scene.merge(_ORIGINAL))
    assert scene.events(EventType.plan_text_drift) == []


async def _recovered_with_a_done_step(tmp_path: Path) -> tuple[AmendmentScene, str]:
    """A plan authored at ``_ORIGINAL`` with step-1 done at a real branch commit and step-2 pending."""
    scene = AmendmentScene(tmp_path)
    work = scene.commit({PLAN_FILE: 'def greet(name):\n    assert name\n    return name\n'}, 'step-1: test the greeting')
    await scene.seed_plan(_ORIGINAL, [Step('step-1', 'test', work), Step('step-2', 'impl')])
    return scene, work


def _done_commit(scene: AmendmentScene, step_id: str) -> str | None:
    step = next(step for step in scene.plan()['steps'] if step['id'] == step_id)
    return step['commit'] if step.get('status') == 'done' else None


async def test_unamended_recovered_plan_is_adopted(tmp_path: Path):
    scene, work = await _recovered_with_a_done_step(tmp_path)

    recovered = await scene.recover(_ORIGINAL)

    assert recovered.outcome is WorkflowOutcome.PLANNED
    assert recovered.prompts == []
    assert scene.events(EventType.plan_text_drift) == []
    assert _done_commit(scene, 'step-1') == work
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_ORIGINAL


async def test_amended_recovered_plan_is_revalidated(tmp_path: Path):
    scene, work = await _recovered_with_a_done_step(tmp_path)
    authoring_session = scene.plan()['_session_id']

    recovered = await scene.recover(_AMENDED, architect=[confirm()])

    assert recovered.outcome is WorkflowOutcome.PLANNED
    assert len(recovered.prompts) == 1
    assert _AMENDED in recovered.prompts[0]
    assert 'step-1' in recovered.prompts[0]
    assert scene.events(EventType.plan_text_drift, site='recovered_plan') == [{
        'site': 'recovered_plan',
        'drift': 'amended',
        'plan_text_fp': _FP_ORIGINAL,
        'task_text_fp': _FP_AMENDED,
        'plan_session_id': authoring_session,
    }]
    assert scene.event_phases(EventType.plan_text_drift, site='recovered_plan') == ['plan']
    assert scene.count(EventType.plan_text_drift, site='revalidation', drift='amended') == 1
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_AMENDED
    assert _done_commit(scene, 'step-1') == work


async def test_unstamped_recovered_plan_is_revalidated(tmp_path: Path):
    scene, _ = await _recovered_with_a_done_step(tmp_path)
    scene.strip_fingerprint()

    recovered = await scene.recover(_ORIGINAL, architect=[confirm()])

    assert recovered.outcome is WorkflowOutcome.PLANNED
    assert len(recovered.prompts) == 1
    assert scene.count(EventType.plan_text_drift, site='recovered_plan', drift='unstamped', plan_text_fp=None) == 1


async def test_gate_off_adopts_an_amended_recovered_plan_without_minting(tmp_path: Path):
    scene, work = await _recovered_with_a_done_step(tmp_path)
    scene.config.plan_text_fp_gate_enabled = False

    recovered = await scene.recover(_AMENDED)

    assert recovered.outcome is WorkflowOutcome.PLANNED
    assert recovered.prompts == []
    assert scene.events(EventType.plan_text_drift) == []
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_ORIGINAL
    assert _done_commit(scene, 'step-1') == work


async def test_eval_mode_adopts_an_amended_provided_plan(tmp_path: Path):
    scene, _ = await _recovered_with_a_done_step(tmp_path)

    recovered = await scene.recover(_AMENDED, eval_mode=True)

    assert recovered.outcome is WorkflowOutcome.PLANNED
    assert recovered.prompts == []
    assert scene.events(EventType.plan_text_drift) == []
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == _FP_ORIGINAL
