"""A premise an architect refuted is written back to the task text (task 4560).

Dispatch chains over ``_amendment_delivery_scene.AmendmentScene``: each
dispatch is a fresh workflow over one real worktree, and only the agent
subprocess is faked. So the text one dispatch writes back is the text the next
dispatch reads, and the prompt a later architect got is the one asserted.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _amendment_delivery_scene import (
    PLAN_FILE,
    TITLE,
    UNRELATED_FILE,
    AmendmentScene,
    add_step,
    amend_stored,
    confirm,
    create_plan,
    record_correction,
    retitle_stored,
)
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.artifacts import PLAN_TASK_TEXT_FP_KEY, Plan
from orchestrator.event_store import EventType
from orchestrator.premise_correction import PREMISE_CORRECTION_METADATA_KEY
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_SKIP = 'revalidation_skipped_no_overlap'

_ORIGINAL = 'Extend the greet_loudly helper so it greets by name.'
_CONCURRENT = 'Extend greet so it greets by name and title.'
_AMENDED = 'Extend the greet_loudly helper so it greets by name, politely.'
_PREMISE = 'greeter/greet.py defines a greet_loudly helper'
_EVIDENCE = 'git grep greet_loudly finds nothing on main'
_CORRECTION = 'Only greet exists; the remedy extends greet itself'
_NEW_TITLE = 'Greet the caller by name through greet'
_HUMAN_TITLE = 'Greet the caller, as a human retitled it'

_AUTHORING = [create_plan(), add_step('step-1', 'test'), add_step('step-2', 'impl')]
_CORRECTING = [
    *_AUTHORING,
    record_correction(_PREMISE, _EVIDENCE, _CORRECTION, corrected_task_title=_NEW_TITLE),
    confirm(),
]


async def _corrected(tmp_path: Path) -> AmendmentScene:
    """Half one: a dispatch at ``_ORIGINAL`` whose architect refutes one premise."""
    scene = AmendmentScene(tmp_path)
    planned = await scene.dispatch(_ORIGINAL, architect=_CORRECTING)
    assert planned.outcome is WorkflowOutcome.PLANNED
    return scene


async def test_the_correction_is_prepended_to_the_stored_text_and_retitles_it(
    tmp_path: Path,
) -> None:
    scene = await _corrected(tmp_path)

    stored = scene.stored_description()
    assert stored.endswith(_ORIGINAL)
    block = stored[:-len(_ORIGINAL)]
    for text in (_PREMISE, _EVIDENCE, _CORRECTION):
        assert text in block
    assert scene.stored_title() == _NEW_TITLE
    record = scene.metadata()[PREMISE_CORRECTION_METADATA_KEY]
    assert [entry['premise'] for entry in record['corrections']] == [_PREMISE]
    assert record['title_before'] == TITLE
    [call] = scene.amend_task_text_calls()
    assert call['expected_text_fp'] == task_text_fingerprint(_ORIGINAL, None)
    corrected_fp = task_text_fingerprint(stored, None)
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == corrected_fp
    assert scene.metadata()['plan_text_fp'] == corrected_fp


async def test_an_architect_that_records_no_correction_leaves_the_text_alone(
    tmp_path: Path,
) -> None:
    scene = AmendmentScene(tmp_path)

    planned = await scene.dispatch(_ORIGINAL, architect=[*_AUTHORING, confirm()])

    assert planned.outcome is WorkflowOutcome.PLANNED
    assert scene.amend_task_text_calls() == []
    assert scene.stored_description() == _ORIGINAL
    assert scene.stored_title() == TITLE


async def test_a_concurrent_edit_wins_and_planning_still_completes(tmp_path: Path) -> None:
    scene = AmendmentScene(tmp_path)

    planned = await scene.dispatch(_ORIGINAL, architect=[amend_stored(_CONCURRENT), *_CORRECTING])

    assert planned.outcome is WorkflowOutcome.PLANNED
    assert scene.stored_description() == _CONCURRENT
    assert scene.stored_title() == TITLE
    assert PREMISE_CORRECTION_METADATA_KEY not in scene.metadata()
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == task_text_fingerprint(_ORIGINAL, None)


async def test_a_concurrent_retitle_wins_and_the_correction_still_lands(tmp_path: Path) -> None:
    scene = AmendmentScene(tmp_path)

    planned = await scene.dispatch(
        _ORIGINAL, architect=[retitle_stored(_HUMAN_TITLE), *_CORRECTING],
    )

    assert planned.outcome is WorkflowOutcome.PLANNED
    assert scene.stored_title() == _HUMAN_TITLE
    stored = scene.stored_description()
    assert stored.endswith(_ORIGINAL)
    assert _PREMISE in stored[:-len(_ORIGINAL)]
    assert 'title_before' not in scene.metadata()[PREMISE_CORRECTION_METADATA_KEY]


async def test_the_next_dispatch_at_the_corrected_text_is_not_re_planned(tmp_path: Path) -> None:
    scene = await _corrected(tmp_path)
    scene.advance_main({UNRELATED_FILE: 'main moved on\n'})

    again = await scene.dispatch(scene.stored_description())

    assert again.outcome is WorkflowOutcome.PLANNED
    assert again.prompts == []
    assert scene.events(EventType.plan_text_drift) == []
    assert len(scene.events(EventType.phase_skipped, reason=_SKIP)) == 1


async def test_a_later_architect_is_briefed_with_the_correction_and_does_not_reapply_it(
    tmp_path: Path,
) -> None:
    scene = await _corrected(tmp_path)
    corrected = scene.stored_description()
    scene.advance_main({PLAN_FILE: 'def greet(name):\n    return f"hello {name}"\n'})

    later = await scene.dispatch(corrected, architect=[
        record_correction(_PREMISE, _EVIDENCE, _CORRECTION, corrected_task_title=_NEW_TITLE),
        confirm(),
    ])

    assert later.outcome is WorkflowOutcome.PLANNED
    [prompt] = later.prompts
    assert corrected != _ORIGINAL and corrected in prompt
    assert len(scene.amend_task_text_calls()) == 1
    assert scene.stored_description() == corrected


async def test_an_unconfirmed_pass_keeps_the_text_drift_it_did_not_plan_against(
    tmp_path: Path,
) -> None:
    scene = AmendmentScene(tmp_path)
    planned = await scene.dispatch(_ORIGINAL, architect=[*_AUTHORING, confirm()])
    assert planned.outcome is WorkflowOutcome.PLANNED
    original_fp = task_text_fingerprint(_ORIGINAL, None)

    unconfirmed = await scene.dispatch(
        _AMENDED, architect=[record_correction(_PREMISE, _EVIDENCE, _CORRECTION)],
    )

    assert unconfirmed.outcome is WorkflowOutcome.PLANNED
    stored = scene.stored_description()
    assert stored.endswith(_AMENDED)
    assert _PREMISE in stored[:-len(_AMENDED)]
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == original_fp
    assert scene.metadata()['plan_text_fp'] == original_fp

    drifts_before = scene.count(EventType.plan_text_drift)
    confirming = await scene.dispatch(stored, architect=[confirm()])

    assert confirming.outcome is WorkflowOutcome.PLANNED
    assert len(confirming.prompts) == 1
    assert scene.count(EventType.plan_text_drift) == drifts_before + 1
    assert scene.events(EventType.phase_skipped, reason=_SKIP) == []
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == task_text_fingerprint(stored, None)


async def test_an_unconfirmed_pass_re_mints_only_the_text_fingerprint_it_was_current_against(
    tmp_path: Path,
) -> None:
    scene = AmendmentScene(tmp_path)
    planned = await scene.dispatch(_ORIGINAL, architect=[*_AUTHORING, confirm()])
    assert planned.outcome is WorkflowOutcome.PLANNED
    base = Plan.from_json(scene.plan()).lifecycle.base_commit
    scene.advance_main({PLAN_FILE: 'def greet(name):\n    return f"hello {name}"\n'})
    scene.rebase_onto_main()

    unconfirmed = await scene.dispatch(
        _ORIGINAL, architect=[record_correction(_PREMISE, _EVIDENCE, _CORRECTION)],
    )

    assert unconfirmed.outcome is WorkflowOutcome.PLANNED
    corrected_fp = task_text_fingerprint(scene.stored_description(), None)
    assert scene.plan()[PLAN_TASK_TEXT_FP_KEY] == corrected_fp
    assert scene.metadata()['plan_text_fp'] == corrected_fp
    assert Plan.from_json(scene.plan()).lifecycle.base_commit == base

    confirming = await scene.dispatch(scene.stored_description(), architect=[confirm()])

    assert confirming.outcome is WorkflowOutcome.PLANNED
    assert len(confirming.prompts) == 1
    assert scene.events(EventType.plan_text_drift) == []
    assert scene.events(EventType.phase_skipped, reason=_SKIP) == []
