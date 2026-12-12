"""The premise-correction record and the task-text amendment it composes (task 4560).

Only the public API of ``orchestrator.premise_correction`` is driven here: the
value an architect records, the plan-entry upsert, and the amendment the
workflow writes back to the task.
"""
from __future__ import annotations

import dataclasses

import pytest
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.premise_correction import (
    PREMISE_CORRECTION_METADATA_KEY,
    PREMISE_CORRECTIONS_PLAN_KEY,
    InvalidPremiseCorrection,
    PremiseCorrection,
    TaskTextAmendment,
    amendment_for,
    corrections_in,
    with_correction,
)

_AT = '2026-12-02T06:00:00+00:00'
_LATER = '2026-12-03T06:00:00+00:00'
_SESSION = '4560-abcd1234'
_ORIGINAL = 'Wire the live_workflow_contradiction detector into the steward.'
_DETAILS = 'See incident 3935.'
_TITLE = 'Extend the live_workflow_contradiction detector'


def _correction(n: int = 1, **overrides) -> PremiseCorrection:
    fields = {
        'premise': f'premise {n}: live_workflow_contradiction exists',
        'evidence': f'evidence {n}: git grep finds no such symbol on any ref',
        'correction': f'correction {n}: the remedy is a new check in steward.py',
    }
    fields.update(overrides)
    return PremiseCorrection(**fields)


def _plan(*corrections: PremiseCorrection) -> dict:
    return {
        'title': 'plan title',
        'steps': [],
        PREMISE_CORRECTIONS_PLAN_KEY: [c.to_dict() for c in corrections],
    }


def _task(description: str | None = _ORIGINAL, title: str = _TITLE, metadata: dict | None = None) -> dict:
    return {
        'id': '4560',
        'title': title,
        'description': description,
        'details': _DETAILS,
        'metadata': {} if metadata is None else metadata,
    }


def _amendment(task: dict, plan: dict, *, at: str = _AT, session_id: str = _SESSION) -> TaskTextAmendment:
    amendment = amendment_for(task, plan, at=at, session_id=session_id)
    assert amendment is not None
    return amendment


def _applied(task: dict, amendment: TaskTextAmendment) -> dict:
    """The task as the store holds it once ``amendment`` was written (metadata merged)."""
    return {
        **task,
        'description': amendment.description,
        'title': amendment.title if amendment.title is not None else task['title'],
        'metadata': {**task['metadata'], **amendment.metadata},
    }


# --- (1) the value ----------------------------------------------------------

def test_a_correction_is_frozen():
    correction = _correction()
    pytest.raises(dataclasses.FrozenInstanceError, setattr, correction, 'premise', 'other')


@pytest.mark.parametrize('field', ['premise', 'evidence', 'correction'])
@pytest.mark.parametrize('bad', ['', '   ', None, 7])
def test_a_blank_or_non_str_required_field_is_refused_naming_the_field(field, bad):
    with pytest.raises(InvalidPremiseCorrection) as excinfo:
        _correction(**{field: bad})
    assert excinfo.value.field == field
    assert repr(bad) in str(excinfo.value)


def test_a_blank_corrected_title_is_accepted():
    assert _correction(corrected_task_title='').corrected_task_title == ''


def test_a_non_str_corrected_title_is_refused():
    with pytest.raises(InvalidPremiseCorrection) as excinfo:
        _correction(corrected_task_title=None)
    assert excinfo.value.field == 'corrected_task_title'


def test_from_mapping_refuses_a_non_mapping():
    with pytest.raises(InvalidPremiseCorrection):
        PremiseCorrection.from_mapping(['premise', 'evidence', 'correction'])


def test_to_dict_round_trips_through_from_mapping():
    correction = _correction(corrected_task_title='A truthful title')
    assert PremiseCorrection.from_mapping(correction.to_dict()) == correction


# --- (2) reading the plan ---------------------------------------------------

def test_corrections_in_returns_the_plan_entries_in_order():
    first, second = _correction(1), _correction(2)
    assert corrections_in(_plan(first, second)) == (first, second)


def test_corrections_in_skips_a_malformed_entry_beside_a_valid_one():
    valid = _correction()
    plan = {PREMISE_CORRECTIONS_PLAN_KEY: [
        'not a dict', {**valid.to_dict(), 'premise': '  '}, valid.to_dict(),
    ]}
    assert corrections_in(plan) == (valid,)


@pytest.mark.parametrize('plan', [{}, {PREMISE_CORRECTIONS_PLAN_KEY: 'text'}, {PREMISE_CORRECTIONS_PLAN_KEY: None}])
def test_corrections_in_is_empty_without_a_list(plan):
    assert corrections_in(plan) == ()


# --- (3) the plan-entry upsert ----------------------------------------------

def test_with_correction_appends_a_new_entry():
    first, second = _correction(1), _correction(2)
    assert with_correction([first.to_dict()], second) == [first.to_dict(), second.to_dict()]


def test_with_correction_replaces_the_same_key_and_the_new_title_wins():
    original = _correction(corrected_task_title='')
    retitled = _correction(corrected_task_title='Add a contradiction check to the steward')
    assert with_correction([original.to_dict()], retitled) == [retitled.to_dict()]


@pytest.mark.parametrize('entries', [None, 'text', {'premise': 'x'}])
def test_with_correction_treats_non_list_entries_as_empty(entries):
    correction = _correction()
    assert with_correction(entries, correction) == [correction.to_dict()]


# --- (4) composing the amendment ---------------------------------------------

def test_no_recorded_correction_means_no_amendment():
    assert amendment_for(_task(), {'steps': []}, at=_AT, session_id=_SESSION) is None
    assert amendment_for(_task(), _plan(), at=_AT, session_id=_SESSION) is None


def test_one_correction_is_prepended_above_the_original_description():
    correction = _correction()
    amendment = _amendment(_task(), _plan(correction))
    assert isinstance(amendment, TaskTextAmendment)
    block, original = amendment.description[:-len(_ORIGINAL)], amendment.description[-len(_ORIGINAL):]
    assert original == _ORIGINAL
    for text in (correction.premise, correction.evidence, correction.correction, '4560', _AT):
        assert text in block
    assert amendment.title is None


def test_the_cas_token_is_the_fingerprint_of_the_text_the_architect_read():
    amendment = _amendment(_task(), _plan(_correction()))
    assert amendment.expected_text_fp == task_text_fingerprint(_ORIGINAL, _DETAILS)


def test_the_metadata_records_each_applied_correction():
    correction = _correction()
    amendment = _amendment(_task(), _plan(correction))
    assert amendment.metadata == {
        PREMISE_CORRECTION_METADATA_KEY: {
            'corrections': [{
                'premise': correction.premise,
                'evidence': correction.evidence,
                'correction': correction.correction,
                'corrected_task_title': '',
                'applied_at': _AT,
                'plan_session_id': _SESSION,
            }],
        },
    }


# --- (5) idempotency ----------------------------------------------------------

def test_an_already_recorded_correction_is_not_applied_again():
    plan = _plan(_correction())
    task = _task()
    amended = _applied(task, _amendment(task, plan))
    assert amendment_for(amended, plan, at=_LATER, session_id='4560-later') is None


def test_a_second_correction_is_prepended_alone_above_the_amended_text():
    first, second = _correction(1), _correction(2)
    task = _task()
    once = _amendment(task, _plan(first))
    amended = _applied(task, once)
    twice = _amendment(amended, _plan(first, second), at=_LATER, session_id='4560-later')
    assert twice is not None
    assert twice.description.endswith(once.description)
    new_block = twice.description[:-len(once.description)]
    assert second.premise in new_block
    assert first.premise not in new_block
    recorded = twice.metadata[PREMISE_CORRECTION_METADATA_KEY]['corrections']
    assert [entry['premise'] for entry in recorded] == [first.premise, second.premise]
    assert recorded[0]['applied_at'] == _AT
    assert recorded[1]['applied_at'] == _LATER
    assert twice.expected_text_fp == task_text_fingerprint(once.description, _DETAILS)


# --- (6) retitle ---------------------------------------------------------------

_NEW_TITLE = 'Add a contradiction check to the steward'


def test_a_corrected_title_replaces_the_title_and_keeps_the_one_it_replaced():
    plan = _plan(_correction(corrected_task_title=_NEW_TITLE))
    amendment = _amendment(_task(), plan)
    assert amendment.title == _NEW_TITLE
    assert amendment.metadata[PREMISE_CORRECTION_METADATA_KEY]['title_before'] == _TITLE


def test_a_later_retitle_keeps_the_first_title_before():
    task = _task()
    first = _correction(1, corrected_task_title=_NEW_TITLE)
    amended = _applied(task, _amendment(task, _plan(first)))
    second = _correction(2, corrected_task_title='A third title')
    again = _amendment(amended, _plan(first, second), at=_LATER, session_id='4560-later')
    assert again.title == 'A third title'
    assert again.metadata[PREMISE_CORRECTION_METADATA_KEY]['title_before'] == _TITLE


def test_an_applied_title_is_not_reapplied_over_a_later_human_retitle():
    task = _task()
    plan = _plan(_correction(corrected_task_title=_NEW_TITLE))
    amended = _applied(task, _amendment(task, plan))
    retitled_by_a_human = {**amended, 'title': 'A human chose this title'}
    assert amendment_for(retitled_by_a_human, plan, at=_LATER, session_id='4560-later') is None


def test_a_corrected_title_equal_to_the_current_title_changes_nothing():
    task = _task()
    first = _correction(1)
    amended = _applied(task, _amendment(task, _plan(first)))
    same_title = _correction(1, corrected_task_title=_TITLE)
    assert amendment_for(amended, _plan(same_title), at=_LATER, session_id='4560-later') is None
    fresh = _amendment(_task(), _plan(_correction(corrected_task_title=_TITLE)))
    assert fresh.title is None
    assert 'title_before' not in fresh.metadata[PREMISE_CORRECTION_METADATA_KEY]


def test_without_retitle_the_correction_lands_and_no_title_before_is_recorded():
    plan = _plan(_correction(corrected_task_title=_NEW_TITLE))
    amendment = amendment_for(_task(), plan, at=_AT, session_id=_SESSION, retitle=False)
    assert amendment is not None
    assert amendment.title is None
    assert 'title_before' not in amendment.metadata[PREMISE_CORRECTION_METADATA_KEY]
    assert amendment.description == _amendment(_task(), plan).description


def test_without_retitle_a_title_only_change_writes_nothing():
    task = _task()
    first = _correction(1)
    amended = _applied(task, _amendment(task, _plan(first)))
    retitled = _correction(1, corrected_task_title=_NEW_TITLE)
    assert amendment_for(
        amended, _plan(retitled), at=_LATER, session_id='4560-later', retitle=False,
    ) is None


def test_without_retitle_an_earlier_title_before_is_kept():
    task = _task()
    first = _correction(1, corrected_task_title=_NEW_TITLE)
    amended = _applied(task, _amendment(task, _plan(first)))
    second = _correction(2, corrected_task_title='A third title')
    again = amendment_for(
        amended, _plan(first, second), at=_LATER, session_id='4560-later', retitle=False,
    )
    assert again is not None
    assert again.title is None
    assert again.metadata[PREMISE_CORRECTION_METADATA_KEY]['title_before'] == _TITLE


# --- (7) an empty description --------------------------------------------------

@pytest.mark.parametrize('description', [None, ''])
def test_an_empty_description_becomes_the_block_alone(description):
    correction = _correction()
    amendment = _amendment(_task(description=description), _plan(correction))
    assert correction.premise in amendment.description
    assert not amendment.description.endswith('\n')
    block_only = _amendment(_task(description=''), _plan(correction))
    assert amendment.description == block_only.description
