"""Tests for shared/src/shared/train_merged.py: the two train_merged payloads,
their invariants, and the read of the attributed shape written before task 8597."""
from __future__ import annotations

import pytest

from shared.train_merged import TrainLandingKind, TrainMerged

SHA = 'a' * 40
BASE = 'b' * 40

UNION = TrainMerged(
    train_id='train-9',
    member_task_ids=('10', '11'),
    merge_commit_sha=SHA,
    kind=TrainLandingKind.UNION,
    base_sha=BASE,
)
ATTRIBUTED = TrainMerged(
    train_id='train-9',
    member_task_ids=('5390',),
    merge_commit_sha=SHA,
    kind=TrainLandingKind.ATTRIBUTED,
)
UNION_DATA = {
    'train_id': 'train-9',
    'member_task_ids': ['10', '11'],
    'merge_commit_sha': SHA,
    'base_sha': BASE,
}
ATTRIBUTED_DATA = {
    'train_id': 'train-9',
    'member_task_ids': ['5390'],
    'merge_commit_sha': SHA,
    'verdict': 'attributed',
}
PRE_8597_ATTRIBUTED_DATA = {'train_id': 'train-9', 'verdict': 'attributed', 'merge_sha': SHA}

RECORDED_UNION_ROW = {
    'train_id': 'coalesce-6321-b50daf42',
    'member_task_ids': ['6354', '5551', '6321'],
    'merge_commit_sha': '0f0fbc44aef1cbaf09629b9fd0b5afba5022c107',
    'base_sha': 'adf18bcfe26cf0d43a8e693275926fae0277f6b5',
}


def without(data: dict, key: str) -> dict:
    return {name: value for name, value in data.items() if name != key}


@pytest.mark.parametrize(
    ('landing', 'data'),
    [(UNION, UNION_DATA), (ATTRIBUTED, ATTRIBUTED_DATA)],
    ids=['union', 'attributed'],
)
def test_each_kind_has_one_payload_that_reads_back_to_the_same_landing(landing, data):
    assert landing.to_event_data() == data
    assert TrainMerged.from_event_data(data, task_id='5390') == landing


def test_a_union_without_a_base_sha_omits_the_key():
    landing = TrainMerged('train-9', ('10',), SHA, TrainLandingKind.UNION)

    assert landing.to_event_data() == {
        'train_id': 'train-9', 'member_task_ids': ['10'], 'merge_commit_sha': SHA,
    }


def test_a_recorded_union_row_reads_back_and_rewrites_unchanged():
    landing = TrainMerged.from_event_data(RECORDED_UNION_ROW, task_id='6321')

    assert landing.kind is TrainLandingKind.UNION
    assert landing.to_event_data() == RECORDED_UNION_ROW


def test_the_pre_8597_attributed_shape_takes_its_one_member_from_the_row():
    assert TrainMerged.from_event_data(PRE_8597_ATTRIBUTED_DATA, task_id='5390') == ATTRIBUTED


@pytest.mark.parametrize(
    ('field', 'overrides', 'offending'),
    [
        ('member_task_ids', {'member_task_ids': ()}, '()'),
        ('member_task_ids', {'member_task_ids': ('10', ' ')}, "' '"),
        ('member_task_ids', {'member_task_ids': ('10', 11)}, '11'),
        ('merge_commit_sha', {'merge_commit_sha': ''}, "''"),
        ('train_id', {'train_id': ' '}, "' '"),
        ('base_sha', {'base_sha': ''}, "''"),
        (
            'member_task_ids',
            {'kind': TrainLandingKind.ATTRIBUTED, 'member_task_ids': ('10', '11')},
            "('10', '11')",
        ),
    ],
    ids=[
        'no_members', 'blank_member', 'int_member', 'blank_sha', 'blank_train_id',
        'blank_base_sha', 'attributed_pair',
    ],
)
def test_construction_refuses_a_breach_naming_the_field_and_its_value(field, overrides, offending):
    fields = {
        'train_id': 'train-9',
        'member_task_ids': ('10', '11'),
        'merge_commit_sha': SHA,
        'kind': TrainLandingKind.UNION,
        **overrides,
    }

    with pytest.raises(ValueError, match=field) as refused:
        TrainMerged(**fields)

    assert offending in str(refused.value)


@pytest.mark.parametrize(
    ('key', 'data', 'task_id'),
    [
        ('member_task_ids', {**UNION_DATA, 'member_task_ids': '10,11'}, '11'),
        ('member_task_ids', {**UNION_DATA, 'member_task_ids': 2}, '11'),
        ('member_task_ids', {**UNION_DATA, 'member_task_ids': None}, '11'),
        ('member_task_ids', {**UNION_DATA, 'member_task_ids': {}}, '11'),
        ('merge_commit_sha', without(UNION_DATA, 'merge_commit_sha'), '11'),
        ('verdict', {**UNION_DATA, 'verdict': 'other'}, '11'),
        ('task_id', PRE_8597_ATTRIBUTED_DATA, None),
        ('merge_sha', without(PRE_8597_ATTRIBUTED_DATA, 'merge_sha'), '5390'),
    ],
    ids=[
        'str_members', 'int_members', 'null_members', 'object_members', 'no_sha',
        'unknown_verdict', 'pre_8597_no_task', 'pre_8597_no_sha',
    ],
)
def test_reading_refuses_a_payload_naming_the_offending_key(key, data, task_id):
    with pytest.raises(ValueError, match=rf'\b{key}\b'):
        TrainMerged.from_event_data(data, task_id=task_id)


def test_a_payload_with_two_defects_is_named_by_its_first_field():
    data = {**without(UNION_DATA, 'train_id'), 'member_task_ids': '10,11'}

    with pytest.raises(ValueError, match='member_task_ids'):
        TrainMerged.from_event_data(data, task_id='11')
