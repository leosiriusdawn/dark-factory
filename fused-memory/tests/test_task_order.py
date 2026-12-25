"""task_order: the closed ``get_tasks(order_by=...)`` vocabulary and its wire parser."""

from __future__ import annotations

import pytest

from fused_memory.backends.task_order import InvalidTaskOrder, TaskOrder, parse_task_order


def test_parse_task_order_maps_the_wire_values_to_members():
    assert parse_task_order(None) is TaskOrder.ID
    assert parse_task_order('id') is TaskOrder.ID
    assert parse_task_order('updated_at_desc') is TaskOrder.UPDATED_AT_DESC


@pytest.mark.parametrize('value', ['updatedAt', 'ID', 'updated_at', '', 5, ['id']])
def test_parse_task_order_rejects_anything_else_naming_it_and_the_allowed_values(value):
    with pytest.raises(InvalidTaskOrder) as caught:
        parse_task_order(value)

    assert isinstance(caught.value, ValueError)
    assert repr(value) in str(caught.value)
    for member in TaskOrder:
        assert member.value in str(caught.value)
    assert caught.value.value == value
    assert caught.value.allowed == tuple(member.value for member in TaskOrder)
