"""Seeded task-status literal comparisons, for shared/tests/test_task_status_literals.py.

Never imported and never collected: the guard parses this file.  Each line the
guard must flag ends in a ``# seeded: <shape> <literal>`` marker, which is how
the test finds the expected lines without pinning line numbers.  Every other
comparison below is a negative control the guard must NOT flag: an attribute
operand, a member rather than a literal, a Name that is not status-shaped, a
literal outside the task-status vocabulary, a key other than 'status', a
membership test, and prose such as this docstring's ``status == 'done'``.
"""

from __future__ import annotations

from typing import Any, Protocol

from shared.task_statuses import TaskStatus


class _Escalation(Protocol):
    status: str


def seeded_get(task: dict[str, Any]) -> bool:
    return task.get('status') == 'blocked'  # seeded: get blocked


def seeded_subscript(task: dict[str, Any]) -> bool:
    return task['status'] != 'done'  # seeded: subscript done


def seeded_name(status: str) -> bool:
    return status == 'pending'  # seeded: name pending


def seeded_suffixed_name(dep_status: str) -> bool:
    return dep_status == 'merge-deferred'  # seeded: name merge-deferred


def seeded_reversed_operands_in_a_chain(current_status: str, previous_status: str) -> bool:
    return 'in-progress' == current_status != previous_status  # seeded: name in-progress


def control_attribute_operand(esc: _Escalation) -> bool:
    return esc.status == 'pending'


def control_member_not_literal(task: dict[str, Any]) -> bool:
    return task.get('status') == TaskStatus.BLOCKED


def control_name_not_status_shaped(phase: str) -> bool:
    return phase == 'review'


def control_literal_outside_the_vocabulary(status: str) -> bool:
    return status == 'open'


def control_key_other_than_status(item: dict[str, Any]) -> bool:
    return item.get('state') == 'done'


def control_membership_test(status: str) -> bool:
    return status in ('done', 'cancelled')


def control_comment(status: str) -> bool:
    # A comment saying status == 'done' is prose, not a comparison.
    return bool(status)
