"""The ``get_tasks(order_by=...)`` row order, in one place.

``TaskOrder`` is the closed set of orders get_tasks offers, each value its wire
spelling; ``parse_task_order`` maps a wire value to it. The SQL each order
renders to lives with the statement, in
``fused_memory/backends/task_rows_sql.py::task_rows_query``.
"""

from __future__ import annotations

from enum import StrEnum


class TaskOrder(StrEnum):
    """The order get_tasks returns rows in; each value is its wire spelling."""

    ID = 'id'
    UPDATED_AT_DESC = 'updated_at_desc'


class InvalidTaskOrder(ValueError):
    """An ``order_by`` value that names no ``TaskOrder``."""

    def __init__(self, value: object) -> None:
        self.value = value
        self.allowed: tuple[str, ...] = tuple(member.value for member in TaskOrder)
        super().__init__(
            f'cannot order by {value!r}: order_by must be one of {list(self.allowed)}',
        )


def parse_task_order(value: object) -> TaskOrder:
    """The ``TaskOrder`` a wire ``order_by`` names; ``None`` is ``TaskOrder.ID``."""
    if value is None:
        return TaskOrder.ID
    if isinstance(value, str):
        for member in TaskOrder:
            if member.value == value:
                return member
    raise InvalidTaskOrder(value)
