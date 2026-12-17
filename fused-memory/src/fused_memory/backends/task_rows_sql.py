"""The single SQLite statement behind get_tasks and get_task_page, with metadata projected and the window applied in SQL."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from fused_memory.backends.task_projection import TaskProjection

TASK_COLUMNS: tuple[str, ...] = (
    'tag',
    'id',
    'title',
    'description',
    'details',
    'test_strategy',
    'status',
    'priority',
    'updated_at',
    'claimant_run_id',
    'heartbeat_at',
    'candidate_key',
    'created_at',
    'created_at_source',
)


def metadata_object_doc(column: str) -> str:
    """SQL yielding ``column`` only when it holds a JSON object, so no JSON function reads a malformed row."""
    return (
        f'CASE WHEN json_valid({column}) THEN '
        f"CASE WHEN json_type({column}) = 'object' THEN {column} END END"
    )


SQLITE_INTEGER_MAX = 2**63 - 1


def window_count_error(field: str, value: object, minimum: int) -> str | None:
    """Why ``value`` cannot bind as a window's ``field``, or ``None`` when it can.

    A count is an int, not a bool, from ``minimum`` to the largest integer
    SQLite binds; anything larger fails inside the driver naming no argument.
    """
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not minimum <= value <= SQLITE_INTEGER_MAX
    ):
        return f'{field} must be an int from {minimum} to {SQLITE_INTEGER_MAX}; got {value!r}'
    return None


@dataclass(frozen=True)
class TaskWindow:
    limit: int
    offset: int

    def __post_init__(self) -> None:
        for field, value, minimum in (('limit', self.limit, 1), ('offset', self.offset, 0)):
            error = window_count_error(field, value, minimum)
            if error is not None:
                raise ValueError(error)


class TaskOrder(StrEnum):
    """The order get_tasks returns rows in; each value is its wire spelling."""

    ID = 'id'
    UPDATED_AT_DESC = 'updated_at_desc'


# The id tiebreak makes every order total, so consecutive windows tile with
# no gap and no duplicate even where updated_at values are shared.
_ORDER_TERMS: dict[TaskOrder, tuple[str, ...]] = {
    TaskOrder.ID: ('id',),
    TaskOrder.UPDATED_AT_DESC: ('updated_at DESC', 'id DESC'),
}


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


def _order_by(order: TaskOrder, prefix: str = '') -> str:
    return 'ORDER BY ' + ', '.join(f'{prefix}{term}' for term in _ORDER_TERMS[order])


@dataclass(frozen=True)
class TaskRowsQuery:
    sql: str
    params: dict[str, Any]


_REQUESTED_KEYS = 'FROM json_each(doc) WHERE key IN (SELECT value FROM json_each(:metadata_keys))'

# Python's json.loads keeps the LAST of a duplicated key while ``->`` reads
# the first, so only a document whose requested keys are each unique is
# projected here; any other row hands its stored text back to _row_to_task.
_PROJECTED_METADATA = f"""CASE
    WHEN doc IS NOT NULL
     AND (SELECT count(*) = count(DISTINCT key) {_REQUESTED_KEYS})
    THEN (SELECT json_group_object(key, doc -> fullkey) {_REQUESTED_KEYS})
    ELSE metadata
END"""


def _metadata_expr(projection: TaskProjection | None, params: dict[str, Any]) -> str:
    if projection is None or 'metadata' in projection.row_keys:
        return 'metadata'
    if not projection.metadata_keys:
        return 'NULL'
    params['metadata_keys'] = json.dumps(list(projection.metadata_keys))
    return _PROJECTED_METADATA


def _status_clause(statuses: Sequence[str] | None, params: dict[str, Any]) -> str:
    if statuses is None:
        return ''
    if not statuses:
        raise ValueError(
            'statuses must be None or non-empty: SQL has no empty IN list, '
            'so the caller answers statuses=[] without a query',
        )
    names = [f's{index}' for index in range(len(statuses))]
    params.update(zip(names, statuses, strict=True))
    return 'AND status IN (' + ', '.join(f':{name}' for name in names) + ')'


def _ids_clause(ids: Sequence[int] | None, params: dict[str, Any]) -> str:
    if ids is None:
        return ''
    params['ids'] = json.dumps(list(ids))
    return 'AND id IN (SELECT value FROM json_each(:ids))'


def task_rows_query(
    *,
    tag: str,
    statuses: Sequence[str] | None,
    projection: TaskProjection | None,
    window: TaskWindow | None,
    columns: Sequence[str] = TASK_COLUMNS,
    order: TaskOrder = TaskOrder.ID,
    ids: Sequence[int] | None = None,
) -> TaskRowsQuery:
    """The task rows, ordered by ``order``, of ``tag``, each with ``metadata`` already narrowed to ``projection``.

    ``statuses`` is ``None`` for every status, else non-empty. ``ids`` narrows
    to those integer ids, ``None`` meaning every id. A ``window``
    keeps only its slice and adds a ``total`` column holding the filtered
    count; a window past the end yields one row whose task columns are NULL.
    ``columns`` are the ``TASK_COLUMNS`` the store's table really has.
    """
    params: dict[str, Any] = {'tag': tag}
    status_clause = _status_clause(statuses, params)
    ids_clause = _ids_clause(ids, params)
    metadata = _metadata_expr(projection, params)
    selected = ', '.join(columns)
    scoped = f"""WITH scoped AS (
    SELECT {selected}, metadata, {metadata_object_doc('metadata')} AS doc
    FROM tasks
    WHERE tag = :tag {status_clause} {ids_clause}
)"""
    if window is None:
        sql = f'{scoped}\nSELECT {selected}, {metadata} AS metadata FROM scoped {_order_by(order)}'
        return TaskRowsQuery(sql=sql, params=params)
    params['limit'] = window.limit
    params['offset'] = window.offset
    page_columns = ', '.join(f'page.{column}' for column in columns)
    sql = f"""{scoped},
stats AS (SELECT count(*) AS total FROM scoped),
page AS (SELECT * FROM scoped {_order_by(order)} LIMIT :limit OFFSET :offset)
SELECT stats.total, {page_columns}, {metadata} AS metadata
FROM stats LEFT JOIN page ON 1
{_order_by(order, 'page.')}"""
    return TaskRowsQuery(sql=sql, params=params)
