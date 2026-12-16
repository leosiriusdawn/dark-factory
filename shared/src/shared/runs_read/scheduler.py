"""Queries over runs.db's scheduler_state table (contract C5).

:func:`scheduler_state_rows` reads every pause row, latest ``pause_at``
first, as a typed :class:`SchedulerStateRow`. Its consumers:

- shared/src/shared/scheduler_state.py::read_scheduler_state_checked, which
  maps the first row into its served PauseRow;
- scripts/sitting/fleet_state.py, once task tau moves it onto the read model.

``pause_at`` stays the stored text: the served PauseRow wire is the row as
its raw stored strings, so parsing it here would add a failure that view
never had. A column of the wrong storage type raises
:class:`MalformedSchedulerStateRow` naming the project and column (INV-2),
so a consumer can catch exactly that case.

Stdlib-only.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass

from shared.runs_read.query import RunsQuery


class MalformedSchedulerStateRow(ValueError):
    """A scheduler_state row holds a column of the wrong storage type."""


@dataclass(frozen=True)
class SchedulerStateRow:
    """One scheduler_state pause row; *pause_at* is the stored text, unparsed."""

    project_id: str
    pause_reason: str
    pause_at: str
    pause_class: str | None


def _required_text(row: sqlite3.Row, column: str) -> str:
    value = row[column]
    if not isinstance(value, str):
        raise MalformedSchedulerStateRow(
            f"scheduler_state row for project_id {row['project_id']!r}: column "
            f"{column} is a {type(value).__name__}, not text"
        )
    return value


def _optional_text(row: sqlite3.Row, column: str) -> str | None:
    return None if row[column] is None else _required_text(row, column)


def _decode_rows(rows: Sequence[sqlite3.Row]) -> list[SchedulerStateRow]:
    return [
        SchedulerStateRow(
            project_id=_required_text(row, "project_id"),
            pause_reason=_required_text(row, "pause_reason"),
            pause_at=_required_text(row, "pause_at"),
            pause_class=_optional_text(row, "pause_class"),
        )
        for row in rows
    ]


def scheduler_state_rows() -> RunsQuery[list[SchedulerStateRow]]:
    """Every scheduler_state pause row, latest pause_at first, then by project_id."""
    return RunsQuery(
        sql=(
            "SELECT project_id, pause_reason, pause_at, pause_class FROM scheduler_state"
            " ORDER BY pause_at DESC, project_id"
        ),
        params=(),
        decode=_decode_rows,
    )
