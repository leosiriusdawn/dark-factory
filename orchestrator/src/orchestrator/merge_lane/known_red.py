"""The known-red book: the one record of "this test fails on main, since this commit, owned by this fix task".

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (invariants K1, K2, K7, K9, K10). The book
depends on the :class:`KnownRedTables` protocol it declares here; the sqlite tables are
``merge_lane/known_red_store.py::KnownRedStore``, which the harness and the CLI construct.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol

from orchestrator.merge_lane.root_control import FileCheck


class ArmSource(StrEnum):
    """What proved an entry's two failures on one main commit; each value is its member name."""

    ROOT_CONTROL = 'ROOT_CONTROL'
    SCAN = 'SCAN'
    PROBE = 'PROBE'
    AUDIT = 'AUDIT'


class ClearReason(StrEnum):
    """Why an entry closed; each value is its member name."""

    PASSED_AT_LANDING = 'PASSED_AT_LANDING'
    ABSENT_AT_LANDING = 'ABSENT_AT_LANDING'
    OPERATOR = 'OPERATOR'


@dataclass(frozen=True)
class KnownRed:
    """One open check failing on main (PRD §6.7, fields verbatim)."""

    check: FileCheck
    collects: bool            # False = the file does not collect; recorded and owned, never covered
    episode_id: str           # checks of one file open at the same time; and entries one landing caused
    first_red_sha: str        # oldest main commit on which the check failed twice
    last_green_sha: str | None
    armed_by: ArmSource
    armed_at: datetime
    fix_task_id: str | None
    passed_over: int
    expired_at: datetime | None


@dataclass(frozen=True)
class Cover:
    """What one dispatch may subtract; given to the local runner, shipped to a remote."""

    root_sha: str
    checks: tuple[FileCheck, ...]


@dataclass(frozen=True)
class MainRedRelease:
    """A red verify whose failing checks all fail on main: the request is released, not blamed."""

    checks: tuple[FileCheck, ...]
    first_red_sha: str


class KnownRedViolation(ValueError):
    """An invariant of the book refused a change; the message names the invariant and the values."""

    def __init__(self, invariant: str, detail: str) -> None:
        super().__init__(f'{invariant}: {detail}')
        self.invariant = invariant


class KnownRedLoadError(Exception):
    """The book's tables could not be read or hold a row that is not a known-red entry."""


@dataclass(frozen=True)
class BookRow:
    """One row of ``main_known_red``: the entry and the book's own bookkeeping beside it."""

    entry_id: int
    entry: KnownRed
    search_done_at: datetime | None = None
    brief_note: str | None = None
    replacements: int = 0
    cleared_at: datetime | None = None
    cleared_reason: ClearReason | None = None
    cleared_by: str | None = None
    cleared_note: str | None = None

    @property
    def is_open(self) -> bool:
        return self.cleared_at is None


@dataclass(frozen=True)
class BookLoad:
    """Every row the tables hold and the persisted release count of each request."""

    rows: tuple[BookRow, ...]
    releases: Mapping[str, int]


class KnownRedTables(Protocol):
    """The persistence the book writes through; every call is blocking and the book offloads it."""

    def load(self) -> BookLoad:
        """Every row and release count; raises KnownRedLoadError when the tables cannot be read."""
        ...

    def insert_open(
        self,
        entry: KnownRed,
        *,
        search_done_at: datetime | None = None,
        brief_note: str | None = None,
        replacements: int = 0,
    ) -> BookRow | None:
        """A new open row for *entry*; None when its check already has an open row."""
        ...

    def update_open(self, entry_id: int, changes: Mapping[str, Any]) -> bool:
        """Apply *changes* to an open row; False when the row is cleared or absent."""
        ...

    def bump_release(self, request_id: str) -> int:
        """Count one more release of *request_id* and return the persisted total."""
        ...

    def clear_open(
        self, file: str, *, test_id: str | None = None, reason: ClearReason, by: str, note: str | None, at: datetime,
    ) -> tuple[BookRow, ...]:
        """Close every open row of *file* (or only *test_id*'s) and return them as cleared."""
        ...
