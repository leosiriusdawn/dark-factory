"""The leak vocabulary and the leak row: what a known-red episode's search found about one file.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3 (the leak table) and §6.8 (the classes). Pure: the
store that writes these rows is state.py, and the search that classes them is merge_lane/causing_landing.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from orchestrator.merge_test_schedule.model import require_aware


class LeakClass(StrEnum):
    """Why a red reached main (§6.8); each value is its name, the spelling the leak table and event store."""

    PENDING = 'PENDING'
    SCHEDULE = 'SCHEDULE'
    DIRECT_COMMIT = 'DIRECT_COMMIT'
    ENVIRONMENT = 'ENVIRONMENT'
    CACHE_REPLAY = 'CACHE_REPLAY'
    RAN_AND_PASSED = 'RAN_AND_PASSED'
    UNSETTLED = 'UNSETTLED'


class DetectedBy(StrEnum):
    """What proved the episode's red on main; the known-red book's arm sources, spelled as it spells them."""

    ROOT_CONTROL = 'ROOT_CONTROL'
    SCAN = 'SCAN'
    PROBE = 'PROBE'
    AUDIT = 'AUDIT'


class LeakTransition(StrEnum):
    OPENED = 'opened'
    CLASSIFIED = 'classified'
    CLOSED = 'closed'


@dataclass(frozen=True)
class LeakRow:
    """One file of one known-red episode; it is open until main's clearing move sets closed_at."""

    episode_id: str
    file: str
    leak_class: LeakClass
    cause_sha: str | None
    cause_task_id: str | None
    detected_by: DetectedBy | None
    move_seq: int | None
    members_exposed: int | None
    first_red_sha: str | None = None
    last_green_sha: str | None = None
    opened_at: datetime | None = None
    classified_at: datetime | None = None
    closed_at: datetime | None = None

    def __post_init__(self) -> None:
        require_aware('LeakRow.opened_at', self.opened_at)
        require_aware('LeakRow.classified_at', self.classified_at)
        require_aware('LeakRow.closed_at', self.closed_at)

    @property
    def is_open(self) -> bool:
        return self.closed_at is None


def leak_event_data(transition: LeakTransition, row: LeakRow) -> dict[str, Any]:
    """The merge_schedule_leak event's data: the same ten keys at every transition, None for what is unknown.

    A join of two episodes moves the absorbed episode's open rows to the kept episode's id. Each moved row is
    announced again under the kept id as 'classified', so the absorbed id's own events of that file end without a
    close.
    """
    return {
        'transition': str(transition),
        'episode_id': row.episode_id,
        'file': row.file,
        'leak_class': str(row.leak_class),
        'cause_sha': row.cause_sha,
        'cause_task_id': row.cause_task_id,
        'detected_by': None if row.detected_by is None else str(row.detected_by),
        'members_exposed': row.members_exposed,
        'last_green_sha': row.last_green_sha,
        'first_red_sha': row.first_red_sha,
    }
