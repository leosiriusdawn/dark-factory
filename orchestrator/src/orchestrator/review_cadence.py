"""When the review checkpoint is due, derived from run events.

The backlog is the merge landings, the merge_finalized rows whose request
advanced main, after the watermark the newest review_checkpoint_run row
records.  Both live in runs.db, so the count survives a restart and adds up
across every orchestrator run that wrote to it.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any

from orchestrator.config import ReviewConfig
from orchestrator.event_store import EventStore, EventType

_LANDING_STATES = frozenset({'done', 'done_wip_recovery'})
"""The merge_finalized states (MergeOutcome.status) whose request advanced main.

done_wip_recovery landed the merge and then failed only to restore the
checkout's WIP.  already_merged is left out: it found the branch on main and
merged nothing.  The same set is
orchestrator/src/orchestrator/shadow_scoring.py::_LANDING_STATES; one home
for both is follow-up work, since neither that module nor
orchestrator/src/orchestrator/merge_lane/types.py is this task's to edit.
"""


class ReviewMode(StrEnum):
    FOCUSED = 'focused'
    FULL = 'full'

    @property
    def label(self) -> str:
        """What the harness's log lines call a review of this mode."""
        return 'Full review' if self is ReviewMode.FULL else 'Review checkpoint'


@dataclass(frozen=True)
class ReviewRun:
    """One review checkpoint that ran, as its review_checkpoint_run row records it."""

    review_id: str
    mode: ReviewMode
    findings_count: int
    tasks_filed: int
    tasks_amended: int
    """Open tasks the review amended instead of filing anew; they do not count toward the filing cap."""
    cost_usd: float
    reviewed_through: int
    """The events-table id of the newest landing the review covered."""
    landings_covered: int
    finished_at: datetime

    def event_data(self) -> dict[str, Any]:
        """The review_checkpoint_run payload; finished_at is the row's own timestamp."""
        return {
            'review_id': self.review_id,
            'mode': self.mode.value,
            'findings_count': self.findings_count,
            'tasks_filed': self.tasks_filed,
            'tasks_amended': self.tasks_amended,
            'cost_usd': self.cost_usd,
            'reviewed_through': self.reviewed_through,
            'landings_covered': self.landings_covered,
        }

    @classmethod
    def from_event(cls, row: dict) -> ReviewRun:
        data = row['data']
        return cls(
            review_id=data['review_id'],
            mode=ReviewMode(data['mode']),
            findings_count=data['findings_count'],
            tasks_filed=data['tasks_filed'],
            tasks_amended=data['tasks_amended'],
            cost_usd=data['cost_usd'],
            reviewed_through=data['reviewed_through'],
            landings_covered=data['landings_covered'],
            finished_at=datetime.fromisoformat(row['timestamp']),
        )


@dataclass(frozen=True)
class Landing:
    event_id: int
    merge_sha: str | None


@dataclass(frozen=True)
class ReviewBacklog:
    """The landings no review has covered yet, and how long since the last full review."""

    unreviewed: tuple[Landing, ...]
    landings_since_full: int
    last_full_at: datetime | None
    reviewed_through: int
    """The newest review's watermark, 0 when no review has run."""

    @property
    def merges(self) -> tuple[str, ...]:
        """The unreviewed landings' distinct known merge SHAs, in landing order."""
        return tuple(dict.fromkeys(landing.merge_sha for landing in self.unreviewed if landing.merge_sha))

    @property
    def covered_through(self) -> int:
        """The watermark a review that starts now records."""
        return self.unreviewed[-1].event_id if self.unreviewed else self.reviewed_through

    def due(self, review: ReviewConfig, now: datetime) -> ReviewMode | None:
        if self._full_due(review, now):
            return ReviewMode.FULL
        if len(self.unreviewed) >= review.interval:
            return ReviewMode.FOCUSED
        return None

    def _full_due(self, review: ReviewConfig, now: datetime) -> bool:
        if not review.full_review_on_complete:
            return False
        if self.landings_since_full < review.full_review_min_tasks:
            return False
        if self.last_full_at is None:
            return True
        return now - self.last_full_at >= timedelta(seconds=review.full_review_min_interval_secs)


def read_review_backlog(store: EventStore, *, also_ran: Iterable[ReviewRun] = ()) -> ReviewBacklog:
    """Read the backlog from *store*, counting *also_ran* as runs even when their row is missing.

    Both reads are strict: a failed read raises rather than reading as "never
    reviewed" or "nothing landed".
    """
    runs = _runs(store, also_ran)
    newest = _newest(runs)
    newest_full = _newest(run for run in runs if run.mode is ReviewMode.FULL)
    full_through = newest_full.reviewed_through if newest_full else 0
    reviewed_through = newest.reviewed_through if newest else 0
    rows = store.fetch_events_by_type_all_runs(
        EventType.merge_finalized, after_id=full_through, fire_safe=False,
    )
    landings = [
        Landing(row['id'], row['data'].get('merge_sha'))
        for row in rows
        if row['data'].get('state') in _LANDING_STATES
    ]
    return ReviewBacklog(
        unreviewed=tuple(landing for landing in landings if landing.event_id > reviewed_through),
        landings_since_full=len(landings),
        last_full_at=newest_full.finished_at if newest_full else None,
        reviewed_through=reviewed_through,
    )


def _runs(store: EventStore, also_ran: Iterable[ReviewRun]) -> list[ReviewRun]:
    rows = store.fetch_events_by_type_all_runs(EventType.review_checkpoint_run, fire_safe=False)
    written = [ReviewRun.from_event(row) for row in rows]
    recorded = {_identity(run) for run in written}
    return written + [run for run in also_ran if _identity(run) not in recorded]


def _identity(run: ReviewRun) -> tuple[str, ReviewMode, int]:
    """What tells two runs apart: review_id alone has one-second resolution, so two runs can share it."""
    return run.review_id, run.mode, run.reviewed_through


def _newest(runs: Iterable[ReviewRun]) -> ReviewRun | None:
    return max(runs, key=lambda run: (run.reviewed_through, run.finished_at), default=None)
