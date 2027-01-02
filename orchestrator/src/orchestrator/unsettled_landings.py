"""Remembers, across a restart, each unawaited landing whose task row is not settled yet.

``carrier_landing.py::CarrierLandingCloser`` notes a landing before it tries to
settle it and removes it once it has, so a task store or git that cannot answer
delays a carrier's done and never loses it. An entry has no expiry: a landing
dropped by age would leave its carrier parked for good.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

from orchestrator.guard_state import PersistentMap, guard_path
from orchestrator.merge_lane import UnawaitedLanding, UnawaitedLandingKind

logger = logging.getLogger(__name__)

__all__ = ['UnsettledLanding', 'UnsettledLandings']


@dataclass(frozen=True)
class UnsettledLanding:
    landing: UnawaitedLanding
    noted_at: datetime
    record_id: str | None = None
    """The escalation that says this landing is overdue, filed at most once."""


class UnsettledLandings:
    """The journal, keyed by merge request id. Without a *path* it lives in memory only."""

    def __init__(
        self, path: Path | None, *, now: Callable[[], datetime] | None = None,
    ) -> None:
        self._now = now or _utc_now
        self._rows = PersistentMap(path, ttl=timedelta.max, now=self._now)

    @classmethod
    def for_project(
        cls, project_root: str | Path | None, *, now: Callable[[], datetime] | None = None,
    ) -> Self:
        return cls(guard_path(project_root, 'unsettled_landings.json'), now=now)

    def note(self, landing: UnawaitedLanding) -> UnsettledLanding:
        """The entry for *landing*: the one already kept, or a new one noted now."""
        kept = self._read(landing.request_id)
        if kept is not None:
            return kept
        noted = UnsettledLanding(landing=landing, noted_at=self._now())
        self._keep(noted)
        return noted

    def holds(self, landing: UnawaitedLanding) -> bool:
        return self._read(landing.request_id) is not None

    def all(self) -> tuple[UnsettledLanding, ...]:
        return tuple(
            entry for request_id in list(self._rows)
            if (entry := self._read(request_id)) is not None
        )

    def age(self, unsettled: UnsettledLanding) -> timedelta:
        return self._now() - unsettled.noted_at

    def record_filed(self, unsettled: UnsettledLanding, record_id: str) -> None:
        self._keep(replace(unsettled, record_id=record_id))

    def settled(self, landing: UnawaitedLanding) -> None:
        self._rows.pop(landing.request_id, None)

    def _keep(self, unsettled: UnsettledLanding) -> None:
        self._rows[unsettled.landing.request_id] = _encode(unsettled)

    def _read(self, request_id: str) -> UnsettledLanding | None:
        """The entry under *request_id*; a row that does not decode is logged and dropped."""
        row = self._rows.get(request_id)
        if row is None:
            return None
        try:
            return _decode(row)
        except (ValueError, KeyError, TypeError):
            logger.warning(
                'Dropping the unsettled landing of merge request %s: its row %r does not decode',
                request_id, row, exc_info=True,
            )
            del self._rows[request_id]
            return None


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _encode(unsettled: UnsettledLanding) -> dict[str, Any]:
    landing = unsettled.landing
    return {
        'task_id': landing.task_id,
        'request_id': landing.request_id,
        'branch': landing.branch,
        'kind': landing.kind.value,
        'merge_sha': landing.merge_sha,
        'noted_at': unsettled.noted_at.isoformat(),
        'record_id': unsettled.record_id,
    }


def _decode(row: dict[str, Any]) -> UnsettledLanding:
    noted_at = datetime.fromisoformat(row['noted_at'])
    if noted_at.tzinfo is None:
        raise ValueError(f'noted_at {row["noted_at"]!r} has no UTC offset')
    return UnsettledLanding(
        landing=UnawaitedLanding(
            task_id=row['task_id'],
            request_id=row['request_id'],
            branch=row['branch'],
            kind=UnawaitedLandingKind(row['kind']),
            merge_sha=row['merge_sha'],
        ),
        noted_at=noted_at,
        record_id=row['record_id'],
    )
