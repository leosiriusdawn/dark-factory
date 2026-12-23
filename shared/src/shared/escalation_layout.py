"""Escalation queue layout: archive subdirectory naming and terminal status names.

The stdlib-only statement, for readers outside the ``escalation`` package, of
where a resolved escalation record is archived
(``<queue_dir>/archive/<YYYY-MM-DD>/``) and of the spellings of the terminal
escalation statuses, so a process that holds no queue can read the layout
without importing that package. ``locate_record`` is the stateless locator
for such a process; the queue's own index-backed locator stays
``escalation/src/escalation/queue.py::EscalationQueue._locate_path``.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

__all__ = [
    'ARCHIVE_SUBDIR',
    'DATE_FORMAT',
    'RESOLVED',
    'DISMISSED',
    'TERMINAL_STATUS_NAMES',
    'archive_dir_for_date',
    'locate_record',
]

ARCHIVE_SUBDIR = 'archive'
DATE_FORMAT = '%Y-%m-%d'

RESOLVED = 'resolved'
DISMISSED = 'dismissed'
TERMINAL_STATUS_NAMES = frozenset({RESOLVED, DISMISSED})


def archive_dir_for_date(queue_dir: Path, resolved_at_iso: str) -> Path:
    """Return the archive subdirectory for a ``resolved_at`` ISO 8601 timestamp.

    Pure path computation: does NOT create the directory. The date is the
    **UTC** date: a timezone-aware timestamp is converted to UTC first, so a
    ``+05:00`` timestamp near midnight is bucketed by UTC day, not local day.
    A naive timestamp is taken as already UTC.
    """
    dt = datetime.fromisoformat(resolved_at_iso)
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    return Path(queue_dir) / ARCHIVE_SUBDIR / dt.strftime(DATE_FORMAT)


def locate_record(queue_dir: Path, escalation_id: str) -> Path | None:
    """Return the path of *escalation_id*'s record, or None when the queue holds none.

    The queue root ``<queue_dir>/<id>.json`` wins; otherwise the newest
    ``archive/<YYYY-MM-DD>/<id>.json``, scanning dated dirs newest first and
    stopping at the first hit. Only archive children named by ``DATE_FORMAT``
    are read, one level deep. A missing or non-directory queue or archive dir
    means absent; any other ``OSError`` propagates to the caller.
    """
    queue_dir = Path(queue_dir)
    name = f'{escalation_id}.json'
    root = queue_dir / name
    if root.is_file():
        return root
    try:
        days = _archive_days_newest_first(queue_dir / ARCHIVE_SUBDIR)
    except (FileNotFoundError, NotADirectoryError):
        return None
    return next((day / name for day in days if (day / name).is_file()), None)


def _archive_days_newest_first(archive_root: Path) -> list[Path]:
    """The children of *archive_root* whose names parse as ``DATE_FORMAT``, newest first."""
    return sorted(
        (child for child in archive_root.iterdir() if _is_archive_day(child.name)),
        key=lambda child: child.name,
        reverse=True,
    )


def _is_archive_day(name: str) -> bool:
    try:
        datetime.strptime(name, DATE_FORMAT)
    except ValueError:
        return False
    return True
