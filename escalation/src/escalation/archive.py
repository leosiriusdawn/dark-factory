"""Escalation queue archive utilities.

Provides:
  - archive_dir_for_date: compute the archive subdirectory path for a resolved_at timestamp
  - prune_archive: delete dated archive subdirs older than a retention threshold,
    first appending a landing-index tombstone for every record each one holds
  - main: CLI entry point (`python -m escalation.archive`)

Pruning never deletes a record silently: each id it removes gets a durable
tombstone in its task's landing index (``queue.py::landing_index_for``), so
"pruned" is a positive fact a history read can report.  A record that does not
parse gets an id-only tombstone, never joined to a task.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from escalation.landing_index import IndexTombstone, LandingIndex
from escalation.models import Escalation
from escalation.queue import landing_index_for

logger = logging.getLogger(__name__)

ARCHIVE_SUBDIR = 'archive'
DATE_FORMAT = '%Y-%m-%d'
DEFAULT_RETENTION_DAYS = 30


def archive_dir_for_date(queue_dir: Path, resolved_at_iso: str) -> Path:
    """Return the archive subdirectory path for the given resolved_at ISO timestamp.

    Does NOT create the directory — pure path computation.

    Args:
        queue_dir: Root queue directory (parent of ``archive/``).
        resolved_at_iso: ISO 8601 timestamp string (timezone-aware or naive).

    Returns:
        ``queue_dir / 'archive' / 'YYYY-MM-DD'`` derived from the **UTC** date.
        Timezone-aware timestamps are converted to UTC before extracting the date
        so that a +05:00 timestamp near midnight is bucketed by UTC day, not local day.
        Naive timestamps are treated as-is (assumed UTC at call site).
    """
    dt = datetime.fromisoformat(resolved_at_iso)
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    date_str = dt.strftime(DATE_FORMAT)
    return Path(queue_dir) / ARCHIVE_SUBDIR / date_str


@dataclass(frozen=True)
class PruneReport:
    """What one :func:`prune_archive` call removed, counted over the dirs it removed itself."""

    dirs_removed: int = 0
    #: Records tombstoned under their task (a record with no task_id gets none).
    tombstoned: int = 0
    #: Records that did not parse, each tombstoned by id only.
    unparseable: int = 0


#: What a record that cannot become an Escalation raises: JSON and UTF-8
#: decode errors and every validation failure are ValueErrors; a missing or
#: unexpected field is a KeyError or TypeError.
_RECORD_PARSE_ERRORS: tuple[type[BaseException], ...] = (
    json.JSONDecodeError, KeyError, TypeError, ValueError,
)


def _tombstone_records(dated_dir: Path, index: LandingIndex, pruned_at: str) -> tuple[int, int]:
    """Durably tombstone every record in *dated_dir*; return ``(tombstoned, unparseable)``.

    A record gone before its read was removed by a concurrent prune and is
    skipped.  Any other read or parse failure is a WARNING and an id-only
    tombstone.  An OSError from an append propagates, so the caller keeps the
    dir: a deleted record without a tombstone could never be reported pruned.
    """
    tombstones: list[IndexTombstone] = []
    unparsed: list[str] = []
    for path in sorted(dated_dir.rglob('esc-*.json')):
        try:
            esc = Escalation.from_json(path.read_text())
        except FileNotFoundError:
            logger.debug('%s vanished before its tombstone (pruned concurrently); skipping', path)
            continue
        except (*_RECORD_PARSE_ERRORS, OSError) as exc:
            logger.warning(
                'Pruning unparseable archive record %s: %s; tombstoned by id only', path, exc,
            )
            unparsed.append(path.stem)
            continue
        tombstone = IndexTombstone.of(esc, pruned_at)
        if tombstone is not None:
            tombstones.append(tombstone)
    index.append_tombstones(tombstones)
    for stem in unparsed:
        index.append_unparsed_tombstone(stem, pruned_at)
    return len(tombstones), len(unparsed)


def _prune_subdir(child: Path) -> bool:
    """Remove *child*; False iff a concurrent prune already removed it."""
    try:
        shutil.rmtree(child)
    except FileNotFoundError:
        if child.exists():
            raise
        logger.debug('Archive subdir %s already pruned (removed concurrently); skipping', child)
        return False
    return True


def prune_archive(
    queue_dir: Path,
    retention_days: int,
    now: datetime | None = None,
) -> PruneReport:
    """Delete dated archive subdirs older than *retention_days*, tombstoning every id first.

    Only removes children of ``queue_dir/archive/`` whose names match
    ``YYYY-MM-DD``.  Loose files, non-matching directories, and other
    entries are left untouched.

    Before each rmtree, every record in the dir is parsed and its tombstone
    (parsed ``filed_at``, ``level``, ``category``, ``severity`` and a
    ``pruned_at`` of *now*) is appended durably to its task's landing index.
    An unparseable record is a WARNING and gets an id-only ``u-<id>.jsonl``
    tombstone.  When a tombstone cannot be written the dir is kept, uncounted,
    with a WARNING, and the next prune retries it.

    Takes no lock: another prune (a second startup sweep's pass 3, or a
    manual ``python -m escalation.archive``) may remove the same subdir
    between the scan and the rmtree.  Such a subdir is treated as already
    pruned: it is not counted and is logged at DEBUG; a
    ``FileNotFoundError`` while the subdir still exists is re-raised.

    Args:
        queue_dir: Root queue directory (parent of ``archive/``).
        retention_days: Subdirs older than this many days are removed.
        now: Reference time for cutoff calculation (defaults to ``datetime.now(UTC)``).

    Returns:
        A :class:`PruneReport` over the subdirectories this call removed; one a
        concurrent prune removed first is not counted.
    """
    if now is None:
        now = datetime.now(UTC)

    archive_dir = Path(queue_dir) / ARCHIVE_SUBDIR
    if not archive_dir.exists():
        return PruneReport()

    cutoff = now - timedelta(days=retention_days)
    index = landing_index_for(Path(queue_dir))
    pruned_at = now.isoformat()
    removed = tombstoned = unparseable = 0

    for child in archive_dir.iterdir():
        if not child.is_dir():
            continue
        try:
            parsed = datetime.strptime(child.name, DATE_FORMAT).replace(tzinfo=UTC)
        except ValueError:
            continue
        if parsed >= cutoff:
            continue
        try:
            dir_tombstoned, dir_unparseable = _tombstone_records(child, index, pruned_at)
        except OSError as exc:
            logger.warning(
                'Keeping archive subdir %s: tombstoning its records failed (%s); '
                'the next prune retries it', child, exc,
            )
            continue
        if _prune_subdir(child):
            removed += 1
            tombstoned += dir_tombstoned
            unparseable += dir_unparseable
            logger.info('Pruned archive subdir: %s', child)

    return PruneReport(dirs_removed=removed, tombstoned=tombstoned, unparseable=unparseable)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point: python -m escalation.archive."""
    parser = argparse.ArgumentParser(
        description='Prune old dated archive subdirectories from an escalation queue.',
    )
    parser.add_argument(
        '--queue-dir',
        required=True,
        type=Path,
        help='Path to the escalation queue directory (parent of archive/).',
    )
    parser.add_argument(
        '--retention-days',
        type=int,
        default=DEFAULT_RETENTION_DAYS,
        help=f'Delete archive subdirs older than this many days (default: {DEFAULT_RETENTION_DAYS}).',
    )
    args = parser.parse_args(argv)

    if not args.queue_dir.exists():
        logger.error('queue-dir does not exist: %s', args.queue_dir)
        return 2

    report = prune_archive(args.queue_dir, args.retention_days)
    archive_path = args.queue_dir / ARCHIVE_SUBDIR
    logger.info(
        'Pruned %d archive dir(s) older than %d days in %s (tombstoned=%d unparseable=%d)',
        report.dirs_removed,
        args.retention_days,
        archive_path,
        report.tombstoned,
        report.unparseable,
    )
    return 0


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
    sys.exit(main())
