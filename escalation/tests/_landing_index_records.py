"""Builders shared by the landing-index tests (task 9177).

The index store and the queue's use of it are tested in test_landing_index.py,
prune_archive's tombstones in test_archive.py, and the startup sweep's pass 0
in test_sweep.py. All three build their records and archive layouts here.
"""

from __future__ import annotations

from pathlib import Path

from _raw_records import write_raw_record

from escalation.landing_index import LandingIndex
from escalation.models import Escalation
from escalation.queue import EscalationQueue, landing_index_for


def task_record(esc_id: str, task_id: str | None = '9177', **kwargs: object) -> Escalation:
    """A real record; ``from_dict`` so a ``None`` task_id (a legacy record) can be built."""
    fields: dict[str, object] = {
        'id': esc_id,
        'task_id': task_id,
        'agent_role': 'orchestrator',
        'severity': 'blocking',
        'category': 'task_failure',
        'summary': 'Something failed',
        'level': 0,
    }
    fields.update(kwargs)
    return Escalation.from_dict(fields)


def index_of(queue: EscalationQueue) -> LandingIndex:
    """The queue directory's index, through the queue's one statement of its location."""
    return landing_index_for(queue.queue_dir)


def drop_archived(queue_dir: Path, esc: Escalation, resolved_at: str) -> Path:
    """Write *esc*, resolved at *resolved_at*, into its dated archive dir by hand (no index line)."""
    esc.status = 'resolved'
    esc.resolved_at = resolved_at
    dated = queue_dir / 'archive' / resolved_at[:10]
    dated.mkdir(parents=True, exist_ok=True)
    return write_raw_record(dated, esc)


def consolidate_archive(queue_dir: Path, day: str) -> Path:
    """Move every archived record into ``archive/<day>/`` and return that dir.

    A record resolved through the queue lands in the dated dir of the live UTC
    clock, so two resolves either side of midnight make two dirs. A test that
    needs one known dir moves the records here, never unpacking whatever exists.
    """
    archive_root = queue_dir / 'archive'
    target = archive_root / day
    target.mkdir(parents=True, exist_ok=True)
    for path in sorted(archive_root.rglob('esc-*.json')):
        if path.parent != target:
            path.rename(target / path.name)
    for child in archive_root.iterdir():
        if child.is_dir() and child != target:
            child.rmdir()
    return target
