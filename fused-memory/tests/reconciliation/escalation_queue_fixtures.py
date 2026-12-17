"""Escalation-queue doubles for a reconciler's ``escalation_queue_factory``, imported by name.

Each double is the real ``EscalationQueue`` or a subclass built through its public
constructor, so a filing still lands on disk unless the double makes it raise.
"""

from __future__ import annotations

import threading
from pathlib import Path

from escalation.queue import EscalationQueue


def raising_escalation_queue_factory(stage: str):
    """An ``escalation_queue_factory`` whose filing raises at *stage*:
    ``'init'`` (construction raises ``OSError('read-only fs')``) or
    ``'submit'`` (a real queue whose ``submit`` raises
    ``RuntimeError('disk full')``)."""
    if stage == 'init':
        def _unconstructible(_queue_dir: Path) -> EscalationQueue:
            raise OSError('read-only fs')

        return _unconstructible

    class _DiskFullQueue(EscalationQueue):
        def submit(self, escalation):
            raise RuntimeError('disk full')

    return _DiskFullQueue


def thread_recording_factory(threads: list[int]):
    """An ``escalation_queue_factory`` over the real queue that appends the
    calling thread's id to *threads* on every store touch: construction,
    ``make_id``, ``submit`` and ``get_pending``."""

    class _ThreadRecordingQueue(EscalationQueue):
        def __init__(self, queue_dir: Path):
            threads.append(threading.get_ident())
            super().__init__(queue_dir)

        def make_id(self, key: str) -> str:
            threads.append(threading.get_ident())
            return super().make_id(key)

        def submit(self, escalation):
            threads.append(threading.get_ident())
            return super().submit(escalation)

        def get_pending(self):
            threads.append(threading.get_ident())
            return super().get_pending()

    return _ThreadRecordingQueue


def assert_store_io_off_the_loop(threads: list[int], loop_thread: int) -> None:
    """INV-8: the escalation store was touched, and never on the event-loop thread."""
    assert threads, 'Expected the injected escalation queue to be used'
    assert loop_thread not in threads, (
        f'Escalation-store I/O ran on the event-loop thread {loop_thread}; '
        f'threads recorded: {threads}'
    )
