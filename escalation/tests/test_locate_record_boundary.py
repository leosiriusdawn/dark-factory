"""Boundary B10: the queue that archives a record and the stateless locator agree on its path.

``shared/src/shared/escalation_layout.py::locate_record`` is the locator a
process holding no queue uses; ``escalation/src/escalation/queue.py`` is the
producer that moves a resolved or dismissed record into the archive. This file
drives a real ``EscalationQueue`` so the two cannot drift apart unnoticed.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _escalation_seed import seed_escalation
from shared import escalation_layout

from escalation.queue import EscalationQueue

pytestmark = pytest.mark.medium


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


def test_pending_record_is_located_at_the_queue_root(queue: EscalationQueue):
    esc = seed_escalation(queue, level=0, task_id='101')
    assert escalation_layout.locate_record(queue.queue_dir, esc.id) == (
        queue.queue_dir / f'{esc.id}.json'
    )


@pytest.mark.parametrize('dismiss', [False, True], ids=['resolved', 'dismissed'])
def test_archived_record_is_located_where_the_queue_archived_it(
    queue: EscalationQueue, dismiss: bool
):
    esc = seed_escalation(queue, level=0, task_id='102')
    queue.resolve(esc.id, 'done', dismiss=dismiss)
    stored = queue.get(esc.id)
    assert stored is not None and stored.resolved_at is not None
    expected = (
        escalation_layout.archive_dir_for_date(queue.queue_dir, stored.resolved_at)
        / f'{esc.id}.json'
    )
    located = escalation_layout.locate_record(queue.queue_dir, esc.id)
    assert located == expected
    assert expected.is_file()


def test_unknown_id_is_not_located(queue: EscalationQueue):
    seed_escalation(queue, level=0, task_id='103')
    assert escalation_layout.locate_record(queue.queue_dir, 'esc-0-999') is None
