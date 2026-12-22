"""The per-task landing index of one escalation queue directory (task 9177, S3 θ).

``escalation.landing_index`` is the store: append-only per-task JSONL files of
the records filed into, and pruned from, one queue directory.  The queue owns
where that directory is (``queue.py::landing_index_for``) and is the one writer
of filed lines; ``archive.prune_archive`` writes the tombstones and the startup
sweep's pass 0 repairs missing lines.

Every test here runs over a real temporary directory.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
from pathlib import Path

import pytest

from escalation.landing_index import (
    IndexEntry,
    IndexTombstone,
    LandingIndex,
    encoded_index_name,
)
from escalation.models import Escalation

pytestmark = pytest.mark.medium

_INDEX_LOGGER = 'escalation.landing_index'


def _esc(esc_id: str, task_id: str | None = '9177', **kwargs: object) -> Escalation:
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


def _entry(esc_id: str, task_id: str = '9177', level: int = 0) -> IndexEntry:
    entry = IndexEntry.of(_esc(esc_id, task_id, level=level))
    assert entry is not None
    return entry


def _tombstone(esc_id: str, task_id: str = '9177', level: int = 0) -> IndexTombstone:
    tomb = IndexTombstone.of(_esc(esc_id, task_id, level=level), '2026-12-22T00:00:00+00:00')
    assert tomb is not None
    return tomb


@pytest.fixture
def index(tmp_path: Path) -> LandingIndex:
    return LandingIndex(tmp_path / 'by-task')


class TestLandingIndexStore:
    """The store's own seam: names, lines, and what a read tolerates."""

    def test_plain_task_id_encodes_with_t_prefix(self):
        assert encoded_index_name('9177') == 't-9177'

    def test_path_traversing_task_id_stays_inside_the_directory(self, index: LandingIndex):
        name = encoded_index_name('../x/..')
        assert '/' not in name
        path = index.path_for('../x/..')
        assert path.resolve().parent == index.directory.resolve()

    def test_long_task_id_encodes_as_sha256(self):
        task_id = 'ü' * 120  # quote() spells each as 6 bytes: 720, far over 200
        expected = 'h-' + hashlib.sha256(task_id.encode()).hexdigest()
        assert encoded_index_name(task_id) == expected

    def test_entry_round_trips_from_an_escalation(self, index: LandingIndex):
        esc = _esc('esc-9177-1', level=1, severity='critical', category='task_failure')
        entry = IndexEntry.of(esc)
        assert entry is not None
        assert entry == IndexEntry(
            id='esc-9177-1', task_id='9177', filed_at=esc.timestamp, level=1,
            category='task_failure', severity='critical',
        )
        assert type(entry.category) is str and type(entry.severity) is str
        index.append_entry(entry)
        assert index.read('9177').entries == (entry,)

    @pytest.mark.parametrize('task_id', [None, ''])
    def test_a_record_without_a_task_id_has_no_line(self, task_id: str | None):
        esc = _esc('esc-x-1', task_id)
        assert IndexEntry.of(esc) is None
        assert IndexTombstone.of(esc, '2026-12-22T00:00:00+00:00') is None

    def test_read_of_a_task_with_no_file_is_empty(self, index: LandingIndex):
        read = index.read('never-filed')
        assert read.entries == () and read.tombstones == ()

    def test_read_tolerates_a_trailing_partial_line(self, index: LandingIndex, caplog):
        entry = _entry('esc-9177-1')
        index.append_entry(entry)
        with index.path_for('9177').open('ab') as fh:
            fh.write(b'{"kind": "filed", "id": "esc-9177-2", "task_')
        with caplog.at_level(logging.DEBUG, logger=_INDEX_LOGGER):
            read = index.read('9177')
        assert read.entries == (entry,)
        warnings = [r for r in caplog.records if r.name == _INDEX_LOGGER and r.levelno >= logging.WARNING]
        assert warnings == []

    def test_append_after_a_torn_line_starts_on_a_fresh_line(self, index: LandingIndex, caplog):
        first = _entry('esc-9177-1')
        index.append_entry(first)
        with index.path_for('9177').open('ab') as fh:
            fh.write(b'{"kind": "filed", "id": "esc-9177-2"')
        second = _entry('esc-9177-3')
        index.append_entry(second)
        with caplog.at_level(logging.WARNING, logger=_INDEX_LOGGER):
            read = index.read('9177')
        assert read.entries == (first, second)

    def test_malformed_complete_line_is_skipped_with_a_warning(self, index: LandingIndex, caplog):
        first, second = _entry('esc-9177-1'), _entry('esc-9177-2')
        index.append_entry(first)
        with index.path_for('9177').open('ab') as fh:
            fh.write(b'not json at all\n')
            fh.write(b'{"kind": "filed", "id": "esc-9177-9"}\n')  # missing fields
        index.append_entry(second)
        with caplog.at_level(logging.WARNING, logger=_INDEX_LOGGER):
            read = index.read('9177')
        assert read.entries == (first, second)
        warnings = [r for r in caplog.records if r.name == _INDEX_LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 2
        assert all(str(index.path_for('9177')) in r.getMessage() for r in warnings)

    def test_duplicate_lines_for_one_id_read_back_once(self, index: LandingIndex):
        first = _entry('esc-9177-1', level=0)
        later = _entry('esc-9177-1', level=2)
        index.append_entry(first)
        index.append_entry(later)
        assert index.read('9177').entries == (first,)

    def test_lines_of_another_task_are_not_returned(self, index: LandingIndex):
        mine = _entry('esc-9177-1')
        index.append_entry(mine)
        foreign = _entry('esc-other-1', task_id='other')
        with index.path_for('9177').open('a') as fh:
            fh.write(json.dumps({'kind': 'filed', **dataclasses.asdict(foreign)}) + '\n')
        assert index.read('9177').entries == (mine,)

    def test_tombstones_read_back_apart_from_entries(self, index: LandingIndex):
        entry = _entry('esc-9177-1')
        index.append_entry(entry)
        tombs = (_tombstone('esc-9177-1'), _tombstone('esc-9177-2', level=1))
        index.append_tombstones(tombs)
        read = index.read('9177')
        assert read.entries == (entry,)
        assert read.tombstones == tombs

    def test_tombstones_for_several_tasks_land_in_each_tasks_file(self, index: LandingIndex):
        a, b = _tombstone('esc-a-1', task_id='a'), _tombstone('esc-b-1', task_id='b')
        index.append_tombstones([a, b])
        assert index.read('a').tombstones == (a,)
        assert index.read('b').tombstones == (b,)

    def test_unparsed_tombstone_is_id_only_and_never_read_for_a_task(self, index: LandingIndex):
        index.append_unparsed_tombstone('esc-bad-1', '2026-12-22T00:00:00+00:00')
        path = index.directory / 'u-esc-bad-1.jsonl'
        lines = path.read_text().splitlines()
        assert len(lines) == 1
        payload = json.loads(lines[0])
        assert {k: v for k, v in payload.items() if k != 'kind'} == {
            'id': 'esc-bad-1', 'pruned_at': '2026-12-22T00:00:00+00:00',
        }
        for task_id in ('esc-bad-1', 'bad', 'u-esc-bad-1'):
            read = index.read(task_id)
            assert read.entries == () and read.tombstones == ()

    def test_indexed_ids_is_the_union_of_entry_ids(self, index: LandingIndex):
        index.append_entry(_entry('esc-a-1', task_id='a'))
        index.append_entry(_entry('esc-a-2', task_id='a'))
        long_task = 'ü' * 120
        index.append_entry(_entry('esc-long-1', task_id=long_task))
        index.append_tombstones([_tombstone('esc-a-3', task_id='a')])
        index.append_unparsed_tombstone('esc-bad-1', '2026-12-22T00:00:00+00:00')
        assert index.indexed_ids() == {'esc-a-1', 'esc-a-2', 'esc-long-1'}

    def test_indexed_ids_of_a_missing_directory_is_empty(self, index: LandingIndex):
        assert index.indexed_ids() == frozenset()
