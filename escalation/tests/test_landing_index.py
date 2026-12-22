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
import shutil
import urllib.parse
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _raw_records import write_raw_record
from _scan_race_helpers import relocating_read_text

from escalation import archive, sweep
from escalation import queue as queue_module
from escalation.landing_index import (
    IndexEntry,
    IndexTombstone,
    LandingIndex,
    UnparsedTombstone,
    encoded_index_name,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue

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

    @pytest.mark.parametrize(('field', 'value'), [
        ('level', '1'), ('level', 1.0), ('level', True), ('filed_at', 7), ('id', 5),
    ])
    def test_construction_enforces_the_rule_a_read_applies(self, field: str, value: object):
        entry, tomb = _entry('esc-9177-1'), _tombstone('esc-9177-1')
        with pytest.raises(ValueError, match=field):
            dataclasses.replace(entry, **{field: value})
        with pytest.raises(ValueError, match=field):
            dataclasses.replace(tomb, **{field: value})
        with pytest.raises(ValueError, match=field):
            IndexEntry.from_line({'kind': 'filed', **dataclasses.asdict(entry), field: value})

    def test_an_unparsed_tombstone_enforces_its_types_too(self):
        valid = UnparsedTombstone(id='esc-bad-1', pruned_at='2026-12-22T00:00:00+00:00')
        with pytest.raises(ValueError, match='id'):
            dataclasses.replace(valid, id=5)

    @pytest.mark.parametrize(('field', 'value'), [('level', '1'), ('timestamp', 7), ('id', 5)])
    def test_of_a_record_a_line_cannot_hold_raises_before_any_append(self, field: str, value: object):
        esc = _esc('esc-9177-1', '9177', **{field: value})
        with pytest.raises(ValueError):
            IndexEntry.of(esc)
        with pytest.raises(ValueError):
            IndexTombstone.of(esc, '2026-12-22T00:00:00+00:00')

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


# --------------------------------------------------------------------------
# The queue's use of the index (boundary rows 12 and 12b)
# --------------------------------------------------------------------------

_QUEUE_LOGGER = 'escalation.queue'


def _index_of(queue: EscalationQueue) -> LandingIndex:
    """The queue directory's index, through the queue's one statement of its location."""
    return queue_module.landing_index_for(queue.queue_dir)


def _archive_files(queue: EscalationQueue) -> list[Path]:
    return sorted((queue.queue_dir / 'archive').rglob('esc-*.json'))


@contextmanager
def _archive_walks(queue: EscalationQueue) -> Iterator[list[Path]]:
    """Yield a list that, on exit, holds every ``Path.glob``/``rglob`` receiver at or under the archive.

    Spies on the public filesystem seam, never on a queue method.  The root
    tier's ``queue_dir.glob('esc-*.json')`` has the queue dir as its receiver,
    so it is not counted.
    """
    original_rglob, original_glob = Path.rglob, Path.glob
    archive_root = (queue.queue_dir / 'archive').resolve()
    walks: list[Path] = []
    with (
        patch.object(Path, 'rglob', autospec=True, side_effect=original_rglob) as rglob_spy,
        patch.object(Path, 'glob', autospec=True, side_effect=original_glob) as glob_spy,
    ):
        yield walks
    receivers = [c.args[0] for c in (*rglob_spy.call_args_list, *glob_spy.call_args_list)]
    walks.extend(p for p in receivers if p.resolve().is_relative_to(archive_root))


class TestQueueLandingIndex:
    """submit/resolve write the index; get_by_task's archive tier reads only through it."""

    def test_submit_appends_the_entry_after_the_record_is_written(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _esc('esc-9177-1')
        record_existed: list[bool] = []
        original = LandingIndex.append_entry

        def checked(self: LandingIndex, entry: IndexEntry) -> None:
            record_existed.append((queue.queue_dir / f'{entry.id}.json').exists())
            original(self, entry)

        with patch.object(LandingIndex, 'append_entry', checked):
            queue.submit(esc)

        assert record_existed == [True], 'the index line must come after the record is on disk'
        expected_file = queue.queue_dir / 'by-task' / f't-{urllib.parse.quote("9177", safe="")}.jsonl'
        assert _index_of(queue).path_for('9177') == expected_file
        assert expected_file.exists()
        assert _index_of(queue).read('9177').entries == (IndexEntry.of(esc),)

    def test_index_file_name_quotes_the_task_id(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-curator-1', task_id='task curator/x'))
        assert (queue.queue_dir / 'by-task' / 't-task%20curator%2Fx.jsonl').exists()

    def test_a_warm_default_read_walks_no_archive(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.resolve('esc-9177-1', 'handled')
        fresh = EscalationQueue(queue.queue_dir)  # a cold archive-listing memo

        with _archive_walks(fresh) as cold_walks:
            cold = fresh.get_by_task('9177')
        assert cold_walks, (
            'the spy must see the cold archive-listing build, or the zero below proves nothing'
        )

        with _archive_walks(fresh) as warm_walks:
            warm = fresh.get_by_task('9177')
        assert [(e.id, e.status) for e in warm] == [(e.id, e.status) for e in cold] == [
            ('esc-9177-1', 'resolved'),
        ]
        assert warm_walks == [], warm_walks

    def test_resolve_appends_no_second_index_line(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.resolve('esc-9177-1', 'handled')
        assert len(_index_of(queue).read('9177').entries) == 1

    def test_default_read_reads_no_other_tasks_archive_file(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        for esc_id, task_id in [
            ('esc-9177-1', '9177'), ('esc-other-1', 'other'), ('esc-other-2', 'other'),
            ('esc-third-1', 'third'),
        ]:
            queue.submit(_esc(esc_id, task_id=task_id))
            queue.resolve(esc_id, 'handled')
        archive_root = (queue.queue_dir / 'archive').resolve()
        reads: list[Path] = []
        original = Path.read_text

        def spy(self: Path, *args: Any, **kwargs: Any) -> str:
            reads.append(self)
            return original(self, *args, **kwargs)

        fresh = EscalationQueue(queue.queue_dir)  # a cold archive-listing memo
        with patch.object(Path, 'read_text', spy):
            results = fresh.get_by_task('9177')

        assert [e.id for e in results] == ['esc-9177-1']
        archive_reads = [p for p in reads if p.resolve().is_relative_to(archive_root)]
        assert [p.stem for p in archive_reads] == ['esc-9177-1'], archive_reads

    def test_submit_resolved_indexes_its_born_closed_record(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit_resolved(_esc('esc-9177-1'), 'filed closed')
        assert not (queue.queue_dir / 'esc-9177-1.json').exists()
        assert [e.id for e in _index_of(queue).read('9177').entries] == ['esc-9177-1']
        assert [e.id for e in queue.get_by_task('9177')] == ['esc-9177-1']

    def test_resolve_indexes_a_record_its_writer_did_not(self, tmp_path: Path):
        """Ensure-on-archive: a root record with no index line gets one when resolve archives it."""
        queue = EscalationQueue(tmp_path / 'queue')
        write_raw_record(queue.queue_dir, _esc('esc-9177-1'))
        assert _index_of(queue).read('9177').entries == ()

        queue.resolve('esc-9177-1', 'handled')

        assert _archive_files(queue), 'resolve must have archived the record'
        assert [e.id for e in queue.get_by_task('9177')] == ['esc-9177-1']
        assert [e.id for e in _index_of(queue).read('9177').entries] == ['esc-9177-1']
        lines = _index_of(queue).path_for('9177').read_text().splitlines()
        assert len(lines) == 1, lines

    def test_a_failed_append_does_not_fail_submit(self, tmp_path: Path, caplog):
        queue = EscalationQueue(tmp_path / 'queue')
        boom = OSError(28, 'No space left on device')
        with (
            caplog.at_level(logging.WARNING, logger=_QUEUE_LOGGER),
            patch.object(LandingIndex, 'append_entry', side_effect=boom),
        ):
            assert queue.submit(_esc('esc-9177-1')) == 'esc-9177-1'

        assert (queue.queue_dir / 'esc-9177-1.json').exists()
        warnings = [r for r in caplog.records if r.name == _QUEUE_LOGGER and r.levelno == logging.WARNING]
        assert any('esc-9177-1' in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]
        assert [e.id for e in queue.get_by_task('9177', status='pending')] == ['esc-9177-1']

    def test_a_record_a_line_cannot_hold_is_filed_and_resolved_unindexed(self, tmp_path: Path, caplog):
        queue = EscalationQueue(tmp_path / 'queue')
        with caplog.at_level(logging.WARNING, logger=_QUEUE_LOGGER):
            assert queue.submit(_esc('esc-9177-1', level='1')) == 'esc-9177-1'
            assert [e.id for e in queue.get_by_task('9177', status='pending')] == ['esc-9177-1']
            assert queue.resolve('esc-9177-1', 'handled') is not None

        assert _archive_files(queue), 'resolve must still archive the record'
        assert not (queue.queue_dir / 'by-task').exists(), 'no unreadable line may be written'
        warnings = [r for r in caplog.records if r.name == _QUEUE_LOGGER and r.levelno == logging.WARNING]
        assert any('esc-9177-1' in r.getMessage() and 'level' in r.getMessage() for r in warnings), [
            r.getMessage() for r in warnings
        ]

    @pytest.mark.parametrize('writer', ['atomic_write', 'raw_record'])
    def test_an_index_unaware_writers_pending_record_is_found(self, tmp_path: Path, writer: str):
        """Row 12b: the root glob stays the ground truth for pending records."""
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _esc('esc-9177-1', level=1)
        if writer == 'atomic_write':
            queue._atomic_write(esc.id, esc.to_json(), durable=True)
        else:
            write_raw_record(queue.queue_dir, esc)
        assert _index_of(queue).read('9177').entries == ()

        assert [e.id for e in queue.get_by_task('9177', status='pending')] == ['esc-9177-1']
        assert [e.id for e in queue.get_by_task('9177')] == ['esc-9177-1']
        assert queue.has_open_l1('9177')

    def test_a_root_record_moved_to_the_archive_mid_scan_is_still_listed(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.submit(_esc('esc-9177-2', status='resolved'))
        doomed = queue.queue_dir / 'esc-9177-2.json'
        flaky = relocating_read_text(doomed, queue.queue_dir / 'archive' / '2026-12-22')

        with patch.object(Path, 'read_text', flaky):
            results = queue.get_by_task('9177')

        assert sorted(e.id for e in results) == ['esc-9177-1', 'esc-9177-2']
        assert not doomed.exists(), 'the interposition must have moved the record'

    def test_an_unreadable_indexed_archive_record_is_dropped_with_a_warning(
        self, tmp_path: Path, caplog,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.submit(_esc('esc-9177-2'))
        queue.resolve('esc-9177-2', 'handled')
        (archived,) = _archive_files(queue)
        original = Path.read_text

        def unreadable(self: Path, *args: Any, **kwargs: Any) -> str:
            if self == archived:
                raise PermissionError(13, 'Permission denied', str(self))
            return original(self, *args, **kwargs)

        with (
            caplog.at_level(logging.WARNING, logger=_QUEUE_LOGGER),
            patch.object(Path, 'read_text', unreadable),
        ):
            results = queue.get_by_task('9177')

        assert [e.id for e in results] == ['esc-9177-1']
        warnings = [r for r in caplog.records if r.name == _QUEUE_LOGGER and r.levelno == logging.WARNING]
        assert any('esc-9177-2' in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]

    def test_a_tombstoned_id_is_not_read_from_the_archive(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.submit(_esc('esc-9177-2'))
        resolved = queue.resolve('esc-9177-2', 'handled')
        assert resolved is not None
        (archived,) = _archive_files(queue)
        tomb = IndexTombstone.of(resolved, '2026-12-22T00:00:00+00:00')
        assert tomb is not None
        _index_of(queue).append_tombstones([tomb])
        shutil.rmtree(archived.parent)

        with patch.object(EscalationQueue, 'get', autospec=True, side_effect=EscalationQueue.get) as get:
            results = queue.get_by_task('9177')

        assert [e.id for e in results] == ['esc-9177-1']
        asked = [call.args[1] for call in get.call_args_list]
        assert 'esc-9177-2' not in asked, asked


# --------------------------------------------------------------------------
# get_task_history: live records plus what was pruned
# --------------------------------------------------------------------------

_PRUNED_AT = '2026-12-22T00:00:00+00:00'


class TestTaskHistory:
    """``EscalationQueue.get_task_history``: the default read plus the task's tombstones."""

    def _seed(self, queue: EscalationQueue) -> None:
        queue.submit(_esc('esc-9177-1', level=0))
        queue.submit(_esc('esc-9177-2', level=1))
        queue.resolve('esc-9177-2', 'handled')
        queue.submit(_esc('esc-other-1', task_id='other'))

    def test_records_are_the_default_read(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        for level in (None, 0, 1, 2):
            history = queue.get_task_history('9177', level=level)
            assert [e.to_json() for e in history.records] == [
                e.to_json() for e in queue.get_by_task('9177', level=level)
            ], level

    def test_pruned_holds_the_tasks_tombstones_once_each(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        gone = [_tombstone('esc-9177-8', level=0), _tombstone('esc-9177-9', level=2)]
        index = _index_of(queue)
        index.append_tombstones(gone)
        index.append_tombstones([gone[0]])  # a duplicate line for one id
        index.append_tombstones([_tombstone('esc-other-9', task_id='other')])

        history = queue.get_task_history('9177')

        assert history.pruned == tuple(gone)
        assert all(isinstance(t, IndexTombstone) for t in history.pruned)
        attr = 'id'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(history.pruned[0], attr, 'x')

    def test_a_tombstone_for_a_live_record_is_not_reported_pruned(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        _index_of(queue).append_tombstones([_tombstone('esc-9177-1')])

        history = queue.get_task_history('9177')

        assert 'esc-9177-1' in {e.id for e in history.records}
        assert history.pruned == ()

    def test_level_filters_tombstones_on_their_own_level(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        never_indexed = _tombstone('esc-9177-7', level=1)
        assert 'esc-9177-7' not in {e.id for e in _index_of(queue).read('9177').entries}
        _index_of(queue).append_tombstones([
            _tombstone('esc-9177-8', level=0), never_indexed, _tombstone('esc-9177-9', level=2),
        ])

        history = queue.get_task_history('9177', level=1)

        assert history.pruned == (never_indexed,)
        assert [e.id for e in history.records] == ['esc-9177-2']

    def test_a_task_with_no_index_file_has_an_empty_history(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        assert queue.get_task_history('never-filed') == queue_module.TaskHistory((), ())

    def test_a_record_moved_mid_read_is_a_record_not_pruned(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        queue.submit(_esc('esc-9177-1'))
        queue.submit(_esc('esc-9177-2', status='resolved'))
        doomed = queue.queue_dir / 'esc-9177-2.json'
        flaky = relocating_read_text(doomed, queue.queue_dir / 'archive' / '2026-12-22')

        with patch.object(Path, 'read_text', flaky):
            history = queue.get_task_history('9177')

        assert sorted(e.id for e in history.records) == ['esc-9177-1', 'esc-9177-2']
        assert history.pruned == ()
        assert not doomed.exists()

    def test_task_history_is_frozen_with_tuple_fields(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        _index_of(queue).append_tombstones([_tombstone('esc-9177-9')])
        history = queue.get_task_history('9177')
        assert isinstance(history.records, tuple) and isinstance(history.pruned, tuple)
        attr = 'records'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(history, attr, ())


# --------------------------------------------------------------------------
# prune_archive tombstones (boundary row 14, archive half)
# --------------------------------------------------------------------------


def _archive_dated_dir(queue: EscalationQueue) -> Path:
    (dated,) = sorted((queue.queue_dir / 'archive').iterdir())
    return dated


class TestPruneTombstones:
    """``archive.prune_archive`` tombstones every record it deletes, before deleting it."""

    def _seed(self, queue: EscalationQueue) -> tuple[list[Escalation], Escalation]:
        """Two records filed and resolved into one dated dir, plus one written there by hand."""
        filed = [
            _esc('esc-9177-1', level=0, severity='blocking', category='task_failure'),
            _esc('esc-9177-2', level=1, severity='critical', category='infra_issue'),
        ]
        for esc in filed:
            queue.submit(esc)
            queue.resolve(esc.id, 'handled')
        dated = _archive_dated_dir(queue)
        unindexed = _esc('esc-9177-3', level=2, severity='info', category='cleanup_needed')
        unindexed.status = 'resolved'
        write_raw_record(dated, unindexed)
        assert 'esc-9177-3' not in {e.id for e in _index_of(queue).read('9177').entries}
        return filed, unindexed

    def test_prune_tombstones_each_record_before_removing_its_dir(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        filed, unindexed = self._seed(queue)
        dated = _archive_dated_dir(queue)
        now = datetime.strptime(dated.name, '%Y-%m-%d').replace(tzinfo=UTC) + timedelta(days=40)
        tombstoned_at_rmtree: list[frozenset[str]] = []
        original = shutil.rmtree

        def watching(path: Any, *args: Any, **kwargs: Any) -> None:
            if Path(path) == dated:
                tombstoned_at_rmtree.append(_index_of(queue).read('9177').tombstoned_ids)
            original(path, *args, **kwargs)

        with patch.object(shutil, 'rmtree', watching):
            report = archive.prune_archive(queue.queue_dir, 30, now=now)

        assert not dated.exists()
        assert report.dirs_removed == 1 and report.tombstoned == 3 and report.unparseable == 0
        assert tombstoned_at_rmtree == [{'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}]
        tombs = {t.id: t for t in _index_of(queue).read('9177').tombstones}
        for esc in [*filed, unindexed]:
            assert tombs[esc.id] == IndexTombstone(
                id=esc.id, task_id='9177', pruned_at=now.isoformat(), filed_at=esc.timestamp,
                level=esc.level, category=str(esc.category), severity=str(esc.severity),
            )

        history = queue.get_task_history('9177')
        assert history.records == ()
        assert {t.id for t in history.pruned} == {'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}
        assert [t.id for t in queue.get_task_history('9177', level=2).pruned] == ['esc-9177-3']

    def test_archive_main_tombstones_too(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        self._seed(queue)
        long_ago = queue.queue_dir / 'archive' / '2020-01-01'
        _archive_dated_dir(queue).rename(long_ago)

        assert archive.main(['--queue-dir', str(queue.queue_dir), '--retention-days', '30']) == 0

        assert not long_ago.exists()
        history = EscalationQueue(queue.queue_dir).get_task_history('9177')
        assert history.records == ()
        assert {t.id for t in history.pruned} == {'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}
        assert [t.id for t in history.pruned if t.level == 2] == ['esc-9177-3']


# --------------------------------------------------------------------------
# Pass 0 of the startup sweep (boundary rows 12b and 13)
# --------------------------------------------------------------------------

_SWEEP_NOW = datetime(2026, 6, 4, tzinfo=UTC)
_RECENT_RESOLVED_AT = '2026-05-20T10:00:00+00:00'
_STALE_RESOLVED_AT = '2026-01-01T00:00:00+00:00'


def _drop_archived(queue_dir: Path, esc: Escalation, resolved_at: str) -> Path:
    """Write *esc*, resolved at *resolved_at*, into its dated archive dir by hand (no index line)."""
    esc.status = 'resolved'
    esc.resolved_at = resolved_at
    dated = queue_dir / 'archive' / resolved_at[:10]
    dated.mkdir(parents=True, exist_ok=True)
    return write_raw_record(dated, esc)


class TestStartupSweepPassZero:
    """``run_startup_sweep``'s pass 0 indexes every record on disk that has no filed line."""

    def test_hand_dropped_records_are_indexed_once_and_found(self, tmp_path: Path):
        queue_dir = tmp_path / 'queue'
        queue_dir.mkdir()
        write_raw_record(queue_dir, _esc('esc-9177-1'))
        _drop_archived(queue_dir, _esc('esc-9177-2'), _RECENT_RESOLVED_AT)
        _drop_archived(queue_dir, _esc('esc-9177-3', level=1), _RECENT_RESOLVED_AT)

        sweep.run_startup_sweep(queue_dir, now=_SWEEP_NOW)

        index = queue_module.landing_index_for(queue_dir)
        assert sorted(e.id for e in index.read('9177').entries) == [
            'esc-9177-1', 'esc-9177-2', 'esc-9177-3',
        ]
        lines = index.path_for('9177').read_text().splitlines()
        assert len(lines) == 3, lines
        assert sorted(e.id for e in EscalationQueue(queue_dir).get_by_task('9177')) == [
            'esc-9177-1', 'esc-9177-2', 'esc-9177-3',
        ]

    def test_a_divergent_id_record_is_found_by_its_task_id(self, tmp_path: Path):
        queue_dir = tmp_path / 'queue'
        queue_dir.mkdir()
        _drop_archived(queue_dir, _esc('esc-curator-1', task_id='task-curator'), _RECENT_RESOLVED_AT)

        sweep.run_startup_sweep(queue_dir, now=_SWEEP_NOW)

        found = EscalationQueue(queue_dir).get_by_task('task-curator')
        assert [e.id for e in found] == ['esc-curator-1']

    def test_a_path_traversing_task_id_is_indexed_inside_by_task(self, tmp_path: Path):
        queue_dir = tmp_path / 'queue'
        queue_dir.mkdir()
        task_id = '../../escape/..'
        _drop_archived(queue_dir, _esc('esc-escape-1', task_id=task_id), _RECENT_RESOLVED_AT)

        sweep.run_startup_sweep(queue_dir, now=_SWEEP_NOW)

        path = queue_module.landing_index_for(queue_dir).path_for(task_id)
        assert path.exists()
        assert path.resolve().parent == (queue_dir / 'by-task').resolve()
        assert [p.name for p in (queue_dir / 'by-task').iterdir()] == [path.name]
        assert [e.id for e in EscalationQueue(queue_dir).get_by_task(task_id)] == ['esc-escape-1']

    def test_a_record_with_no_task_id_is_not_indexed(self, tmp_path: Path):
        queue_dir = tmp_path / 'queue'
        queue_dir.mkdir()
        _drop_archived(queue_dir, _esc('esc-orphan-1', task_id=None), _RECENT_RESOLVED_AT)
        _drop_archived(queue_dir, _esc('esc-9177-1'), _RECENT_RESOLVED_AT)

        report = sweep.run_startup_sweep(queue_dir, now=_SWEEP_NOW)

        assert queue_module.landing_index_for(queue_dir).indexed_ids() == {'esc-9177-1'}
        assert report.index_backfilled == 1

    def test_an_index_unaware_writers_pending_record_is_indexed(self, tmp_path: Path):
        """Row 12b, second half: the next pass 0 indexes it."""
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _esc('esc-9177-1', level=1)
        queue._atomic_write(esc.id, esc.to_json(), durable=True)
        assert _index_of(queue).read('9177').entries == ()

        sweep.run_startup_sweep(queue.queue_dir, now=_SWEEP_NOW)

        assert _index_of(queue).read('9177').entries == (IndexEntry.of(esc),)
        assert queue.has_open_l1('9177')

    def test_a_record_past_retention_is_indexed_then_tombstoned_in_one_run(self, tmp_path: Path):
        queue_dir = tmp_path / 'queue'
        queue_dir.mkdir()
        stale = _esc('esc-9177-1', level=2, severity='critical')
        _drop_archived(queue_dir, stale, _STALE_RESOLVED_AT)

        sweep.run_startup_sweep(queue_dir, now=_SWEEP_NOW)

        assert not (queue_dir / 'archive' / _STALE_RESOLVED_AT[:10]).exists()
        index = queue_module.landing_index_for(queue_dir)
        assert [e.id for e in index.read('9177').entries] == ['esc-9177-1']
        history = EscalationQueue(queue_dir).get_task_history('9177')
        assert history.records == ()
        assert [(t.id, t.level, t.severity) for t in history.pruned] == [
            ('esc-9177-1', 2, 'critical'),
        ]
