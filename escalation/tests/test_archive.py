"""Tests for escalation.archive module."""

from __future__ import annotations

import dataclasses
import errno
import json
import logging
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _landing_index_records import consolidate_archive, index_of, task_record
from _raw_records import write_raw_record
from _scan_race_helpers import concurrently_pruned_rmtree, pruning_read_text
from df_pytest_child_env import workspace_child_env

from escalation import archive
from escalation.landing_index import IndexTombstone, LandingIndex
from escalation.models import Escalation
from escalation.queue import EscalationQueue

pytestmark = pytest.mark.medium


class TestArchiveDirForDate:
    """archive_dir_for_date() computes the archive subdirectory for a resolved_at timestamp."""

    def test_tz_aware_iso_returns_correct_path(self, tmp_path: Path):
        """Timezone-aware ISO string yields archive/YYYY-MM-DD subpath without creating it."""
        result = archive.archive_dir_for_date(
            tmp_path, '2026-04-23T10:29:11.225972+00:00'
        )
        expected = tmp_path / 'archive' / '2026-04-23'
        assert result == expected
        # Must NOT create the directory
        assert not expected.exists()

    def test_naive_iso_returns_correct_path(self, tmp_path: Path):
        """Naive ISO string (no timezone) also yields the correct YYYY-MM-DD path."""
        result = archive.archive_dir_for_date(tmp_path, '2026-04-23T10:29:11')
        expected = tmp_path / 'archive' / '2026-04-23'
        assert result == expected

    def test_non_utc_tz_bucketed_by_utc_date(self, tmp_path: Path):
        """Non-UTC tz-aware timestamps are normalised to UTC before extracting the date.

        2026-04-24T01:00:00+05:00  ==  2026-04-23T20:00:00 UTC
        Without normalisation the local date (2026-04-24) would be used — wrong bucket.
        """
        result = archive.archive_dir_for_date(tmp_path, '2026-04-24T01:00:00+05:00')
        expected = tmp_path / 'archive' / '2026-04-23'
        assert result == expected


def _make_dummy_esc_file(directory: Path, name: str = 'esc-1-1.json') -> Path:
    """Create a placeholder esc-*.json in *directory* and return its path."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(json.dumps({'id': name.removesuffix('.json'), 'task_id': '1'}))
    return path


class TestPruneArchive:
    """archive.prune_archive() removes dated subdirs older than retention_days."""

    def _now(self) -> datetime:
        return datetime(2026, 4, 23, tzinfo=UTC)

    def _make_archive_subdirs(self, tmp_path: Path, dates: list[str]) -> None:
        """Create archive/<date>/esc-1-1.json for each date string."""
        for date in dates:
            _make_dummy_esc_file(tmp_path / 'archive' / date)

    def test_prunes_subdirs_older_than_retention(self, tmp_path: Path):
        """Subdirs more than retention_days old are removed."""
        self._make_archive_subdirs(
            tmp_path, ['2026-03-01', '2026-03-15', '2026-04-20', '2026-04-23']
        )

        archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not (tmp_path / 'archive' / '2026-03-01').exists()
        assert not (tmp_path / 'archive' / '2026-03-15').exists()
        assert (tmp_path / 'archive' / '2026-04-20').exists()
        assert (tmp_path / 'archive' / '2026-04-23').exists()

    def test_keeps_recent_subdirs(self, tmp_path: Path):
        """Subdirs exactly at the retention boundary are kept (not-strict less-than)."""
        # 2026-04-23 - 30 days = 2026-03-24; boundary subdir should be kept
        self._make_archive_subdirs(tmp_path, ['2026-03-24', '2026-03-23'])

        archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        # Exactly at cutoff (parsed date == cutoff): not strictly less-than → kept
        assert (tmp_path / 'archive' / '2026-03-24').exists()
        # One day before cutoff: strictly older → removed
        assert not (tmp_path / 'archive' / '2026-03-23').exists()

    def test_skips_non_date_entries(self, tmp_path: Path):
        """Non-YYYY-MM-DD entries (files, dirs) are left untouched."""
        archive_dir = tmp_path / 'archive'
        archive_dir.mkdir(parents=True)
        (archive_dir / 'README.md').write_text('notes')
        loose = archive_dir / 'esc-99-1.json'
        loose.write_text('{}')
        weird_dir = archive_dir / 'weird-dir'
        weird_dir.mkdir()

        archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert (archive_dir / 'README.md').exists()
        assert loose.exists()
        assert weird_dir.exists()

    def test_report_counts_removed_dirs(self, tmp_path: Path):
        """prune_archive()'s PruneReport counts the dated dirs it removed."""
        self._make_archive_subdirs(
            tmp_path, ['2026-03-01', '2026-03-15', '2026-04-20']
        )

        report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert report.dirs_removed == 2  # 2026-03-01 and 2026-03-15 removed

    def test_subdir_pruned_concurrently_before_rmtree_is_skipped_not_counted(
        self, tmp_path: Path, caplog
    ):
        """A subdir another prune removed first is skipped, not counted, and logged at DEBUG."""
        self._make_archive_subdirs(
            tmp_path, ['2026-03-01', '2026-03-15', '2026-04-20']
        )
        doomed = tmp_path / 'archive' / '2026-03-01'

        with (
            caplog.at_level(logging.DEBUG, logger='escalation.archive'),
            patch.object(shutil, 'rmtree', concurrently_pruned_rmtree(doomed)),
        ):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert report.dirs_removed == 1, 'only 2026-03-15 was removed by this call'
        assert not doomed.exists()
        assert not (tmp_path / 'archive' / '2026-03-15').exists()
        assert (tmp_path / 'archive' / '2026-04-20').exists()
        archive_records = [r for r in caplog.records if r.name == 'escalation.archive']
        assert any(
            r.levelno == logging.DEBUG and str(doomed) in r.getMessage()
            for r in archive_records
        ), [r.getMessage() for r in archive_records]
        assert not any(
            r.levelno == logging.INFO and str(doomed) in r.getMessage()
            for r in archive_records
        ), [r.getMessage() for r in archive_records]

    def test_enoent_while_subdir_still_present_is_reraised(self, tmp_path: Path):
        """An ENOENT about something other than the subdir itself stays loud."""
        self._make_archive_subdirs(tmp_path, ['2026-03-01'])
        doomed = tmp_path / 'archive' / '2026-03-01'
        original = shutil.rmtree

        def failing(path: Any, *args: Any, **kwargs: Any) -> None:
            if Path(path) == doomed:
                raise FileNotFoundError(
                    errno.ENOENT, 'No such file or directory', str(doomed / 'esc-1-1.json')
                )
            return original(path, *args, **kwargs)

        with (
            patch.object(shutil, 'rmtree', failing),
            pytest.raises(FileNotFoundError),
        ):
            archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert doomed.exists()


def _write_record(directory: Path, esc_id: str, task_id: str = '1') -> Escalation:
    """Write a real, parseable resolved record into *directory* and return it."""
    directory.mkdir(parents=True, exist_ok=True)
    esc = Escalation(
        id=esc_id, task_id=task_id, agent_role='orchestrator', severity='blocking',
        category='task_failure', summary='Something failed', status='resolved',
    )
    (directory / f'{esc_id}.json').write_text(esc.to_json())
    return esc


class TestPruneArchiveTombstones:
    """prune_archive tombstones what it deletes and reports a frozen PruneReport (task 9177)."""

    def _now(self) -> datetime:
        return datetime(2026, 4, 23, tzinfo=UTC)

    def test_returns_a_frozen_prune_report(self, tmp_path: Path):
        old = tmp_path / 'archive' / '2026-03-01'
        _write_record(old, 'esc-1-1')
        _write_record(old, 'esc-1-2')
        _make_dummy_esc_file(old, 'esc-1-3.json')

        report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert report == archive.PruneReport(dirs_removed=1, tombstoned=2, unparseable=1)
        attr = 'dirs_removed'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(report, attr, 0)

    def test_unparseable_record_gets_an_id_only_tombstone(self, tmp_path: Path, caplog):
        old = tmp_path / 'archive' / '2026-03-01'
        placeholder = _make_dummy_esc_file(old)

        with caplog.at_level(logging.WARNING):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert (report.dirs_removed, report.tombstoned, report.unparseable) == (1, 0, 1)
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(str(placeholder) in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]
        lines = (tmp_path / 'by-task' / 'u-esc-1-1.jsonl').read_text().splitlines()
        assert len(lines) == 1
        payload = json.loads(lines[0])
        payload.pop('kind')
        assert payload == {'id': 'esc-1-1', 'pruned_at': self._now().isoformat()}

    def test_a_failed_tombstone_append_keeps_the_dir(self, tmp_path: Path, caplog):
        old = tmp_path / 'archive' / '2026-03-01'
        _write_record(old, 'esc-1-1')
        older = tmp_path / 'archive' / '2026-02-01'
        _write_record(older, 'esc-2-1', task_id='2')
        original = LandingIndex.append_tombstones

        def failing(self: LandingIndex, tombstones: Any) -> None:
            tombstones = list(tombstones)
            if any(t.id == 'esc-1-1' for t in tombstones):
                raise OSError(28, 'No space left on device')
            original(self, tombstones)

        with (
            caplog.at_level(logging.WARNING, logger='escalation.archive'),
            patch.object(LandingIndex, 'append_tombstones', failing),
        ):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert old.exists() and (old / 'esc-1-1.json').exists()
        assert not older.exists()
        assert (report.dirs_removed, report.tombstoned) == (1, 1)
        warnings = [r for r in caplog.records if r.name == 'escalation.archive' and r.levelno == logging.WARNING]
        assert any(str(old) in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]

    def test_a_record_pruned_concurrently_before_its_parse_is_skipped(self, tmp_path: Path):
        old = tmp_path / 'archive' / '2026-03-01'
        doomed = _write_record(old, 'esc-1-1')
        _write_record(old, 'esc-1-2')

        with patch.object(Path, 'read_text', pruning_read_text(old / f'{doomed.id}.json')):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert report.dirs_removed == 0, 'the concurrent prune removed the dir, not this call'
        assert not list(tmp_path.glob('by-task/u-*.jsonl')), 'a vanished record is skipped, not tombstoned by id'

    def test_an_unreadable_record_gets_an_id_only_tombstone_and_the_dir_is_pruned(
        self, tmp_path: Path, caplog,
    ):
        old = tmp_path / 'archive' / '2026-03-01'
        _write_record(old, 'esc-1-1')
        _write_record(old, 'esc-1-2')
        unreadable = old / 'esc-1-2.json'
        original = Path.read_text

        def denied(self: Path, *args: Any, **kwargs: Any) -> str:
            if self == unreadable:
                raise PermissionError(errno.EACCES, 'Permission denied', str(self))
            return original(self, *args, **kwargs)

        with caplog.at_level(logging.WARNING), patch.object(Path, 'read_text', denied):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert report == archive.PruneReport(dirs_removed=1, tombstoned=1, unparseable=1)
        assert [t.id for t in LandingIndex(tmp_path / 'by-task').read('1').tombstones] == ['esc-1-1']
        assert (tmp_path / 'by-task' / 'u-esc-1-2.jsonl').exists()
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(str(unreadable) in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]

    def test_a_record_a_tombstone_line_cannot_hold_gets_an_id_only_tombstone(
        self, tmp_path: Path, caplog,
    ):
        """A parseable record whose level is not an int would write a line no read accepts."""
        old = tmp_path / 'archive' / '2026-03-01'
        good = _write_record(old, 'esc-1-1')
        bad = old / 'esc-1-2.json'
        bad.write_text(json.dumps({**good.to_dict(), 'id': 'esc-1-2', 'level': '1'}))

        with caplog.at_level(logging.WARNING, logger='escalation.archive'):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert report == archive.PruneReport(dirs_removed=1, tombstoned=1, unparseable=1)
        assert [t.id for t in LandingIndex(tmp_path / 'by-task').read('1').tombstones] == ['esc-1-1']
        assert (tmp_path / 'by-task' / 'u-esc-1-2.jsonl').exists()
        warnings = [r for r in caplog.records if r.name == 'escalation.archive' and r.levelno == logging.WARNING]
        assert any(str(bad) in r.getMessage() for r in warnings), [r.getMessage() for r in warnings]

    @pytest.mark.parametrize('document', ['[]', 'null', '"x"', '7'])
    def test_a_json_non_object_record_is_pruned_with_an_id_only_tombstone(
        self, tmp_path: Path, document: str,
    ):
        old = tmp_path / 'archive' / '2026-03-01'
        old.mkdir(parents=True)
        (old / 'esc-1-1.json').write_text(document)

        report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert report == archive.PruneReport(dirs_removed=1, tombstoned=0, unparseable=1)
        assert (tmp_path / 'by-task' / 'u-esc-1-1.jsonl').exists()

    def test_a_dir_pruned_concurrently_before_rmtree_is_not_counted(self, tmp_path: Path):
        old = tmp_path / 'archive' / '2026-03-01'
        _write_record(old, 'esc-1-1')

        with patch.object(shutil, 'rmtree', concurrently_pruned_rmtree(old)):
            report = archive.prune_archive(tmp_path, retention_days=30, now=self._now())

        assert not old.exists()
        assert report == archive.PruneReport(dirs_removed=0, tombstoned=0, unparseable=0)


#: A fixed dated dir for queue-filed records, and a prune time past its retention.
_PRUNE_DAY = '2026-01-01'
_PRUNE_NOW = datetime(2026, 3, 1, tzinfo=UTC)


class TestPruneTombstonesQueueFiledRecords:
    """prune_archive over records the queue filed and indexed: each tombstoned before its dir goes (row 14)."""

    def _seed(self, queue: EscalationQueue, day: str = _PRUNE_DAY) -> tuple[list[Escalation], Escalation, Path]:
        """Two records filed and resolved, plus one written by hand, all in ``archive/<day>/``."""
        filed = [
            task_record('esc-9177-1', level=0, severity='blocking', category='task_failure'),
            task_record('esc-9177-2', level=1, severity='critical', category='infra_issue'),
        ]
        for esc in filed:
            queue.submit(esc)
            queue.resolve(esc.id, 'handled')
        dated = consolidate_archive(queue.queue_dir, day)
        unindexed = task_record('esc-9177-3', level=2, severity='info', category='cleanup_needed')
        unindexed.status = 'resolved'
        write_raw_record(dated, unindexed)
        assert 'esc-9177-3' not in {e.id for e in index_of(queue).read('9177').entries}
        return filed, unindexed, dated

    def test_prune_tombstones_each_record_before_removing_its_dir(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        filed, unindexed, dated = self._seed(queue)
        tombstoned_at_rmtree: list[frozenset[str]] = []
        original = shutil.rmtree

        def watching(path: Any, *args: Any, **kwargs: Any) -> None:
            if Path(path) == dated:
                tombstoned_at_rmtree.append(index_of(queue).read('9177').tombstoned_ids)
            original(path, *args, **kwargs)

        with patch.object(shutil, 'rmtree', watching):
            report = archive.prune_archive(queue.queue_dir, 30, now=_PRUNE_NOW)

        assert not dated.exists()
        assert report == archive.PruneReport(dirs_removed=1, tombstoned=3, unparseable=0)
        assert tombstoned_at_rmtree == [{'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}]
        tombs = {t.id: t for t in index_of(queue).read('9177').tombstones}
        for esc in [*filed, unindexed]:
            assert tombs[esc.id] == IndexTombstone(
                id=esc.id, task_id='9177', pruned_at=_PRUNE_NOW.isoformat(), filed_at=esc.timestamp,
                level=esc.level, category=str(esc.category), severity=str(esc.severity),
            )

        history = queue.get_task_history('9177')
        assert history.records == ()
        assert {t.id for t in history.pruned} == {'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}
        assert [t.id for t in queue.get_task_history('9177', level=2).pruned] == ['esc-9177-3']

    def test_archive_main_tombstones_too(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        _filed, _unindexed, long_ago = self._seed(queue, day='2020-01-01')

        assert archive.main(['--queue-dir', str(queue.queue_dir), '--retention-days', '30']) == 0

        assert not long_ago.exists()
        history = EscalationQueue(queue.queue_dir).get_task_history('9177')
        assert history.records == ()
        assert {t.id for t in history.pruned} == {'esc-9177-1', 'esc-9177-2', 'esc-9177-3'}
        assert [t.id for t in history.pruned if t.level == 2] == ['esc-9177-3']


class TestArchiveCli:
    """python -m escalation.archive CLI entry point (in-process via archive.main())."""

    def test_cli_returns_zero_and_prunes_via_main(self, tmp_path: Path, caplog):
        """archive.main() prunes old archive subdir, returns 0, and logs count."""
        old_dir = tmp_path / 'archive' / '2026-03-01'
        old_dir.mkdir(parents=True)
        (old_dir / 'esc-1-1.json').write_text('{}')

        with caplog.at_level(logging.INFO, logger='escalation.archive'):
            result = archive.main(['--queue-dir', str(tmp_path), '--retention-days', '30'])

        assert result == 0
        assert not old_dir.exists()
        assert any(
            'Pruned 1 archive dir(s) older than 30 days' in r.getMessage() for r in caplog.records
        ), f'Expected pruned-count log; got: {[r.getMessage() for r in caplog.records]}'

    def test_cli_missing_queue_dir_returns_2_and_logs_error(self, tmp_path: Path, caplog):
        """archive.main() returns 2 and logs an error when --queue-dir does not exist."""
        missing = tmp_path / 'no-such-dir'

        with caplog.at_level(logging.ERROR, logger='escalation.archive'):
            result = archive.main(['--queue-dir', str(missing)])

        assert result == 2
        assert any(
            'queue-dir does not exist' in r.getMessage() for r in caplog.records
        ), f'Expected missing-dir error log; got: {[r.getMessage() for r in caplog.records]}'

    def test_main_block_shell_exit_code_is_2_for_missing_queue_dir(self):
        """The __main__ guard propagates main()'s return value via sys.exit().

        Smoke-tests that `sys.exit(main())` in the __main__ block is wired
        correctly — if it were written as just `main()`, the shell exit code
        would be 0 even on error because sys.exit would never be called.
        """
        proc = subprocess.run(
            [sys.executable, '-m', 'escalation.archive', '--queue-dir', '/no/such/path'],
            capture_output=True, text=True, env=workspace_child_env(),
        )
        assert proc.returncode == 2, proc.stderr
