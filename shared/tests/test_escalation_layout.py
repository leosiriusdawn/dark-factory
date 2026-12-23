"""Contract tests for ``shared.escalation_layout``."""

from __future__ import annotations

from pathlib import Path

import pytest

from shared import escalation_layout


def test_terminal_status_names_are_resolved_and_dismissed():
    assert escalation_layout.RESOLVED == 'resolved'
    assert escalation_layout.DISMISSED == 'dismissed'
    assert {'resolved', 'dismissed'} == escalation_layout.TERMINAL_STATUS_NAMES
    assert isinstance(escalation_layout.TERMINAL_STATUS_NAMES, frozenset)


class TestArchiveDirForDate:
    def test_tz_aware_iso_returns_path_without_creating_it(self, tmp_path: Path):
        result = escalation_layout.archive_dir_for_date(
            tmp_path, '2026-04-23T10:29:11.225972+00:00'
        )
        assert result == tmp_path / 'archive' / '2026-04-23'
        assert not result.exists()

    def test_naive_iso_is_taken_as_utc(self, tmp_path: Path):
        result = escalation_layout.archive_dir_for_date(tmp_path, '2026-04-23T10:29:11')
        assert result == tmp_path / 'archive' / '2026-04-23'

    def test_non_utc_tz_bucketed_by_utc_date(self, tmp_path: Path):
        # 2026-04-24T01:00+05:00 is 2026-04-23T20:00 UTC.
        result = escalation_layout.archive_dir_for_date(
            tmp_path, '2026-04-24T01:00:00+05:00'
        )
        assert result == tmp_path / 'archive' / '2026-04-23'


def _write_record(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text('{"status": "resolved"}')
    return path


class TestLocateRecord:
    """``locate_record``: the queue root first, then the newest dated archive dir."""

    _ID = 'esc-1-1'

    def test_root_copy_wins_over_archived_copy(self, tmp_path: Path):
        root = _write_record(tmp_path / f'{self._ID}.json')
        _write_record(tmp_path / 'archive' / '2026-07-16' / f'{self._ID}.json')
        assert escalation_layout.locate_record(tmp_path, self._ID) == root

    def test_archived_copy_is_at_archive_dir_for_date(self, tmp_path: Path):
        ts = '2026-07-16T10:00:00+00:00'
        expected = escalation_layout.archive_dir_for_date(tmp_path, ts) / f'{self._ID}.json'
        _write_record(expected)
        assert escalation_layout.locate_record(tmp_path, self._ID) == expected

    def test_newest_dated_dir_wins(self, tmp_path: Path):
        _write_record(tmp_path / 'archive' / '2026-07-15' / f'{self._ID}.json')
        newest = _write_record(tmp_path / 'archive' / '2026-07-16' / f'{self._ID}.json')
        assert escalation_layout.locate_record(tmp_path, self._ID) == newest

    def test_unknown_id_is_none_when_archive_exists(self, tmp_path: Path):
        _write_record(tmp_path / 'archive' / '2026-07-16' / 'esc-other-1.json')
        assert escalation_layout.locate_record(tmp_path, self._ID) is None

    @pytest.mark.parametrize('layout', ['queue_dir_missing', 'no_archive', 'archive_is_file'])
    def test_missing_dirs_mean_absent(self, tmp_path: Path, layout: str):
        queue_dir = tmp_path / 'escalations'
        if layout != 'queue_dir_missing':
            queue_dir.mkdir()
        if layout == 'archive_is_file':
            (queue_dir / 'archive').write_text('not a directory')
        assert escalation_layout.locate_record(queue_dir, self._ID) is None

    @pytest.mark.parametrize(
        'relative',
        ['archive/stray', 'archive/by-task', 'archive/2026-07-16/sub'],
    )
    def test_non_dated_archive_children_are_not_read(self, tmp_path: Path, relative: str):
        _write_record(tmp_path / relative / f'{self._ID}.json')
        assert escalation_layout.locate_record(tmp_path, self._ID) is None
