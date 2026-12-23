"""Tests for the bwrap sandbox probe and command builder."""

import logging
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from shared.sandbox.bwrap import _reset_probe, build_bwrap_command, is_bwrap_available


@pytest.fixture(autouse=True)
def _reset():
    """Reset cached probe before and after each test."""
    _reset_probe()
    yield
    _reset_probe()


def _bind_pairs(cmd: list[str]) -> list[tuple[str, str]]:
    return [(cmd[i + 1], cmd[i + 2]) for i, arg in enumerate(cmd) if arg == '--bind']


class TestBuildBwrapCommandExtras:
    """argv shape only — no bwrap binary is needed."""

    def test_existing_file_extra_is_bound(self, tmp_path: Path):
        granted = tmp_path / 'granted.md'
        granted.write_text('x')

        cmd = build_bwrap_command(['true'], tmp_path / 'wt', [], writable_extras=[str(granted)])

        assert (str(granted), str(granted)) in _bind_pairs(cmd)

    def test_existing_dir_extra_is_bound(self, tmp_path: Path):
        extra = tmp_path / 'extra'
        extra.mkdir()

        cmd = build_bwrap_command(['true'], tmp_path / 'wt', [], writable_extras=[str(extra)])

        assert (str(extra), str(extra)) in _bind_pairs(cmd)

    def test_missing_extra_is_skipped_with_warning(self, tmp_path: Path, caplog):
        missing = tmp_path / 'absent.md'

        with caplog.at_level(logging.WARNING, logger='shared.sandbox.bwrap'):
            cmd = build_bwrap_command(['true'], tmp_path / 'wt', [], writable_extras=[str(missing)])

        assert str(missing) not in cmd
        assert any(str(missing) in r.getMessage() for r in caplog.records)

    def test_extras_follow_task_bind_in_given_order_before_separator(self, tmp_path: Path):
        wt = tmp_path / 'wt'
        a_file = tmp_path / 'a.md'
        a_file.write_text('a')
        b_dir = tmp_path / 'b'
        b_dir.mkdir()
        c_file = tmp_path / 'c.md'
        c_file.write_text('c')
        extras = [str(c_file), str(b_dir), str(a_file)]

        cmd = build_bwrap_command(['true'], wt, [], writable_extras=extras)

        task_dir = str((wt / '.task').resolve())
        assert [src for src, _ in _bind_pairs(cmd)] == [task_dir, *extras]
        assert cmd.index('--') > max(cmd.index(e) for e in extras)


class TestIsBwrapAvailable:
    def test_returns_false_when_not_in_path(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value=None):
            assert is_bwrap_available() is False

    def test_returns_false_on_nonzero_exit(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value='/usr/bin/bwrap'), \
             patch('shared.sandbox.bwrap.subprocess.run') as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                args=[], returncode=1, stderr=b'bwrap: setting up uid map: Permission denied',
            )
            assert is_bwrap_available() is False

    def test_returns_true_on_success(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value='/usr/bin/bwrap'), \
             patch('shared.sandbox.bwrap.subprocess.run') as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                args=[], returncode=0, stderr=b'',
            )
            assert is_bwrap_available() is True

    def test_returns_false_on_timeout(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value='/usr/bin/bwrap'), \
             patch('shared.sandbox.bwrap.subprocess.run',
                   side_effect=subprocess.TimeoutExpired(cmd='bwrap', timeout=5)):
            assert is_bwrap_available() is False

    def test_returns_false_on_oserror(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value='/usr/bin/bwrap'), \
             patch('shared.sandbox.bwrap.subprocess.run',
                   side_effect=OSError('exec format error')):
            assert is_bwrap_available() is False

    def test_caches_result(self):
        with patch('shared.sandbox.bwrap.shutil.which', return_value='/usr/bin/bwrap'), \
             patch('shared.sandbox.bwrap.subprocess.run') as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                args=[], returncode=0, stderr=b'',
            )
            assert is_bwrap_available() is True
            assert is_bwrap_available() is True
            # subprocess.run called only once despite two calls
            mock_run.assert_called_once()
