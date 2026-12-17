"""The process-wide durability selection and the file-fsync helper it governs."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from shared.durability import Durability, durable_fsync, selected_durability, use_durability


def test_production_durability_is_selected_by_default():
    assert selected_durability() is Durability.FULL


def test_a_nested_selection_restores_the_enclosing_one():
    with use_durability(Durability.SCRATCH):
        with use_durability(Durability.FULL):
            assert selected_durability() is Durability.FULL
        assert selected_durability() is Durability.SCRATCH
    assert selected_durability() is Durability.FULL


def test_a_raising_body_still_restores_the_selection():
    with pytest.raises(ValueError, match='boom'), use_durability(Durability.SCRATCH):
        raise ValueError('boom')
    assert selected_durability() is Durability.FULL


class _FsyncRecorder:
    """Records each fd handed to ``os.fsync`` and delegates to the real call."""

    def __init__(self) -> None:
        self.fds: list[int] = []
        self._real = os.fsync

    def __call__(self, fd: int) -> None:
        self.fds.append(fd)
        self._real(fd)


@pytest.fixture
def fsyncs(monkeypatch: pytest.MonkeyPatch) -> _FsyncRecorder:
    recorder = _FsyncRecorder()
    monkeypatch.setattr(os, 'fsync', recorder)
    return recorder


def _open_fd(tmp_path: Path) -> int:
    path = tmp_path / 'f'
    path.write_text('x', encoding='utf-8')
    return os.open(path, os.O_RDONLY)


def test_durable_fsync_fsyncs_the_fd_once_under_full(tmp_path: Path, fsyncs: _FsyncRecorder):
    fd = _open_fd(tmp_path)
    try:
        durable_fsync(fd)
    finally:
        os.close(fd)
    assert fsyncs.fds == [fd]


def test_durable_fsync_skips_the_fsync_under_scratch(tmp_path: Path, fsyncs: _FsyncRecorder):
    fd = _open_fd(tmp_path)
    try:
        with use_durability(Durability.SCRATCH):
            durable_fsync(fd)
    finally:
        os.close(fd)
    assert fsyncs.fds == []
