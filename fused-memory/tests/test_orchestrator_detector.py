"""Tests for the flock-based orchestrator liveness probe.

``is_orchestrator_lock_held`` reads whether some process holds a flock on
``<project_root>/data/orchestrator/orchestrator.lock``. flock is per open
file description, so a lock held on a separate ``open()`` in this process
conflicts with the probe exactly as the orchestrator's own lock does.
"""

from __future__ import annotations

import fcntl
import os
from pathlib import Path

import pytest
from _import_closure import SRC, modules_loaded_by_importing

from fused_memory.utils.orchestrator_detector import (
    is_orchestrator_live_for,
    is_orchestrator_lock_held,
)

pytestmark = pytest.mark.medium


def _fused_memory_units_other_than_utils() -> tuple[str, ...]:
    package = SRC / 'fused_memory'
    units = {
        entry.stem
        for entry in package.iterdir()
        if (entry.suffix == '.py' and entry.name != '__init__.py')
        or (entry / '__init__.py').is_file()
    }
    return tuple(f'fused_memory.{unit}' for unit in sorted(units - {'utils'}))


def _lock_path(root: Path) -> Path:
    lock_dir = root / 'data' / 'orchestrator'
    lock_dir.mkdir(parents=True, exist_ok=True)
    return lock_dir / 'orchestrator.lock'


def test_missing_lock_file_reads_not_held(tmp_path):
    assert is_orchestrator_lock_held(str(tmp_path)) is False


def test_unheld_lock_file_reads_not_held(tmp_path):
    _lock_path(tmp_path).write_text('')

    assert is_orchestrator_lock_held(tmp_path) is False


def test_exclusively_held_lock_reads_held(tmp_path):
    lock_path = _lock_path(tmp_path)
    lock_path.write_text('')
    holder = lock_path.open('r+b')
    try:
        fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert is_orchestrator_lock_held(str(tmp_path)) is True
    finally:
        holder.close()


def test_unopenable_lock_path_reads_not_held(tmp_path):
    _lock_path(tmp_path).mkdir()

    assert is_orchestrator_lock_held(tmp_path) is False


def test_lock_naming_this_process_reads_live(tmp_path):
    _lock_path(tmp_path).write_text(f'PID {os.getpid()} started 2026-10-10T00:00:00+00:00\n')

    assert is_orchestrator_live_for(tmp_path) is True


def test_lock_naming_a_pid_no_pid_t_can_hold_reads_not_live(tmp_path):
    _lock_path(tmp_path).write_text('PID 100000000000000000000 started 2026-10-10T00:00:00+00:00\n')

    assert is_orchestrator_live_for(tmp_path) is False


def test_the_detector_lives_in_utils_and_loads_no_other_fused_memory_unit():
    other_units = _fused_memory_units_other_than_utils()
    assert {'fused_memory.config', 'fused_memory.services', 'fused_memory.server'} <= set(other_units)

    probe = modules_loaded_by_importing('fused_memory.utils.orchestrator_detector', other_units)

    assert Path(probe.file).resolve() == SRC / 'fused_memory' / 'utils' / 'orchestrator_detector.py'
    assert probe.loaded == ()
