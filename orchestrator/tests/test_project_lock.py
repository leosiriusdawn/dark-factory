"""Who owns a project now (orchestrator/project_lock.py)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from df_pytest_child_env import workspace_child_env

from orchestrator.project_lock import ProjectLocked, hold_project_lock, project_lock_path

pytestmark = pytest.mark.medium


def test_a_second_holder_is_told_who_has_it(tmp_path: Path) -> None:
    for _ in range(2):
        with hold_project_lock(tmp_path):
            for _ in range(2):  # Being refused must not wipe the holder's line.
                with pytest.raises(ProjectLocked) as locked, hold_project_lock(tmp_path):
                    pass
                assert f'PID {os.getpid()} started' in locked.value.holder
                assert locked.value.path == project_lock_path(tmp_path)
                assert str(locked.value.path) in str(locked.value)


def test_another_process_is_excluded_until_it_is_released(tmp_path: Path) -> None:
    trying = [sys.executable, '-c', (
        'import sys; from pathlib import Path; from orchestrator.project_lock import hold_project_lock\n'
        'with hold_project_lock(Path(sys.argv[1])): print("held")'), str(tmp_path)]
    with hold_project_lock(tmp_path):
        refused = subprocess.run(trying, capture_output=True, text=True, env=workspace_child_env())
    assert refused.returncode != 0
    assert f'PID {os.getpid()}' in refused.stderr
    allowed = subprocess.run(trying, capture_output=True, text=True, env=workspace_child_env())
    assert allowed.stdout == 'held\n', allowed.stderr


def test_two_projects_do_not_exclude_each_other(tmp_path: Path) -> None:
    with hold_project_lock(tmp_path / 'one'), hold_project_lock(tmp_path / 'two'):
        pass
