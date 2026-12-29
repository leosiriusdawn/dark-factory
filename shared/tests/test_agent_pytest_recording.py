"""The env that turns on the agent pytest recorder, and its inverse."""

from __future__ import annotations

import importlib.metadata
import os
import shutil
from pathlib import Path

import pytest

from shared.agent_pytest_recording import (
    RECORD_DIR_ENV,
    RECORDER_DIR,
    remove_recorder_dist_info,
    with_agent_pytest_recording,
    without_agent_pytest_recording,
    write_recorder_dist_info,
)
from shared.testing_own_time import run_on_own_time

_RECORD_DIR = Path('/tmp/agent-pytest/abc')

_OLDEST_SUPPORTED_PYTHON = '>=3.9,<3.11'

# A child's own CPU time to find or start an interpreter; a loaded host
# stretches only the wall clock, which run_on_own_time does not count.
_CHILD_OWN_TIME_BUDGET_SECS = 60.0

_LOAD_PYTEST11_ENTRY_POINTS = '''
import importlib.metadata
import sys

sys.path.insert(0, sys.argv[2])
loaded = 0
for distribution in importlib.metadata.distributions(path=[sys.argv[1]]):
    for entry_point in distribution.entry_points:
        if entry_point.group == 'pytest11':
            entry_point.load()
            loaded += 1
print(loaded)
'''


def _pythonpath(*entries: str) -> str:
    return os.pathsep.join(entries)


class TestWithRecording:
    def test_returns_a_new_dict_and_leaves_the_input_unchanged(self) -> None:
        env = {'PATH': '/bin', 'PYTHONPATH': '/a'}
        before = dict(env)
        recorded = with_agent_pytest_recording(env, _RECORD_DIR)
        assert recorded is not env
        assert env == before

    def test_sets_the_record_dir_and_appends_it_and_the_recorder_after_own_entries(self) -> None:
        recorded = with_agent_pytest_recording({'PYTHONPATH': _pythonpath('/a', '/b')}, _RECORD_DIR)
        assert recorded[RECORD_DIR_ENV] == str(_RECORD_DIR)
        assert recorded['PYTHONPATH'] == _pythonpath('/a', '/b', str(_RECORD_DIR), str(RECORDER_DIR))

    def test_with_no_pythonpath_the_record_dir_and_recorder_are_the_whole_pythonpath(self) -> None:
        recorded = with_agent_pytest_recording({'PATH': '/bin'}, _RECORD_DIR)
        assert recorded['PYTHONPATH'] == _pythonpath(str(_RECORD_DIR), str(RECORDER_DIR))

    def test_applied_twice_each_entry_appears_once(self) -> None:
        once = with_agent_pytest_recording({'PYTHONPATH': '/a'}, _RECORD_DIR)
        twice = with_agent_pytest_recording(once, _RECORD_DIR)
        entries = twice['PYTHONPATH'].split(os.pathsep)
        assert entries.count(str(RECORDER_DIR)) == 1
        assert entries.count(str(_RECORD_DIR)) == 1
        assert twice == once


class TestWithoutRecording:
    def test_inverts_an_env_with_its_own_pythonpath(self) -> None:
        env = {'PATH': '/bin', 'PYTHONPATH': _pythonpath('/a', '/b')}
        assert without_agent_pytest_recording(with_agent_pytest_recording(env, _RECORD_DIR)) == env

    def test_inverts_an_env_without_a_pythonpath(self) -> None:
        env = {'PATH': '/bin'}
        restored = without_agent_pytest_recording(with_agent_pytest_recording(env, _RECORD_DIR))
        assert restored == env
        assert 'PYTHONPATH' not in restored

    def test_drops_the_record_dir_entry_named_by_the_env_and_the_recorder_entry(self) -> None:
        env = {
            'PATH': '/bin',
            RECORD_DIR_ENV: str(_RECORD_DIR),
            'PYTHONPATH': _pythonpath('/a', str(_RECORD_DIR), '/b', str(RECORDER_DIR), '/c'),
        }
        assert without_agent_pytest_recording(env) == {'PATH': '/bin', 'PYTHONPATH': _pythonpath('/a', '/b', '/c')}

    def test_an_env_carrying_neither_is_returned_unchanged(self) -> None:
        env = {'PATH': '/bin', 'PYTHONPATH': '/a'}
        assert without_agent_pytest_recording(env) == env


class TestRecorderDistInfo:
    def test_the_written_dir_holds_one_distribution_of_the_recorder(self, tmp_path: Path) -> None:
        write_recorder_dist_info(tmp_path)
        distributions = list(importlib.metadata.distributions(path=[str(tmp_path)]))
        assert len(distributions) == 1
        assert distributions[0].metadata['Name'] == 'df-agent-pytest-recorder'

    def test_its_pytest11_entry_point_names_a_module_in_the_recorder_dir(self, tmp_path: Path) -> None:
        write_recorder_dist_info(tmp_path)
        (distribution,) = importlib.metadata.distributions(path=[str(tmp_path)])
        entry_points = [ep for ep in distribution.entry_points if ep.group == 'pytest11']
        assert len(entry_points) == 1
        assert (RECORDER_DIR / f'{entry_points[0].value}.py').is_file()

    def test_writing_twice_still_yields_one_distribution(self, tmp_path: Path) -> None:
        write_recorder_dist_info(tmp_path)
        write_recorder_dist_info(tmp_path)
        assert len(list(importlib.metadata.distributions(path=[str(tmp_path)]))) == 1

    def test_the_tree_tracks_no_dist_info(self) -> None:
        assert list(importlib.metadata.distributions(path=[str(RECORDER_DIR)])) == []

    def test_removing_it_leaves_the_dir_empty_and_tolerates_a_second_call(self, tmp_path: Path) -> None:
        write_recorder_dist_info(tmp_path)
        remove_recorder_dist_info(tmp_path)
        assert list(tmp_path.iterdir()) == []
        remove_recorder_dist_info(tmp_path)


def _old_python() -> str:
    if shutil.which('uv') is None:
        pytest.skip(f'uv is not on PATH to find a Python {_OLDEST_SUPPORTED_PYTHON}')
    found = run_on_own_time(
        ['uv', 'python', 'find', '--no-project', '--no-python-downloads', _OLDEST_SUPPORTED_PYTHON],
        budget=_CHILD_OWN_TIME_BUDGET_SECS,
    )
    if found.returncode != 0:
        pytest.skip(f'uv found no Python {_OLDEST_SUPPORTED_PYTHON}: {found.stderr.strip()}')
    return found.stdout.strip()


class TestRecorderInterpreterFloor:
    @pytest.mark.host
    @pytest.mark.defect('review:12334:73b8bd76f194')
    def test_its_entry_point_loads_under_python_3_9(self, tmp_path: Path) -> None:
        python = _old_python()
        write_recorder_dist_info(tmp_path)
        loaded = run_on_own_time(
            [python, '-I', '-c', _LOAD_PYTEST11_ENTRY_POINTS, str(tmp_path), str(RECORDER_DIR)],
            budget=_CHILD_OWN_TIME_BUDGET_SECS,
            env={},
        )
        assert loaded.returncode == 0, loaded.stderr
        assert loaded.stdout.strip() == '1', loaded.stderr
        assert loaded.stderr == ''
