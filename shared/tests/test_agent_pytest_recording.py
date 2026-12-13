"""The env that turns on the agent pytest recorder, and its inverse."""

from __future__ import annotations

import importlib.metadata
import os
from pathlib import Path

from shared.agent_pytest_recording import (
    RECORD_DIR_ENV,
    RECORDER_DIR,
    with_agent_pytest_recording,
    without_agent_pytest_recording,
)

_RECORD_DIR = Path('/tmp/agent-pytest/abc')


def _pythonpath(*entries: str) -> str:
    return os.pathsep.join(entries)


class TestWithRecording:
    def test_returns_a_new_dict_and_leaves_the_input_unchanged(self) -> None:
        env = {'PATH': '/bin', 'PYTHONPATH': '/a'}
        before = dict(env)
        recorded = with_agent_pytest_recording(env, _RECORD_DIR)
        assert recorded is not env
        assert env == before

    def test_sets_the_record_dir_and_appends_the_recorder_last(self) -> None:
        recorded = with_agent_pytest_recording({'PYTHONPATH': _pythonpath('/a', '/b')}, _RECORD_DIR)
        assert recorded[RECORD_DIR_ENV] == str(_RECORD_DIR)
        assert recorded['PYTHONPATH'] == _pythonpath('/a', '/b', str(RECORDER_DIR))

    def test_with_no_pythonpath_the_recorder_is_the_whole_pythonpath(self) -> None:
        recorded = with_agent_pytest_recording({'PATH': '/bin'}, _RECORD_DIR)
        assert recorded['PYTHONPATH'] == str(RECORDER_DIR)

    def test_applied_twice_the_recorder_appears_once(self) -> None:
        once = with_agent_pytest_recording({'PYTHONPATH': '/a'}, _RECORD_DIR)
        twice = with_agent_pytest_recording(once, _RECORD_DIR)
        assert twice['PYTHONPATH'].split(os.pathsep).count(str(RECORDER_DIR)) == 1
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

    def test_an_env_carrying_neither_is_returned_unchanged(self) -> None:
        env = {'PATH': '/bin', 'PYTHONPATH': '/a'}
        assert without_agent_pytest_recording(env) == env


class TestRecorderDir:
    def test_holds_one_distribution_whose_pytest11_entry_point_module_exists(self) -> None:
        distributions = list(importlib.metadata.distributions(path=[str(RECORDER_DIR)]))
        assert len(distributions) == 1
        entry_points = [ep for ep in distributions[0].entry_points if ep.group == 'pytest11']
        assert len(entry_points) == 1
        assert (RECORDER_DIR / f'{entry_points[0].value}.py').is_file()
