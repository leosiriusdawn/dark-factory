"""What the test observer's test files share to drive it in an in-process inner pytest
session: test_df_test_observer.py (leaf O2), test_df_test_observer_load.py (leaf O3) and
test_df_test_observer_accesses.py (leaf O4) of plans/verify-result-cache-prd-a7-per-test.md.
Importable by bare name through ``tests/scripts/conftest.py``'s sys.path insert.
"""
from __future__ import annotations

import subprocess
import sys
from collections.abc import Collection
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

import df_pytest_interception as interception
import df_test_observer
from df_observation_file import FunctionId, LoadObservation, ModuleOwner, TestObservation
from df_test_observer import NotObserving, Observer

INI = '[pytest]\nasyncio_default_fixture_loop_scope = function\n'
#: The file and process calls the observer must not make during a test (I14).
GUARDED_KINDS = (interception.Read, interception.Probe, interception.Stat, interception.Listing, interception.Spawn)
#: An inner conftest that arms the verify-cache plugin, as the repository's root conftest does.
PLUGIN_ARMING_CONFTEST = '''\
from df_verify_cache_plugin import arm_verify_cache_plugin


def pytest_configure(config):
    arm_verify_cache_plugin(config)
'''


class Collector:
    """Arms the observer in the inner session, keeps what it delivered by the session's end, and
    records every file or process call a frame of the observer made during a test, from an
    item's logstart to its logfinish: I14's scope, outside which the observer reads its layout
    and writes its file."""

    def __init__(self, repo_root: Path, observations: Path | None = None) -> None:
        self.repo_root = repo_root
        self.observations = observations
        self.started: Observer | NotObserving | None = None
        self.items: dict[str, TestObservation] = {}
        self.loads: tuple[LoadObservation, ...] = ()
        self.observer_calls: list[interception.Call] = []
        self.registered: object = None
        self._in_a_test = False

    def arm(self, config: pytest.Config) -> Observer | NotObserving:
        return df_test_observer.arm(config, self.repo_root, observations=self.observations)

    def pytest_configure(self, config: pytest.Config) -> None:
        self.started = self.arm(config)
        config.add_cleanup(interception.listen(GUARDED_KINDS, self._on_call))

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        """Takes nothing from an observer writing a file, which keeps what it delivered."""
        self.registered = session.config.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME)
        if isinstance(self.started, Observer) and self.observations is None:
            self.items = {item.nodeid: item for item in self.started.take()}
            self.loads = self.started.take_loads()

    def pytest_runtest_logstart(self, nodeid: str, location: object) -> None:
        self._in_a_test = True

    def pytest_runtest_logfinish(self, nodeid: str, location: object) -> None:
        self._in_a_test = False

    def _on_call(self, call: interception.Call, frame: FrameType | None) -> None:
        if not self._in_a_test:
            return
        while frame is not None:
            if frame.f_code.co_filename == df_test_observer.__file__:
                self.observer_calls.append(call)
                return
            frame = frame.f_back


def prepare(pytester: pytest.Pytester) -> pytest.Pytester:
    """The inner tree every case starts from: the ini, the tree first on sys.path, and a ``pkg`` package."""
    pytester.makeini(INI)
    pytester.syspathinsert()
    pytester.mkpydir('pkg')
    return pytester


def track(inner: pytest.Pytester) -> None:
    """Makes the inner tree a git repository with every file it holds added to its index, so the
    observer's layout has a real tracked tree; called after the files are written."""
    for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
        subprocess.run(command, cwd=inner.path, check=True, capture_output=True)


def observe(inner: pytest.Pytester, passed: int, **files: str) -> Collector:
    """Runs the inner session over *files* with a Collector, which it returns once *passed* tests passed."""
    inner.makepyfile(**files)
    collector = Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=passed)
    return collector


def loads_of(loads: Collection[LoadObservation], path: str) -> list[LoadObservation]:
    """The loads of the first-party module at repository path *path*."""
    return [record for record in loads if isinstance(record.owner, ModuleOwner) and record.owner.path == path]


def the_load_of(loads: Collection[LoadObservation], path: str) -> LoadObservation:
    """The one load of *path*; when there is not exactly one, the failure names every load's owner."""
    found = loads_of(loads, path)
    assert len(found) == 1, (path, [record.owner for record in loads])
    return found[0]


def names(functions: Collection[FunctionId]) -> set[tuple[str, str]]:
    return {(function.path, function.qualname) for function in functions}


def sys_monitoring() -> Any:
    """Read at each call; Any because sys.monitoring is 3.12+ and pyright checks against 3.11."""
    return getattr(sys, 'monitoring', None)


def monitoring_tool_names() -> list[str | None]:
    """The holder name of each monitoring tool id, 0 to 5."""
    return [sys_monitoring().get_tool(tool) for tool in range(6)]
