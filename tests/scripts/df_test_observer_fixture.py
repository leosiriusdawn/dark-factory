"""What the test observer's two test files share to drive it in an in-process inner pytest
session: test_df_test_observer.py (leaf O2) and test_df_test_observer_load.py (leaf O3) of
plans/verify-result-cache-prd-a7-per-test.md. Importable by bare name through
``tests/scripts/conftest.py``'s sys.path insert.
"""
from __future__ import annotations

from collections.abc import Collection
from pathlib import Path
from types import FrameType

import pytest

import df_pytest_interception as interception
import df_test_observer
from df_test_observer import FunctionId, ItemTrace, LoadRecord, NotObserving, Observer

INI = '[pytest]\nasyncio_default_fixture_loop_scope = function\n'
#: The file and process calls the observer must not make once armed (I14).
GUARDED_KINDS = (interception.Read, interception.Probe, interception.Stat, interception.Listing, interception.Spawn)


class Collector:
    """Arms the observer in the inner session, keeps what it delivered by the session's end, and
    records every file or process call a frame of the observer made after it was armed (I14)."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self.started: Observer | NotObserving | None = None
        self.items: dict[str, ItemTrace] = {}
        self.loads: tuple[LoadRecord, ...] = ()
        self.observer_calls: list[interception.Call] = []
        self.registered: object = None

    def arm(self, config: pytest.Config) -> Observer | NotObserving:
        return df_test_observer.arm(config, self.repo_root)

    def pytest_configure(self, config: pytest.Config) -> None:
        self.started = self.arm(config)
        config.add_cleanup(interception.listen(GUARDED_KINDS, self._on_call))

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        self.registered = session.config.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME)
        if isinstance(self.started, Observer):
            self.items = {item.nodeid: item for item in self.started.take()}
            self.loads = self.started.take_loads()

    def _on_call(self, call: interception.Call, frame: FrameType | None) -> None:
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


def observe(inner: pytest.Pytester, passed: int, **files: str) -> Collector:
    """Runs the inner session over *files* with a Collector, which it returns once *passed* tests passed."""
    inner.makepyfile(**files)
    collector = Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=passed)
    return collector


def names(functions: Collection[FunctionId]) -> set[tuple[str, str]]:
    return {(function.path, function.qualname) for function in functions}
