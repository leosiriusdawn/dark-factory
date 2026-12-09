"""The function tracer (``df_test_observer``): which first-party functions each test ran
(plans/verify-result-cache-prd-a7-per-test.md, leaf O2).

Every case drives an in-process inner pytest session (``pytester.runpytest_inprocess``),
so the module stays on the gate. In-process, the observer is armed through its own public
seam, ``df_test_observer.arm(config, repo_root)``, with the inner tree as the repository.
"""
from __future__ import annotations

import sys
from collections.abc import Collection
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

import df_pytest_interception as interception
import df_test_observer
from df_test_observer import FunctionId, FunctionTracer, ItemFunctions

pytestmark = pytest.mark.medium

_INI = '[pytest]\nasyncio_default_fixture_loop_scope = function\n'
_GUARDED_KINDS = (interception.Read, interception.Probe, interception.Stat, interception.Listing, interception.Spawn)


class _Collector:
    """Arms the observer in the inner session, keeps what it delivered, and records every
    file or process call a frame of the observer made after it was armed (I14)."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self.started: FunctionTracer | df_test_observer.NotObserving | None = None
        self.records: dict[str, ItemFunctions] = {}
        self.observer_calls: list[interception.Call] = []

    def pytest_configure(self, config: pytest.Config) -> None:
        self.started = df_test_observer.arm(config, self.repo_root)
        config.add_cleanup(interception.listen(_GUARDED_KINDS, self._on_call))

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        if isinstance(self.started, FunctionTracer):
            self.records = {record.nodeid: record for record in self.started.take()}

    def _on_call(self, call: interception.Call, frame: FrameType | None) -> None:
        while frame is not None:
            if frame.f_code.co_filename == df_test_observer.__file__:
                self.observer_calls.append(call)
                return
            frame = frame.f_back


def _names(functions: Collection[FunctionId]) -> set[tuple[str, str]]:
    return {(function.path, function.qualname) for function in functions}


def _tool_count(name: str) -> int:
    monitoring: Any = getattr(sys, 'monitoring', None)
    return sum(monitoring.get_tool(tool) == name for tool in range(6))


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    pytester.makeini(_INI)
    pytester.syspathinsert()
    pytester.mkpydir('pkg')
    return pytester


_HELPERS = '''\
def only_first():
    return 1


def shared():
    return 2


def at_import():
    return 3


class Helper:
    def method(self):
        return 4
'''

_TESTS = '''\
from pkg import helpers

helpers.at_import()


def test_one():
    helpers.only_first()
    helpers.shared()
    helpers.Helper().method()


def test_two():
    helpers.shared()
'''


class TestEachTestsOwnFunctions:
    @pytest.fixture
    def run(self, inner: pytest.Pytester) -> tuple[_Collector, pytest.RunResult]:
        inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
        collector = _Collector(inner.path)
        result = inner.runpytest_inprocess(plugins=[collector])
        result.assert_outcomes(passed=2)
        return collector, result

    def test_a_test_holds_the_helpers_it_ran_and_each_test_is_rearmed(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        one = _names(collector.records['test_inner.py::test_one'].functions)
        two = _names(collector.records['test_inner.py::test_two'].functions)
        assert ('pkg/helpers.py', 'only_first') in one
        assert ('pkg/helpers.py', 'only_first') not in two
        assert ('pkg/helpers.py', 'shared') in one
        assert ('pkg/helpers.py', 'shared') in two

    def test_a_helper_run_only_at_collection_is_in_no_test(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        assert all(('pkg/helpers.py', 'at_import') not in _names(record.functions) for record in collector.records.values())

    def test_a_method_is_named_by_its_repo_path_qualname_and_def_line(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        def_line = _HELPERS.splitlines().index('    def method(self):') + 1
        method = FunctionId('pkg/helpers.py', 'Helper.method', def_line)
        assert method in collector.records['test_inner.py::test_one'].functions

    def test_nothing_outside_the_repository_is_recorded(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        recorded = [function for record in collector.records.values() for function in record.functions]
        assert recorded
        assert not [function for function in recorded if function.path.startswith(('/', '..'))]
        assert not [function for function in recorded if function.path.endswith('df_test_observer.py')]

    def test_the_observer_opens_nothing_once_armed(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        assert collector.observer_calls == []


def test_the_tool_id_is_held_while_armed_and_released_at_cleanup(inner: pytest.Pytester) -> None:
    inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
    before = _tool_count(df_test_observer.TOOL_NAME)
    collector = _Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=2)
    assert isinstance(collector.started, FunctionTracer)
    assert _tool_count(df_test_observer.TOOL_NAME) == before


def _observe(inner: pytest.Pytester, passed: int, **files: str) -> _Collector:
    inner.makepyfile(**files)
    collector = _Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=passed)
    return collector


_GENS = '''\
import asyncio

HELD = {}


def cleanup():
    return 'cleaned'


def on_cancel():
    return 'cancelled'


def gen_resumed():
    yield 1
    cleanup()
    yield 2


def gen_closed():
    try:
        yield 1
    finally:
        cleanup()


async def coro():
    try:
        await asyncio.sleep(3600)
    finally:
        on_cancel()


def parked(entered, release):
    entered.set()
    release.wait()
'''

_EARLIER_STARTED = '''\
import asyncio
import contextlib
import threading

from pkg import gens


def test_one():
    resumed, closed = gens.gen_resumed(), gens.gen_closed()
    next(resumed)
    next(closed)
    loop = asyncio.new_event_loop()
    task = loop.create_task(gens.coro())
    loop.run_until_complete(asyncio.sleep(0))
    entered, release = threading.Event(), threading.Event()
    thread = threading.Thread(target=gens.parked, args=(entered, release), daemon=True)
    thread.start()
    entered.wait()
    gens.HELD.update(resumed=resumed, closed=closed, loop=loop, task=task, release=release, thread=thread)


def test_two():
    held = gens.HELD
    next(held['resumed'])
    held['closed'].close()
    held['task'].cancel()
    with contextlib.suppress(asyncio.CancelledError):
        held['loop'].run_until_complete(held['task'])
    held['loop'].close()
    held['release'].set()
    held['thread'].join()
'''


class TestFunctionsAnEarlierTestStarted:
    """Row 38: a generator, coroutine or thread an earlier test started, which a later test drives."""

    @pytest.fixture
    def records(self, inner: pytest.Pytester) -> dict[str, ItemFunctions]:
        return _observe(inner, 2, **{'pkg/gens': _GENS, 'test_inner': _EARLIER_STARTED}).records

    def test_what_the_later_test_resumed_closed_or_cancelled_is_its_own(self, records: dict[str, ItemFunctions]) -> None:
        two = _names(records['test_inner.py::test_two'].functions)
        for name in ('gen_resumed', 'gen_closed', 'coro', 'cleanup', 'on_cancel'):
            assert ('pkg/gens.py', name) in two, name

    def test_a_thread_parked_in_a_function_is_in_the_later_tests_thread_list_only(
        self, records: dict[str, ItemFunctions],
    ) -> None:
        one, two = records['test_inner.py::test_one'], records['test_inner.py::test_two']
        assert ('pkg/gens.py', 'parked') in _names(two.thread_functions)
        assert ('pkg/gens.py', 'parked') not in _names(two.functions)
        assert ('pkg/gens.py', 'parked') in _names(one.functions)
        assert ('pkg/gens.py', 'parked') not in _names(one.thread_functions)
