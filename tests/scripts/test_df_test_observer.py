"""The function tracer (``df_test_observer``): which first-party functions each test ran
(plans/verify-result-cache-prd-a7-per-test.md, leaf O2).

Every case drives an in-process inner pytest session (``pytester.runpytest_inprocess``),
so the module stays on the gate. In-process, the observer is armed through its own public
seam, ``df_test_observer.arm(config, repo_root)``, with the inner tree as the repository,
or the checkout where the case is the observer's own file; row 51 arms the real plugin,
as a test root does, where the repository does not matter.
"""
from __future__ import annotations

import contextlib
import os
import subprocess
import sys
from collections.abc import Collection, Generator, Iterator
from pathlib import Path
from types import FrameType
from typing import Any

import pytest

import df_pytest_interception as interception
import df_test_observer
import df_verify_cache_plugin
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
        self.registered: object = None
        self.observer_calls: list[interception.Call] = []
        self.tool_count_in_a_test: int | None = None

    def pytest_configure(self, config: pytest.Config) -> None:
        self.started = df_test_observer.arm(config, self.repo_root)
        config.add_cleanup(interception.listen(_GUARDED_KINDS, self._on_call))

    def pytest_runtest_call(self, item: pytest.Item) -> None:
        if isinstance(self.started, FunctionTracer):
            self.tool_count_in_a_test = _tool_count(df_test_observer.TOOL_NAME)

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        self.registered = session.config.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME)
        if isinstance(self.started, FunctionTracer):
            self.records = {record.nodeid: record for record in self.started.take()}

    def _on_call(self, call: interception.Call, frame: FrameType | None) -> None:
        while frame is not None:
            if frame.f_code.co_filename == df_test_observer.__file__:
                self.observer_calls.append(call)
                return
            frame = frame.f_back


class _ArmedTwice(_Collector):
    def __init__(self, repo_root: Path) -> None:
        super().__init__(repo_root)
        self.second: FunctionTracer | df_test_observer.NotObserving | None = None

    def pytest_configure(self, config: pytest.Config) -> None:
        super().pytest_configure(config)
        self.second = df_test_observer.arm(config, self.repo_root)


def _names(functions: Collection[FunctionId]) -> set[tuple[str, str]]:
    return {(function.path, function.qualname) for function in functions}


def _monitoring() -> Any:
    return getattr(sys, 'monitoring', None)


def _tool_names() -> list[str | None]:
    return [_monitoring().get_tool(tool) for tool in range(6)]


def _tool_count(name: str) -> int:
    return _tool_names().count(name)


@contextlib.contextmanager
def _every_tool_id_held() -> Iterator[dict[int, str | None]]:
    """Takes each id of TOOL_IDS still free as 'held-by-test', and yields every id's holder."""
    monitoring = _monitoring()
    taken: list[int] = []
    try:
        for tool in df_test_observer.TOOL_IDS:
            if monitoring.get_tool(tool) is None:
                monitoring.use_tool_id(tool, 'held-by-test')
                taken.append(tool)
        yield {tool: monitoring.get_tool(tool) for tool in df_test_observer.TOOL_IDS}
    finally:
        for tool in taken:
            monitoring.free_tool_id(tool)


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

    def test_the_observer_opens_nothing_once_armed(self, run: tuple[_Collector, pytest.RunResult]) -> None:
        collector, _ = run
        assert collector.observer_calls == []


_INSTALLED = '''\
def installed():
    return 5
'''

_CALLS_INSTALLED = '''\
import installed
from pkg import helpers


def test_one():
    installed.installed()
    helpers.shared()
'''


class TestWhatIsNotFirstPartyUnderTheRoot:
    """The repository root can hold the observer itself (the plugin arms with the checkout)
    and the interpreter's install (a cold-verified worktree's .venv): neither is first-party."""

    def test_the_observers_own_functions_are_not_recorded(self, inner: pytest.Pytester) -> None:
        inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
        collector = _Collector(Path(df_test_observer.__file__).parent)
        inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=2)
        recorded = [function for record in collector.records.values() for function in record.functions]
        assert ('_Collector.pytest_runtest_call', Path(__file__).name) in {
            (function.qualname, Path(function.path).name) for function in recorded
        }
        assert not [function for function in recorded if function.path == 'df_test_observer.py']

    def test_the_interpreters_install_is_not_recorded(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
        prefix = inner.path / 'prefix'
        inner.makepyfile(**{'prefix/lib/installed': _INSTALLED})
        inner.syspathinsert(prefix / 'lib')
        with monkeypatch.context() as patch:
            patch.setattr(sys, 'prefix', os.fspath(prefix))
            patch.setattr(sys, 'exec_prefix', os.fspath(prefix))
            collector = _observe(inner, 1, **{'pkg/helpers': _HELPERS, 'test_inner': _CALLS_INSTALLED})
        functions = collector.records['test_inner.py::test_one'].functions
        assert ('pkg/helpers.py', 'shared') in _names(functions)
        assert not [function for function in functions if function.path.startswith('prefix/')]


def test_the_tool_id_is_held_while_armed_and_released_at_cleanup(inner: pytest.Pytester) -> None:
    inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
    before = _tool_count(df_test_observer.TOOL_NAME)
    collector = _Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=2)
    assert isinstance(collector.started, FunctionTracer)
    assert collector.tool_count_in_a_test == before + 1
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


_FX = '''\
def session_setup():
    return 1


def session_teardown():
    return 2


def module_setup():
    return 3


def module_teardown():
    return 4


def function_setup():
    return 5


def function_teardown():
    return 6


def both():
    return 7


def last_body():
    return 8
'''

_FIXTURES = '''\
import pytest

from pkg import fx


@pytest.fixture(scope='session')
def shared_session():
    fx.session_setup()
    fx.both()
    yield
    fx.session_teardown()


@pytest.fixture(scope='module')
def per_module(shared_session):
    fx.module_setup()
    yield
    fx.module_teardown()


@pytest.fixture
def per_test():
    fx.function_setup()
    yield
    fx.function_teardown()


@pytest.fixture(scope='session')
def lazy_session():
    fx.both()
'''

_FIXTURE_TESTS = '''\
from pkg import fx


def test_one(per_module, per_test):
    fx.both()


def test_two(request):
    fx.both()
    request.getfixturevalue('lazy_session')


def test_three(shared_session):
    fx.last_body()
'''


def _fixture_names(record: ItemFunctions, argname: str, phase: str) -> set[tuple[str, str]]:
    found = [functions for work, functions in record.fixtures.items() if (work.argname, work.phase) == (argname, phase)]
    assert len(found) == 1, (argname, phase, list(record.fixtures))
    return _names(found[0])


class TestAWiderFixturesWorkIsTheFixtures:
    """Row 39, for executed functions: a wider fixture's setup and teardown are recorded under the
    fixture, in the record of the test they ran during, not in that test's own set."""

    @pytest.fixture
    def records(self, inner: pytest.Pytester) -> dict[str, ItemFunctions]:
        inner.makeconftest(_FIXTURES)
        collector = _observe(inner, 3, **{'pkg/fx': _FX, 'test_inner': _FIXTURE_TESTS})
        return {nodeid.removeprefix('test_inner.py::'): record for nodeid, record in collector.records.items()}

    def test_a_session_fixtures_setup_is_its_own_not_the_tests(self, records: dict[str, ItemFunctions]) -> None:
        one = records['test_one']
        setup = _fixture_names(one, 'shared_session', df_test_observer.Phase.SETUP)
        assert {('pkg/fx.py', 'session_setup'), ('pkg/fx.py', 'both'), ('conftest.py', 'shared_session')} <= setup
        assert not {('pkg/fx.py', name) for name in ('session_setup', 'session_teardown', 'module_setup')} & _names(one.functions)
        assert df_test_observer.FixtureWork('', 'shared_session', 'session', df_test_observer.Phase.SETUP) in one.fixtures

    def test_a_function_fixture_is_the_tests_own(self, records: dict[str, ItemFunctions]) -> None:
        one = _names(records['test_one'].functions)
        assert {('pkg/fx.py', 'both'), ('pkg/fx.py', 'function_setup'), ('pkg/fx.py', 'function_teardown')} <= one

    def test_a_dependent_module_fixtures_setup_is_kept_apart(self, records: dict[str, ItemFunctions]) -> None:
        assert ('pkg/fx.py', 'module_setup') in _fixture_names(records['test_one'], 'per_module', df_test_observer.Phase.SETUP)

    def test_a_helper_run_by_the_test_and_then_a_fixture_is_in_both(self, records: dict[str, ItemFunctions]) -> None:
        two = records['test_two']
        assert ('pkg/fx.py', 'both') in _fixture_names(two, 'lazy_session', df_test_observer.Phase.SETUP)
        assert ('pkg/fx.py', 'both') in _names(two.functions)

    def test_teardowns_are_the_fixtures_and_kept_apart(self, records: dict[str, ItemFunctions]) -> None:
        three = records['test_three']
        module = _fixture_names(three, 'per_module', df_test_observer.Phase.TEARDOWN)
        session = _fixture_names(three, 'shared_session', df_test_observer.Phase.TEARDOWN)
        assert ('pkg/fx.py', 'module_teardown') in module
        assert ('pkg/fx.py', 'session_teardown') not in module
        assert ('pkg/fx.py', 'session_teardown') in session
        assert ('pkg/fx.py', 'module_teardown') not in session
        own = _names(three.functions)
        assert ('pkg/fx.py', 'last_body') in own
        assert not {('pkg/fx.py', 'module_teardown'), ('pkg/fx.py', 'session_teardown')} & own

    def test_a_test_that_neither_set_up_nor_tore_down_a_fixture_has_no_entry_for_it(
        self, records: dict[str, ItemFunctions],
    ) -> None:
        assert not {'shared_session', 'per_module'} & {work.argname for work in records['test_two'].fixtures}


class TestAFailedStartIsNotObservingAndSaysSo:
    """I20: a tracer that cannot start leaves the session as it was, and says so on stderr."""

    _SAID = 'df-test-observer: not observing:'

    @staticmethod
    def _run(inner: pytest.Pytester) -> tuple[_Collector, pytest.RunResult]:
        inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
        collector = _Collector(inner.path)
        return collector, inner.runpytest_inprocess(plugins=[collector])

    def test_every_tool_id_held_elsewhere(self, inner: pytest.Pytester) -> None:
        with _every_tool_id_held() as holders:
            collector, result = self._run(inner)
        result.assert_outcomes(passed=2)
        assert isinstance(collector.started, df_test_observer.NotObserving)
        for tool, holder in holders.items():
            assert f'{tool} is held by {holder!r}' in collector.started.reason
        assert [line for line in result.errlines if line.startswith(self._SAID)] == [f'{self._SAID} {collector.started.reason}']
        assert collector.registered is None

    def test_a_second_arm_on_one_session_takes_nothing_and_the_first_keeps_observing(self, inner: pytest.Pytester) -> None:
        before = _tool_count(df_test_observer.TOOL_NAME)
        collector = _ArmedTwice(inner.path)
        inner.makepyfile(**{'pkg/helpers': _HELPERS, 'test_inner': _TESTS})
        result = inner.runpytest_inprocess(plugins=[collector])
        result.assert_outcomes(passed=2)
        assert isinstance(collector.second, df_test_observer.NotObserving)
        assert collector.tool_count_in_a_test == before + 1
        assert collector.registered is collector.started
        assert ('pkg/helpers.py', 'shared') in _names(collector.records['test_inner.py::test_two'].functions)
        assert [line for line in result.errlines if line.startswith(self._SAID)] == [f'{self._SAID} {collector.second.reason}']
        assert _tool_count(df_test_observer.TOOL_NAME) == before

    def test_no_monitoring_hook(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delattr(sys, 'monitoring')
        collector, result = self._run(inner)
        result.assert_outcomes(passed=2)
        assert isinstance(collector.started, df_test_observer.NotObserving)
        assert 'sys.monitoring' in collector.started.reason
        assert collector.registered is None

    def test_a_refusal_after_the_id_is_taken_releases_it(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
        register = _monitoring().register_callback

        def refuse_registering(tool: int, event: int, callback: object) -> object:
            if callback is not None:
                raise ValueError('refused by the test')
            return register(tool, event, callback)

        before = _tool_count(df_test_observer.TOOL_NAME)
        monkeypatch.setattr(_monitoring(), 'register_callback', refuse_registering)
        collector, result = self._run(inner)
        monkeypatch.undo()
        result.assert_outcomes(passed=2)
        assert isinstance(collector.started, df_test_observer.NotObserving)
        assert 'refused by the test' in collector.started.reason
        assert collector.registered is None
        assert _tool_count(df_test_observer.TOOL_NAME) == before


_PLUGIN_ARMING_CONFTEST = (
    'from df_verify_cache_plugin import arm_verify_cache_plugin\n'
    '\n'
    '\n'
    'def pytest_configure(config):\n'
    '    arm_verify_cache_plugin(config)\n'
)


class _Probe:
    """Records, from inside the inner test, what the plugin's arming took and what it hid."""

    def __init__(self) -> None:
        self.tool_names: list[str | None] = []
        self.registered: object = None
        self.variable_seen = True
        self.child_saw = ''
        self.observe_tests = True

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_call(self, item: pytest.Item) -> Generator[None, object, object]:
        variable = df_verify_cache_plugin.OBSERVE_ENV
        self.tool_names = _tool_names()
        self.registered = item.config.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME)
        self.variable_seen = variable in os.environ
        self.child_saw = subprocess.run(
            [sys.executable, '-c', 'import os, sys; print(os.environ.get(sys.argv[1]))', variable],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        self.observe_tests = df_verify_cache_plugin.modes_from_environ(os.environ).observe_tests
        return (yield)


class TestInertUnlessAsked:
    """Row 51 and I21: the plugin takes nothing for the tracer unless the observation variable
    asks; an observed session hides the variable from its tests, so a nested session does not observe."""

    @staticmethod
    def _run(inner: pytest.Pytester) -> tuple[_Probe, pytest.RunResult]:
        inner.makeconftest(_PLUGIN_ARMING_CONFTEST)
        inner.makepyfile(test_inner='def test_one():\n    pass\n')
        probe = _Probe()
        return probe, inner.runpytest_inprocess(plugins=[probe])

    def test_unset_takes_no_tool_id_and_registers_no_tracer(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv(df_verify_cache_plugin.OBSERVE_ENV, raising=False)
        before = _tool_names()
        probe, result = self._run(inner)
        result.assert_outcomes(passed=1)
        assert probe.tool_names == before
        assert probe.registered is None

    def test_set_traces_and_hides_the_variable_from_the_test_and_its_children(
        self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        before = _tool_count(df_test_observer.TOOL_NAME)
        probe, result = self._run(inner)
        result.assert_outcomes(passed=1)
        assert isinstance(probe.registered, FunctionTracer)
        assert probe.tool_names.count(df_test_observer.TOOL_NAME) == before + 1
        assert not probe.variable_seen
        assert probe.child_saw == 'None'
        assert probe.observe_tests is False
        assert os.environ[df_verify_cache_plugin.OBSERVE_ENV] == '1'
        assert _tool_count(df_test_observer.TOOL_NAME) == before

    def test_a_tracer_that_cannot_start_still_hides_the_variable(
        self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        with _every_tool_id_held():
            probe, result = self._run(inner)
        result.assert_outcomes(passed=1)
        assert probe.registered is None
        assert not probe.variable_seen
        assert probe.child_saw == 'None'
        assert [line for line in result.errlines if line.startswith('df-test-observer: not observing:')]
