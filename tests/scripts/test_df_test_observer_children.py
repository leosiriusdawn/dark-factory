"""The child processes each test, wider fixture and module load starts, as the test observer
(``df_test_observer``) records them with the child tracer (``df_child_trace``): leaf O5 of
plans/verify-result-cache-prd-a7-per-test.md.

Every case drives an in-process inner pytest session with the tracer given as NotTracing, so no
strace runs: each child is recorded with its route and site, untraced, with the reason. The real
tracer runs in test_df_child_trace_host.py.
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest
from df_test_observer_fixture import PLUGIN_ARMING_CONFTEST, Collector, prepare

import df_test_observer
import df_verify_cache_plugin
from df_child_trace import NotTracing, Tracer
from df_observation_file import (
    ChildObservation,
    ChildRoute,
    ChildTrace,
    FixtureWork,
    FunctionId,
    ModuleOwner,
    Phase,
    read_observation_dir,
)
from df_test_observer import NotObserving, Observer

pytestmark = pytest.mark.medium

NO_SHIM = NotTracing('no shim in this test')

_SCRIPT = '#!/bin/sh\necho ran\n'


class _Children(Collector):
    """The shared Collector, arming the observer with the NotTracing tracer."""

    def arm(self, config: pytest.Config) -> Observer | NotObserving:
        return df_test_observer.arm(config, self.repo_root, observations=self.observations, tracer=NO_SHIM)


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    """The prepared tree with an executable script, run.sh."""
    prepare(pytester)
    script = pytester.path / 'run.sh'
    script.write_text(_SCRIPT, encoding='utf-8')
    script.chmod(0o755)
    return pytester


def _run(inner: pytest.Pytester, collector: Collector | None = None, **outcomes: int) -> Collector:
    collector = _Children(inner.path) if collector is None else collector
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(**outcomes)
    return collector


def _def_line(source: str, line: str) -> int:
    return source.splitlines().index(line) + 1


def _only_child(children: tuple[ChildObservation, ...]) -> ChildObservation:
    assert len(children) == 1, children
    return children[0]


_SPAWNING_TEST = '''\
import os
import subprocess

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'run.sh')


def test_spawns():
    assert subprocess.run([SCRIPT], capture_output=True, check=True).stdout == b'ran\\n'
'''


def test_a_tests_subprocess_child_is_recorded_untraced_with_its_command_and_site(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_SPAWNING_TEST)

    collector = _run(inner, passed=1)

    [observed] = collector.items.values()
    child = _only_child(observed.children)
    assert child == ChildObservation(
        route=ChildRoute.SUBPROCESS,
        site=FunctionId('test_inner.py', 'test_spawns', _def_line(_SPAWNING_TEST, 'def test_spawns():')),
        command=(str(inner.path / 'run.sh'),), trace=ChildTrace.UNTRACED, reason=NO_SHIM.reason,
        accesses=(), unparsed=(),
    )


_FIXTURE_CONFTEST = '''\
import os
import subprocess

import pytest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'run.sh')


@pytest.fixture(scope='session')
def spawned():
    subprocess.run([SCRIPT], capture_output=True, check=True)
    return True
'''


def test_a_wider_fixtures_child_belongs_to_its_setup_not_to_the_test(inner: pytest.Pytester) -> None:
    inner.makeconftest(_FIXTURE_CONFTEST)
    inner.makepyfile(test_inner='def test_uses(spawned):\n    assert spawned\n')

    collector = _run(inner, passed=1)

    [observed] = collector.items.values()
    assert observed.children == ()
    setup = observed.fixtures[FixtureWork('', 'spawned', 'session', Phase.SETUP)]
    child = _only_child(setup.children)
    assert (child.route, child.trace, child.command) == (
        ChildRoute.SUBPROCESS, ChildTrace.UNTRACED, (str(inner.path / 'run.sh'),),
    )


_SPAWNING_MODULE = '''\
import os
import subprocess

subprocess.run([os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'run.sh')], check=True)
'''


def test_a_child_started_while_a_module_loads_belongs_to_that_load(inner: pytest.Pytester) -> None:
    inner.makepyfile(**{'pkg/spawning': _SPAWNING_MODULE})
    inner.makepyfile(test_inner='import pkg.spawning\n\n\ndef test_one():\n    pass\n')

    collector = _run(inner, passed=1)

    [load] = [
        load for load in collector.loads
        if isinstance(load.owner, ModuleOwner) and load.owner.path == 'pkg/spawning.py'
    ]
    child = _only_child(load.children)
    assert (child.route, child.trace) == (ChildRoute.SUBPROCESS, ChildTrace.UNTRACED)
    assert all(observed.children == () for observed in collector.items.values())


_UNWRAPPABLE_TESTS = '''\
import os


def test_forks():
    pid = os.fork()
    if pid == 0:
        os._exit(0)
    os.waitpid(pid, 0)


def test_systems():
    assert os.system('true') == 0


def test_execs(tmp_path):
    missing = str(tmp_path / 'missing-program')
    try:
        os.execv(missing, [missing])
    except FileNotFoundError:
        pass


def test_fork_execs():
    import multiprocessing.util

    os.waitpid(multiprocessing.util.spawnv_passfds(b'/bin/true', ['true'], []), 0)
'''


@pytest.mark.filterwarnings('ignore::DeprecationWarning')
def test_routes_the_tracer_cannot_wrap_are_recorded_untraced_by_route(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_UNWRAPPABLE_TESTS)

    collector = _run(inner, passed=4)

    routes = {
        nodeid.partition('::')[2]: [(child.route, child.trace) for child in observed.children]
        for nodeid, observed in collector.items.items()
    }
    assert routes == {
        'test_forks': [(ChildRoute.FORK, ChildTrace.UNTRACED)],
        'test_systems': [(ChildRoute.SYSTEM, ChildTrace.UNTRACED)],
        'test_execs': [(ChildRoute.EXEC, ChildTrace.UNTRACED)],
        'test_fork_execs': [(ChildRoute.FORK_EXEC, ChildTrace.UNTRACED)],
    }
    for observed in collector.items.values():
        [child] = observed.children
        assert child.reason is not None and child.route.value in child.reason and 'cannot be wrapped' in child.reason
    [system] = collector.items['test_inner.py::test_systems'].children
    assert system.command == ('true',)
    [fork_exec] = collector.items['test_inner.py::test_fork_execs'].children
    assert fork_exec.command == ('true',)
    assert isinstance(fork_exec.site, FunctionId) and fork_exec.site.qualname == 'test_fork_execs'


def test_the_observation_file_header_says_why_children_were_not_traced(
    inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory,
) -> None:
    observations = tmp_path_factory.mktemp('observations')
    inner.makepyfile(test_inner=_SPAWNING_TEST)

    _run(inner, _Children(inner.path, observations), passed=1)

    [observed] = read_observation_dir(observations)
    assert observed.header.tracer_failure == NO_SHIM.reason
    [test] = observed.tests
    assert [child.route for child in test.children] == [ChildRoute.SUBPROCESS]


def test_an_observer_without_a_trace_directory_starts_untraced_saying_why(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tempfile, 'tempdir', str(tmp_path / 'no-such-temp'))

    observer = df_test_observer.start(tmp_path, tracer=Tracer(strace=Path('/usr/bin/strace'), shim=tmp_path / 'shim.so'))
    try:
        assert isinstance(observer, Observer), observer
        assert observer.tracer_failure is not None and 'no directory for the traces' in observer.tracer_failure
    finally:
        if isinstance(observer, Observer):
            observer.stop()


def test_the_observer_makes_no_file_or_process_call_during_a_test_that_spawns(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_SPAWNING_TEST)

    collector = _run(inner, passed=1)

    assert collector.observer_calls == []


class _ChildEnvironment:
    """Records what a child spawned inside the inner test sees of the tracer's shim variable."""

    def __init__(self) -> None:
        self.child_saw = ''

    def pytest_runtest_call(self, item: pytest.Item) -> None:
        self.child_saw = subprocess.run(
            [sys.executable, '-c', 'import os, sys; print(os.environ.get(sys.argv[1]))',
             df_verify_cache_plugin.TRACER_SHIM_ENV],
            capture_output=True, text=True, check=True, env={**os.environ},
        ).stdout.strip()


class TestThroughThePlugin:
    """The audit runner (leaf O6b) names the built shim through df_verify_cache_plugin.TRACER_SHIM_ENV."""

    @pytest.fixture
    def armed(
        self, inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
    ) -> tuple[pytest.Pytester, Path]:
        observations = tmp_path_factory.mktemp('observations')
        monkeypatch.setenv('PYTEST_XDIST_WORKER', 'gw7')
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_DIR_ENV, os.fspath(observations))
        inner.makeconftest(PLUGIN_ARMING_CONFTEST)
        inner.makepyfile(test_inner=_SPAWNING_TEST)
        return inner, observations

    def test_without_a_shim_children_are_recorded_untraced_naming_the_variable(
        self, armed: tuple[pytest.Pytester, Path], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        inner, observations = armed
        monkeypatch.delenv(df_verify_cache_plugin.TRACER_SHIM_ENV, raising=False)

        inner.runpytest_inprocess().assert_outcomes(passed=1)

        [observed] = read_observation_dir(observations)
        [test] = observed.tests
        [child] = test.children
        assert child.trace is ChildTrace.UNTRACED
        assert child.reason is not None and df_verify_cache_plugin.TRACER_SHIM_ENV in child.reason
        assert observed.header.tracer_failure == child.reason

    def test_a_child_does_not_see_the_shim_variable(
        self, armed: tuple[pytest.Pytester, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        inner, observations = armed
        missing = tmp_path / 'no-such-shim.so'
        monkeypatch.setenv(df_verify_cache_plugin.TRACER_SHIM_ENV, os.fspath(missing))
        probe = _ChildEnvironment()

        inner.runpytest_inprocess(plugins=[probe]).assert_outcomes(passed=1)

        assert probe.child_saw == 'None'
        assert os.environ[df_verify_cache_plugin.TRACER_SHIM_ENV] == os.fspath(missing)
        [observed] = read_observation_dir(observations)
        assert observed.header.tracer_failure is not None and str(missing) in observed.header.tracer_failure
