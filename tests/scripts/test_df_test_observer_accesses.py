"""Each test's accesses with their site, its outcome and its seconds, as the test observer
(``df_test_observer``) records them: leaf O4 of plans/verify-result-cache-prd-a7-per-test.md.

Every case drives an in-process inner pytest session whose tree is a git repository
(``track``), so the observer's layout has a real tracked tree. The observer is armed through
its public seam, ``df_test_observer.arm`` (by the shared Collector), and read back through
``Observer.take`` and ``Observer.take_loads``.
"""
from __future__ import annotations

import collections
import os
import sys
from collections.abc import Iterable
from pathlib import Path, PurePosixPath

import pytest
from df_test_observer_fixture import Collector, prepare, track

import df_test_observer
from df_access_classes import Access, Connection, PathAccess, PathAccessKind, Row, UnixSocket
from df_observation_file import (
    FixtureWork,
    FunctionId,
    LoadObservation,
    ModuleOwner,
    ObservedAccess,
    Outcome,
    Phase,
    TestObservation,
)

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

P = PurePosixPath
READ = PathAccessKind.READ
LISTING = PathAccessKind.LISTING
PROBE = PathAccessKind.PROBE

_HELPERS = '''\
import subprocess
import sys


def read_it(path):
    with open(path) as file:
        return file.read()


def spawn():
    subprocess.run([sys.executable, '-c', 'pass'], check=True)
'''


def _def_line(source: str, line: str) -> int:
    return source.splitlines().index(line) + 1


READ_IT = FunctionId('pkg/helpers.py', 'read_it', _def_line(_HELPERS, 'def read_it(path):'))
SPAWN = FunctionId('pkg/helpers.py', 'spawn', _def_line(_HELPERS, 'def spawn():'))


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    """The prepared tree with the helpers, a tracked file and a tracked directory with a subdirectory."""
    prepare(pytester)
    pytester.makepyfile(**{'pkg/helpers': _HELPERS})
    (pytester.path / 'data.txt').write_text('data\n', encoding='utf-8')
    (pytester.path / 'tree' / 'sub').mkdir(parents=True)
    (pytester.path / 'tree' / 'a.txt').write_text('a\n', encoding='utf-8')
    (pytester.path / 'tree' / 'sub' / 'b.txt').write_text('b\n', encoding='utf-8')
    return pytester


def _run(inner: pytest.Pytester, *plugins: object, repo_root: Path | None = None, **outcomes: int) -> Collector:
    collector = Collector(inner.path if repo_root is None else repo_root)
    inner.runpytest_inprocess(plugins=[collector, *plugins]).assert_outcomes(**outcomes)
    return collector


def _tests(collector: Collector) -> dict[str, TestObservation]:
    return {nodeid.partition('::')[2]: observation for nodeid, observation in collector.items.items()}


def _at(accesses: Iterable[ObservedAccess], access: Access) -> list[ObservedAccess]:
    return [observed for observed in accesses if observed.access == access]


def _named(accesses: Iterable[ObservedAccess], name: str) -> list[ObservedAccess]:
    return [
        observed for observed in accesses if isinstance(observed.access, PathAccess) and observed.access.path.name == name
    ]


def _of_type(accesses: Iterable[ObservedAccess], kind: type) -> list[ObservedAccess]:
    return [observed for observed in accesses if isinstance(observed.access, kind)]


def _rows(accesses: Iterable[ObservedAccess]) -> set[Row | None]:
    return {observed.row for observed in accesses}


_ACCESSING_TESTS = '''\
import os
import socket
import threading

import pytest

from pkg import helpers

ROOT = {root!r}
DATA = os.path.join(ROOT, 'data.txt')


def test_reads_twice():
    helpers.read_it(DATA)
    helpers.read_it(DATA)


def test_absent():
    os.path.exists(os.path.join(ROOT, 'absent'))


def test_untracked():
    helpers.read_it(os.path.join(ROOT, 'untracked.txt'))


def test_scratch(tmp_path):
    scratch = tmp_path / 'scratch.txt'
    scratch.write_text('x')
    helpers.read_it(scratch)


def test_relative(monkeypatch):
    monkeypatch.chdir(os.path.join(ROOT, 'tree'))
    helpers.read_it('a.txt')


def test_spawns():
    helpers.spawn()


def test_lost_its_directory(tmp_path, monkeypatch):
    gone = tmp_path / 'gone'
    gone.mkdir()
    monkeypatch.chdir(gone)
    gone.rmdir()
    with pytest.raises(FileNotFoundError):
        helpers.read_it('relative.txt')


def test_thread():
    thread = threading.Thread(target=helpers.read_it, args=(DATA,))
    thread.start()
    thread.join()


def test_loopback():
    with socket.socket() as server, socket.socket() as client:
        server.bind(('127.0.0.1', 0))
        server.listen()
        client.connect(server.getsockname())


def _connect_unix(path):
    """Relative, since a temporary directory's absolute path can pass AF_UNIX's length limit."""
    with socket.socket(socket.AF_UNIX) as server, socket.socket(socket.AF_UNIX) as client:
        server.bind(path)
        server.listen()
        client.connect(path)


def test_unix_scratch(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _connect_unix('s')


def test_unix_in_root(monkeypatch):
    monkeypatch.chdir(ROOT)
    _connect_unix('s.sock')
'''


class TestEachTestsOwnAccesses:
    @pytest.fixture
    def tests(self, inner: pytest.Pytester) -> dict[str, TestObservation]:
        inner.makepyfile(test_inner=_ACCESSING_TESTS.format(root=os.fspath(inner.path)))
        track(inner)
        (inner.path / 'untracked.txt').write_text('untracked\n', encoding='utf-8')
        return _tests(_run(inner, passed=11))

    def test_a_tracked_read_is_held_once_with_its_site_and_row(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        read = PathAccess(P(inner.path / 'data.txt'), READ, True)
        assert _at(tests['test_reads_twice'].accesses, read) == [ObservedAccess(read, READ_IT, Row.TRACKED_FILE)]

    def test_a_probe_of_an_absent_untracked_path_is_absent_in_the_checkout(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        probe = PathAccess(P(inner.path / 'absent'), PROBE, False)
        assert _rows(_at(tests['test_absent'].accesses, probe)) == {Row.ABSENT_IN_CHECKOUT}

    def test_a_read_of_an_existing_untracked_file_is_untracked_state(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        read = PathAccess(P(inner.path / 'untracked.txt'), READ, True)
        assert _at(tests['test_untracked'].accesses, read) == [ObservedAccess(read, READ_IT, Row.UNTRACKED_STATE)]

    def test_a_read_under_the_tests_temp_is_scratch(self, tests: dict[str, TestObservation]) -> None:
        reads = [observed for observed in _named(tests['test_scratch'].accesses, 'scratch.txt') if observed.site == READ_IT]
        assert reads and _rows(reads) == {Row.SCRATCH}

    def test_a_relative_open_is_anchored_at_the_working_directory(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        read = PathAccess(P(inner.path / 'tree' / 'a.txt'), READ, True)
        assert _at(tests['test_relative'].accesses, read) == [ObservedAccess(read, READ_IT, Row.TRACKED_FILE)]

    def test_a_spawn_reads_the_program_the_child_executes(self, tests: dict[str, TestObservation]) -> None:
        program = PathAccess(P(os.path.normpath(sys.executable)), READ, True)
        assert _at(tests['test_spawns'].accesses, program) == [ObservedAccess(program, SPAWN, Row.TOOLCHAIN)]

    def test_an_open_with_no_working_directory_is_unplaced_with_its_site(self, tests: dict[str, TestObservation]) -> None:
        unplaced = [entry for entry in tests['test_lost_its_directory'].unplaced if entry.site == READ_IT]
        assert len(unplaced) == 1
        assert 'FileNotFoundError' in unplaced[0].reason
        assert 'relative.txt' in unplaced[0].described

    def test_a_threads_access_is_the_tests_own(self, tests: dict[str, TestObservation], inner: pytest.Pytester) -> None:
        read = PathAccess(P(inner.path / 'data.txt'), READ, True)
        assert _rows(_at(tests['test_thread'].accesses, read)) == {Row.TRACKED_FILE}

    def test_a_connect_to_a_loopback_port_the_test_bound_is_its_own(self, tests: dict[str, TestObservation]) -> None:
        connections = _of_type(tests['test_loopback'].accesses, Connection)
        assert connections and _rows(connections) == {Row.OWN_LOOPBACK_PORT}
        assert {observed.access.host for observed in connections if isinstance(observed.access, Connection)} == {'127.0.0.1'}

    def test_a_unix_socket_under_the_tests_temp_is_its_own(self, tests: dict[str, TestObservation]) -> None:
        sockets = _of_type(tests['test_unix_scratch'].accesses, UnixSocket)
        assert sockets and _rows(sockets) == {Row.OWN_UNIX_SOCKET}

    def test_a_unix_socket_in_the_checkout_is_another_connection(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        sockets = _of_type(tests['test_unix_in_root'].accesses, UnixSocket)
        assert [observed.access for observed in sockets] == [UnixSocket(P(inner.path / 's.sock'))]
        assert _rows(sockets) == {Row.OTHER_CONNECTION}

    def test_an_access_is_in_no_other_tests_record(self, tests: dict[str, TestObservation], inner: pytest.Pytester) -> None:
        untracked = PathAccess(P(inner.path / 'untracked.txt'), READ, True)
        assert [name for name, observation in tests.items() if _at(observation.accesses, untracked)] == ['test_untracked']


_ENUMERATING_TESTS = '''\
import glob
import os
from pathlib import Path

TREE = {tree!r}


def test_listdir():
    os.listdir(TREE)


def test_scandir():
    with os.scandir(TREE) as entries:
        list(entries)


def test_iterdir():
    list(Path(TREE).iterdir())


def test_walk():
    list(os.walk(TREE))


def test_glob():
    glob.glob(os.path.join(TREE, '**'), recursive=True)
'''


class TestDirectoryEnumeration:
    """Route 1 of task 12706: each way of enumerating a tracked directory is its listing."""

    @pytest.fixture
    def tests(self, inner: pytest.Pytester) -> dict[str, TestObservation]:
        inner.makepyfile(test_inner=_ENUMERATING_TESTS.format(tree=os.fspath(inner.path / 'tree')))
        track(inner)
        return _tests(_run(inner, passed=5))

    @pytest.mark.parametrize('route', ['test_listdir', 'test_scandir', 'test_iterdir', 'test_walk', 'test_glob'])
    def test_each_route_lists_the_tracked_directory(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester, route: str,
    ) -> None:
        listing = PathAccess(P(inner.path / 'tree'), LISTING, True)
        assert _rows(_at(tests[route].accesses, listing)) == {Row.TRACKED_DIRECTORY_LISTING}

    @pytest.mark.parametrize('route', ['test_walk', 'test_glob'])
    def test_a_walk_lists_the_tracked_subdirectory_it_descends_into(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester, route: str,
    ) -> None:
        listing = PathAccess(P(inner.path / 'tree' / 'sub'), LISTING, True)
        assert _rows(_at(tests[route].accesses, listing)) == {Row.TRACKED_DIRECTORY_LISTING}


_GUARD_CONFTEST = '''\
import subprocess

import pytest

import df_pytest_interception as interception


@pytest.fixture(autouse=True)
def guard(monkeypatch):
    original = subprocess.Popen.__init__

    def {name}(self, *args, **kwargs):
        return original(self, *args, **kwargs)

    {declaration}
    monkeypatch.setattr(subprocess.Popen, '__init__', {name})
'''

_SPAWNING_TEST = '''\
from pkg import helpers


def test_spawns():
    helpers.spawn()
'''

_RECURSIVE_GLOB_TEST = '''\
from pathlib import Path

TREE = {tree!r}


def test_globs():
    list(Path(TREE).glob('**/*'))
'''


class TestTheSiteRule:
    """The site is the innermost first-party frame that is not a declared entry-point wrapper."""

    @staticmethod
    def _spawn_site(inner: pytest.Pytester, name: str, declaration: str) -> tuple[set[object], str]:
        conftest = _GUARD_CONFTEST.format(name=name, declaration=declaration)
        inner.makeconftest(conftest)
        inner.makepyfile(test_inner=_SPAWNING_TEST)
        track(inner)
        program = PathAccess(P(os.path.normpath(sys.executable)), READ, True)
        sites = {observed.site for observed in _at(_tests(_run(inner, passed=1))['test_spawns'].accesses, program)}
        return sites, conftest

    def test_a_declared_guard_wrapper_is_stepped_past(self, inner: pytest.Pytester) -> None:
        sites, _ = self._spawn_site(inner, 'declared', 'interception.entry_point_wrapper(declared)')
        assert sites == {SPAWN}

    def test_an_undeclared_guard_wrapper_is_itself_the_site(self, inner: pytest.Pytester) -> None:
        sites, conftest = self._spawn_site(inner, 'undeclared', 'pass')
        line = _def_line(conftest, '    def undeclared(self, *args, **kwargs):')
        assert sites == {FunctionId('conftest.py', 'guard.<locals>.undeclared', line)}

    def test_the_layers_own_walk_wrapper_is_no_site(self, inner: pytest.Pytester) -> None:
        inner.makepyfile(test_inner=_RECURSIVE_GLOB_TEST.format(tree=os.fspath(inner.path / 'tree')))
        checkout = Path(df_test_observer.__file__).parent
        globbed = _tests(_run(inner, repo_root=checkout, passed=1))['test_globs']
        listings = [
            observed for observed in globbed.accesses
            if isinstance(observed.access, PathAccess) and observed.access.kind is LISTING
            and observed.access.path.is_relative_to(P(inner.path / 'tree'))
        ]
        assert listings
        assert not [observed for observed in listings if isinstance(observed.site, FunctionId)
                    and observed.site.path == 'df_pytest_interception.py']


_FIXTURE_CONFTEST = '''\
import os

import pytest

from pkg import helpers

ROOT = {root!r}


@pytest.fixture(scope='session')
def shared():
    helpers.read_it(os.path.join(ROOT, 'data.txt'))
    yield
    helpers.read_it(os.path.join(ROOT, 'tree', 'a.txt'))
'''

_FIXTURE_TESTS = '''\
def test_first(shared):
    pass


def test_last():
    pass
'''


def test_a_wider_fixtures_accesses_are_the_fixtures(inner: pytest.Pytester) -> None:
    """Row 39, access half: a session fixture's setup read and teardown read land under the
    fixture in the record of the test they ran during, in neither test's own accesses."""
    inner.makeconftest(_FIXTURE_CONFTEST.format(root=os.fspath(inner.path)))
    inner.makepyfile(test_inner=_FIXTURE_TESTS)
    track(inner)
    tests = _tests(_run(inner, passed=2))
    setup_read = PathAccess(P(inner.path / 'data.txt'), READ, True)
    teardown_read = PathAccess(P(inner.path / 'tree' / 'a.txt'), READ, True)
    first, last = tests['test_first'], tests['test_last']
    setup = first.fixtures[FixtureWork('', 'shared', 'session', Phase.SETUP)]
    teardown = last.fixtures[FixtureWork('', 'shared', 'session', Phase.TEARDOWN)]
    assert _at(setup.accesses, setup_read) == [ObservedAccess(setup_read, READ_IT, Row.TRACKED_FILE)]
    assert _at(teardown.accesses, teardown_read) == [ObservedAccess(teardown_read, READ_IT, Row.TRACKED_FILE)]
    for observation in (first, last):
        assert not _at(observation.accesses, setup_read)
        assert not _at(observation.accesses, teardown_read)


def _the_load_of(loads: Iterable[LoadObservation], path: str) -> LoadObservation:
    [load] = [load for load in loads if isinstance(load.owner, ModuleOwner) and load.owner.path == path]
    return load


def test_a_modules_listing_at_import_is_its_loads_with_the_module_as_site(inner: pytest.Pytester) -> None:
    inner.makepyfile(**{
        'pkg/lister': f'import os\n\nos.listdir({os.fspath(inner.path / "tree")!r})\n',
        'test_inner': 'import pkg.lister\n\n\ndef test_one():\n    pass\n',
    })
    track(inner)
    lister = _the_load_of(_run(inner, passed=1).loads, 'pkg/lister.py')
    listing = PathAccess(P(inner.path / 'tree'), LISTING, True)
    assert _at(lister.accesses, listing) == [ObservedAccess(listing, lister.owner, Row.TRACKED_DIRECTORY_LISTING)]


_OUTCOME_TESTS = '''\
import pytest


@pytest.fixture
def broken():
    raise RuntimeError('the setup fails')


def test_passes():
    pass


def test_fails():
    assert False


def test_skips():
    pytest.skip('skipped')


def test_errors(broken):
    pass
'''


class _Durations:
    """Sums, per test, the durations of the phase reports pytest delivered."""

    def __init__(self) -> None:
        self.seconds: collections.defaultdict[str, float] = collections.defaultdict(float)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        self.seconds[report.nodeid] += report.duration


def test_each_tests_outcome_and_seconds_fold_its_phase_reports(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_OUTCOME_TESTS)
    track(inner)
    durations = _Durations()
    collector = _run(inner, durations, passed=1, failed=1, skipped=1, errors=1)
    tests = _tests(collector)
    assert {name: observation.outcome for name, observation in tests.items()} == {
        'test_passes': Outcome.PASSED, 'test_fails': Outcome.FAILED, 'test_skips': Outcome.SKIPPED,
        'test_errors': Outcome.FAILED,
    }
    for nodeid, observation in collector.items.items():
        assert observation.seconds == pytest.approx(durations.seconds[nodeid]), nodeid


def test_a_tree_that_is_not_a_git_repository_leaves_every_row_unset(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_ACCESSING_TESTS.format(root=os.fspath(inner.path)))
    (inner.path / 'untracked.txt').write_text('untracked\n', encoding='utf-8')
    collector = _run(inner, passed=11)
    accesses = [observed for observation in collector.items.values() for observed in observation.accesses]
    accesses += [observed for load in collector.loads for observed in load.accesses]
    assert accesses
    assert _rows(accesses) == {None}


_REAL_GUARD = Path(df_test_observer.__file__).parent / 'orchestrator' / 'tests' / '_agent_cli_guard.py'

_REAL_GUARD_CONFTEST = '''\
import pytest

from _agent_cli_guard import assert_no_agent_cli_spawns, install_agent_cli_guard


@pytest.fixture(autouse=True)
def _forbid_agent_cli_spawn(monkeypatch, request):
    guard = install_agent_cli_guard(monkeypatch, request.node)

    yield guard

    assert_no_agent_cli_spawns(guard)
'''

_GUARDED_TESTS = '''\
import subprocess

from pkg import helpers


def test_spawns():
    helpers.spawn()


def test_spawns_an_agent_cli():
    subprocess.run(['claude', '--version'])
'''


def test_the_real_agent_cli_guards_wrapper_is_no_site(inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """Task 12738: orchestrator/tests/conftest.py's guard wraps every spawn of every orchestrator
    test, so the spawn's site is the caller, not the guard's ``init``. The copy is verbatim and
    armed as that conftest arms it; the agent-CLI spawn proves it live."""
    (inner.path / '_agent_cli_guard.py').write_text(_REAL_GUARD.read_text(encoding='utf-8'), encoding='utf-8')
    inner.makeconftest(_REAL_GUARD_CONFTEST)
    inner.makepyfile(test_inner=_GUARDED_TESTS)
    track(inner)
    monkeypatch.delitem(sys.modules, '_agent_cli_guard', raising=False)
    collector = Collector(inner.path)
    result = inner.runpytest_inprocess(plugins=[collector])
    result.assert_outcomes(passed=1, failed=1, errors=1)
    result.stdout.fnmatch_lines(['*must not spawn an agent CLI, but test_inner.py::test_spawns_an_agent_cli spawned*'])
    program = PathAccess(P(os.path.normpath(sys.executable)), READ, True)
    sites = {observed.site for observed in _at(_tests(collector)['test_spawns'].accesses, program)}
    assert sites == {SPAWN}
