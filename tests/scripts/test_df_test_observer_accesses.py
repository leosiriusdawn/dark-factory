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
import signal
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path, PurePosixPath

import pytest
from df_test_observer_fixture import Collector, monitoring_tool_names, prepare, track
from nested_pytest_session import run_nested_pytest

import df_test_observer
import df_verify_cache_plugin
from df_access_classes import Access, Connection, PathAccess, PathAccessKind, Row, UnixSocket
from df_observation_file import (
    FORMAT,
    FixtureWork,
    FunctionId,
    Header,
    LoadObservation,
    ModuleOwner,
    ObservedAccess,
    Outcome,
    Phase,
    Site,
    TestObservation,
    observation_path,
    read_observation_dir,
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


_CALLING_TESTS = '''\
import linecache
import os
import socket
import subprocess

import pytest

ROOT = {root!r}


def test_shell_string():
    subprocess.run('true', shell=True, check=True)


def test_bare_name_on_the_spawns_path():
    subprocess.run(['git'], env={{'PATH': os.path.join(ROOT, 'bin')}}, check=True)


def test_bare_name_on_no_path():
    with pytest.raises(FileNotFoundError):
        subprocess.run(['df-no-such-program'], env={{'PATH': os.path.join(ROOT, 'nowhere')}})


def test_relative_name_at_the_childs_cwd():
    subprocess.run(['./prog'], cwd=os.path.join(ROOT, 'tools'), check=True)


def test_dir_fd():
    tree = os.open(os.path.join(ROOT, 'tree'), os.O_RDONLY)
    try:
        os.close(os.open('a.txt', os.O_RDONLY, dir_fd=tree))
    finally:
        os.close(tree)


def test_source_lines():
    linecache.getline(os.path.join(ROOT, 'data.txt'), 1)


def test_abstract_unix_socket():
    name = '\\0df-test-observer-' + str(os.getpid())
    with socket.socket(socket.AF_UNIX) as server, socket.socket(socket.AF_UNIX) as client:
        server.bind(name)
        server.listen()
        client.connect(name)
'''

_PROGRAM = '#!/bin/sh\nexit 0\n'


def _calling_site(test: str) -> FunctionId:
    return FunctionId('test_inner.py', test, _def_line(_CALLING_TESTS, f'def {test}():'))


class TestWhatEachCallAccesses:
    """A spawn reads the program its child executes, resolved as the child's exec resolves it;
    a dir_fd anchors a relative path at its directory; a linecache lookup reads its file; an
    abstract unix address names no path."""

    @pytest.fixture
    def tests(self, inner: pytest.Pytester) -> dict[str, TestObservation]:
        for program in ('bin/git', 'tools/prog'):
            path = inner.path / program
            path.parent.mkdir()
            path.write_text(_PROGRAM, encoding='utf-8')
            path.chmod(0o755)
        inner.makepyfile(test_inner=_CALLING_TESTS.format(root=os.fspath(inner.path)))
        track(inner)
        return _tests(_run(inner, passed=7))

    def test_a_shell_string_reads_the_shell(self, tests: dict[str, TestObservation]) -> None:
        shell = PathAccess(P('/bin/sh'), READ, True)
        sites = [observed.site for observed in _at(tests['test_shell_string'].accesses, shell)]
        assert sites == [_calling_site('test_shell_string')]

    @pytest.mark.parametrize(('test', 'program'), [
        ('test_bare_name_on_the_spawns_path', 'bin/git'),
        ('test_relative_name_at_the_childs_cwd', 'tools/prog'),
    ])
    def test_a_spawned_name_resolves_on_the_spawns_own_path_or_at_its_childs_cwd(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester, test: str, program: str,
    ) -> None:
        read = PathAccess(P(inner.path / program), READ, True)
        assert _at(tests[test].accesses, read) == [ObservedAccess(read, _calling_site(test), Row.TRACKED_FILE)]

    def test_a_name_on_no_path_is_unplaced_with_its_site(self, tests: dict[str, TestObservation]) -> None:
        [unplaced] = tests['test_bare_name_on_no_path'].unplaced
        assert unplaced.site == _calling_site('test_bare_name_on_no_path')
        assert 'df-no-such-program' in unplaced.described
        assert "resolves to no program on the spawn's PATH" in unplaced.reason

    def test_a_relative_open_at_a_dir_fd_is_anchored_at_its_directory(
        self, tests: dict[str, TestObservation], inner: pytest.Pytester,
    ) -> None:
        read = PathAccess(P(inner.path / 'tree' / 'a.txt'), READ, True)
        assert _at(tests['test_dir_fd'].accesses, read) == [
            ObservedAccess(read, _calling_site('test_dir_fd'), Row.TRACKED_FILE),
        ]

    def test_a_linecache_lookup_reads_its_file(self, tests: dict[str, TestObservation], inner: pytest.Pytester) -> None:
        read = PathAccess(P(inner.path / 'data.txt'), READ, True)
        assert _at(tests['test_source_lines'].accesses, read) == [
            ObservedAccess(read, _calling_site('test_source_lines'), Row.TRACKED_FILE),
        ]

    def test_an_abstract_unix_address_is_a_socket_with_no_path(self, tests: dict[str, TestObservation]) -> None:
        assert _of_type(tests['test_abstract_unix_socket'].accesses, UnixSocket) == [
            ObservedAccess(UnixSocket(None), _calling_site('test_abstract_unix_socket'), Row.OTHER_CONNECTION),
        ]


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
    def _spawn_site(inner: pytest.Pytester, name: str, declaration: str) -> tuple[set[Site | None], str]:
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


def test_a_tree_that_is_not_a_git_repository_leaves_every_row_unset_and_says_so_once(inner: pytest.Pytester) -> None:
    inner.makepyfile(test_inner=_ACCESSING_TESTS.format(root=os.fspath(inner.path)))
    (inner.path / 'untracked.txt').write_text('untracked\n', encoding='utf-8')
    collector = Collector(inner.path)
    result = inner.runpytest_inprocess(plugins=[collector])
    result.assert_outcomes(passed=11)
    accesses = [observed for observation in collector.items.values() for observed in observation.accesses]
    accesses += [observed for load in collector.loads for observed in load.accesses]
    assert accesses
    assert _rows(accesses) == {None}
    assert isinstance(collector.started, df_test_observer.Observer)
    failure = collector.started.layout_failure
    assert failure is not None
    said = [line for line in result.errlines if line.startswith('df-test-observer: no layout')]
    assert said == [f'df-test-observer: no layout, so no access is classified: {failure}']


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


_PLAIN_TESTS = '''\
from pkg import helpers

DATA = {data!r}


def test_one():
    helpers.read_it(DATA)


def test_two():
    pass
'''


def _observing(
    inner: pytest.Pytester, observations: Path, **outcomes: int,
) -> tuple[Collector, pytest.RunResult]:
    collector = Collector(inner.path, observations)
    result = inner.runpytest_inprocess(plugins=[collector])
    result.assert_outcomes(**outcomes)
    return collector, result


_NOT_WRITTEN = 'df-test-observer: observations not written:'


def _not_written(result: pytest.RunResult) -> list[str]:
    return [line for line in result.errlines if line.startswith(_NOT_WRITTEN)]


class TestTheObservationFile:
    @pytest.fixture
    def observations(self, tmp_path_factory: pytest.TempPathFactory) -> Path:
        return tmp_path_factory.mktemp('observations')

    @pytest.fixture
    def plain(self, inner: pytest.Pytester) -> pytest.Pytester:
        inner.makepyfile(test_inner=_PLAIN_TESTS.format(data=os.fspath(inner.path / 'data.txt')))
        track(inner)
        return inner

    @pytest.mark.parametrize(('worker', 'named'), [(None, 'master'), ('gw3', 'gw3')])
    def test_a_session_writes_its_workers_file_and_it_reads_back(
        self, plain: pytest.Pytester, observations: Path, monkeypatch: pytest.MonkeyPatch,
        worker: str | None, named: str,
    ) -> None:
        if worker is None:
            monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
        else:
            monkeypatch.setenv('PYTEST_XDIST_WORKER', worker)
        collector, _ = _observing(plain, observations, passed=2)
        assert isinstance(collector.started, df_test_observer.Observer)
        assert list(observations.iterdir()) == [observation_path(observations, named)]
        [observed] = read_observation_dir(observations)
        assert observed.header == Header(FORMAT, named, collector.started.loaded_before, None)
        assert {test.nodeid: test.outcome for test in observed.tests} == {
            'test_inner.py::test_one': Outcome.PASSED, 'test_inner.py::test_two': Outcome.PASSED,
        }
        read = PathAccess(P(plain.path / 'data.txt'), READ, True)
        [one] = [test for test in observed.tests if test.nodeid == 'test_inner.py::test_one']
        assert _at(one.accesses, read) == [ObservedAccess(read, READ_IT, Row.TRACKED_FILE)]
        loaded = {load.owner.path for load in observed.loads if isinstance(load.owner, ModuleOwner)}
        assert {'test_inner.py', 'pkg/helpers.py'} <= loaded

    def test_the_observer_opens_nothing_during_a_test_while_writing(
        self, plain: pytest.Pytester, observations: Path,
    ) -> None:
        collector, _ = _observing(plain, observations, passed=2)
        assert read_observation_dir(observations)
        assert collector.observer_calls == []

    def test_an_unwritable_directory_changes_no_outcome_and_says_so_once(
        self, plain: pytest.Pytester, observations: Path,
    ) -> None:
        not_a_directory = observations / 'a-file'
        not_a_directory.write_text('', encoding='utf-8')
        _, result = _observing(plain, not_a_directory, passed=2)
        assert len(_not_written(result)) == 1

    def test_a_second_session_leaves_the_first_file_and_says_so(
        self, plain: pytest.Pytester, observations: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
        _observing(plain, observations, passed=2)
        first = observation_path(observations, 'master').read_bytes()
        _, result = _observing(plain, observations, passed=2)
        assert observation_path(observations, 'master').read_bytes() == first
        [said] = _not_written(result)
        assert 'already holds' in said


_DURING_CONFTEST = '''\
import pytest

from df_observation_file import read_observation_dir

DIRECTORY = {directory!r}


@pytest.fixture
def checks_at_teardown():
    yield
    [observed] = read_observation_dir(DIRECTORY)
    assert 'test_inner.py::test_two' not in [test.nodeid for test in observed.tests]
'''

_DURING_TESTS = '''\
import os

from df_observation_file import read_observation_dir
from pkg import helpers

DIRECTORY = {directory!r}
DATA = {data!r}


def _observed():
    [observed] = read_observation_dir(DIRECTORY)
    return observed


def _descriptors_into(directory):
    held = []
    for name in os.listdir('/proc/self/fd'):
        try:
            target = os.readlink(os.path.join('/proc/self/fd', name))
        except OSError:
            continue
        if target.startswith(directory):
            held.append(target)
    return held


def test_one():
    observed = _observed()
    assert observed.tests == ()
    assert 'test_inner.py' in {{getattr(load.owner, 'path', None) for load in observed.loads}}
    helpers.read_it(DATA)


def test_two(checks_at_teardown):
    observed = _observed()
    assert [test.nodeid for test in observed.tests] == ['test_inner.py::test_one']
    [one] = observed.tests
    assert one.outcome == 'passed'
    assert DATA in {{str(getattr(entry.access, 'path', '')) for entry in one.accesses}}
    assert _descriptors_into(DIRECTORY) == []
'''


def test_the_file_is_complete_after_each_test_and_written_only_between_tests(
    inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I14: during test_two its own record is absent and no descriptor is open into the
    directory, while test_one's record and the collection's loads are already there."""
    monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
    observations = tmp_path_factory.mktemp('observations')
    names = {'directory': os.fspath(observations), 'data': os.fspath(inner.path / 'data.txt')}
    inner.makeconftest(_DURING_CONFTEST.format(**names))
    inner.makepyfile(test_inner=_DURING_TESTS.format(**names))
    track(inner)
    collector, _ = _observing(inner, observations, passed=2)
    assert collector.observer_calls == []
    [observed] = read_observation_dir(observations)
    assert [test.nodeid for test in observed.tests] == ['test_inner.py::test_one', 'test_inner.py::test_two']


def _observing_conftest(observations: Path) -> str:
    return (
        'import sys\n'
        'from pathlib import Path\n'
        '\n'
        'sys.path.insert(0, str(Path(__file__).resolve().parent))\n'
        '\n'
        'import df_test_observer\n'
        '\n'
        '\n'
        'def pytest_configure(config):\n'
        f'    df_test_observer.arm(config, Path(__file__).resolve().parent, observations=Path({os.fspath(observations)!r}))\n'
    )


_KILLED_TESTS = '''\
import os
import signal


def test_one():
    pass


def test_two():
    pass


def test_three():
    os.kill(os.getpid(), signal.SIGKILL)
'''


@pytest.mark.large
def test_a_killed_session_keeps_the_records_of_the_tests_before_the_kill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
    observations = tmp_path / 'observations'
    observations.mkdir()
    result = run_nested_pytest(
        tmp_path / 'killed', {'conftest.py': _observing_conftest(observations), 'test_killed.py': _KILLED_TESTS},
    )
    assert result.returncode == -signal.SIGKILL, result.stdout + result.stderr
    [observed] = read_observation_dir(observations)
    assert [test.nodeid for test in observed.tests] == ['test_killed.py::test_one', 'test_killed.py::test_two']


_SPREAD_TESTS = ''.join(f'def test_{index}():\n    pass\n\n\n' for index in range(8))


@pytest.mark.large
def test_an_xdist_session_writes_one_file_per_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
    observations = tmp_path / 'observations'
    observations.mkdir()
    result = run_nested_pytest(
        tmp_path / 'spread', {'conftest.py': _observing_conftest(observations), 'test_spread.py': _SPREAD_TESTS},
        targets=('-n', '2', 'test_spread.py'),
    )
    assert result.returncode == 0, result.stdout + result.stderr
    files = read_observation_dir(observations)
    for observed in files:
        assert observation_path(observations, observed.header.worker).exists()
    ran = [observed for observed in files if observed.tests]
    assert {observed.header.worker for observed in ran} <= {'gw0', 'gw1'}
    assert ran
    nodeids = [test.nodeid for observed in files for test in observed.tests]
    assert sorted(nodeids) == sorted(f'test_spread.py::test_{index}' for index in range(8))


_PLUGIN_ARMING_CONFTEST = '''\
from df_verify_cache_plugin import arm_verify_cache_plugin


def pytest_configure(config):
    arm_verify_cache_plugin(config)
'''


class _DirectoryProbe:
    """Records, from inside the inner test, whether the directory variable is visible to it and
    to a child it spawns, and which monitoring tool ids are held."""

    def __init__(self) -> None:
        self.variable_seen = True
        self.child_saw = ''
        self.tool_names: list[str | None] = []

    def pytest_runtest_call(self, item: pytest.Item) -> None:
        variable = df_verify_cache_plugin.OBSERVE_DIR_ENV
        self.variable_seen = variable in os.environ
        self.child_saw = subprocess.run(
            [sys.executable, '-c', 'import os, sys; print(os.environ.get(sys.argv[1]))', variable],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        self.tool_names = monitoring_tool_names()


class TestThePluginArmsTheFile:
    """The audit runner (leaf O6b) names the directory through df_verify_cache_plugin.OBSERVE_DIR_ENV."""

    @pytest.fixture
    def armed(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> pytest.Pytester:
        monkeypatch.setenv('PYTEST_XDIST_WORKER', 'gw5')
        inner.makeconftest(_PLUGIN_ARMING_CONFTEST)
        inner.makepyfile(test_inner='def test_one():\n    pass\n')
        return inner

    @staticmethod
    def _run(inner: pytest.Pytester) -> tuple[_DirectoryProbe, pytest.RunResult]:
        probe = _DirectoryProbe()
        return probe, inner.runpytest_inprocess(plugins=[probe])

    def test_an_observed_session_writes_its_workers_file_into_the_named_directory(
        self, armed: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observations = tmp_path_factory.mktemp('observations')
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_DIR_ENV, os.fspath(observations))
        probe, result = self._run(armed)
        result.assert_outcomes(passed=1)
        [observed] = read_observation_dir(observations)
        assert observed.header.worker == 'gw5'
        assert [test.nodeid for test in observed.tests] == ['test_inner.py::test_one']
        assert not probe.variable_seen
        assert probe.child_saw == 'None'
        assert os.environ[df_verify_cache_plugin.OBSERVE_DIR_ENV] == os.fspath(observations)

    def test_a_relative_directory_is_a_usage_error_naming_the_variable(
        self, armed: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_DIR_ENV, 'observations')
        _, result = self._run(armed)
        assert result.ret == pytest.ExitCode.USAGE_ERROR
        assert df_verify_cache_plugin.OBSERVE_DIR_ENV in result.stderr.str()

    def test_observing_without_a_directory_writes_nothing_and_says_so_once(
        self, armed: pytest.Pytester, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_ENV, '1')
        monkeypatch.delenv(df_verify_cache_plugin.OBSERVE_DIR_ENV, raising=False)
        _, result = self._run(armed)
        result.assert_outcomes(passed=1)
        [said] = [line for line in result.errlines if df_verify_cache_plugin.OBSERVE_DIR_ENV in line]
        assert 'no observation file is written' in said
        assert not list(armed.path.glob('observations-*.jsonl'))

    def test_a_directory_without_observation_writes_nothing_and_takes_no_tool_id(
        self, armed: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observations = tmp_path_factory.mktemp('observations')
        monkeypatch.delenv(df_verify_cache_plugin.OBSERVE_ENV, raising=False)
        monkeypatch.setenv(df_verify_cache_plugin.OBSERVE_DIR_ENV, os.fspath(observations))
        before = monitoring_tool_names()
        probe, result = self._run(armed)
        result.assert_outcomes(passed=1)
        assert probe.tool_names == before
        assert list(observations.iterdir()) == []
