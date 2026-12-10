"""Load-time records of the test observer (``df_test_observer``): work done while a module is
imported is recorded under the module or package that did it, and every record is kept
(plans/verify-result-cache-prd-a7-per-test.md, leaf O3: rows 30 and 31, I16).

Like test_df_test_observer.py, every case drives an in-process inner pytest session
(``pytester.runpytest_inprocess``, through ``df_test_observer_fixture``) with the inner tree as
the repository, so the module stays on the gate. The plugin's own start at import is seen in a fresh ``python -c`` child,
the only process where importing it is not already done.
"""
from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import threading
from collections.abc import Collection
from pathlib import Path, PurePosixPath
from types import CodeType
from typing import Any

import pytest
from df_test_observer_fixture import Collector, names, observe, prepare

import df_access_classes
import df_observation_file
import df_pytest_interception as interception
import df_test_observer
import df_verify_cache_plugin
from df_access_classes import Access, PathAccess, PathAccessKind
from df_observation_file import (
    DynamicImport,
    LoadObservation,
    ModuleOwner,
    PackageOwner,
    TestObservation,
)
from df_test_observer import NotObserving, Observer

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    return prepare(pytester)


def _loads_of(loads: Collection[LoadObservation], path: str) -> list[LoadObservation]:
    return [record for record in loads if isinstance(record.owner, ModuleOwner) and record.owner.path == path]


def _the_load_of(loads: Collection[LoadObservation], path: str) -> LoadObservation:
    found = _loads_of(loads, path)
    assert len(found) == 1, (path, [record.owner for record in loads])
    return found[0]


def _object_id(record: LoadObservation) -> str | None:
    owner = record.owner
    assert isinstance(owner, ModuleOwner), owner
    return owner.object_id


_SHARED = '''\
def shared():
    return 1
'''

_B = '''\
from pkg import shared


def b_only():
    return 2


shared.shared()
b_only()
'''

_A = '''\
from pkg import shared


def a_only():
    return 3


shared.shared()
from pkg import b
a_only()
'''

_LAZY = '''\
def lazy_work():
    return 4


lazy_work()
'''

_LOADING_TESTS = '''\
from pkg import a


def test_one():
    pass


def test_lazy():
    import pkg.lazy
'''

_BROKEN = '''\
def before_raising():
    return 5


before_raising()
raise RuntimeError('broken at import')
'''

_SURVIVING_A_BROKEN_IMPORT = '''\
try:
    import pkg.broken
except RuntimeError:
    pass


def after_broken():
    return 6


after_broken()


def test_one():
    pass
'''


class TestAFirstPartyModulesLoadIsItsOwn:
    @pytest.fixture
    def collector(self, inner: pytest.Pytester) -> Collector:
        return observe(inner, 2, **{
            'pkg/shared': _SHARED, 'pkg/a': _A, 'pkg/b': _B, 'pkg/lazy': _LAZY, 'test_inner': _LOADING_TESTS,
        })

    def test_each_loaded_module_has_one_record_of_its_own(self, collector: Collector) -> None:
        for path in ('pkg/a.py', 'pkg/b.py', 'pkg/lazy.py', 'test_inner.py'):
            _the_load_of(collector.loads, path)

    def test_a_nested_load_is_the_nested_modules_and_not_its_importers(self, collector: Collector) -> None:
        b = names(_the_load_of(collector.loads, 'pkg/b.py').functions)
        a = names(_the_load_of(collector.loads, 'pkg/a.py').functions)
        assert {('pkg/b.py', 'b_only'), ('pkg/shared.py', 'shared')} <= b
        assert {('pkg/a.py', 'a_only'), ('pkg/shared.py', 'shared')} <= a
        assert not {('pkg/b.py', 'b_only'), ('pkg/b.py', '<module>')} & a

    def test_loads_at_collection_say_so(self, collector: Collector) -> None:
        for path in ('pkg/a.py', 'pkg/b.py', 'test_inner.py'):
            assert _the_load_of(collector.loads, path).triggered_in == df_test_observer.COLLECTION
        assert df_test_observer.COLLECTION == 'collection'

    def test_a_load_during_a_test_names_the_test_and_its_work_is_not_the_tests(self, collector: Collector) -> None:
        lazy = _the_load_of(collector.loads, 'pkg/lazy.py')
        assert lazy.triggered_in == 'test_inner.py::test_lazy'
        assert ('pkg/lazy.py', 'lazy_work') in names(lazy.functions)
        assert ('pkg/lazy.py', 'lazy_work') not in names(collector.items['test_inner.py::test_lazy'].functions)


def test_a_load_that_raises_ends_where_it_raised(inner: pytest.Pytester) -> None:
    collector = observe(inner, 1, **{'pkg/broken': _BROKEN, 'test_inner': _SURVIVING_A_BROKEN_IMPORT})
    broken = names(_the_load_of(collector.loads, 'pkg/broken.py').functions)
    importer = names(_the_load_of(collector.loads, 'test_inner.py').functions)
    assert ('pkg/broken.py', 'before_raising') in broken
    assert ('test_inner.py', 'after_broken') in importer
    assert ('test_inner.py', 'after_broken') not in broken


_USED = '''\
def used():
    return None
'''

_DATACLASS_AT_LOAD = '''\
from dataclasses import dataclass


def dc_work():
    return 13


@dataclass
class Point:
    x: int = 0


dc_work()
'''

_CODE_RUN_WITH_A_MODULES_GLOBALS = '''\
import sys
from dataclasses import dataclass

import pkg.fx
import pkg.dc


def test_exec_in_globals():
    exec('pkg.fx.used()', globals())


def test_eval_in_globals():
    eval('pkg.fx.used()', globals())


def test_a_doctest_example():
    exec(compile('pkg.fx.used()', '<doctest pkg.fx[0]>', 'single'), dict(globals()))


def test_local_dataclass():
    @dataclass
    class Local:
        x: int = 0

    Local()


def test_frozen_stdlib_load():
    sys.modules.pop('__phello__.spam', None)
    sys.modules.pop('__phello__', None)
    import __phello__.spam
'''


class TestOnlyAModulesOwnBodyIsALoad:
    """A string exec'd or eval'd with a module's globals runs a '<module>' code with that
    module's spec, as dataclasses and doctest do, and is not a load of the module."""

    @pytest.fixture
    def collector(self, inner: pytest.Pytester) -> Collector:
        return observe(inner, 5, **{
            'pkg/fx': _USED, 'pkg/dc': _DATACLASS_AT_LOAD, 'test_inner': _CODE_RUN_WITH_A_MODULES_GLOBALS,
        })

    def test_a_module_body_that_defines_a_dataclass_is_one_load_of_its_own(self, collector: Collector) -> None:
        assert ('pkg/dc.py', 'dc_work') in names(_the_load_of(collector.loads, 'pkg/dc.py').functions)
        assert _owned_by(collector.loads, PackageOwner('pkg')) == []
        assert _owned_by(collector.loads, PackageOwner('test_inner')) == []

    @pytest.mark.parametrize('nodeid', [
        'test_inner.py::test_exec_in_globals', 'test_inner.py::test_eval_in_globals', 'test_inner.py::test_a_doctest_example',
    ])
    def test_code_run_with_a_modules_globals_is_the_tests(self, collector: Collector, nodeid: str) -> None:
        assert ('pkg/fx.py', 'used') in names(collector.items[nodeid].functions)
        assert collector.items[nodeid].loads_started == ()
        assert [record for record in collector.loads if record.triggered_in == nodeid] == []

    def test_a_local_dataclass_starts_no_load(self, collector: Collector) -> None:
        nodeid = 'test_inner.py::test_local_dataclass'
        assert collector.items[nodeid].loads_started == ()
        assert [record for record in collector.loads if record.triggered_in == nodeid] == []

    def test_a_frozen_stdlib_module_is_still_a_load(self, collector: Collector) -> None:
        """The package's body returns before its submodule's starts, so each is a package load."""
        nodeid = 'test_inner.py::test_frozen_stdlib_load'
        started = collector.items[nodeid].loads_started
        assert [name for name in started if name.startswith('__phello__')] == ['__phello__', '__phello__.spam']
        phello = _owned_by(collector.loads, PackageOwner('__phello__'))
        assert [record.triggered_in for record in phello] == [nodeid, nodeid]


_TWIN_BODY = '''\
def helper():
    return 1


helper()
'''

_RELOADING_TESTS = '''\
import importlib
import os

import pkg.mod
import pkg.twin


def test_reload():
    importlib.reload(pkg.mod)


def test_lazy():
    import pkg.gone


def test_remove():
    os.remove(os.path.join(os.path.dirname(__file__), 'pkg', 'gone.py'))
'''


class TestEveryRecordOfOneContentIsKept:
    """I16: a record per load, kept beside every other record of the same file content."""

    @pytest.fixture
    def collector(self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> Collector:
        monkeypatch.delenv('PYTEST_XDIST_WORKER', raising=False)
        return observe(inner, 3, **{
            'pkg/mod': _TWIN_BODY, 'pkg/twin': _TWIN_BODY, 'pkg/gone': _TWIN_BODY, 'test_inner': _RELOADING_TESTS,
        })

    def test_a_reload_is_a_second_record_kept_beside_the_first(self, collector: Collector) -> None:
        mods = _loads_of(collector.loads, 'pkg/mod.py')
        assert [record.triggered_in for record in mods] == [df_test_observer.COLLECTION, 'test_inner.py::test_reload']
        for record in mods:
            assert ('pkg/mod.py', 'helper') in names(record.functions)

    def test_the_object_id_is_gits_blob_id_of_the_file(self, collector: Collector, inner: pytest.Pytester) -> None:
        blob_id = subprocess.run(
            ['git', 'hash-object', 'pkg/mod.py'], cwd=inner.path, capture_output=True, text=True, check=True,
        ).stdout.strip()
        mods = _loads_of(collector.loads, 'pkg/mod.py')
        twin = _the_load_of(collector.loads, 'pkg/twin.py')
        assert [_object_id(record) for record in mods] == [blob_id, blob_id]
        assert _object_id(twin) == blob_id
        assert twin.owner != mods[0].owner

    def test_a_file_gone_by_the_take_has_no_object_id(self, collector: Collector) -> None:
        assert _object_id(_the_load_of(collector.loads, 'pkg/gone.py')) is None

    def test_outside_xdist_the_worker_is_master(self, collector: Collector) -> None:
        assert collector.loads
        assert {record.worker for record in collector.loads} == {'master'}


def test_under_xdist_the_worker_is_the_workers_id(inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('PYTEST_XDIST_WORKER', 'gw7')
    collector = observe(inner, 2, **{'pkg/shared': _SHARED, 'pkg/a': _A, 'pkg/b': _B, 'pkg/lazy': _LAZY, 'test_inner': _LOADING_TESTS})
    assert collector.loads
    assert {record.worker for record in collector.loads} == {'gw7'}


_LISTER = '''\
import os

os.listdir({listed!r})
os.path.exists({probed!r})
os.listdir(os.curdir)
'''

_THREADED = '''\
import os
import threading

thread = threading.Thread(target=os.listdir, args=({listed!r},))
thread.start()
thread.join()
'''

_ACCESSING_TESTS = '''\
import os

import pkg.lister
import pkg.threaded


def test_lists():
    os.listdir({listed!r})
'''

_LAZILY_ACCESSING_TESTS = '''\
def test_lazy():
    import pkg.lister
'''


def _accesses(record: LoadObservation) -> list[Access]:
    return [observed.access for observed in record.accesses]


def _listing(path: str) -> PathAccess:
    return PathAccess(PurePosixPath(path), PathAccessKind.LISTING, True)


def _probe(path: str, found: bool) -> PathAccess:
    return PathAccess(PurePosixPath(path), PathAccessKind.PROBE, found)


class TestAnAccessDuringALoadIsTheModules:
    @pytest.fixture
    def dirs(self, inner: pytest.Pytester) -> dict[str, str]:
        made = {name: os.fspath(inner.mkdir(name)) for name in ('at_load', 'in_thread', 'in_test')}
        return {**made, 'probed': os.fspath(inner.path / 'probed')}

    @pytest.fixture
    def collector(self, inner: pytest.Pytester, dirs: dict[str, str]) -> Collector:
        return observe(inner, 1, **{
            'pkg/lister': _LISTER.format(listed=dirs['at_load'], probed=dirs['probed']),
            'pkg/threaded': _THREADED.format(listed=dirs['in_thread']),
            'test_inner': _ACCESSING_TESTS.format(listed=dirs['in_test']),
        })

    def test_a_modules_listing_and_probe_are_its_own(self, collector: Collector, dirs: dict[str, str]) -> None:
        lister = _the_load_of(collector.loads, 'pkg/lister.py')
        assert _listing(dirs['at_load']) in _accesses(lister)
        assert _probe(dirs['probed'], False) in _accesses(lister)

    def test_a_relative_listing_at_load_is_anchored_at_the_working_directory(self, collector: Collector) -> None:
        assert _listing(os.getcwd()) in _accesses(_the_load_of(collector.loads, 'pkg/lister.py'))

    def test_a_thread_started_by_a_load_is_not_the_load(self, collector: Collector, dirs: dict[str, str]) -> None:
        assert ('pkg/threaded.py', '<module>') in names(_the_load_of(collector.loads, 'pkg/threaded.py').functions)
        for record in collector.loads:
            assert _listing(dirs['in_thread']) not in _accesses(record), record.owner

    def test_a_tests_own_listing_is_in_no_load(self, collector: Collector, dirs: dict[str, str]) -> None:
        for record in collector.loads:
            assert _listing(dirs['in_test']) not in _accesses(record), record.owner


def test_the_observer_opens_nothing_during_a_test_that_loads_a_module(inner: pytest.Pytester) -> None:
    listed = os.fspath(inner.mkdir('at_load'))
    collector = observe(inner, 1, **{
        'pkg/lister': _LISTER.format(listed=listed, probed=listed), 'test_inner': _LAZILY_ACCESSING_TESTS,
    })
    lister = _the_load_of(collector.loads, 'pkg/lister.py')
    assert lister.triggered_in == 'test_inner.py::test_lazy'
    assert _listing(listed) in _accesses(lister)
    assert collector.observer_calls == []


_EXTPKG = '''\
import os

import extdep
import pkg.plugin

os.listdir({later!r})
'''

_EXTDEP = '''\
import os

os.listdir({root!r})

import extdep.sub
'''

_EXTDEP_SUB = '''\
def nested():
    return 7


nested()
'''

_PLUGIN = '''\
import os

os.path.exists({probed!r})
'''

_IMPORTS_EXTPKG = '''\
import extpkg


def test_one():
    pass
'''

_EXTLAZY = '''\
import os

os.listdir({listed!r})
'''

_IMPORTS_EXTLAZY_LAZILY = '''\
def test_lazy():
    import extlazy
'''


def _site(tmp_path_factory: pytest.TempPathFactory, inner: pytest.Pytester, **sources: str) -> Path:
    """A tree of third-party packages outside the inner repository, first on the inner sys.path."""
    site = tmp_path_factory.mktemp('site')
    for relative, source in sources.items():
        path = site / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding='utf-8')
    inner.syspathinsert(site)
    return site


def _owned_by(loads: Collection[LoadObservation], owner: object) -> list[LoadObservation]:
    return [record for record in loads if record.owner == owner]


class TestALibrarysWorkIsThePackages:
    """Row 30: two test files import a package whose import lists the repository root once."""

    @pytest.fixture(params=[('test_d.py', 'test_e.py'), ('test_e.py', 'test_d.py')], ids=['d-first', 'e-first'])
    def run(
        self, request: pytest.FixtureRequest, inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory,
    ) -> tuple[Collector, dict[str, str]]:
        later = os.fspath(inner.mkdir('listed_later'))
        probed = os.fspath(inner.path / 'probed')
        root = os.fspath(inner.path)
        _site(tmp_path_factory, inner, **{
            'extpkg/__init__.py': _EXTPKG.format(later=later),
            'extdep/__init__.py': _EXTDEP.format(root=root),
            'extdep/sub.py': _EXTDEP_SUB,
        })
        inner.makepyfile(**{'pkg/plugin': _PLUGIN.format(probed=probed), 'test_d': _IMPORTS_EXTPKG, 'test_e': _IMPORTS_EXTPKG})
        collector = Collector(inner.path)
        inner.runpytest_inprocess(*request.param, plugins=[collector]).assert_outcomes(passed=2)
        return collector, {'later': later, 'probed': probed, 'root': root}

    def test_the_root_listing_is_the_packages_whichever_file_loaded_it(self, run: tuple[Collector, dict[str, str]]) -> None:
        collector, paths = run
        [extpkg] = _owned_by(collector.loads, PackageOwner('extpkg'))
        assert _listing(paths['root']) in _accesses(extpkg)
        assert _listing(paths['later']) in _accesses(extpkg)
        assert extpkg.triggered_in == df_test_observer.COLLECTION

    def test_a_library_loaded_by_a_library_has_no_record_of_its_own(self, run: tuple[Collector, dict[str, str]]) -> None:
        collector, _ = run
        assert _owned_by(collector.loads, PackageOwner('extdep')) == []

    def test_a_first_party_module_a_library_loads_is_its_own(self, run: tuple[Collector, dict[str, str]]) -> None:
        collector, paths = run
        plugin = _the_load_of(collector.loads, 'pkg/plugin.py')
        [extpkg] = _owned_by(collector.loads, PackageOwner('extpkg'))
        assert _probe(paths['probed'], False) in _accesses(plugin)
        assert _probe(paths['probed'], False) not in _accesses(extpkg)

    def test_no_test_file_holds_the_root_listing(self, run: tuple[Collector, dict[str, str]]) -> None:
        collector, paths = run
        for path in ('test_d.py', 'test_e.py'):
            assert _listing(paths['root']) not in _accesses(_the_load_of(collector.loads, path))


def test_a_library_loaded_during_a_test_names_the_test(inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory) -> None:
    listed = os.fspath(inner.mkdir('listed'))
    _site(tmp_path_factory, inner, **{'extlazy/__init__.py': _EXTLAZY.format(listed=listed)})
    collector = observe(inner, 1, test_inner=_IMPORTS_EXTLAZY_LAZILY)
    [extlazy] = _owned_by(collector.loads, PackageOwner('extlazy'))
    assert extlazy.triggered_in == 'test_inner.py::test_lazy'
    assert _listing(listed) in _accesses(extlazy)


_STARTING_CONFTEST = '''\
import sys

import df_test_observer

from pkg import above

CODES = [sys._getframe().f_code]


def conftest_tail():
    return 8


STARTED = df_test_observer.start({root!r})

from pkg import below

conftest_tail()


def pytest_configure(config):
    df_test_observer.arm(config, {root!r}, started=STARTED)
'''

_ABOVE = '''\
def above():
    return 9


above()
'''

_BELOW = '''\
def below():
    return 10


below()
'''

_STOPPER = '''\
import sys

import conftest


def imports_by_name():
    return __import__('json')


imports_by_name()
conftest.CODES.extend([sys._getframe().f_code, imports_by_name.__code__])
conftest.STARTED.stop()
'''

_PLAIN_TEST = '''\
def test_one():
    pass
'''

_STOPS_WHILE_LOADING = '''\
def test_stops():
    import pkg.stopper
'''


class _StartedByTheConftest:
    """Arms nothing: reads, by the session's end, what the inner conftest started and attached."""

    def __init__(self) -> None:
        self.started: object = None
        self.registered: object = None
        self.codes: list[CodeType] = []
        self.loads: tuple[LoadObservation, ...] = ()

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        conftest = sys.modules['conftest']
        self.started, self.codes = conftest.STARTED, list(conftest.CODES)
        self.registered = session.config.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME)
        if isinstance(self.registered, Observer):
            self.loads = self.registered.take_loads()


def _run_started_by_the_conftest(inner: pytest.Pytester, passed: int, **files: str) -> _StartedByTheConftest:
    inner.makeconftest(_STARTING_CONFTEST.format(root=os.fspath(inner.path)))
    inner.makepyfile(**{'pkg/above': _ABOVE, 'pkg/below': _BELOW, **files})
    reader = _StartedByTheConftest()
    inner.runpytest_inprocess(plugins=[reader]).assert_outcomes(passed=passed)
    return reader


def _local_events_of_free_ids(code: CodeType) -> dict[int, int]:
    """By id of TOOL_IDS no tool holds: an observer of the outer session keeps its own."""
    monitoring: Any = getattr(sys, 'monitoring', None)
    free = [tool for tool in df_test_observer.TOOL_IDS if monitoring.get_tool(tool) is None]
    return {tool: monitoring.get_local_events(tool, code) for tool in free}


class TestWhatLoadsBeforeTheObserverIsListed:
    """Row 31 at the observer's seam: a conftest imports a first-party helper above the start."""

    @pytest.fixture
    def reader(self, inner: pytest.Pytester) -> _StartedByTheConftest:
        return _run_started_by_the_conftest(inner, 1, test_inner=_PLAIN_TEST)

    def test_the_session_holds_the_observer_the_conftest_started(self, reader: _StartedByTheConftest) -> None:
        assert isinstance(reader.started, Observer)
        assert reader.registered is reader.started

    def test_a_module_loaded_above_the_start_is_listed_and_one_below_is_not(self, reader: _StartedByTheConftest) -> None:
        assert isinstance(reader.started, Observer)
        assert {'pkg/above.py', 'conftest.py'} <= reader.started.loaded_before
        assert 'pkg/below.py' not in reader.started.loaded_before

    def test_the_rest_of_a_load_in_progress_at_the_start_is_recorded(self, reader: _StartedByTheConftest) -> None:
        _the_load_of(reader.loads, 'pkg/below.py')
        assert ('conftest.py', 'conftest_tail') in names(_the_load_of(reader.loads, 'conftest.py').functions)


def test_stop_leaves_no_local_event_for_a_later_holder_of_the_id(inner: pytest.Pytester) -> None:
    """free_tool_id does not clear local events (CPython 3.13.9): a later holder would inherit them."""
    reader = _run_started_by_the_conftest(inner, 1, **{'pkg/stopper': _STOPPER, 'test_inner': _STOPS_WHILE_LOADING})
    assert len(reader.codes) == 3
    for code in (*reader.codes, importlib.import_module.__code__):
        assert set(_local_events_of_free_ids(code).values()) == {0}, code


_GATE = '''\
import threading

entered = threading.Event()
release = threading.Event()
codes = []
'''

_WAITS_WHILE_LOADING = '''\
import sys

from pkg import gate

gate.codes.append(sys._getframe().f_code)
gate.entered.set()
gate.release.wait()
'''


def test_a_stop_while_another_thread_loads_leaves_its_load_whole_and_no_local_event(inner: pytest.Pytester) -> None:
    inner.makepyfile(**{'pkg/gate': _GATE, 'pkg/waiting': _WAITS_WHILE_LOADING})
    gate = importlib.import_module('pkg.gate')
    observer = df_test_observer.start(inner.path)
    assert isinstance(observer, Observer)
    raised: list[BaseException] = []

    def load() -> None:
        try:
            importlib.import_module('pkg.waiting')
        except BaseException as exc:
            raised.append(exc)
            gate.entered.set()

    thread = threading.Thread(target=load)
    thread.start()
    try:
        gate.entered.wait()
        observer.stop()
    finally:
        gate.release.set()
        thread.join()
        observer.stop()
    assert raised == []
    [code] = gate.codes
    assert set(_local_events_of_free_ids(code).values()) == {0}


_REFERS_TO_ITS_OWN_BODY = '''\
import sys
import weakref

from pkg import gate


def kept_work():
    return 14


kept_work()
gate.codes.append(weakref.ref(sys._getframe().f_code))
'''


def test_a_finished_load_keeps_its_functions_and_not_its_code(inner: pytest.Pytester) -> None:
    """The import system drops a module's body once it has run; a load waiting for its take must not keep it."""
    inner.makepyfile(**{'pkg/gate': _GATE, 'pkg/kept': _REFERS_TO_ITS_OWN_BODY})
    gate = importlib.import_module('pkg.gate')
    observer = df_test_observer.start(inner.path)
    assert isinstance(observer, Observer)
    try:
        importlib.import_module('pkg.kept')
        [body] = gate.codes
        assert body() is None
        kept = _the_load_of(observer.take_loads(), 'pkg/kept.py')
    finally:
        observer.stop()
    assert ('pkg/kept.py', 'kept_work') in names(kept.functions)


class _ArmingWith(Collector):
    def __init__(self, repo_root: Path, given: Observer | NotObserving) -> None:
        super().__init__(repo_root)
        self.given = given

    def arm(self, config: pytest.Config) -> Observer | NotObserving:
        return df_test_observer.arm(config, self.repo_root, started=self.given)


def _run_arming_with(inner: pytest.Pytester, given: Observer | NotObserving) -> tuple[_ArmingWith, pytest.RunResult]:
    collector = _ArmingWith(inner.path, given)
    result = inner.runpytest_inprocess(plugins=[collector])
    result.assert_outcomes(passed=1)
    return collector, result


class TestArmAttachesAStartedObserver:
    @pytest.fixture(autouse=True)
    def plain(self, inner: pytest.Pytester) -> None:
        inner.makepyfile(test_inner=_PLAIN_TEST)

    def test_with_none_started_arm_starts_one_and_attaches_it(self, inner: pytest.Pytester) -> None:
        collector = Collector(inner.path)
        inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=1)
        assert isinstance(collector.started, Observer)
        assert collector.registered is collector.started

    def test_an_observer_an_ended_session_stopped_is_not_reused(self, inner: pytest.Pytester) -> None:
        given = df_test_observer.start(inner.path)
        assert isinstance(given, Observer)
        try:
            first, _ = _run_arming_with(inner, given)
            second, _ = _run_arming_with(inner, given)
        finally:
            given.stop()
        assert first.started is given
        assert first.registered is given
        assert isinstance(second.started, Observer)
        assert second.started is not given
        assert second.registered is second.started

    def test_an_observer_a_live_session_holds_is_not_attached_to_another(self, inner: pytest.Pytester) -> None:
        given = df_test_observer.start(inner.path)
        assert isinstance(given, Observer)
        on_second: object = None
        try:
            first, second = inner.parseconfig(), inner.parseconfig()
            on_first = df_test_observer.arm(first, inner.path, started=given)
            on_second = df_test_observer.arm(second, inner.path, started=given)
        finally:
            for observer in (given, on_second):
                if isinstance(observer, Observer):
                    observer.stop()
        assert on_first is given
        assert first.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME) is given
        assert on_second is not given
        assert second.pluginmanager.get_plugin(df_test_observer.PLUGIN_NAME) is not given

    def test_a_not_observing_given_is_returned_unchanged_and_not_said_again(self, inner: pytest.Pytester) -> None:
        given = NotObserving('given by the test')
        collector, result = _run_arming_with(inner, given)
        assert collector.started is given
        assert collector.registered is None
        assert not [line for line in result.errlines if line.startswith('df-test-observer: not observing:')]


_MODULE = '''\
def work():
    return 11


work()
'''

_IMPORTING_TESTS = '''\
import importlib

importlib.import_module('pkg.at_collection')


def test_dynamic():
    importlib.import_module('pkg.dyn')
    __import__('pkg.other')
    importlib.import_module('json')


def test_lazy():
    import pkg.lazy2
    import extlazy2


def test_plain():
    import pkg.dyn


def test_by_another_modules_name():
    importlib.import_module('os.path')
    __import__('os.path')


def test_relative():
    from pkg import relative

    relative.imports_relatively()
'''

_RELATIVE = '''\
def imports_relatively():
    return __import__('dyn', globals(), None, (), 1)
'''


class TestWhatATestLoadedAndImportedDynamically:
    @pytest.fixture
    def items(self, inner: pytest.Pytester, tmp_path_factory: pytest.TempPathFactory) -> dict[str, TestObservation]:
        _site(tmp_path_factory, inner, **{'extlazy2/__init__.py': _MODULE})
        collector = observe(inner, 5, **{
            **{f'pkg/{name}': _MODULE for name in ('dyn', 'other', 'lazy2', 'at_collection')},
            'pkg/relative': _RELATIVE, 'test_inner': _IMPORTING_TESTS,
        })
        return {nodeid.removeprefix('test_inner.py::'): item for nodeid, item in collector.items.items()}

    def test_what_import_module_and_dunder_import_returned_is_the_tests(self, items: dict[str, TestObservation]) -> None:
        assert {
            DynamicImport('pkg.dyn', 'pkg/dyn.py'), DynamicImport('pkg.other', 'pkg/other.py'), DynamicImport('json', None),
        } <= set(items['test_dynamic'].dynamic_imports)

    def test_each_route_names_the_module_the_name_resolved_to(self, items: dict[str, TestObservation]) -> None:
        resolved = DynamicImport(os.path.__name__, None)
        assert items['test_by_another_modules_name'].dynamic_imports == (resolved, resolved)

    def test_a_relative_dunder_import_is_not_named_by_its_bare_name(self, items: dict[str, TestObservation]) -> None:
        assert 'dyn' not in {imported.name for imported in items['test_relative'].dynamic_imports}

    def test_an_import_statement_is_not_dynamic(self, items: dict[str, TestObservation]) -> None:
        assert items['test_plain'].dynamic_imports == ()
        assert items['test_lazy'].dynamic_imports == ()

    def test_the_loads_a_test_started_are_its_in_start_order(self, items: dict[str, TestObservation]) -> None:
        assert {'pkg.dyn', 'pkg.other'} <= set(items['test_dynamic'].loads_started)
        assert [name for name in items['test_lazy'].loads_started if name in ('pkg.lazy2', 'extlazy2')] == ['pkg.lazy2', 'extlazy2']

    def test_importing_a_loaded_module_starts_no_load(self, items: dict[str, TestObservation]) -> None:
        assert items['test_plain'].loads_started == ()

    def test_an_import_at_collection_is_in_no_item(self, items: dict[str, TestObservation]) -> None:
        for item in items.values():
            assert 'pkg.at_collection' not in item.loads_started
            assert 'pkg.at_collection' not in {imported.name for imported in item.dynamic_imports}


_HELPER = '''\
def helper():
    return 12


helper()
'''

_CONFTEST_LIKE = '''\
import helper_above
import df_verify_cache_plugin
import helper_below
'''

_REPORTS_WHAT_THE_PLUGIN_STARTED = '''\
import json
import sys

sys.path.insert(0, sys.argv[1])

import conftest_like
import df_test_observer
import df_verify_cache_plugin

started = df_verify_cache_plugin.OBSERVER_STARTED_AT_IMPORT
observed = isinstance(started, df_test_observer.Observer)
print(json.dumps({
    'holders': [sys.monitoring.get_tool(tool) for tool in df_test_observer.TOOL_IDS],
    'started': None if started is None else type(started).__name__,
    'loaded_before': sorted(started.loaded_before) if observed else [],
    'owners': [getattr(record.owner, 'path', None) for record in started.take_loads()] if observed else [],
}))
'''

#: Variables of the outer session the child must not inherit, as for a plugin fixture session.
_OUTER_SESSION_PREFIXES = ('DF_VERIFY_', 'PYTEST_', 'COV_CORE_', 'COVERAGE_')


class TestThePluginStartsTheObserverAtImport:
    """Row 31 through the real plugin, and I21 at import: copies of the root modules make the
    child's REPO_ROOT a tree where a conftest-like module imports a helper above the plugin."""

    @pytest.fixture
    def tree(self, tmp_path: Path) -> Path:
        for module in (df_verify_cache_plugin, df_test_observer, interception, df_access_classes, df_observation_file):
            source = Path(str(module.__file__))
            (tmp_path / source.name).write_text(source.read_text(encoding='utf-8'), encoding='utf-8')
        for name, source in {'helper_above': _HELPER, 'helper_below': _HELPER, 'conftest_like': _CONFTEST_LIKE}.items():
            (tmp_path / f'{name}.py').write_text(source, encoding='utf-8')
        return tmp_path

    @staticmethod
    def _run_child(tree: Path, observe: str | None) -> subprocess.CompletedProcess[str]:
        environ = {name: value for name, value in os.environ.items() if not name.startswith(_OUTER_SESSION_PREFIXES)}
        if observe is not None:
            environ[df_verify_cache_plugin.OBSERVE_ENV] = observe
        return subprocess.run(
            [sys.executable, '-c', _REPORTS_WHAT_THE_PLUGIN_STARTED, os.fspath(tree)],
            cwd=tree, env=environ, capture_output=True, text=True,
        )

    @classmethod
    def _child(cls, tree: Path, observe: str | None) -> dict[str, Any]:
        result = cls._run_child(tree, observe)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout.splitlines()[-1])

    def test_set_starts_the_observer_and_lists_what_loaded_above_the_plugin(self, tree: Path) -> None:
        seen = self._child(tree, '1')
        assert seen['started'] == 'Observer'
        assert df_test_observer.TOOL_NAME in seen['holders']
        assert {'helper_above.py', 'conftest_like.py'} <= set(seen['loaded_before'])
        assert 'helper_below.py' not in seen['loaded_before']
        assert 'helper_below.py' in seen['owners']

    def test_unset_starts_nothing(self, tree: Path) -> None:
        seen = self._child(tree, None)
        assert seen['started'] is None
        assert df_test_observer.TOOL_NAME not in seen['holders']

    def test_a_malformed_value_fails_the_import_naming_the_variable(self, tree: Path) -> None:
        result = self._run_child(tree, 'yes')
        assert result.returncode != 0
        assert result.stdout == ''
        assert df_verify_cache_plugin.OBSERVE_ENV in result.stderr
