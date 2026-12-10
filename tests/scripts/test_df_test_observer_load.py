"""Load-time records of the test observer (``df_test_observer``): work done while a module is
imported is recorded under the module or package that did it, and every record is kept
(plans/verify-result-cache-prd-a7-per-test.md, leaf O3: rows 30 and 31, I16).

Like test_df_test_observer.py, every case drives an in-process inner pytest session
(``pytester.runpytest_inprocess``) with the inner tree as the repository, so the module
stays on the gate.
"""
from __future__ import annotations

from collections.abc import Collection
from pathlib import Path

import pytest

import df_test_observer
from df_test_observer import FunctionId, ItemTrace, LoadRecord, ModuleOwner, NotObserving, Observer

pytestmark = pytest.mark.medium

_INI = '[pytest]\nasyncio_default_fixture_loop_scope = function\n'


class _Collector:
    """Arms the observer in the inner session and keeps what it delivered by the session's end."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self.started: Observer | NotObserving | None = None
        self.items: dict[str, ItemTrace] = {}
        self.loads: tuple[LoadRecord, ...] = ()

    def pytest_configure(self, config: pytest.Config) -> None:
        self.started = df_test_observer.arm(config, self.repo_root)

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        if isinstance(self.started, Observer):
            self.items = {record.nodeid: record for record in self.started.take()}
            self.loads = self.started.take_loads()


@pytest.fixture
def inner(pytester: pytest.Pytester) -> pytest.Pytester:
    pytester.makeini(_INI)
    pytester.syspathinsert()
    pytester.mkpydir('pkg')
    return pytester


def _observe(inner: pytest.Pytester, passed: int, **files: str) -> _Collector:
    inner.makepyfile(**files)
    collector = _Collector(inner.path)
    inner.runpytest_inprocess(plugins=[collector]).assert_outcomes(passed=passed)
    return collector


def _names(functions: Collection[FunctionId]) -> set[tuple[str, str]]:
    return {(function.path, function.qualname) for function in functions}


def _loads_of(loads: Collection[LoadRecord], path: str) -> list[LoadRecord]:
    return [record for record in loads if isinstance(record.owner, ModuleOwner) and record.owner.path == path]


def _the_load_of(loads: Collection[LoadRecord], path: str) -> LoadRecord:
    found = _loads_of(loads, path)
    assert len(found) == 1, (path, [record.owner for record in loads])
    return found[0]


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
    def collector(self, inner: pytest.Pytester) -> _Collector:
        return _observe(inner, 2, **{
            'pkg/shared': _SHARED, 'pkg/a': _A, 'pkg/b': _B, 'pkg/lazy': _LAZY, 'test_inner': _LOADING_TESTS,
        })

    def test_each_loaded_module_has_one_record_of_its_own(self, collector: _Collector) -> None:
        for path in ('pkg/a.py', 'pkg/b.py', 'pkg/lazy.py', 'test_inner.py'):
            _the_load_of(collector.loads, path)

    def test_a_nested_load_is_the_nested_modules_and_not_its_importers(self, collector: _Collector) -> None:
        b = _names(_the_load_of(collector.loads, 'pkg/b.py').functions)
        a = _names(_the_load_of(collector.loads, 'pkg/a.py').functions)
        assert {('pkg/b.py', 'b_only'), ('pkg/shared.py', 'shared')} <= b
        assert {('pkg/a.py', 'a_only'), ('pkg/shared.py', 'shared')} <= a
        assert not {('pkg/b.py', 'b_only'), ('pkg/b.py', '<module>')} & a

    def test_loads_at_collection_say_so(self, collector: _Collector) -> None:
        for path in ('pkg/a.py', 'pkg/b.py', 'test_inner.py'):
            assert _the_load_of(collector.loads, path).triggered_in == df_test_observer.COLLECTION
        assert df_test_observer.COLLECTION == 'collection'

    def test_a_load_during_a_test_names_the_test_and_its_work_is_not_the_tests(self, collector: _Collector) -> None:
        lazy = _the_load_of(collector.loads, 'pkg/lazy.py')
        assert lazy.triggered_in == 'test_inner.py::test_lazy'
        assert ('pkg/lazy.py', 'lazy_work') in _names(lazy.functions)
        assert ('pkg/lazy.py', 'lazy_work') not in _names(collector.items['test_inner.py::test_lazy'].functions)


def test_a_load_that_raises_ends_where_it_raised(inner: pytest.Pytester) -> None:
    collector = _observe(inner, 1, **{'pkg/broken': _BROKEN, 'test_inner': _SURVIVING_A_BROKEN_IMPORT})
    broken = _names(_the_load_of(collector.loads, 'pkg/broken.py').functions)
    importer = _names(_the_load_of(collector.loads, 'test_inner.py').functions)
    assert ('pkg/broken.py', 'before_raising') in broken
    assert ('test_inner.py', 'after_broken') in importer
    assert ('test_inner.py', 'after_broken') not in broken
