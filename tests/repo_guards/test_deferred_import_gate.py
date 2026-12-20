"""Gate: no member source defers an import of a module it already loads.

A function-local import earns its place one of two ways: it breaks an import
cycle (CLOSES_CYCLE) or it keeps a module off the import-time path (LAZY). A
deferral of a module the file already loads at import time (ALREADY_LOADED)
does neither, and only hides the dependency from a reader of the import block.
``deferred_import_scan`` classifies every function-local first-party import;
this gate fails on any ALREADY_LOADED site, so every function-local import
that remains is, by construction, a cycle breaker or a genuine lazy load.

The synthetic cases pin the classifier; the live sweep walks the session's
shared ``first_party_tree`` parse.
"""

from __future__ import annotations

import ast
import textwrap
from pathlib import Path

import deferred_import_scan as scan
import pytest
from silent_fallthrough_scan import ParsedFile

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

ALREADY_LOADED = scan.DeferralKind.ALREADY_LOADED
CLOSES_CYCLE = scan.DeferralKind.CLOSES_CYCLE
LAZY = scan.DeferralKind.LAZY


def _path_of(name: str, *, is_package: bool) -> str:
    return 'src/' + name.replace('.', '/') + ('/__init__.py' if is_package else '.py')


def _classify(sources: dict[str, str]) -> tuple[scan.Deferral, ...]:
    """Classify the deferrals of synthetic modules keyed by dotted name.

    A name is a package when another name lies below it.
    """
    modules = []
    for name, source in sources.items():
        is_package = any(other.startswith(name + '.') for other in sources)
        modules.append(
            scan.SourceModule(
                name=name,
                path=_path_of(name, is_package=is_package),
                is_package=is_package,
                tree=ast.parse(textwrap.dedent(source)),
            )
        )
    return scan.classify_deferrals(tuple(modules))


def _deferral(line: int, targets: tuple[str, ...], kind: scan.DeferralKind) -> scan.Deferral:
    """A deferral reported for module pkg.a."""
    return scan.Deferral(path='src/pkg/a.py', line=line, importer='pkg.a', targets=targets, kind=kind)


class TestAlreadyLoaded:
    def test_a_module_imported_at_the_top_is_already_loaded(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                from pkg.b import X

                def f():
                    from pkg.b import X
            """,
            'pkg.b': 'X = 1\n',
        })
        assert deferrals == (_deferral(4, ('pkg.b',), ALREADY_LOADED),)

    def test_a_module_loaded_transitively_is_already_loaded(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                import pkg.b

                def f():
                    from pkg.c import Y
            """,
            'pkg.b': 'import pkg.c\n',
            'pkg.c': 'Y = 1\n',
        })
        assert deferrals == (_deferral(4, ('pkg.c',), ALREADY_LOADED),)

    def test_a_module_the_package_init_loads_is_already_loaded(self) -> None:
        deferrals = _classify({
            'pkg': 'import pkg.c\n',
            'pkg.a': """\
                def f():
                    from pkg.c import Y
            """,
            'pkg.c': 'Y = 1\n',
        })
        assert deferrals == (_deferral(2, ('pkg.c',), ALREADY_LOADED),)


class TestLazy:
    @pytest.mark.parametrize(
        'header',
        [
            'try:\n    from pkg.b import X\nexcept ImportError:\n    X = None\n',
            'if cond:\n    from pkg.b import X\n',
            'with ctx():\n    from pkg.b import X\n',
            'from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from pkg.b import X\n',
        ],
        ids=['try', 'if', 'with', 'type-checking'],
    )
    def test_a_module_loaded_only_conditionally_is_lazy(self, header: str) -> None:
        source = header + '\ndef f():\n    from pkg.b import X\n'
        line = source.count('\n')
        deferrals = _classify({'pkg': '', 'pkg.a': source, 'pkg.b': 'X = 1\n'})
        assert deferrals == (_deferral(line, ('pkg.b',), LAZY),)


class TestClosesCycle:
    def test_a_target_that_imports_the_importer_back_closes_a_cycle(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                import pkg.b

                def f():
                    from pkg.b import X
            """,
            'pkg.b': 'import pkg.a\nX = 1\n',
        })
        assert deferrals == (_deferral(4, ('pkg.b',), CLOSES_CYCLE),)

    @pytest.mark.parametrize(
        'back_edge',
        [
            'try:\n    import pkg.a\nexcept ImportError:\n    pass\n',
            'try:\n    pass\nexcept ImportError:\n    import pkg.a\n',
            "if __name__ == '__main__':\n    pass\nelse:\n    import pkg.a\n",
        ],
        ids=['try-body', 'except-handler', 'main-guard-else'],
    )
    def test_a_guarded_back_edge_still_closes_a_cycle(self, back_edge: str) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                import pkg.b

                def f():
                    from pkg.b import X
            """,
            'pkg.b': back_edge + 'X = 1\n',
        })
        assert deferrals == (_deferral(4, ('pkg.b',), CLOSES_CYCLE),)

    @pytest.mark.parametrize(
        'back_edge',
        [
            "if __name__ == '__main__':\n    import pkg.a\n",
            "if '__main__' == __name__:\n    import pkg.a\n",
            "if cond:\n    pass\nelif __name__ == '__main__':\n    import pkg.a\n",
            "try:\n    pass\nexcept ImportError:\n    if __name__ == '__main__':\n        import pkg.a\n",
            "match cond:\n    case 1:\n        if __name__ == '__main__':\n            import pkg.a\n",
        ],
        ids=['main-guard', 'reversed-operands', 'elif', 'in-except-handler', 'in-match-case'],
    )
    def test_a_back_edge_under_the_main_guard_is_no_cycle(self, back_edge: str) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                def f():
                    from pkg.b import X
            """,
            'pkg.b': 'X = 1\n' + back_edge,
        })
        assert deferrals == (_deferral(2, ('pkg.b',), LAZY),)

    def test_a_target_package_init_that_imports_the_importer_closes_a_cycle(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                def f():
                    from pkg.sub.x import Y
            """,
            'pkg.sub': 'import pkg.a\n',
            'pkg.sub.x': 'Y = 1\n',
        })
        assert deferrals == (_deferral(2, ('pkg.sub.x',), CLOSES_CYCLE),)


class TestTargets:
    @pytest.mark.parametrize(
        ('statement', 'targets', 'kind'),
        [
            ('from pkg import b', ('pkg.b',), LAZY),
            ('from pkg import NAME', ('pkg',), ALREADY_LOADED),
            ('from pkg import *', ('pkg',), ALREADY_LOADED),
            ('from .b import X', ('pkg.b',), LAZY),
            ('import pkg.b', ('pkg.b',), LAZY),
        ],
    )
    def test_each_statement_shape_names_its_first_party_module(
        self, statement: str, targets: tuple[str, ...], kind: scan.DeferralKind
    ) -> None:
        deferrals = _classify({
            'pkg': 'NAME = 1\n',
            'pkg.a': f'def f():\n    {statement}\n',
            'pkg.b': 'X = 1\n',
        })
        assert deferrals == (_deferral(2, targets, kind),)


class TestLazyFacade:
    def test_a_name_a_package_serves_through_module_getattr_is_never_already_loaded(self) -> None:
        # pkg is loaded (pkg.a's ancestor), but its PEP 562 __getattr__ imports
        # the module behind X only when X is first read.
        deferrals = _classify({
            'pkg': """\
                import importlib

                def __getattr__(name):
                    return getattr(importlib.import_module('pkg.b'), name)
            """,
            'pkg.a': 'def f():\n    from pkg import X\n',
            'pkg.b': 'X = 1\n',
        })
        assert deferrals == (_deferral(2, ('pkg.X',), LAZY),)

    def test_a_star_import_from_a_lazy_package_is_a_facade_read(self) -> None:
        # The compiler rejects a function-local star import that ast accepts;
        # this pins the target shape, which module-body star imports share.
        deferrals = _classify({
            'pkg': 'def __getattr__(name):\n    raise AttributeError(name)\n',
            'pkg.a': 'def f():\n    from pkg import *\n',
        })
        assert deferrals == (_deferral(2, ('pkg.*',), LAZY),)

    @pytest.mark.parametrize(
        'facade_import',
        ['from pkg.lane import enqueue', 'from pkg.lane import *'],
        ids=['name', 'star'],
    )
    def test_a_cycle_closing_through_a_module_level_facade_import_closes_a_cycle(
        self, facade_import: str
    ) -> None:
        # Loading pkg.a loads pkg.m, whose facade read loads pkg.lane.intake,
        # which imports pkg.a back: the deferral of pkg.m closes that cycle.
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                import pkg.m

                def f():
                    from pkg.m import Y
            """,
            'pkg.m': facade_import + '\nY = 1\n',
            'pkg.lane': """\
                import importlib

                def __getattr__(name):
                    return getattr(importlib.import_module('pkg.lane.intake'), name)
            """,
            'pkg.lane.intake': 'import pkg.a\nenqueue = 1\n',
        })
        assert deferrals == (_deferral(4, ('pkg.m',), CLOSES_CYCLE),)

    def test_a_submodule_of_a_lazy_package_still_resolves(self) -> None:
        deferrals = _classify({
            'pkg': 'def __getattr__(name):\n    raise AttributeError(name)\n',
            'pkg.a': 'import pkg.b\n\ndef f():\n    from pkg import b\n',
            'pkg.b': '',
        })
        assert deferrals == (_deferral(4, ('pkg.b',), ALREADY_LOADED),)


class TestNotReported:
    def test_a_deferral_of_only_stdlib_or_third_party_modules(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': 'import json\n\ndef f():\n    import json\n    from yaml import safe_load\n',
        })
        assert deferrals == ()

    def test_module_level_and_class_body_imports(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': 'import pkg.b\n\nclass C:\n    from pkg.b import X\n',
            'pkg.b': 'X = 1\n',
        })
        assert deferrals == ()

    def test_a_function_local_import_under_type_checking(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                from typing import TYPE_CHECKING
                import pkg.b

                def f():
                    if TYPE_CHECKING:
                        from pkg.b import X
            """,
            'pkg.b': 'X = 1\n',
        })
        assert deferrals == ()


class TestNesting:
    def test_methods_and_nested_functions_report_their_own_lines(self) -> None:
        deferrals = _classify({
            'pkg': '',
            'pkg.a': """\
                import pkg.b

                class C:
                    def m(self):
                        from pkg.b import X

                def outer():
                    def inner():
                        from pkg.b import Y
            """,
            'pkg.b': 'X = Y = 1\n',
        })
        assert deferrals == (
            _deferral(5, ('pkg.b',), ALREADY_LOADED),
            _deferral(9, ('pkg.b',), ALREADY_LOADED),
        )


def _record(relpath: str, source: str = '') -> ParsedFile:
    return ParsedFile(Path('/repo') / relpath, relpath, source, ast.parse(source), None)


def _unparseable(relpath: str) -> ParsedFile:
    return ParsedFile(Path('/repo') / relpath, relpath, 'def (', None, SyntaxError('invalid syntax'))


class TestSourceModules:
    def test_member_src_records_are_named_by_their_import_path(self) -> None:
        modules = scan.source_modules((
            _record('orchestrator/src/orchestrator/__init__.py'),
            _record('orchestrator/src/orchestrator/a.py', 'X = 1\n'),
        ))
        assert [(m.name, m.path, m.is_package) for m in modules] == [
            ('orchestrator', 'orchestrator/src/orchestrator/__init__.py', True),
            ('orchestrator.a', 'orchestrator/src/orchestrator/a.py', False),
        ]

    def test_scripts_records_are_skipped(self) -> None:
        modules = scan.source_modules((
            _record('scripts/tool.py'),
            _unparseable('scripts/broken.py'),
            _record('shared/src/shared/x.py'),
        ))
        assert [m.name for m in modules] == ['shared.x']

    def test_an_unparseable_member_src_record_re_raises_its_syntax_error(self) -> None:
        with pytest.raises(SyntaxError, match='invalid syntax'):
            scan.source_modules((_unparseable('shared/src/shared/broken.py'),))


@pytest.fixture(scope='module')
def live_modules(first_party_tree: tuple[ParsedFile, ...]) -> tuple[scan.SourceModule, ...]:
    return scan.source_modules(first_party_tree)


@pytest.fixture(scope='module')
def live_deferrals(live_modules: tuple[scan.SourceModule, ...]) -> tuple[scan.Deferral, ...]:
    return scan.classify_deferrals(live_modules)


class TestWholeTreeGate:
    def test_no_member_source_defers_an_import_it_already_loads(
        self, live_deferrals: tuple[scan.Deferral, ...]
    ) -> None:
        offenders = [d for d in live_deferrals if d.kind is ALREADY_LOADED]
        assert not offenders, '\n'.join(
            f'{d.path}:{d.line} {d.importer} defers {", ".join(d.targets)}, which it already '
            'loads at import time; import it at module level (or, where a test patches the '
            'source module, through a module binding)'
            for d in offenders
        )

    def test_the_sweep_is_not_vacuous(
        self,
        live_modules: tuple[scan.SourceModule, ...],
        live_deferrals: tuple[scan.Deferral, ...],
    ) -> None:
        assert len(live_modules) > 1000
        kinds = {d.kind for d in live_deferrals}
        assert LAZY in kinds
        assert CLOSES_CYCLE in kinds
