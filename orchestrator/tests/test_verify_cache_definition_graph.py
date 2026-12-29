"""The verify cache's whole-code-base definition graph: build, import resolution and the closure rule (task 13307)."""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import git_env_with_ceiling
from _verify_cache_source_fixtures import MemoryTree, dedent_source, git_blob_id

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.definition_graph import (
    Closure,
    ClosureItem,
    DefinitionGraph,
    GraphBuildError,
    ItemKind,
    StartSet,
    Target,
    build_graph,
    closure,
    closure_base,
    extend,
    files_loaded_by,
    import_reach,
    runtime_imports,
)
from orchestrator.verify_cache.graph_parts import PART_RETENTION, PartCache, PartStore
from orchestrator.verify_cache.source_model import (
    RULE_VERSION,
    FallbackReason,
    ImportBinding,
    Place,
    SourceModel,
    model,
)

_NOW = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)

_PYPROJECT = dedent_source(
    '''
    [project]
    name = "fixture"

    [tool.pyright]
    extraPaths = ["pkg/src", "helpers"]
    '''
)


def _store(tmp_path: Path) -> PartStore:
    return PartStore(tmp_path / 'parts.db')


def _build(tree: MemoryTree, store: PartStore) -> DefinitionGraph:
    return build_graph(tree.tree, tree, store, now=_NOW)


_BASE_FILES: dict[str, bytes] = {
    'pyproject.toml': _PYPROJECT,
    'README.md': b'# readme\n',
    'pkg/src/svc/__init__.py': b'',
    'pkg/src/svc/config.py': dedent_source(
        '''
        def load(name):
            return getattr(CONFIG, name)
        '''
    ),
    'helpers/util.py': b'X = globals()\n',
    'broken.py': b'def f(:\n',
}


class _NoListing(MemoryTree):
    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        return None


class _NoBlobs(MemoryTree):
    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        return None


class _DropsBlob(MemoryTree):
    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        found = dict(super().blobs(ids) or {})
        found.pop(git_blob_id(self.files['helpers/util.py']), None)
        return found


class TestBuild:
    def test_every_python_file_and_nothing_else(self, tmp_path: Path) -> None:
        tree = MemoryTree(_BASE_FILES)
        graph = _build(tree, _store(tmp_path))
        assert set(graph.files) == {'pkg/src/svc/__init__.py', 'pkg/src/svc/config.py', 'helpers/util.py', 'broken.py'}
        for path, graph_file in graph.files.items():
            assert graph_file.path == path
            assert graph_file.oid == git_blob_id(tree.files[path])
        assert graph.files['broken.py'].model.syntax_error
        assert graph.files['helpers/util.py'].model.syntax_error is None
        assert graph.rule_version == RULE_VERSION
        assert graph.tree == tree.tree

    def test_import_roots_come_from_the_pyright_extra_paths_in_order(self, tmp_path: Path) -> None:
        assert _build(MemoryTree(_BASE_FILES), _store(tmp_path)).import_roots == ('pkg/src', 'helpers')

    @pytest.mark.parametrize(
        'pyproject',
        [None, b'[project]\nname = "x"\n', b'[tool.pyright]\ninclude = ["a"]\n'],
        ids=['no-pyproject', 'no-tool-table', 'no-extra-paths'],
    )
    def test_no_declared_roots_means_none(self, tmp_path: Path, pyproject: bytes | None) -> None:
        tree = MemoryTree(_BASE_FILES).edited({'pyproject.toml': pyproject})
        assert _build(tree, _store(tmp_path)).import_roots == ()

    def test_a_fresh_store_reads_every_python_blob(self, tmp_path: Path) -> None:
        tree = MemoryTree(_BASE_FILES)
        _build(tree, _store(tmp_path))
        wanted = {git_blob_id(data) for path, data in _BASE_FILES.items() if path.endswith('.py')}
        assert set(tree.requested) == wanted | {git_blob_id(_PYPROJECT)}

    def test_a_rebuild_reads_only_the_pyproject(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        tree = MemoryTree(_BASE_FILES)
        first = _build(tree, store)
        tree.requested.clear()
        second = _build(tree, store)
        assert tree.requested == [git_blob_id(_PYPROJECT)]
        assert second == first

    def test_a_build_after_one_edit_reads_that_blob_only(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        _build(MemoryTree(_BASE_FILES), store)
        edited_source = b'X = locals()\n'
        edited = MemoryTree(_BASE_FILES).edited({'helpers/util.py': edited_source})
        graph = _build(edited, store)
        assert set(edited.requested) == {git_blob_id(edited_source), git_blob_id(_PYPROJECT)}
        assert graph.files['helpers/util.py'].oid == git_blob_id(edited_source)

    def test_a_build_prunes_other_generations_and_stale_parts(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        other_generation = PartStore(store.db_path, rule_version=RULE_VERSION + 1)
        stale_source = b'STALE = 1\n'
        stale_oid = git_blob_id(stale_source)
        other_generation.save({stale_oid: model(stale_source)}, _NOW)
        store.save({stale_oid: model(stale_source)}, _NOW - PART_RETENTION - timedelta(days=1))
        _build(MemoryTree(_BASE_FILES), store)
        assert other_generation.load([stale_oid], _NOW) == {}
        assert store.load([stale_oid], _NOW) == {}

    def test_no_listing_raises_naming_the_tree(self, tmp_path: Path) -> None:
        tree = _NoListing(_BASE_FILES)
        with pytest.raises(GraphBuildError, match=tree.tree):
            _build(tree, _store(tmp_path))

    def test_no_blobs_raises_naming_the_tree(self, tmp_path: Path) -> None:
        tree = _NoBlobs(_BASE_FILES)
        with pytest.raises(GraphBuildError, match=tree.tree):
            _build(tree, _store(tmp_path))

    def test_an_omitted_blob_raises_naming_its_path(self, tmp_path: Path) -> None:
        with pytest.raises(GraphBuildError, match='helpers/util.py'):
            _build(_DropsBlob(_BASE_FILES), _store(tmp_path))

    def test_building_on_an_event_loop_thread_is_refused(self, tmp_path: Path) -> None:
        tree = MemoryTree(_BASE_FILES)

        async def on_loop() -> DefinitionGraph:
            return _build(tree, _store(tmp_path))

        with pytest.raises(GraphBuildError, match='INV-8'):
            asyncio.run(on_loop())

    def test_building_through_to_thread_is_allowed(self, tmp_path: Path) -> None:
        tree = MemoryTree(_BASE_FILES)

        async def off_loop() -> DefinitionGraph:
            return await asyncio.to_thread(_build, tree, _store(tmp_path))

        assert set(asyncio.run(off_loop()).files) == set(_build(tree, _store(tmp_path)).files)

    def test_fallback_places_are_every_files_places_sorted(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_BASE_FILES), _store(tmp_path))
        assert graph.fallback_places() == (
            Place('helpers/util.py', '<module>', FallbackReason.GLOBALS),
            Place('pkg/src/svc/config.py', 'load', FallbackReason.COMPUTED_GETATTR),
        )


@pytest.mark.medium
class TestBuildOverGit:
    def test_a_real_tree_gives_the_files_ls_tree_lists(self, tmp_path: Path) -> None:
        files = tuple((path, data.decode()) for path, data in _BASE_FILES.items())
        repo = seed_repo(tmp_path / 'repo', RepoSeed(files=files, message='seed'))
        env = git_env_with_ceiling(repo)
        head = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=repo, env=env, check=True, capture_output=True, text=True)
        listing = subprocess.run(
            ['git', 'ls-tree', '-r', head.stdout.strip()], cwd=repo, env=env, check=True, capture_output=True, text=True
        )
        expected = {
            line.split('\t')[1]: line.split()[2] for line in listing.stdout.splitlines() if line.endswith('.py')
        }
        graph = build_graph(head.stdout.strip(), GitCli(repo), _store(tmp_path), now=_NOW)
        assert {path: graph_file.oid for path, graph_file in graph.files.items()} == expected
        assert graph.import_roots == ('pkg/src', 'helpers')


_RESOLUTION_FILES: dict[str, bytes] = {
    'pyproject.toml': _PYPROJECT,
    'pkg/src/svc/__init__.py': b'',
    'pkg/src/svc/config.py': b'class Cfg:\n    attr = 1\n',
    'pkg/src/svc/sub/__init__.py': b'thing = 1\n',
    'pkg/src/svc/sub/sibling.py': b'S = 1\n',
    'pkg/src/svc/sub/deep.py': dedent_source(
        '''
        from .. import config
        from . import thing
        from . import sibling as sib_module
        from .. config import Cfg
        from . sibling import S
        '''
    ),
    'pkg/src/nsp/inner.py': b'K = 1\n',
    'pkg/src/app/main.py': dedent_source(
        '''
        from svc.config import Cfg
        import svc
        import svc.config as c
        from svc import config
        import nsp
        import helper_mod
        import shared_mod
        import os
        from json import dumps
        '''
    ),
    'pkg/src/app/dotted.py': b'import svc.config\n',
    'pkg/src/qs/__init__.py': b'from .landings import landings\nfrom . import helpers\n',
    'pkg/src/qs/landings.py': b'def landings():\n    return 1\n',
    'pkg/src/qs/helpers.py': b'H = 1\n',
    'pkg/src/app/shadowed.py': b'from qs import landings\nimport qs\n',
    'shared_mod.py': b'R = 1\n',
    'helpers/shared_mod.py': b'R = 2\n',
    'helpers/helper_mod.py': b'H = 2\n',
    'tests/helper_mod.py': b'H = 1\n',
    'tests/test_x.py': b'from helper_mod import H\n',
    'tests/deep/test_y.py': b'import helper_mod\n',
}


def _import(graph: DefinitionGraph, path: str, name: str) -> ImportBinding:
    source = graph.files[path].model
    (binding,) = [b for statement in source.statements for b in statement.imports if b.name == name]
    return binding


class TestResolution:
    @pytest.fixture
    def graph(self, tmp_path: Path) -> DefinitionGraph:
        return _build(MemoryTree(_RESOLUTION_FILES), _store(tmp_path))

    def _resolve(self, graph: DefinitionGraph, path: str, name: str, rest: tuple[str, ...] = ()) -> Target | None:
        return graph.resolve(path, _import(graph, path, name), rest)

    def test_an_absolute_import_under_a_root_resolves_under_the_roots(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', 'Cfg') == Target('pkg/src/svc/config.py', 'Cfg')

    def test_a_package_resolves_to_its_init(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', 'svc') == Target('pkg/src/svc/__init__.py', None)

    def test_the_repository_root_comes_before_the_declared_roots(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', 'shared_mod') == Target('shared_mod.py', None)

    def test_a_file_under_a_root_does_not_search_its_own_directories(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', 'helper_mod') == Target('helpers/helper_mod.py', None)

    def test_a_file_under_no_root_tries_its_own_directory_first(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'tests/test_x.py', 'H') == Target('tests/helper_mod.py', 'H')

    def test_a_file_under_no_root_tries_its_ancestors_nearest_first(self, graph: DefinitionGraph) -> None:
        assert self._resolve(graph, 'tests/deep/test_y.py', 'helper_mod') == Target('tests/helper_mod.py', None)

    @pytest.mark.parametrize(
        ('name', 'target'),
        [
            ('config', Target('pkg/src/svc/config.py', None)),
            ('thing', Target('pkg/src/svc/sub/__init__.py', 'thing')),
            ('sib_module', Target('pkg/src/svc/sub/sibling.py', None)),
            ('Cfg', Target('pkg/src/svc/config.py', 'Cfg')),
            ('S', Target('pkg/src/svc/sub/sibling.py', 'S')),
        ],
    )
    def test_relative_imports(self, graph: DefinitionGraph, name: str, target: Target) -> None:
        assert self._resolve(graph, 'pkg/src/svc/sub/deep.py', name) == target

    @pytest.mark.parametrize(
        ('name', 'rest', 'target'),
        [
            ('svc', ('config', 'Cfg', 'attr'), Target('pkg/src/svc/config.py', 'Cfg')),
            ('svc', ('config',), Target('pkg/src/svc/config.py', None)),
            ('c', (), Target('pkg/src/svc/config.py', None)),
            ('c', ('Cfg',), Target('pkg/src/svc/config.py', 'Cfg')),
            ('config', ('Cfg',), Target('pkg/src/svc/config.py', 'Cfg')),
            ('Cfg', ('attr',), Target('pkg/src/svc/config.py', 'Cfg')),
            ('nsp', ('inner', 'K'), Target('pkg/src/nsp/inner.py', 'K')),
        ],
    )
    def test_attribute_chains_walk_submodules(
        self, graph: DefinitionGraph, name: str, rest: tuple[str, ...], target: Target
    ) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', name, rest) == target

    @pytest.mark.defect('review:13307:5a4f6f58b77b')
    @pytest.mark.parametrize(
        ('rest', 'target'),
        [
            ((), Target('pkg/src/svc/__init__.py', None)),
            (('config', 'Cfg'), Target('pkg/src/svc/config.py', 'Cfg')),
        ],
    )
    def test_an_unaliased_dotted_import_binds_its_first_package(
        self, graph: DefinitionGraph, rest: tuple[str, ...], target: Target
    ) -> None:
        assert self._resolve(graph, 'pkg/src/app/dotted.py', 'svc', rest) == target

    def test_a_from_import_reads_a_name_the_package_binds_before_its_same_named_submodule(
        self, graph: DefinitionGraph
    ) -> None:
        assert self._resolve(graph, 'pkg/src/app/shadowed.py', 'landings') == Target('pkg/src/qs/__init__.py', 'landings')

    def test_an_attribute_chain_reads_a_name_the_package_binds_before_its_same_named_submodule(
        self, graph: DefinitionGraph
    ) -> None:
        resolved = self._resolve(graph, 'pkg/src/app/shadowed.py', 'qs', ('landings',))
        assert resolved == Target('pkg/src/qs/__init__.py', 'landings')

    def test_a_packages_own_from_import_of_its_submodule_resolves_to_the_submodule(
        self, graph: DefinitionGraph
    ) -> None:
        assert self._resolve(graph, 'pkg/src/qs/__init__.py', 'helpers') == Target('pkg/src/qs/helpers.py', None)
        assert self._resolve(graph, 'pkg/src/qs/__init__.py', 'landings') == Target('pkg/src/qs/landings.py', 'landings')

    @pytest.mark.parametrize('name', ['os', 'dumps'])
    def test_a_module_outside_the_tree_resolves_to_none(self, graph: DefinitionGraph, name: str) -> None:
        assert self._resolve(graph, 'pkg/src/app/main.py', name, ('path',)) is None


_ROW_40_FILES: dict[str, bytes] = {
    'a.py': dedent_source(
        '''
        from b import g
        K = 1

        def f():
            return K, g
        '''
    ),
    'b.py': dedent_source(
        '''
        from c import T

        def g(t: T) -> int:
            return t.m(1)
        '''
    ),
    'c.py': dedent_source(
        '''
        class T:
            x: int = 0

            def m(self, y: int) -> int:
                return y + self.x
        '''
    ),
}

_ROW_40_START = StartSet(executed={'a.py': frozenset({'f'})})


def _shape(items: Iterable[ClosureItem]) -> set[tuple[ItemKind, str, str]]:
    return {(item.kind, item.path, item.name) for item in items}


class TestClosureRow40:
    """Boundary row 40: the key holds for body edits off the executed path and moves for interface edits."""

    def _items(self, store: PartStore, changes: Mapping[str, bytes | None] | None = None) -> frozenset[ClosureItem]:
        tree = MemoryTree(_ROW_40_FILES).edited(changes or {})
        return closure(_build(tree, store), _ROW_40_START).items

    def _edit(self, path: str, old: str, new: str) -> dict[str, bytes | None]:
        source = _ROW_40_FILES[path].decode()
        assert old in source
        return {path: source.replace(old, new).encode()}

    def test_the_base_closure(self, tmp_path: Path) -> None:
        result = closure(_build(MemoryTree(_ROW_40_FILES), _store(tmp_path)), _ROW_40_START)
        assert result.rule_version == RULE_VERSION
        assert _shape(result.items) == {
            (ItemKind.FUNCTION_BODY, 'a.py', 'f'),
            (ItemKind.DEFINITION, 'a.py', 'f'),
            (ItemKind.DEFINITION, 'a.py', 'K'),
            (ItemKind.DEFINITION, 'a.py', 'g'),
            (ItemKind.DEFINITION, 'b.py', 'g'),
            (ItemKind.DEFINITION, 'b.py', 'T'),
            (ItemKind.DEFINITION, 'c.py', 'T'),
        }

    @pytest.mark.parametrize(
        ('path', 'old', 'new'),
        [('b.py', 'return t.m(1)', 'return t.m(2)'), ('c.py', 'return y + self.x', 'return y - self.x')],
        ids=['g-body', 'T.m-body'],
    )
    def test_the_key_holds_for_a_body_edit_off_the_executed_path(
        self, tmp_path: Path, path: str, old: str, new: str
    ) -> None:
        store = _store(tmp_path)
        assert self._items(store, self._edit(path, old, new)) == self._items(store)

    @pytest.mark.parametrize(
        ('path', 'old', 'new', 'moved'),
        [
            ('a.py', 'K = 1', 'K = 2', 'K'),
            ('b.py', 'def g(t: T) -> int:', 'def g(t: T, u: int = 0) -> int:', 'g'),
            ('c.py', 'x: int = 0', 'x: int = 1', 'T'),
            ('c.py', 'def m(self, y: int) -> int:', 'def m(self, y: str) -> int:', 'T'),
        ],
        ids=['K', 'g-signature', 'T-field', 'T.m-signature'],
    )
    def test_the_key_moves_only_in_the_edited_definition(
        self, tmp_path: Path, path: str, old: str, new: str, moved: str
    ) -> None:
        store = _store(tmp_path)
        before = self._items(store)
        after = self._items(store, self._edit(path, old, new))
        assert _shape(before ^ after) == {(ItemKind.DEFINITION, path, moved)}
        assert len(before ^ after) == 2


_WHOLE_FILES: dict[str, bytes] = {
    'tests/test_mod.py': dedent_source(
        '''
        import pkg.alpha
        from pkg.beta import B
        from typing import TYPE_CHECKING

        if TYPE_CHECKING:
            from pkg.typed import Typed

        try:
            from pkg.gamma import G
        except ImportError:
            G = None


        def test_it():
            from pkg.local import L
            return pkg.alpha.A, B, G, L
        '''
    ),
    'tests/conftest.py': b'from pkg.fixtures import fx\n',
    'pkg/__init__.py': b'',
    'pkg/alpha.py': b'A = 1\n',
    'pkg/beta.py': b'B = 1\n',
    'pkg/typed.py': b'Typed = 1\n',
    'pkg/gamma.py': b'G = 1\n',
    'pkg/local.py': b'L = 1\n',
    'pkg/fixtures.py': b'fx = 1\n',
    'pkg/mod.py': b'V = 1\n',
    'pkg/other.py': b'W = 1\n',
    'uses_missing.py': b'from pkg.beta import missing\n\ndef f():\n    return missing\n',
    'lazy.py': b'def __getattr__(name):\n    raise AttributeError(name)\n',
    'uses_lazy.py': b'from lazy import thing\n\ndef f():\n    return thing\n',
    'half_lazy.py': b'X = 1\n\ndef __getattr__(name):\n    raise AttributeError(name)\n',
    'uses_half_lazy.py': b'from half_lazy import X\n\ndef f():\n    return X\n',
    'registers.py': b'import pkg.mod as m\n\ndef f():\n    register(m)\n',
    'imports_unused.py': b'import pkg.other\n',
    'inspects.py': b'import pkg.mod\n\ndef f():\n    return inspect_members(pkg)\n',
    'selfref.py': b'import selfref as me\n\ndef f():\n    return me\n',
    'broken.py': b'def f(:\n',
    'uses_broken.py': b'from broken import X\n\ndef f():\n    return X\n',
    'star_src.py': b'S = 1\n',
    'stars.py': b'from star_src import *\n\ndef f():\n    return 1\n',
    'pkg/side.py': b'REG.append(1)\n',
    'shares_root.py': b'import pkg.alpha\nimport pkg.side\n\ndef test_it():\n    return pkg.alpha.A\n',
    'shares_root_local.py': b'def f():\n    import pkg.alpha\n    import pkg.side\n    return pkg.alpha.A\n',
    'shadow/__init__.py': b'from .landings import landings\n',
    'shadow/landings.py': b'def landings():\n    return 1\n',
    'uses_shadow.py': b'from shadow import landings\n\ndef f():\n    return landings()\n',
}


def _whole_closure(tmp_path: Path, start: StartSet) -> Closure:
    result = closure(_build(MemoryTree(_WHOLE_FILES), _store(tmp_path)), start)
    whole = {item.path for item in result.items if item.kind is ItemKind.WHOLE_FILE}
    leftover = {item for item in result.items if item.path in whole and item.kind is not ItemKind.WHOLE_FILE}
    assert leftover == set(), 'per-name items survive inside a file keyed whole'
    return result


def _whole_paths(result: Closure) -> set[str]:
    return {item.path for item in result.items if item.kind is ItemKind.WHOLE_FILE}


_GETATTR = FallbackReason.MODULE_GETATTR


class TestClosureWholeFiles:
    def test_start_files_are_keyed_whole_and_follow_their_runtime_imports(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(whole=frozenset({'tests/test_mod.py', 'tests/conftest.py'})))
        whole_items = {item for item in result.items if item.kind is ItemKind.WHOLE_FILE}
        assert whole_items == {
            ClosureItem(ItemKind.WHOLE_FILE, path, '', git_blob_id(_WHOLE_FILES[path]))
            for path in ('tests/test_mod.py', 'tests/conftest.py')
        }
        definitions = {(item.path, item.name) for item in result.items if item.kind is ItemKind.DEFINITION}
        assert {('pkg/alpha.py', 'A'), ('pkg/beta.py', 'B'), ('pkg/gamma.py', 'G'), ('pkg/fixtures.py', 'fx')} <= definitions
        paths = {item.path for item in result.items}
        assert 'pkg/typed.py' not in paths
        assert 'pkg/local.py' not in paths

    def test_a_function_local_import_is_followed_from_an_executed_function(self, tmp_path: Path) -> None:
        start = StartSet(executed={'tests/test_mod.py': frozenset({'test_it'})}, whole=frozenset({'tests/test_mod.py'}))
        result = _whole_closure(tmp_path, start)
        assert (ItemKind.DEFINITION, 'pkg/local.py', 'L') in _shape(result.items)

    def test_a_target_that_does_not_bind_the_name_is_keyed_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'uses_missing.py': frozenset({'f'})}))
        assert 'pkg/beta.py' in _whole_paths(result)

    def test_a_target_with_a_module_getattr_is_keyed_whole_and_its_place_recorded(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'uses_lazy.py': frozenset({'f'})}))
        assert 'lazy.py' in _whole_paths(result)
        assert Place('lazy.py', '__getattr__', _GETATTR) in result.places

    def test_an_entered_file_with_a_module_getattr_records_its_place(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'uses_half_lazy.py': frozenset({'f'})}))
        assert (ItemKind.DEFINITION, 'half_lazy.py', 'X') in _shape(result.items)
        assert 'half_lazy.py' not in _whole_paths(result)
        assert Place('half_lazy.py', '__getattr__', _GETATTR) in result.places

    def test_a_module_used_as_an_object_is_keyed_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'registers.py': frozenset({'f'})}))
        assert 'pkg/mod.py' in _whole_paths(result)

    def test_an_aliased_dotted_import_used_as_an_object_keys_only_the_aliased_module(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'registers.py': frozenset({'f'})}))
        assert 'pkg/mod.py' in _whole_paths(result)
        assert 'pkg/__init__.py' not in _whole_paths(result)

    @pytest.mark.defect('review:13307:5a4f6f58b77b')
    def test_an_unaliased_dotted_import_used_bare_keys_the_package_and_the_module_whole(
        self, tmp_path: Path
    ) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'inspects.py': frozenset({'f'})}))
        assert {'pkg/__init__.py', 'pkg/mod.py'} <= _whole_paths(result)

    @pytest.mark.defect('review:13307:5a4f6f58b77b')
    def test_an_edit_to_the_package_a_bare_dotted_import_binds_moves_the_key(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        start = StartSet(executed={'inspects.py': frozenset({'f'})})
        edited_init = b'def register(x, y):\n    return x, y\n\nADDED = 1\n'
        tree = MemoryTree(_WHOLE_FILES)
        before = closure(_build(tree, store), start)
        after = closure(_build(tree.edited({'pkg/__init__.py': edited_init}), store), start)
        assert before.items != after.items
        assert ClosureItem(ItemKind.WHOLE_FILE, 'pkg/__init__.py', '', git_blob_id(edited_init)) in after.items

    @pytest.mark.defect('review:13307:5a4f6f58b77b')
    def test_an_unused_import_of_a_whole_file_keys_the_module_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(whole=frozenset({'imports_unused.py'})))
        assert 'pkg/other.py' in _whole_paths(result)
        assert 'pkg/__init__.py' in _whole_paths(result)

    def test_a_dotted_import_sharing_its_root_name_with_a_used_import_keys_its_module_whole(
        self, tmp_path: Path
    ) -> None:
        result = _whole_closure(tmp_path, StartSet(whole=frozenset({'shares_root.py'})))
        assert 'pkg/side.py' in _whole_paths(result)

    def test_an_edit_to_a_module_loaded_by_a_root_sharing_dotted_import_moves_the_key(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        start = StartSet(whole=frozenset({'shares_root.py'}))
        tree = MemoryTree(_WHOLE_FILES)
        before = closure(_build(tree, store), start)
        after = closure(_build(tree.edited({'pkg/side.py': b'REG.append(2)\n'}), store), start)
        assert before.items != after.items

    def test_a_function_local_dotted_import_sharing_its_root_name_keys_its_module_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'shares_root_local.py': frozenset({'f'})}))
        assert 'pkg/side.py' in _whole_paths(result)
        assert (ItemKind.DEFINITION, 'pkg/alpha.py', 'A') in _shape(result.items)

    def test_a_from_import_of_a_name_the_package_rebinds_keys_the_rebinding(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        start = StartSet(executed={'uses_shadow.py': frozenset({'f'})})
        tree = MemoryTree(_WHOLE_FILES)
        before = closure(_build(tree, store), start)
        assert {
            (ItemKind.DEFINITION, 'shadow/__init__.py', 'landings'),
            (ItemKind.DEFINITION, 'shadow/landings.py', 'landings'),
        } <= _shape(before.items)
        rebound = b'from .landings import landings\nlandings = wrap(landings)\n'
        after = closure(_build(tree.edited({'shadow/__init__.py': rebound}), store), start)
        assert _shape(before.items ^ after.items) == {(ItemKind.DEFINITION, 'shadow/__init__.py', 'landings')}

    def test_a_reference_to_the_file_itself_keys_nothing_extra(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'selfref.py': frozenset({'f'})}))
        assert _whole_paths(result) == set()

    def test_an_unparsed_target_is_keyed_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'uses_broken.py': frozenset({'f'})}))
        assert 'broken.py' in _whole_paths(result)

    def test_a_star_import_target_of_an_entered_file_is_keyed_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'stars.py': frozenset({'f'})}))
        assert 'star_src.py' in _whole_paths(result)

    def test_a_start_path_the_graph_lacks_is_an_absent_file(self, tmp_path: Path) -> None:
        start = StartSet(executed={'gone.py': frozenset({'f'})}, whole=frozenset({'also_gone.py'}))
        result = _whole_closure(tmp_path, start)
        assert {item for item in result.items if item.kind is ItemKind.ABSENT_FILE} == {
            ClosureItem(ItemKind.ABSENT_FILE, 'also_gone.py', '', ''),
            ClosureItem(ItemKind.ABSENT_FILE, 'gone.py', '', ''),
        }

    def test_an_executed_qualname_the_file_lacks_keys_the_file_whole(self, tmp_path: Path) -> None:
        result = _whole_closure(tmp_path, StartSet(executed={'pkg/beta.py': frozenset({'renamed'})}))
        assert _whole_paths(result) == {'pkg/beta.py'}


_LOAD_FILES: dict[str, bytes] = {
    'models.py': dedent_source(
        '''
        from dataclasses import dataclass
        import helper_lib
        from typing import TYPE_CHECKING

        if TYPE_CHECKING:
            from typed_only import TT

        NAMES = globals()


        @dataclass
        class C:
            x: int = 0

            def __post_init__(self):
                import post_dep
                for name in post_dep.FIELDS:
                    getattr(self, name)
                return check(self.x)

            def other(self):
                return globals()


        def check(v):
            return v


        def unrelated():
            return eval('1')


        class Plain:
            Y = vars()


        helper_lib.setup()
        '''
    ),
    'post_dep.py': b'FIELDS = ()\n',
    'helper_lib.py': b'def setup():\n    pass\n',
    'typed_only.py': b'TT = 1\n',
    'user.py': b'from models import C\n\ndef f():\n    return C\n',
    'lonely.py': b'def g():\n    return 1\n',
    'y.py': b'Y = 1\nZ = 2\n',
    'x1.py': b'from y import Y\nimport y as a_mod\n\ndef f():\n    return Y, a_mod\n',
    'x2.py': b'from y import Y\nimport y as B_mod\n\ndef f():\n    return Y, B_mod\n',
    'registers_models.py': b'import models\n\ndef f():\n    register(models)\n',
}

_POST_INIT = StartSet(ran_at_load={'models.py': frozenset({'C.__post_init__'})})


def _load_closure(tmp_path: Path, start: StartSet) -> Closure:
    return closure(_build(MemoryTree(_LOAD_FILES), _store(tmp_path)), start)


class TestClosureLoadTimeAndPlaces:
    def test_a_load_time_function_is_keyed_by_body_when_its_name_is_reached(self, tmp_path: Path) -> None:
        start = StartSet(executed={'user.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load)
        shape = _shape(_load_closure(tmp_path, start).items)
        assert (ItemKind.FUNCTION_BODY, 'models.py', 'C.__post_init__') in shape
        assert (ItemKind.DEFINITION, 'models.py', 'check') in shape
        assert (ItemKind.DEFINITION, 'post_dep.py', 'FIELDS') in shape
        assert (ItemKind.FUNCTION_BODY, 'models.py', 'C.other') not in shape

    def test_a_load_time_function_of_a_file_keyed_whole_follows_its_local_imports(self, tmp_path: Path) -> None:
        start = StartSet(executed={'registers_models.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load)
        result = _load_closure(tmp_path, start)
        assert 'models.py' in {item.path for item in result.items if item.kind is ItemKind.WHOLE_FILE}
        assert (ItemKind.DEFINITION, 'post_dep.py', 'FIELDS') in _shape(result.items)
        assert Place('models.py', 'C.__post_init__', FallbackReason.COMPUTED_GETATTR) in result.places

    @pytest.mark.parametrize(
        'start',
        [
            StartSet(executed={'models.py': frozenset({'Plain'})}),
            StartSet(executed={'models.py': frozenset({'<module>'})}),
            StartSet(executed={'models.py': frozenset({'unrelated.<locals>.<lambda>'})}),
            StartSet(loads_started=frozenset({'models.py'}), ran_at_load={'models.py': frozenset({'C'})}),
        ],
        ids=['executed-class-body', 'executed-module', 'executed-lambda', 'class-body-ran-at-load'],
    )
    def test_a_start_qualname_naming_a_scope_other_than_a_function_is_refused(
        self, tmp_path: Path, start: StartSet
    ) -> None:
        with pytest.raises(GraphBuildError, match='models.py'):
            _load_closure(tmp_path, start)

    def test_a_load_time_function_is_absent_when_nothing_reaches_its_name(self, tmp_path: Path) -> None:
        start = StartSet(executed={'lonely.py': frozenset({'g'})}, ran_at_load=_POST_INIT.ran_at_load)
        assert {item.path for item in _load_closure(tmp_path, start).items} == {'lonely.py'}

    def test_a_module_whose_loading_started_reaches_every_top_level_name(self, tmp_path: Path) -> None:
        result = _load_closure(tmp_path, StartSet(loads_started=frozenset({'models.py'})))
        shape = _shape(result.items)
        names = {'dataclass', 'helper_lib', 'TYPE_CHECKING', 'TT', 'NAMES', 'C', 'check', 'unrelated', 'Plain'}
        assert {(ItemKind.DEFINITION, 'models.py', name) for name in names} <= shape
        assert (ItemKind.SIDE_STATEMENTS, 'models.py', '') in shape
        assert (ItemKind.DEFINITION, 'helper_lib.py', 'setup') in shape
        assert all(item.path != 'typed_only.py' for item in result.items)

    def test_places_of_a_loads_started_module_are_its_module_and_class_bodies(self, tmp_path: Path) -> None:
        result = _load_closure(tmp_path, StartSet(loads_started=frozenset({'models.py'})))
        assert result.places == {
            Place('models.py', '<module>', FallbackReason.GLOBALS),
            Place('models.py', 'Plain', FallbackReason.VARS),
        }

    def test_places_are_those_of_functions_keyed_by_body(self, tmp_path: Path) -> None:
        start = StartSet(executed={'user.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load)
        assert _load_closure(tmp_path, start).places == {
            Place('models.py', 'C.__post_init__', FallbackReason.COMPUTED_GETATTR),
        }

    def test_the_start_sets_insertion_order_does_not_matter(self, tmp_path: Path) -> None:
        forward = StartSet(executed={'user.py': frozenset({'f'}), 'lonely.py': frozenset({'g'})})
        backward = StartSet(executed={'lonely.py': frozenset({'g'}), 'user.py': frozenset({'f'})})
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))
        assert closure(graph, forward) == closure(graph, backward)

    def test_reaching_a_file_by_name_before_or_after_keying_it_whole_agrees(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))
        first = closure(graph, StartSet(executed={'x1.py': frozenset({'f'})})).items
        second = closure(graph, StartSet(executed={'x2.py': frozenset({'f'})})).items
        y_items = {item for item in first if item.path == 'y.py'}
        assert y_items == {item for item in second if item.path == 'y.py'}
        assert {item.kind for item in y_items} == {ItemKind.WHOLE_FILE}

    def test_the_closure_is_refused_on_an_event_loop_thread(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))

        async def on_loop() -> Closure:
            return closure(graph, StartSet())

        with pytest.raises(GraphBuildError, match='INV-8'):
            asyncio.run(on_loop())


_SURFACE_SOURCE = """\
\"\"\"Module doc.\"\"\"
import os

X = 1


def deco(fn):
    return fn


def f(a):
    "f doc"
    return a + 1


@deco
def g():
    return 2


class C:
    Y = 2

    def m(self):
        return 'method body'


print('side')
"""


def _surface(tmp_path: Path, source: str) -> str:
    return _build(MemoryTree({'m.py': source.encode()}), _store(tmp_path)).files['m.py'].import_surface


def _surface_edit(old: str, new: str) -> str:
    assert old in _SURFACE_SOURCE
    return _SURFACE_SOURCE.replace(old, new)


class TestImportSurface:
    @pytest.mark.parametrize('old,new', [
        ('return a + 1', 'return a + 2'),
        ("return 'method body'", "return 'another method body'"),
    ], ids=['function-body', 'method-body'])
    def test_a_body_edit_holds_the_surface(self, tmp_path: Path, old: str, new: str) -> None:
        assert _surface(tmp_path, _surface_edit(old, new)) == _surface(tmp_path, _SURFACE_SOURCE)

    @pytest.mark.parametrize('old,new', [
        ('def f(a):', 'def f(a, b=0):'),
        ('@deco\n', ''),
        ('"f doc"', '"f docs"'),
        ('    Y = 2', '    Y = 3'),
        ('X = 1', 'X = 2'),
        ('import os', 'import sys'),
        ("print('side')", "print('other')"),
    ], ids=['signature', 'decorator', 'docstring', 'class-assignment', 'top-assignment', 'import', 'side'])
    def test_a_surface_edit_moves_the_surface(self, tmp_path: Path, old: str, new: str) -> None:
        assert _surface(tmp_path, _surface_edit(old, new)) != _surface(tmp_path, _SURFACE_SOURCE)

    def test_a_file_that_does_not_parse_has_its_blob_oid_as_surface(self, tmp_path: Path) -> None:
        assert _surface(tmp_path, 'def f(:\n') == git_blob_id(b'def f(:\n')


_REACH_FILES: dict[str, bytes] = {
    'pyproject.toml': b'[tool.pyright]\nextraPaths = ["src"]\n',
    'a/__init__.py': b'',
    'a/b/__init__.py': b'NAME = 1\n',
    'a/b/c.py': b'',
    'a/b/x.py': b'',
    'p/__init__.py': b'',
    'p/y.py': b'',
    'p/rel.py': b'from . import y\n',
    'src/lib/__init__.py': b'',
    'src/lib/mod.py': b'',
    'dotted.py': b'import a.b.c\n',
    'from_sub.py': b'from a.b import x\n',
    'from_name.py': b'from a.b import NAME\n',
    'star.py': b'from a.b.c import *\n',
    'guarded.py': b'from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    import a.b.c\n',
    'local.py': b'def f():\n    import a.b.c\n',
    'outside.py': b'import json\nimport requests\n',
    'rooted.py': b'import lib.mod\n',
    'cyc1.py': b'import cyc2\n',
    'cyc2.py': b'import cyc1\n',
    'chain.py': b'import dotted\n',
}


def _reach(tmp_path: Path, *roots: str) -> frozenset[str]:
    return import_reach(_build(MemoryTree(_REACH_FILES), _store(tmp_path)), roots)


class TestImportReach:
    def test_a_dotted_import_reaches_each_package_and_the_module(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'dotted.py') == {'dotted.py', 'a/__init__.py', 'a/b/__init__.py', 'a/b/c.py'}

    def test_a_from_import_of_a_submodule_reaches_it(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'from_sub.py') == {'from_sub.py', 'a/__init__.py', 'a/b/__init__.py', 'a/b/x.py'}

    def test_a_from_import_of_a_name_reaches_only_the_packages(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'from_name.py') == {'from_name.py', 'a/__init__.py', 'a/b/__init__.py'}

    def test_a_relative_import_reaches_its_package_and_submodule(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'p/rel.py') == {'p/rel.py', 'p/__init__.py', 'p/y.py'}

    def test_a_star_import_reaches_its_module(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'star.py') == {'star.py', 'a/__init__.py', 'a/b/__init__.py', 'a/b/c.py'}

    @pytest.mark.parametrize('root', ['guarded.py', 'local.py', 'outside.py'])
    def test_a_type_checking_a_function_local_or_an_outside_import_is_not_followed(
        self, tmp_path: Path, root: str,
    ) -> None:
        assert _reach(tmp_path, root) == {root}

    def test_a_root_not_in_the_graph_is_not_in_the_result(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'nope.py', 'outside.py') == {'outside.py'}

    def test_a_cycle_terminates(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'cyc1.py') == {'cyc1.py', 'cyc2.py'}

    def test_reach_is_transitive(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'chain.py') == {'chain.py', 'dotted.py', 'a/__init__.py', 'a/b/__init__.py', 'a/b/c.py'}

    def test_an_import_under_a_declared_root_resolves_as_module_file_does(self, tmp_path: Path) -> None:
        assert _reach(tmp_path, 'rooted.py') == {'rooted.py', 'src/lib/__init__.py', 'src/lib/mod.py'}


class TestFilesLoadedBy:
    """The public half of import resolution: the files a given list of imports in one file loads."""

    @pytest.mark.parametrize('root', ['dotted.py', 'from_sub.py', 'from_name.py', 'p/rel.py', 'star.py', 'rooted.py'])
    def test_top_level_imports_load_what_import_reach_follows(self, tmp_path: Path, root: str) -> None:
        graph = _build(MemoryTree(_REACH_FILES), _store(tmp_path))

        loaded = frozenset(files_loaded_by(graph, root, runtime_imports(graph.files[root].model)))

        assert loaded == import_reach(graph, [root]) - {root}

    def test_a_function_local_binding_loads_what_the_same_top_level_import_would(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_REACH_FILES), _store(tmp_path))
        local = [binding for binding, _rest in graph.files['local.py'].model.functions['f'].local_imports]

        assert frozenset(files_loaded_by(graph, 'local.py', local)) == {'a/__init__.py', 'a/b/__init__.py', 'a/b/c.py'}

    def test_an_import_outside_the_tree_loads_nothing(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_REACH_FILES), _store(tmp_path))

        assert tuple(files_loaded_by(graph, 'outside.py', runtime_imports(graph.files['outside.py'].model))) == ()


def _union(*starts: StartSet) -> StartSet:
    executed: dict[str, set[str]] = {}
    for start in starts:
        for path, qualnames in start.executed.items():
            executed.setdefault(path, set()).update(qualnames)
    return StartSet(
        executed={path: frozenset(names) for path, names in executed.items()},
        whole=frozenset().union(*(start.whole for start in starts)),
        loads_started=frozenset().union(*(start.loads_started for start in starts)),
        ran_at_load=starts[0].ran_at_load,
    )


def _extended(graph: DefinitionGraph, first: StartSet, *more: StartSet) -> Closure:
    base = closure_base(graph, first)
    for start in more:
        base = extend(graph, base, start)
    return base.closure()


class TestClosureBases:
    """A walk from a finished base with more start tasks reaches the closure of the union, so a base can be shared."""

    @pytest.mark.parametrize(
        'splits',
        [
            (
                StartSet(whole=frozenset({'tests/conftest.py'})),
                StartSet(whole=frozenset({'tests/test_mod.py'})),
                StartSet(executed={'tests/test_mod.py': frozenset({'test_it'})}),
            ),
            (
                StartSet(executed={'shares_root.py': frozenset({'test_it'})}),
                StartSet(whole=frozenset({'shares_root.py'})),
            ),
            (
                StartSet(executed={'uses_lazy.py': frozenset({'f'}), 'uses_shadow.py': frozenset({'f'})}),
                StartSet(whole=frozenset({'uses_lazy.py', 'missing.py'})),
            ),
        ],
        ids=['conftest-then-file-then-functions', 'function-then-its-file-whole', 'functions-then-whole-and-absent'],
    )
    def test_a_base_extended_equals_the_closure_of_the_union(
        self, tmp_path: Path, splits: tuple[StartSet, ...],
    ) -> None:
        graph = _build(MemoryTree(_WHOLE_FILES), _store(tmp_path))
        extended = _extended(graph, *splits)
        assert extended == closure(graph, _union(*splits))
        whole = _whole_paths(extended)
        assert not {item for item in extended.items if item.path in whole and item.kind is not ItemKind.WHOLE_FILE}

    def test_loads_started_in_an_extension_equals_the_union(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))
        first = StartSet(executed={'user.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load)
        more = StartSet(loads_started=frozenset({'models.py'}), ran_at_load=_POST_INIT.ran_at_load)
        assert _extended(graph, first, more) == closure(graph, _union(first, more))

    def test_a_base_alone_is_the_closure_of_its_start(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))
        start = StartSet(executed={'user.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load)
        assert closure_base(graph, start).closure() == closure(graph, start)

    def test_extending_with_another_ran_at_load_is_refused(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_LOAD_FILES), _store(tmp_path))
        base = closure_base(graph, StartSet(executed={'user.py': frozenset({'f'})}, ran_at_load=_POST_INIT.ran_at_load))
        with pytest.raises(ValueError, match=r'ran_at_load.*C\.__post_init__'):
            extend(graph, base, StartSet(executed={'lonely.py': frozenset({'g'})}))

    def test_extending_a_base_on_another_graph_is_refused(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        one = _build(MemoryTree(_LOAD_FILES), store)
        other = _build(MemoryTree(_WHOLE_FILES), store)
        base = closure_base(one, StartSet(executed={'user.py': frozenset({'f'})}))
        with pytest.raises(ValueError, match=f'{one.tree}.*{other.tree}'):
            extend(other, base, StartSet(executed={'uses_lazy.py': frozenset({'f'})}))


class TestImportReachIsStable:
    def test_a_second_call_on_one_graph_gives_the_same_set(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_REACH_FILES), _store(tmp_path))
        first = import_reach(graph, ['chain.py', 'p/rel.py'])
        assert import_reach(graph, ['chain.py', 'p/rel.py']) == first
        assert first == {'chain.py', 'dotted.py', 'a/__init__.py', 'a/b/__init__.py', 'a/b/c.py', 'p/rel.py', 'p/__init__.py', 'p/y.py'}

    def test_overlapping_roots_reach_the_union_of_their_reaches(self, tmp_path: Path) -> None:
        graph = _build(MemoryTree(_REACH_FILES), _store(tmp_path))
        dotted = import_reach(graph, ['dotted.py'])
        chain = import_reach(graph, ['chain.py'])
        assert import_reach(graph, ['dotted.py', 'chain.py', 'star.py']) == dotted | chain | import_reach(graph, ['star.py'])


class _CountingParts:
    """A part cache that is not a PartStore: it counts each call and keeps parts in memory."""

    def __init__(self) -> None:
        self.parts: dict[str, SourceModel] = {}
        self.calls: list[str] = []

    def load(self, oids: Sequence[str], now: datetime) -> dict[str, SourceModel]:
        self.calls.append('load')
        return {oid: self.parts[oid] for oid in oids if oid in self.parts}

    def save(self, models: Mapping[str, SourceModel], now: datetime) -> None:
        self.calls.append('save')
        self.parts.update(models)

    def prune(self, now: datetime) -> int:
        self.calls.append('prune')
        return 0


class TestPartCacheSeam:
    def test_build_graph_takes_any_part_cache(self, tmp_path: Path) -> None:
        parts = _CountingParts()
        cache: PartCache = parts
        tree = MemoryTree(_REACH_FILES)
        graph = build_graph(tree.tree, tree, cache, now=_NOW)
        assert graph == _build(tree, _store(tmp_path))
        assert parts.calls == ['load', 'save', 'prune']
        tree.requested.clear()
        assert build_graph(tree.tree, tree, cache, now=_NOW) == graph
        assert tree.requested == [git_blob_id(_REACH_FILES['pyproject.toml'])]
