"""The verify cache's whole-code-base definition graph: build, import resolution and the closure rule (task 13307)."""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import git_env_with_ceiling
from _verify_cache_source_fixtures import MemoryTree, dedent_source, git_blob_id

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.definition_graph import (
    ClosureItem,
    DefinitionGraph,
    GraphBuildError,
    ItemKind,
    StartSet,
    Target,
    build_graph,
    closure,
)
from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_cache.source_model import (
    RULE_VERSION,
    FallbackReason,
    ImportBinding,
    Place,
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
        from ..config import Cfg
        from .sibling import S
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
    'shared_mod.py': b'R = 1\n',
    'helpers/shared_mod.py': b'R = 2\n',
    'helpers/helper_mod.py': b'H = 2\n',
    'tests/helper_mod.py': b'H = 1\n',
    'tests/test_x.py': b'from helper_mod import H\n',
    'tests/deep/test_y.py': b'import helper_mod\n',
}


def _import(graph: DefinitionGraph, path: str, name: str) -> ImportBinding:
    model = graph.files[path].model
    (binding,) = [b for statement in model.statements for b in statement.imports if b.name == name]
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
