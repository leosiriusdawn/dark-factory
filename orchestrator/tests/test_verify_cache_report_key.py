"""The verify cache's reporting key, computed for measurement only (task 13311, PRD A7.5)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _verify_cache_git_trees import COMMIT_1, COMMIT_2, write_tree
from _verify_cache_source_fixtures import MemoryTree, dedent_source

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache import tree_objects
from orchestrator.verify_cache.definition_graph import (
    DefinitionGraph,
    GraphBuildError,
    TreeReader,
    build_graph,
    import_reach,
)
from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_cache.report_key import (
    Access,
    AccessKind,
    CachingAccessReader,
    KeyBases,
    KeyObservation,
    ObservedCode,
    ReportingKeys,
    WidestKey,
    import_files,
    reporting_key,
    reporting_keys,
)
from orchestrator.verify_cache.source_model import FallbackReason, Place
from orchestrator.verify_cache.tree_objects import DirectoryEntry, Gitlink, TreeReadError

pytestmark = pytest.mark.medium

_NOW = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
_TEST = 'tests/test_flow.py'

_CORE = dedent_source(
    '''
    K = 1


    def f():
        return K


    def g():
        return (lambda: 2)()


    def h():
        return 3


    class C:
        X = 1
    '''
)

_FILES: dict[str, bytes] = {
    _TEST: dedent_source(
        '''
        from app.core import f


        def test_flow():
            assert f() == 1
        '''
    ),
    'tests/conftest.py': b'import pytest\n',
    'other/conftest.py': b'# a sibling directory\'s conftest\n',
    'app/__init__.py': b'',
    'app/core.py': _CORE,
    'app/data/config.json': b'{}\n',
    'app/data/sub/x.json': b'[]\n',
    'README.md': b'# readme\n',
}


def _base() -> MemoryTree:
    return MemoryTree(_FILES)


def _graph(tree: str, reader: TreeReader, tmp_path: Path) -> DefinitionGraph:
    return build_graph(tree, reader, PartStore(tmp_path / 'parts.db'), now=_NOW)


def _key(
    tree: MemoryTree, observation: KeyObservation, tmp_path: Path, widest: WidestKey | None = None,
) -> str:
    return reporting_key(observation, _graph(tree.tree, tree, tmp_path), tree, widest)


def _observe(
    *,
    executed: Iterable[tuple[str, str]] = ((_TEST, 'test_flow'), ('app/core.py', 'f')),
    ran_at_load: Iterable[tuple[str, str]] = (),
    loads_started: Iterable[str] = (_TEST, 'app/__init__.py', 'app/core.py'),
    reads: Iterable[str] = (),
    listings: Iterable[str] = (),
    worker_loaded: Iterable[str] = (),
) -> KeyObservation:
    return KeyObservation(
        test_file=_TEST,
        executed=frozenset(ObservedCode(path, qualname) for path, qualname in executed),
        ran_at_load=frozenset(ObservedCode(path, qualname) for path, qualname in ran_at_load),
        loads_started=frozenset(loads_started),
        accesses=frozenset(
            {*(Access(AccessKind.READ, path) for path in reads), *(Access(AccessKind.LISTING, path) for path in listings)},
        ),
        worker_loaded=frozenset(worker_loaded),
    )


_BAD_PATHS = ['/abs/x.py', 'a/./b.py', 'a/../b.py', 'a//b.py', 'a/', '.', '..', 'a\nb.py']


class TestKeyObservation:
    @pytest.mark.parametrize('bad', _BAD_PATHS)
    def test_an_access_path_that_is_not_repo_relative_is_refused_naming_the_field_and_value(self, bad):
        with pytest.raises(ValueError, match='accesses') as raised:
            KeyObservation(test_file=_TEST, accesses=frozenset({Access(AccessKind.READ, bad)}))

        assert repr(bad) in str(raised.value)

    @pytest.mark.parametrize('bad', _BAD_PATHS)
    def test_a_code_path_that_is_not_repo_relative_is_refused(self, bad):
        with pytest.raises(ValueError, match='executed') as raised:
            KeyObservation(test_file=_TEST, executed=frozenset({ObservedCode(bad, 'f')}))

        assert repr(bad) in str(raised.value)

    @pytest.mark.parametrize('field', ['loads_started', 'worker_loaded'])
    @pytest.mark.parametrize('bad', [*_BAD_PATHS, ''])
    def test_a_module_path_that_is_not_repo_relative_is_refused(self, field, bad):
        with pytest.raises(ValueError, match=field) as raised:
            KeyObservation(test_file=_TEST, **{field: frozenset({bad})})

        assert repr(bad) in str(raised.value)

    @pytest.mark.parametrize('bad', ['', 'tests/test_flow.txt', 'tests/', '/tests/test_flow.py'])
    def test_a_test_file_that_is_empty_or_not_a_python_file_is_refused(self, bad):
        with pytest.raises(ValueError, match='test_file') as raised:
            KeyObservation(test_file=bad)

        assert repr(bad) in str(raised.value)

    def test_the_empty_path_is_an_access_to_the_top_directory(self):
        observation = KeyObservation(test_file=_TEST, accesses=frozenset({Access(AccessKind.LISTING, '')}))

        assert observation.accesses == {Access(AccessKind.LISTING, '')}


class TestTestFileAndConftests:
    def test_an_edit_to_the_test_file_moves_the_key(self, tmp_path):
        edited = _base().edited({_TEST: _FILES[_TEST] + b'\n# edited\n'})

        assert _key(edited, _observe(), tmp_path) != _key(_base(), _observe(), tmp_path)

    def test_an_edit_to_a_present_ancestor_conftest_moves_the_key(self, tmp_path):
        edited = _base().edited({'tests/conftest.py': b'import pytest  # edited\n'})

        assert _key(edited, _observe(), tmp_path) != _key(_base(), _observe(), tmp_path)

    def test_adding_a_conftest_in_an_ancestor_directory_that_had_none_moves_the_key(self, tmp_path):
        added = _base().edited({'conftest.py': b'# a new root conftest\n'})

        assert _key(added, _observe(), tmp_path) != _key(_base(), _observe(), tmp_path)

    def test_an_edit_to_a_sibling_directorys_conftest_holds_the_key(self, tmp_path):
        edited = _base().edited({'other/conftest.py': b'# edited\n'})

        assert _key(edited, _observe(), tmp_path) == _key(_base(), _observe(), tmp_path)


def _edit_core(old: str, new: str) -> MemoryTree:
    source = _CORE.decode()
    assert old in source
    return _base().edited({'app/core.py': source.replace(old, new).encode()})


class TestExecutedCode:
    def test_a_lambda_keys_its_enclosing_function_by_body(self, tmp_path):
        lambda_tail = _observe(executed=[(_TEST, 'test_flow'), ('app/core.py', 'g.<locals>.<lambda>')])
        enclosing = _observe(executed=[(_TEST, 'test_flow'), ('app/core.py', 'g')])
        edited = _edit_core('return (lambda: 2)()', 'return (lambda: 22)()')

        assert _key(_base(), lambda_tail, tmp_path) == _key(_base(), enclosing, tmp_path)
        assert _key(edited, lambda_tail, tmp_path) != _key(_base(), lambda_tail, tmp_path)

    def test_an_edit_to_an_unexecuted_function_body_holds_a_function_keyed_by_body(self, tmp_path):
        edited = _edit_core('return 3', 'return 33')

        assert _key(edited, _observe(), tmp_path) == _key(_base(), _observe(), tmp_path)

    @pytest.mark.parametrize('qualname', ['C', '<module>', 'gone'])
    def test_a_class_body_the_module_or_an_unknown_qualname_keys_the_file_whole(self, tmp_path, qualname):
        observation = _observe(executed=[(_TEST, 'test_flow'), ('app/core.py', qualname)])
        edited = _edit_core('return 3', 'return 33')

        assert _key(edited, observation, tmp_path) != _key(_base(), observation, tmp_path)

    def test_a_class_scope_that_ran_at_load_adds_nothing(self, tmp_path):
        with_class = _observe(ran_at_load=[('app/core.py', 'C')])

        assert _key(_base(), with_class, tmp_path) == _key(_base(), _observe(), tmp_path)


_LINKED = _base().with_gitlinks({'vendor/lib': COMMIT_1})


class TestData:
    def test_a_read_moves_when_its_content_changes(self, tmp_path):
        observation = _observe(reads=['app/data/config.json'])
        edited = _base().edited({'app/data/config.json': b'{"a": 1}\n'})

        assert _key(edited, observation, tmp_path) != _key(_base(), observation, tmp_path)

    def test_a_read_moves_when_its_file_goes_from_absent_to_present(self, tmp_path):
        observation = _observe(reads=['app/data/new.json'])
        added = _base().edited({'app/data/new.json': b'{}\n'})

        assert _key(added, observation, tmp_path) != _key(_base(), observation, tmp_path)

    def test_a_listing_holds_for_a_file_added_below_it_and_moves_for_one_added_in_it(self, tmp_path):
        observation = _observe(listings=['app/data'])
        deeper = _base().edited({'app/data/sub/c.json': b'{}\n'})
        beside = _base().edited({'app/data/d.json': b'{}\n'})

        assert _key(deeper, observation, tmp_path) == _key(_base(), observation, tmp_path)
        assert _key(beside, observation, tmp_path) != _key(_base(), observation, tmp_path)

    def test_a_listing_of_the_top_directory_holds_for_a_file_added_below_it_and_moves_for_one_added_in_it(
        self, tmp_path,
    ):
        observation = _observe(listings=[''])
        deeper = _base().edited({'app/data/d.json': b'{}\n'})
        beside = _base().edited({'TOP.md': b'# top\n'})

        assert _key(deeper, observation, tmp_path) == _key(_base(), observation, tmp_path)
        assert _key(beside, observation, tmp_path) != _key(_base(), observation, tmp_path)

    @pytest.mark.parametrize('access', [
        {'listings': ['vendor/lib']}, {'reads': ['vendor/lib']}, {'reads': ['vendor/lib/README']},
    ])
    def test_an_access_at_or_below_a_gitlink_moves_with_the_gitlink_and_holds_beside_it(self, tmp_path, access):
        observation = _observe(**access)
        repointed = _LINKED.with_gitlinks({'vendor/lib': COMMIT_2})
        beside = _LINKED.edited({'vendor/notes.txt': b'notes\n'})

        assert _key(repointed, observation, tmp_path) != _key(_LINKED, observation, tmp_path)
        assert _key(beside, observation, tmp_path) == _key(_LINKED, observation, tmp_path)

    def test_a_listing_of_a_path_that_is_a_file_is_keyed_by_its_content(self, tmp_path):
        observation = _observe(listings=['app/data/config.json'])
        edited = _base().edited({'app/data/config.json': b'{"a": 1}\n'})

        assert _key(edited, observation, tmp_path) != _key(_base(), observation, tmp_path)


class TestKeyBoundaries:
    def test_the_tree_id_is_not_in_the_key(self, tmp_path):
        observation = _observe(reads=['app/data/config.json'], listings=['app/data'])
        unrelated = _base().edited({'docs/notes.md': b'# unreached\n'})

        assert unrelated.tree != _base().tree
        assert _key(unrelated, observation, tmp_path) == _key(_base(), observation, tmp_path)

    @pytest.mark.asyncio
    async def test_a_call_on_an_event_loop_thread_is_refused_before_any_read(self, tmp_path):
        tree = _base()
        graph = await asyncio.to_thread(_graph, tree.tree, tree, tmp_path)

        with pytest.raises(GraphBuildError, match='event-loop thread'):
            reporting_key(_observe(reads=['README.md']), graph, _UnreadableTree(_FILES), None)

    def test_a_reader_that_cannot_answer_propagates_its_tree_read_error(self, tmp_path):
        tree = _UnreadableTree(_FILES)

        with pytest.raises(TreeReadError, match='unreadable'):
            reporting_key(_observe(reads=['README.md']), _graph(tree.tree, tree, tmp_path), tree, None)


class _UnreadableTree(MemoryTree):
    def keyed_ids(self, tree: str, paths: Iterable[str]) -> Mapping[str, str | None]:
        raise TreeReadError('unreadable keyed ids')

    def directory_entries(self, tree: str, paths: Iterable[str]) -> Mapping[str, tuple[DirectoryEntry, ...] | None]:
        raise TreeReadError('unreadable listing')

    def gitlinks(self, tree: str, paths: Iterable[str]) -> Mapping[str, Gitlink | None]:
        raise TreeReadError('unreadable gitlinks')


def _repo(tmp_path: Path, files: Mapping[str, bytes]) -> Path:
    return seed_repo(
        tmp_path / 'repo', RepoSeed(files=tuple((path, data.decode()) for path, data in files.items()), message='seed'),
    )


def _git_key(repo: Path, tree: str, observation: KeyObservation, tmp_path: Path) -> str:
    return reporting_key(observation, _graph(tree, GitCli(repo), tmp_path), tree_objects.SyncTreeReader(repo), None)


class TestRowsOverGit:
    def test_row_26_a_listing_holds_for_a_file_added_below_and_moves_for_one_added_in_it(self, tmp_path):
        repo = _repo(tmp_path, {**_FILES, 'pkg/a.txt': b'a\n', 'pkg/sub/b.txt': b'b\n'})
        observation = _observe(listings=['pkg'])
        base = write_tree(repo)
        (repo / 'pkg' / 'sub' / 'c.txt').write_text('c\n')
        deeper = write_tree(repo)
        (repo / 'pkg' / 'd.txt').write_text('d\n')
        beside = write_tree(repo)

        k_base = _git_key(repo, base, observation, tmp_path)
        assert _git_key(repo, deeper, observation, tmp_path) == k_base
        assert _git_key(repo, beside, observation, tmp_path) != k_base

    def test_row_27_a_gitlink_access_moves_with_the_gitlink_and_holds_beside_it(self, tmp_path):
        repo = _repo(tmp_path, _FILES)
        observation = _observe(listings=['vendor/lib'], reads=['vendor/lib/README'])
        base = write_tree(repo, {'vendor/lib': COMMIT_1})
        repointed = write_tree(repo, {'vendor/lib': COMMIT_2})
        (repo / 'vendor').mkdir()
        (repo / 'vendor' / 'notes.txt').write_text('notes\n')
        (repo / 'README.md').write_text('# edited readme\n')
        beside = write_tree(repo, {'vendor/lib': COMMIT_1})

        k_base = _git_key(repo, base, observation, tmp_path)
        assert _git_key(repo, repointed, observation, tmp_path) != k_base
        assert _git_key(repo, beside, observation, tmp_path) == k_base

    def test_row_41_each_trees_key_is_computed_on_that_trees_graph(self, tmp_path):
        files = {
            'tests/test_a.py': b'from a import f\n\n\ndef test_a():\n    assert f()\n',
            'a.py': b'K = 1\n\n\ndef f():\n    return K\n',
            'e.py': b'L = 1\n',
        }
        repo = _repo(tmp_path, files)
        observation = KeyObservation(
            test_file='tests/test_a.py',
            executed=frozenset({ObservedCode('tests/test_a.py', 'test_a'), ObservedCode('a.py', 'f')}),
            loads_started=frozenset({'tests/test_a.py', 'a.py'}),
        )
        tree0 = write_tree(repo)
        (repo / 'a.py').write_text('from e import L\n\nK = L\n\n\ndef f():\n    return K\n')
        tree1 = write_tree(repo)
        (repo / 'e.py').write_text('L = 2\n')
        tree2 = write_tree(repo)
        reader = tree_objects.SyncTreeReader(repo)
        graph1 = _graph(tree1, GitCli(repo), tmp_path)
        graph2 = _graph(tree2, GitCli(repo), tmp_path)

        k0 = _git_key(repo, tree0, observation, tmp_path)
        k1 = reporting_key(observation, graph1, reader, None)
        k2 = reporting_key(observation, graph2, reader, None)

        assert k0 != k1
        assert k1 != k2
        assert (graph1.tree, graph2.tree) == (tree1, tree2)


class TestMemoryTreeParity:
    def test_a_memory_tree_and_a_git_repo_of_the_same_files_give_equal_keys(self, tmp_path):
        files = {**_FILES, 'app/data/sub/deeper/y.json': b'{}\n'}
        memory = MemoryTree(files).with_gitlinks({'vendor/lib': COMMIT_1})
        repo = _repo(tmp_path, files)
        tree = write_tree(repo, {'vendor/lib': COMMIT_1})
        observation = _observe(
            executed=[(_TEST, 'test_flow'), ('app/core.py', 'f'), ('app/core.py', 'g.<locals>.<lambda>')],
            reads=['app/data/config.json', 'app/data/absent.json', 'vendor/lib/README'],
            listings=['', 'app/data', 'vendor', 'vendor/lib', 'README.md', 'nope'],
        )

        memory_key = reporting_key(observation, _graph(memory.tree, memory, tmp_path), memory, None)
        git_key = _git_key(repo, tree, observation, tmp_path)

        assert memory_key == git_key



_WIDEST_TEST = 'tests/test_widest.py'
_SVC = dedent_source(
    '''
    from app.helper import H


    class O:
        x = H


    def run(name):
        return getattr(O, name, 1)
    '''
)
_WIDEST_FILES: dict[str, bytes] = {
    _WIDEST_TEST: dedent_source(
        '''
        from app.svc import run


        def test_widest():
            assert run('x')
        '''
    ),
    'app/__init__.py': b'',
    'app/svc.py': _SVC,
    'app/helper.py': b'H = 1\n',
    'app/other.py': b'O2 = 1\n\n\ndef work():\n    return 1\n',
}


def _widest_tree() -> MemoryTree:
    return MemoryTree(_WIDEST_FILES)


def _widest_observation(*, place: bool = True) -> KeyObservation:
    executed = {ObservedCode(_WIDEST_TEST, 'test_widest')}
    if place:
        executed.add(ObservedCode('app/svc.py', 'run'))
    return KeyObservation(
        test_file=_WIDEST_TEST,
        executed=frozenset(executed),
        loads_started=frozenset({_WIDEST_TEST, 'app/__init__.py', 'app/svc.py'}),
        worker_loaded=frozenset({'app/__init__.py', 'app/svc.py', 'app/other.py'}),
    )


_OTHER_SURFACE_EDIT = {'app/other.py': _WIDEST_FILES['app/other.py'] + b'NEW = 2\n'}
_OTHER_BODY_EDIT = {'app/other.py': b'O2 = 1\n\n\ndef work():\n    return 2\n'}
_HELPER_SURFACE_EDIT = {'app/helper.py': b'H = 1\nH2 = 2\n'}


class TestWidest:
    def test_off_the_widest_key_all_three_forms_are_equal(self, tmp_path):
        observation = _widest_observation(place=False)

        keys = {widest: _key(_widest_tree(), observation, tmp_path, widest) for widest in (None, *WidestKey)}

        assert len(set(keys.values())) == 1

    def test_the_worker_key_moves_for_a_loaded_files_surface_and_holds_for_its_bodies(self, tmp_path):
        observation = _widest_observation()
        base = _key(_widest_tree(), observation, tmp_path, WidestKey.WORKER)

        assert _key(_widest_tree().edited(_OTHER_SURFACE_EDIT), observation, tmp_path, WidestKey.WORKER) != base
        assert _key(_widest_tree().edited(_OTHER_BODY_EDIT), observation, tmp_path, WidestKey.WORKER) == base

    def test_the_imports_key_moves_for_a_reached_files_surface_and_holds_for_an_unreached_one(self, tmp_path):
        observation = _widest_observation()
        base = _key(_widest_tree(), observation, tmp_path, WidestKey.IMPORTS)

        assert _key(_widest_tree().edited(_HELPER_SURFACE_EDIT), observation, tmp_path, WidestKey.IMPORTS) != base
        assert _key(_widest_tree().edited(_OTHER_SURFACE_EDIT), observation, tmp_path, WidestKey.IMPORTS) == base

    @pytest.mark.parametrize('edit', [_HELPER_SURFACE_EDIT, _OTHER_SURFACE_EDIT], ids=['helper', 'other'])
    def test_the_narrow_key_holds_for_either_surface_edit(self, tmp_path, edit):
        observation = _widest_observation()

        assert _key(_widest_tree().edited(edit), observation, tmp_path) == _key(_widest_tree(), observation, tmp_path)

    def test_a_worker_loaded_file_the_tree_no_longer_has_moves_the_worker_key(self, tmp_path):
        observation = _widest_observation()
        removed = _widest_tree().edited({'app/other.py': None})

        assert _key(removed, observation, tmp_path, WidestKey.WORKER) != _key(
            _widest_tree(), observation, tmp_path, WidestKey.WORKER,
        )

    def test_the_contracts_string_spelling_is_accepted(self, tmp_path):
        observation = _widest_observation()
        graph = _graph(_widest_tree().tree, _widest_tree(), tmp_path)

        assert reporting_key(observation, graph, _widest_tree(), 'worker') == reporting_key(
            observation, graph, _widest_tree(), WidestKey.WORKER,
        )

    def test_a_test_whose_place_is_removed_leaves_the_widest_key(self, tmp_path):
        observation = _widest_observation()
        literal = _widest_tree().edited({'app/svc.py': _SVC.replace(b'getattr(O, name, 1)', b"getattr(O, 'x', 1)")})
        with_place = _key(_widest_tree(), observation, tmp_path, WidestKey.WORKER)

        without_place = _key(literal, observation, tmp_path, WidestKey.WORKER)

        assert without_place != with_place
        assert without_place == _key(literal, observation, tmp_path)
        assert with_place != _key(_widest_tree(), observation, tmp_path)


def _three_keys(observation: KeyObservation, graph: DefinitionGraph, tree: MemoryTree) -> tuple[str, str, str]:
    return (
        reporting_key(observation, graph, tree, None),
        reporting_key(observation, graph, tree, WidestKey.WORKER),
        reporting_key(observation, graph, tree, WidestKey.IMPORTS),
    )


class TestReportingKeys:
    def test_the_three_keys_are_reporting_keys_three_forms_and_places_are_the_closures(self, tmp_path):
        tree = _widest_tree()
        graph = _graph(tree.tree, tree, tmp_path)
        observation = _widest_observation()

        keys = reporting_keys(observation, graph, tree)

        assert (keys.narrow, keys.worker, keys.imports) == _three_keys(observation, graph, tree)
        assert len({keys.narrow, keys.worker, keys.imports}) == 3
        assert keys.rule_version == graph.rule_version
        assert keys.places == {Place('app/svc.py', 'run', FallbackReason.COMPUTED_GETATTR)}

    def test_a_test_off_the_widest_key_has_one_key_and_no_places(self, tmp_path):
        tree = _widest_tree()
        graph = _graph(tree.tree, tree, tmp_path)
        observation = _widest_observation(place=False)

        keys = reporting_keys(observation, graph, tree)

        assert keys == ReportingKeys(graph.rule_version, keys.narrow, keys.narrow, keys.narrow, frozenset())
        assert keys.narrow == reporting_key(observation, graph, tree, None)


_OTHER_TEST = 'other/test_other.py'
_BASES_FILES: dict[str, bytes] = {
    **_FILES,
    _OTHER_TEST: dedent_source(
        """
        from app.core import h


        def test_other():
            assert h() == 3
        """
    ),
}


def _bases_observations() -> list[KeyObservation]:
    return [
        _observe(reads=['README.md']),
        _observe(executed=((_TEST, 'test_flow'), ('app/core.py', 'g')), listings=['app/data']),
        KeyObservation(
            test_file=_OTHER_TEST,
            executed=frozenset({ObservedCode(_OTHER_TEST, 'test_other'), ObservedCode('app/core.py', 'h')}),
            loads_started=frozenset({_OTHER_TEST, 'app/__init__.py', 'app/core.py'}),
        ),
        _observe(ran_at_load=(('app/core.py', 'h'),)),
    ]


class TestKeyBases:
    def test_shared_bases_give_the_keys_computed_without_them(self, tmp_path):
        tree = MemoryTree(_BASES_FILES)
        graph = _graph(tree.tree, tree, tmp_path)
        bases = KeyBases(graph)

        shared = [reporting_keys(observation, graph, tree, bases=bases) for observation in _bases_observations()]

        assert shared == [reporting_keys(observation, graph, tree) for observation in _bases_observations()]

    def test_bases_built_on_another_graph_are_refused(self, tmp_path):
        tree = MemoryTree(_BASES_FILES)
        other = _widest_tree()
        bases = KeyBases(_graph(other.tree, other, tmp_path))

        with pytest.raises(ValueError, match=tree.tree):
            reporting_keys(_observe(), _graph(tree.tree, tree, tmp_path), tree, bases=bases)


class TestImportFiles:
    def test_the_test_file_its_present_conftest_slots_and_what_their_imports_reach(self, tmp_path):
        tree = _base()
        graph = _graph(tree.tree, tree, tmp_path)

        assert import_files(_TEST, graph) == {_TEST, 'tests/conftest.py', 'app/__init__.py', 'app/core.py'}
        assert import_files(_TEST, graph) == import_reach(graph, [_TEST, 'tests/conftest.py', 'conftest.py'])


@dataclass(frozen=True)
class _CountingReader(MemoryTree):
    """A memory tree that records every access read it answers: (method, the paths asked)."""

    asked: list[tuple[str, tuple[str, ...]]] = field(default_factory=list, compare=False, hash=False, repr=False)

    def keyed_ids(self, tree: str, paths: Iterable[str]) -> Mapping[str, str | None]:
        wanted = tuple(paths)
        self.asked.append(('keyed_ids', wanted))
        return super().keyed_ids(tree, wanted)

    def directory_entries(self, tree: str, paths: Iterable[str]) -> Mapping[str, tuple[DirectoryEntry, ...] | None]:
        wanted = tuple(paths)
        self.asked.append(('directory_entries', wanted))
        return super().directory_entries(tree, wanted)

    def gitlinks(self, tree: str, paths: Iterable[str]) -> Mapping[str, Gitlink | None]:
        wanted = tuple(paths)
        self.asked.append(('gitlinks', wanted))
        return super().gitlinks(tree, wanted)


_CACHED_OBSERVATIONS = [
    _observe(reads=['README.md', 'app/data/config.json']),
    _observe(listings=['app/data', ''], reads=['app/data/sub/x.json']),
    _observe(listings=['README.md'], reads=['absent.txt']),
]


class TestCachingAccessReader:
    def test_after_a_prefetch_every_key_is_computed_without_asking_the_inner_reader(self, tmp_path):
        inner = _CountingReader(_FILES)
        graph = _graph(inner.tree, inner, tmp_path)
        reader = CachingAccessReader(inner)
        reader.prefetch(inner.tree, [access for observation in _CACHED_OBSERVATIONS for access in observation.accesses])
        asked_by_prefetch = len(inner.asked)
        inner.asked.clear()

        keys = [reporting_keys(observation, graph, reader) for observation in _CACHED_OBSERVATIONS]

        assert inner.asked == []
        assert asked_by_prefetch == 3
        assert keys == [reporting_keys(observation, graph, _base()) for observation in _CACHED_OBSERVATIONS]

    def test_a_path_never_prefetched_is_read_through_once(self, tmp_path):
        inner = _CountingReader(_FILES)
        reader = CachingAccessReader(inner)

        first = reader.keyed_ids(inner.tree, ['README.md'])
        second = reader.keyed_ids(inner.tree, ['README.md'])

        assert first == second == _base().keyed_ids(inner.tree, ['README.md'])
        assert inner.asked == [('keyed_ids', ('README.md',))]

    def test_what_one_tree_holds_is_never_answered_for_another(self, tmp_path):
        inner = _CountingReader(_FILES)
        edited = _CountingReader({**_FILES, 'README.md': b'# changed\n'})
        reader = CachingAccessReader(inner)
        reader.keyed_ids(inner.tree, ['README.md'])

        with pytest.raises(TreeReadError, match=edited.tree):
            reader.keyed_ids(edited.tree, ['README.md'])

    def test_a_tree_read_error_of_the_inner_reader_propagates(self, tmp_path):
        tree = _UnreadableTree(_FILES)
        reader = CachingAccessReader(tree)

        with pytest.raises(TreeReadError, match='unreadable'):
            reader.prefetch(tree.tree, _CACHED_OBSERVATIONS[0].accesses)
        with pytest.raises(TreeReadError, match='unreadable'):
            reporting_keys(_CACHED_OBSERVATIONS[0], _graph(tree.tree, tree, tmp_path), reader)
