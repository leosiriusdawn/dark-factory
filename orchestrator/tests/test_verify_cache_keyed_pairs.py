"""The keyed pairs of the stage-1 figures: each usable observed pass's window of trees, one tree keyed for a pass's
sampled tests, the per-pass record, and the (pass, commit) pairs still to key (task 13330, PRD A7 leaf R2)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _stage1_figures_fixtures import FixtureRepo, observed_pass_at, plain_pass_at
from _stage1_report_fixtures import PassSpec, observed_test

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache import tree_objects
from orchestrator.verify_cache.definition_graph import GraphBuildError, build_graph
from orchestrator.verify_cache.graph_parts import MemoizedParts, PartStore
from orchestrator.verify_cache.keyed_pairs import (
    GraphSource,
    KeyedPass,
    KeyedTree,
    LoadOwner,
    LoadRecordSummary,
    OwnerKind,
    PassWindow,
    Population,
    RecordAbsent,
    RecordAbsentKind,
    Sample,
    SampleSpec,
    TestKeys,
    TreeRole,
    UnreadableTree,
    key_tree,
    read_record,
    record_path,
    remaining,
    windows,
    write_record,
)
from orchestrator.verify_cache.merge_verified_trees import MergeVerify
from orchestrator.verify_cache.observation_store import ObservationStore, TestRef
from orchestrator.verify_cache.report_key import (
    Access,
    AccessKind,
    KeyObservation,
    ObservedCode,
    reporting_keys,
)
from orchestrator.verify_cache.source_model import RULE_VERSION, FallbackReason, Place

T0 = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
DAY = timedelta(days=1)
HOUR = timedelta(hours=1)
MODULE = 'alpha'
H0 = '0' * 40
H1 = '1' * 40
H2 = '2' * 40
SHA_A = 'a' * 40
SHA_B = 'b' * 40
SHA_C = 'c' * 40
SPEC = SampleSpec(files_per_module=8)
REF_T = TestRef(MODULE, 'tests/test_t.py::test_t')
REF_U = TestRef(MODULE, 'tests/test_t.py::test_u')


def _spec(*, incomplete: bool = False) -> PassSpec:
    return PassSpec(
        observations={MODULE: [observed_test('tests/test_t.py::test_t')]},
        incomplete=frozenset({MODULE}) if incomplete else frozenset(),
    )


def _verify(event_id: int, at: datetime, sha: str | None) -> MergeVerify:
    return MergeVerify(event_id, at, f'task-{event_id}', sha)


def _shape(found: Iterable[PassWindow]) -> list[tuple[str, list[tuple[TreeRole, str | None, int | None]]]]:
    return [
        (
            window.pass_directory.name,
            [(tree.role, tree.commit, None if tree.event is None else tree.event.event_id) for tree in window.trees],
        )
        for window in found
    ]


class TestWindows:
    def test_one_window_per_usable_observed_pass_oldest_first_with_its_trees_in_order(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        first = observed_pass_at(store, _spec(), H0, T0)
        second = observed_pass_at(store, _spec(), H1, T0 + DAY)
        verifies = [
            _verify(1, T0 - HOUR, SHA_C),
            _verify(2, T0 + HOUR, SHA_A),
            _verify(3, T0 + 2 * HOUR, SHA_B),
            _verify(4, T0 + DAY + HOUR, SHA_C),
        ]

        found = windows(store.passes(), verifies)

        assert _shape(found) == [
            (first.name, [
                (TreeRole.HEAD, H0, None),
                (TreeRole.MERGE_VERIFY, SHA_A, 2),
                (TreeRole.MERGE_VERIFY, SHA_B, 3),
                (TreeRole.NEXT_HEAD, H1, None),
            ]),
            (second.name, [(TreeRole.HEAD, H1, None), (TreeRole.MERGE_VERIFY, SHA_C, 4)]),
        ]

    def test_merge_verifies_are_ordered_by_event_id_not_by_time(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        observed_pass_at(store, _spec(), H0, T0)

        (window,) = windows(store.passes(), [_verify(7, T0 + 2 * HOUR, SHA_A), _verify(5, T0 + 3 * HOUR, SHA_B)])

        assert [tree.commit for tree in window.trees] == [H0, SHA_B, SHA_A]

    def test_an_event_at_the_next_passes_start_belongs_to_the_next_window(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        observed_pass_at(store, _spec(), H0, T0)
        observed_pass_at(store, _spec(), H1, T0 + DAY)

        first, second = windows(store.passes(), [_verify(1, T0, SHA_A), _verify(2, T0 + DAY, SHA_B)])

        assert [tree.commit for tree in first.trees] == [H0, SHA_A, H1]
        assert [tree.commit for tree in second.trees] == [H1, SHA_B]

    def test_a_plain_or_unusable_pass_between_two_usable_ones_ends_no_window(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        first = observed_pass_at(store, _spec(), H0, T0)
        plain_pass_at(store, H1, T0 + DAY, [MODULE])
        observed_pass_at(store, _spec(incomplete=True), H1, T0 + 2 * DAY)
        last = observed_pass_at(store, _spec(), H2, T0 + 3 * DAY)
        verifies = [_verify(1, T0 + DAY + HOUR, SHA_A), _verify(2, T0 + 2 * DAY + HOUR, SHA_B)]

        found = windows(store.passes(), verifies)

        assert _shape(found) == [
            (first.name, [
                (TreeRole.HEAD, H0, None),
                (TreeRole.MERGE_VERIFY, SHA_A, 1),
                (TreeRole.MERGE_VERIFY, SHA_B, 2),
                (TreeRole.NEXT_HEAD, H2, None),
            ]),
            (last.name, [(TreeRole.HEAD, H2, None)]),
        ]

    def test_a_merge_verify_without_a_merge_sha_is_a_tree_with_no_commit(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        observed_pass_at(store, _spec(), H0, T0)

        (window,) = windows(store.passes(), [_verify(1, T0 + HOUR, None)])

        assert _shape([window])[0][1] == [(TreeRole.HEAD, H0, None), (TreeRole.MERGE_VERIFY, None, 1)]

    def test_no_usable_observed_pass_gives_no_window(self, tmp_path: Path) -> None:
        store = ObservationStore(tmp_path / 'store')
        plain_pass_at(store, H0, T0, [MODULE])
        observed_pass_at(store, _spec(incomplete=True), H1, T0 + DAY)

        assert windows(store.passes(), [_verify(1, T0 + HOUR, SHA_A)]) == ()


_MODULE_SOURCE = 'def f():\n    return 1\n'
_DYNAMIC_SOURCE = 'def g(x, name):\n    return getattr(x, name)\n'
_TEST_SOURCE = (
    'from pkg.m import f\n'
    'from pkg.dyn import g\n\n\n'
    'def test_t():\n    assert f() == 1\n\n\n'
    'def test_u():\n    assert g(1, "real") == 1\n'
)


@pytest.fixture
def repo(tmp_path: Path) -> FixtureRepo:
    return FixtureRepo.create(tmp_path)


def _seed(repo: FixtureRepo) -> str:
    return repo.commit_on_main(
        {
            'pkg/__init__.py': '',
            'pkg/m.py': _MODULE_SOURCE,
            'pkg/dyn.py': _DYNAMIC_SOURCE,
            'tests/test_t.py': _TEST_SOURCE,
            'data/input.txt': 'one\n',
        },
        'seed',
    )


def _observations() -> dict[TestRef, KeyObservation]:
    read_input = frozenset({Access(AccessKind.READ, 'data/input.txt')})
    return {
        REF_T: KeyObservation(
            test_file='tests/test_t.py',
            executed=frozenset({ObservedCode('tests/test_t.py', 'test_t'), ObservedCode('pkg/m.py', 'f')}),
            accesses=read_input,
        ),
        REF_U: KeyObservation(
            test_file='tests/test_t.py',
            executed=frozenset({ObservedCode('tests/test_t.py', 'test_u'), ObservedCode('pkg/dyn.py', 'g')}),
            accesses=read_input,
            worker_loaded=frozenset({'pkg/dyn.py'}),
        ),
    }


def _source(repo: FixtureRepo, tmp_path: Path) -> GraphSource:
    return GraphSource(GitCli(repo.checkout), MemoizedParts(PartStore(tmp_path / 'parts.db')), T0)


class _CountingReader:
    """An access reader over the repository that counts each read it is asked for."""

    def __init__(self, repo: Path) -> None:
        self._inner = tree_objects.SyncTreeReader(repo)
        self.calls: dict[str, int] = {'keyed_ids': 0, 'directory_entries': 0, 'gitlinks': 0}

    def keyed_ids(self, tree: str, paths: Iterable[str]) -> Mapping[str, str | None]:
        self.calls['keyed_ids'] += 1
        return self._inner.keyed_ids(tree, paths)

    def directory_entries(self, tree: str, paths: Iterable[str]) -> Mapping[str, tuple[tree_objects.DirectoryEntry, ...] | None]:
        self.calls['directory_entries'] += 1
        return self._inner.directory_entries(tree, paths)

    def gitlinks(self, tree: str, paths: Iterable[str]) -> Mapping[str, tree_objects.Gitlink | None]:
        self.calls['gitlinks'] += 1
        return self._inner.gitlinks(tree, paths)


@pytest.mark.medium
class TestKeyTree:
    def test_every_sampled_test_is_keyed_with_its_three_keys_cut_to_16_hex(self, repo: FixtureRepo, tmp_path: Path) -> None:
        head = _seed(repo)
        observations = _observations()

        keyed = key_tree(observations, head, _source(repo, tmp_path), tree_objects.SyncTreeReader(repo.checkout))

        assert isinstance(keyed, KeyedTree)
        graph = build_graph(head, GitCli(repo.checkout), PartStore(tmp_path / 'other.db'), now=T0)
        for ref, observation in observations.items():
            full = reporting_keys(observation, graph, tree_objects.SyncTreeReader(repo.checkout))
            assert keyed.tests[ref] == TestKeys(full.narrow[:16], full.worker[:16], full.imports[:16], full.places)
        assert keyed.tests[REF_T].places == frozenset()
        assert keyed.tests[REF_U].places == frozenset({Place('pkg/dyn.py', 'g', FallbackReason.COMPUTED_GETATTR)})
        assert keyed.unkeyed == {}

    def test_a_change_in_the_closure_moves_the_key_and_one_outside_it_does_not(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        head = _seed(repo)
        moved = repo.commit_on_main({'pkg/m.py': 'def f():\n    return 2\n'}, 'change f')
        source = _source(repo, tmp_path)
        reader = tree_objects.SyncTreeReader(repo.checkout)

        before = key_tree(_observations(), head, source, reader)
        after = key_tree(_observations(), moved, source, reader)

        assert isinstance(before, KeyedTree) and isinstance(after, KeyedTree)
        assert before.tests[REF_T].narrow != after.tests[REF_T].narrow
        assert before.tests[REF_U].narrow == after.tests[REF_U].narrow

    def test_the_tests_of_one_tree_share_one_read_of_its_accesses(self, repo: FixtureRepo, tmp_path: Path) -> None:
        head = _seed(repo)
        reader = _CountingReader(repo.checkout)

        key_tree(_observations(), head, _source(repo, tmp_path), reader)

        assert reader.calls == {'keyed_ids': 1, 'directory_entries': 0, 'gitlinks': 1}

    def test_a_commit_git_cannot_list_is_an_unreadable_tree_with_the_reason(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        _seed(repo)
        missing = 'f' * 40

        found = key_tree(_observations(), missing, _source(repo, tmp_path), tree_objects.SyncTreeReader(repo.checkout))

        assert isinstance(found, UnreadableTree)
        assert missing in found.reason

    def test_a_merge_verify_with_no_merge_sha_is_an_unreadable_tree(self, repo: FixtureRepo, tmp_path: Path) -> None:
        found = key_tree(_observations(), None, _source(repo, tmp_path), tree_objects.SyncTreeReader(repo.checkout))

        assert isinstance(found, UnreadableTree)
        assert 'merge_sha' in found.reason


_PLACE = Place('pkg/dyn.py', 'g', FallbackReason.COMPUTED_GETATTR)
_OTHER_PLACE = Place('pkg/other.py', 'h', FallbackReason.EVAL)


def _record() -> KeyedPass:
    sample = Sample(
        SPEC,
        population={MODULE: Population(tests=40, seconds=80.0)},
        tests={REF_T: 1.5, REF_U: 2.5},
    )
    trees: dict[str, KeyedTree | UnreadableTree] = {
        H0: KeyedTree(
            {
                REF_T: TestKeys('1' * 16, '1' * 16, '1' * 16, frozenset()),
                REF_U: TestKeys('2' * 16, '3' * 16, '4' * 16, frozenset({_PLACE, _OTHER_PLACE})),
            },
            unkeyed={},
        ),
        SHA_A: KeyedTree({REF_U: TestKeys('5' * 16, '6' * 16, '7' * 16, frozenset({_PLACE}))}, unkeyed={REF_T: 'why'}),
        SHA_B: UnreadableTree(f'cannot list tree {SHA_B}'),
    }
    return KeyedPass(sample=sample, trees=trees)


class TestRecord:
    def test_the_record_lives_under_the_main_checkouts_report_data(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'observe-run-2026-12-09T03'

        assert record_path(tmp_path / 'main', pass_dir) == (
            tmp_path / 'main' / 'data' / 'verify_cache' / 'report' / 'keyed' / f'{pass_dir.name}.json'
        )

    def test_a_record_round_trips_with_its_trees_and_summaries(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        record = dataclasses.replace(
            _record(),
            blocked_at_load={REF_T: frozenset({LoadOwner(OwnerKind.MODULE, 'pkg/a.py'), LoadOwner(OwnerKind.PACKAGE, 'yaml')})},
            load_records={MODULE: LoadRecordSummary(compared=3, differing=1, by_field={'accesses': 1}, without_object_id=2, package_loads=4)},
            next_pass_differs={REF_T: ('executed',), REF_U: ()},
            second_run_differs={REF_U: ('accesses', 'executed')},
        )

        write_record(tmp_path / 'main', pass_dir, record)

        assert read_record(tmp_path / 'main', pass_dir, SPEC) == record

    def test_a_record_without_summaries_round_trips_with_none(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        record = _record()

        write_record(tmp_path / 'main', pass_dir, record)
        found = read_record(tmp_path / 'main', pass_dir, SPEC)

        assert found == record
        assert isinstance(found, KeyedPass)
        assert (found.blocked_at_load, found.load_records, found.next_pass_differs, found.second_run_differs) == (
            None, None, None, None,
        )

    def test_places_are_stored_once_in_the_records_place_table(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        write_record(tmp_path / 'main', pass_dir, _record())

        payload = json.loads(record_path(tmp_path / 'main', pass_dir).read_text())

        assert len(payload['places']) == 2
        assert payload['rule_version'] == RULE_VERSION

    def test_a_missing_record_reads_as_absent(self, tmp_path: Path) -> None:
        found = read_record(tmp_path / 'main', tmp_path / 'store' / 'pass-one', SPEC)

        assert isinstance(found, RecordAbsent)
        assert found.kind is RecordAbsentKind.MISSING

    def test_a_record_of_another_rule_version_reads_as_stale(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        write_record(tmp_path / 'main', pass_dir, _record())
        path = record_path(tmp_path / 'main', pass_dir)
        payload = json.loads(path.read_text())
        path.write_text(json.dumps({**payload, 'rule_version': RULE_VERSION - 1}))

        found = read_record(tmp_path / 'main', pass_dir, SPEC)

        assert isinstance(found, RecordAbsent)
        assert found.kind is RecordAbsentKind.STALE

    def test_a_record_of_another_sample_spec_reads_as_stale(self, tmp_path: Path) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        write_record(tmp_path / 'main', pass_dir, _record())

        found = read_record(tmp_path / 'main', pass_dir, SampleSpec(files_per_module=3))

        assert isinstance(found, RecordAbsent)
        assert found.kind is RecordAbsentKind.STALE

    @pytest.mark.parametrize('content', ['not json', '{"format": 1}', '[]'])
    def test_a_malformed_record_reads_as_absent_with_the_reason_naming_the_file(self, tmp_path: Path, content: str) -> None:
        pass_dir = tmp_path / 'store' / 'pass-one'
        path = record_path(tmp_path / 'main', pass_dir)
        path.parent.mkdir(parents=True)
        path.write_text(content)

        found = read_record(tmp_path / 'main', pass_dir, SPEC)

        assert isinstance(found, RecordAbsent)
        assert found.kind is RecordAbsentKind.MALFORMED
        assert str(path) in found.reason


def _keyed_at(*commits: str) -> KeyedPass:
    sample = Sample(SPEC, population={MODULE: Population(tests=1, seconds=1.0)}, tests={REF_T: 1.0})
    return KeyedPass(sample=sample, trees={commit: KeyedTree({}, unkeyed={}) for commit in commits})


class TestRemaining:
    @pytest.fixture
    def two_windows(self, tmp_path: Path) -> tuple[PassWindow, PassWindow]:
        store = ObservationStore(tmp_path / 'store')
        observed_pass_at(store, _spec(), H0, T0)
        observed_pass_at(store, _spec(), H1, T0 + DAY)
        verifies = [
            _verify(1, T0 + HOUR, SHA_A),
            _verify(2, T0 + 2 * HOUR, SHA_A),
            _verify(3, T0 + 3 * HOUR, None),
            _verify(4, T0 + DAY + HOUR, SHA_B),
        ]
        first, second = windows(store.passes(), verifies)
        return first, second

    def test_with_no_record_every_pair_remains_the_newest_head_first_then_oldest_window_first(
        self, two_windows: tuple[PassWindow, PassWindow],
    ) -> None:
        first, second = two_windows

        found = remaining(two_windows, {})

        assert [(pair.window.pass_directory.name, pair.tree.commit) for pair in found.pairs] == [
            (second.pass_directory.name, H1),
            (first.pass_directory.name, H0),
            (first.pass_directory.name, SHA_A),
            (first.pass_directory.name, H1),
            (second.pass_directory.name, SHA_B),
        ]
        assert found.removals == ()

    def test_pairs_a_record_already_holds_are_not_listed(self, two_windows: tuple[PassWindow, PassWindow]) -> None:
        first, second = two_windows

        found = remaining(two_windows, {first.pass_directory.name: _keyed_at(H0, SHA_A)})

        assert [(pair.window.pass_directory.name, pair.tree.commit) for pair in found.pairs] == [
            (second.pass_directory.name, H1),
            (first.pass_directory.name, H1),
            (second.pass_directory.name, SHA_B),
        ]

    def test_an_unreadable_tree_already_stored_is_not_listed_again(self, two_windows: tuple[PassWindow, PassWindow]) -> None:
        first, second = two_windows
        stored = KeyedPass(sample=_keyed_at().sample, trees={H1: UnreadableTree('gone'), SHA_B: UnreadableTree('gone')})

        found = remaining(two_windows, {second.pass_directory.name: stored})

        assert [pair.window for pair in found.pairs] == [first, first, first]

    def test_a_record_of_a_pass_no_longer_in_the_store_is_listed_for_removal(
        self, two_windows: tuple[PassWindow, PassWindow],
    ) -> None:
        found = remaining(two_windows, {'pass-gone': _keyed_at(H0)})

        assert found.removals == ('pass-gone',)


@pytest.mark.medium
class TestLoopThread:
    def test_key_tree_refuses_an_event_loop_thread_rather_than_storing_an_unreadable_tree(
        self, repo: FixtureRepo, tmp_path: Path,
    ) -> None:
        head = _seed(repo)

        async def on_the_loop() -> object:
            return key_tree(_observations(), head, _source(repo, tmp_path), tree_objects.SyncTreeReader(repo.checkout))

        with pytest.raises(GraphBuildError, match='INV-8'):
            asyncio.run(on_the_loop())
