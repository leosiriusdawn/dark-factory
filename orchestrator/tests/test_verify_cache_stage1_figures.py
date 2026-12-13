"""The stage-1 report's key figures (task 13330, PRD A7 leaf R2).

Part 1: the bounded incremental keying run. Each run keys at most a budget of (usable observed pass, commit)
pairs, newest pass's head first, stores them in the pass's record, and leaves the rest for the next run.
"""

from __future__ import annotations

import gc
import json
import shutil
import weakref
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _scene_git import git
from _stage1_figures_fixtures import (
    FixtureRepo,
    MergeVerifyRow,
    observed_pass_at,
    plain_pass_at,
    write_merge_verifies,
)
from _stage1_report_fixtures import PassSpec, observed_load, observed_test, path_access
from df_access_classes import Row
from df_observation_file import FunctionId, ModuleOwner, ObservationFile, Record

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.keyed_pairs import (
    KeyedPass,
    LoadOwner,
    OwnerKind,
    RecordAbsent,
    SampleSpec,
    UnreadableTree,
    keyed_directory,
    read_record,
    record_path,
)
from orchestrator.verify_cache.landing_places import landings_path
from orchestrator.verify_cache.merge_verified_trees import EventsUnreadable, MergeVerifies, NoEvents
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    StoredPass,
    TestRef,
)
from orchestrator.verify_cache.source_model import RULE_VERSION
from orchestrator.verify_cache.stage1 import keying_run
from orchestrator.verify_cache.stage1.keying_run import (
    KeyingLimits,
    KeyingProgress,
    KeyingRun,
    NothingToKey,
    advance,
)
from orchestrator.verify_cache.stage1.passes import NoProducer, ReadPasses, read_store
from orchestrator.verify_cache.stage1_figures import FigureInputs, measure_figures

T0 = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
DAY = timedelta(days=1)
HOUR = timedelta(hours=1)
NOW = T0 + 3 * DAY
MODULE = 'alpha'
FILES_PER_MODULE = 8
SPEC = SampleSpec(FILES_PER_MODULE)
NODE_T = 'tests/test_t.py::test_t'
REF_T = TestRef(MODULE, NODE_T)
TEST_T = FunctionId('tests/test_t.py', 'test_t', 4)
F = FunctionId('pkg/m.py', 'f', 1)
G = FunctionId('pkg/m.py', 'g', 4)
M_OWNER = ModuleOwner('pkg/m.py', 'oid-m')
NOT_IN_REPO = 'f' * 40

_SEED = {
    'pkg/__init__.py': '',
    'pkg/m.py': 'def f():\n    return 1\n\n\ndef g():\n    return 2\n',
    'tests/test_t.py': 'from pkg.m import f\n\n\ndef test_t():\n    assert f() == 1\n',
}


def _limits(pairs: int = 100, landings: int = 50) -> KeyingLimits:
    return KeyingLimits(pairs_per_run=pairs, landings_per_run=landings, files_per_module=FILES_PER_MODULE)


def _spec(*functions: FunctionId, loads: Sequence[Record] = (), incomplete: bool = False) -> PassSpec:
    return PassSpec(
        observations={MODULE: [*loads, observed_test(NODE_T, seconds=2.0, functions=functions)]},
        incomplete=frozenset({MODULE}) if incomplete else frozenset(),
    )


@dataclass(frozen=True)
class Scene:
    """A fixture repository, an observation store beside it, and the runs.db the merge verifies are read from."""

    repo: FixtureRepo
    store: ObservationStore
    runs_db: Path
    main_ref: str

    @classmethod
    def create(cls, tmp_path: Path) -> Scene:
        (tmp_path / 'git').mkdir()
        repo = FixtureRepo.create(tmp_path / 'git')
        main_ref = git(repo.checkout, 'symbolic-ref', '--short', 'HEAD')
        return cls(repo, ObservationStore(tmp_path / 'store'), tmp_path / 'runs.db', main_ref)

    def commit(self, name: str) -> str:
        return self.repo.commit_on_main({f'docs/{name}.txt': f'{name}\n'}, name)

    def advance(self, limits: KeyingLimits) -> KeyingRun:
        return advance(
            self.store.passes(), self.runs_db, self.repo.lane, self.repo.checkout, GitCli(self.repo.checkout), limits,
            now=NOW, main_ref=self.main_ref,
        )

    def progress(self, limits: KeyingLimits) -> KeyingProgress:
        found = self.advance(limits)
        assert isinstance(found, KeyingProgress), found
        return found

    def record(self, run_dir: Path) -> KeyedPass:
        found = read_record(self.repo.checkout, run_dir, SPEC)
        assert isinstance(found, KeyedPass), found
        return found

    def keyed(self) -> set[tuple[str, str]]:
        """Every (pass directory, commit) the records hold."""
        held = set()
        for stored in self.store.passes():
            found = read_record(self.repo.checkout, stored.directory, SPEC)
            if isinstance(found, KeyedPass):
                held.update((stored.directory.name, commit) for commit in found.trees)
        return held

    def stamps(self) -> dict[Path, int]:
        """The modification time of every record the runs wrote."""
        paths = [*keyed_directory(self.repo.checkout).glob('*.json'), landings_path(self.repo.checkout)]
        return {path: path.stat().st_mtime_ns for path in paths if path.exists()}


@dataclass(frozen=True)
class TwoPasses:
    """P1 observed at H0, merge verifies of A and B in its window, P2 observed at H1 and a merge verify of C after it."""

    scene: Scene
    p1: Path
    p2: Path
    h0: str
    a: str
    b: str
    h1: str
    c: str


def _two_passes(tmp_path: Path, *, extra_verifies: Sequence[MergeVerifyRow] = ()) -> TwoPasses:
    scene = Scene.create(tmp_path)
    h0 = scene.repo.commit_on_main(_SEED, 'seed')
    a, b, h1, c = (scene.commit(name) for name in ('a', 'b', 'h1', 'c'))
    p1 = observed_pass_at(scene.store, _spec(TEST_T, F), h0, T0)
    p2 = observed_pass_at(scene.store, _spec(TEST_T, F, G, loads=[_defect_load()]), h1, T0 + DAY)
    write_merge_verifies(scene.runs_db, [
        MergeVerifyRow(T0 + HOUR, a), MergeVerifyRow(T0 + 2 * HOUR, b), *extra_verifies,
        MergeVerifyRow(T0 + DAY + HOUR, c),
    ])
    return TwoPasses(scene, p1, p2, h0, a, b, h1, c)


def _defect_load() -> Record:
    return observed_load(M_OWNER, accesses=(path_access('/home/someone', Row.UNLISTED_OUTSIDE_PATH, M_OWNER),))


@pytest.mark.medium
class TestBoundedRuns:
    def test_a_run_keys_at_most_its_budget_and_reports_what_remains(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        progress = two.scene.progress(_limits(pairs=2))

        assert (progress.pairs_keyed, progress.pairs_remaining) == (2, 4)
        assert len(two.scene.keyed()) == 2

    def test_each_run_keys_only_pairs_the_runs_before_it_did_not(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        seen: set[tuple[str, str]] = set()
        added: list[set[tuple[str, str]]] = []
        for _ in range(3):
            two.scene.progress(_limits(pairs=2))
            now_held = two.scene.keyed()
            added.append(now_held - seen)
            seen = now_held

        assert [len(batch) for batch in added] == [2, 2, 2]
        assert seen == {
            (two.p1.name, two.h0), (two.p1.name, two.a), (two.p1.name, two.b), (two.p1.name, two.h1),
            (two.p2.name, two.h1), (two.p2.name, two.c),
        }

    def test_once_none_remain_a_run_keys_none_and_rewrites_no_record(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        for _ in range(3):
            two.scene.progress(_limits(pairs=2))
        before = two.scene.stamps()

        last = two.scene.progress(_limits(pairs=2))

        assert (last.pairs_keyed, last.pairs_remaining) == (0, 0)
        assert (last.landings_computed, last.landings_remaining) == (0, 0)
        assert two.scene.stamps() == before
        assert record_path(two.scene.repo.checkout, two.p1) in before

    def test_landings_from_the_oldest_head_to_main_are_computed_within_their_budget(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        first = two.scene.progress(_limits(pairs=1, landings=3))
        second = two.scene.progress(_limits(pairs=1, landings=3))

        assert (first.landings_computed, first.landings_remaining) == (3, 1)
        assert (second.landings_computed, second.landings_remaining) == (1, 0)

    def test_the_merge_verifies_read_are_reported(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        progress = two.scene.progress(_limits(pairs=1))

        assert isinstance(progress.events, MergeVerifies)
        assert [verify.merge_sha for verify in progress.events.verifies] == [two.a, two.b, two.c]


@pytest.mark.medium
class TestRecordsKept:
    def test_a_record_of_an_older_rule_version_is_keyed_again_in_full_and_a_current_one_is_not(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path)
        two.scene.progress(_limits())
        old = record_path(two.scene.repo.checkout, two.p1)
        payload = json.loads(old.read_text())
        payload['rule_version'] = RULE_VERSION - 1
        old.write_text(json.dumps(payload))
        current = record_path(two.scene.repo.checkout, two.p2)
        current_stamp = current.stat().st_mtime_ns

        progress = two.scene.progress(_limits())

        assert progress.pairs_keyed == 4
        assert set(two.scene.record(two.p1).trees) == {two.h0, two.a, two.b, two.h1}
        assert current.stat().st_mtime_ns == current_stamp

    def test_a_malformed_record_is_rebuilt_and_reported(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.progress(_limits())
        broken = record_path(two.scene.repo.checkout, two.p2)
        broken.write_text('{not json')

        progress = two.scene.progress(_limits())

        assert progress.pairs_keyed == 2
        assert any(str(broken) in reason for reason in progress.rebuilt)
        assert set(two.scene.record(two.p2).trees) == {two.h1, two.c}

    def test_a_merge_verify_of_a_commit_not_in_the_repository_is_stored_unreadable_and_counted_once(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path, extra_verifies=[MergeVerifyRow(T0 + 3 * HOUR, NOT_IN_REPO)])

        first = two.scene.progress(_limits())
        again = two.scene.progress(_limits())

        assert first.pairs_keyed == 7
        assert isinstance(two.scene.record(two.p1).trees[NOT_IN_REPO], UnreadableTree)
        assert (again.pairs_keyed, again.pairs_remaining) == (0, 0)

    def test_the_record_of_a_pass_the_store_no_longer_holds_is_deleted(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.progress(_limits())
        shutil.rmtree(two.p1)

        two.scene.progress(_limits())

        assert not record_path(two.scene.repo.checkout, two.p1).exists()
        assert record_path(two.scene.repo.checkout, two.p2).exists()


@pytest.mark.medium
class TestWhatAKeyedPassHolds:
    def test_the_newest_passes_head_is_keyed_first_with_its_load_summaries(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        two.scene.progress(_limits(pairs=1))

        assert two.scene.keyed() == {(two.p2.name, two.h1)}
        record = two.scene.record(two.p2)
        assert record.blocked_at_load == {REF_T: frozenset({LoadOwner(OwnerKind.MODULE, 'pkg/m.py')})}
        assert record.load_records is not None
        assert isinstance(read_record(two.scene.repo.checkout, two.p1, SPEC), RecordAbsent)

    def test_the_sample_carries_the_spec_the_population_and_each_sampled_test_s_seconds(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        two.scene.progress(_limits(pairs=1))

        sample = two.scene.record(two.p2).sample
        assert sample.spec == SPEC
        assert sample.tests == {REF_T: 2.0}
        assert (sample.population[MODULE].tests, sample.population[MODULE].seconds) == (1, 2.0)

    def test_keying_the_next_passes_head_stores_what_differs_between_the_two_observations(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path)

        two.scene.progress(_limits())

        assert two.scene.record(two.p1).next_pass_differs == {REF_T: ('executed', 'worker_loaded')}
        assert two.scene.record(two.p2).next_pass_differs is None

    def test_a_pass_with_a_second_run_stores_what_differs_from_it_at_one_unit_of_the_budget(
        self, tmp_path: Path,
    ) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        p1 = observed_pass_at(
            scene.store, _spec(TEST_T, F), h0, T0,
            second={MODULE: [observed_test(NODE_T, seconds=2.0, functions=[TEST_T])]},
        )
        write_merge_verifies(scene.runs_db, [])

        first = scene.progress(_limits(pairs=1))
        assert (first.pairs_keyed, first.pairs_remaining) == (1, 1)
        assert scene.record(p1).second_run_differs is None

        second = scene.progress(_limits(pairs=1))
        assert (second.pairs_keyed, second.pairs_remaining) == (1, 0)
        assert scene.record(p1).second_run_differs == {REF_T: ('executed',)}


@pytest.mark.medium
class TestMissingInputs:
    def test_a_store_with_no_observed_pass_keys_nothing(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        write_merge_verifies(scene.runs_db, [])

        assert scene.advance(_limits()) == NothingToKey()
        assert not keyed_directory(scene.repo.checkout).exists()

    def test_a_store_whose_only_observed_pass_is_unusable_keys_nothing(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        observed_pass_at(scene.store, _spec(TEST_T, F, incomplete=True), h0, T0)

        assert scene.advance(_limits()) == NothingToKey()
        assert not keyed_directory(scene.repo.checkout).exists()

    def test_a_store_of_plain_passes_only_keys_nothing(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        plain_pass_at(scene.store, h0, T0, [MODULE])

        assert scene.advance(_limits()) == NothingToKey()
        assert not keyed_directory(scene.repo.checkout).exists()

    def test_without_a_runs_db_the_events_have_no_producer_and_the_heads_are_still_keyed(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path)
        two.scene.runs_db.unlink()

        progress = two.scene.progress(_limits())

        assert progress.events == NoEvents(two.scene.runs_db)
        assert two.scene.keyed() == {(two.p1.name, two.h0), (two.p1.name, two.h1), (two.p2.name, two.h1)}

    def test_an_unreadable_runs_db_is_reported_and_the_heads_are_still_keyed(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.runs_db.write_bytes(b'this is not a database' * 100)

        progress = two.scene.progress(_limits())

        assert isinstance(progress.events, EventsUnreadable)
        assert two.scene.keyed() == {(two.p1.name, two.h0), (two.p1.name, two.h1), (two.p2.name, two.h1)}


@pytest.mark.medium
def test_one_module_is_resident_at_a_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    scene = Scene.create(tmp_path)
    h0 = scene.repo.commit_on_main(_SEED, 'seed')
    observed_pass_at(scene.store, PassSpec(observations={
        MODULE: [_defect_load(), observed_test(NODE_T, functions=[TEST_T, F])],
        'beta': [observed_test('tests/test_b.py::test_b')],
    }), h0, T0)
    write_merge_verifies(scene.runs_db, [])
    earlier: list[weakref.ref[object]] = []
    live_when_read: list[int] = []
    real = keying_run.read_run

    def watched(stored: StoredPass, run: PassRun, module: str) -> tuple[ObservationFile, ...] | str:
        gc.collect()
        live_when_read.append(sum(ref() is not None for ref in earlier))
        files = real(stored, run, module)
        if not isinstance(files, str):
            earlier.extend(weakref.ref(observed) for observed in files)
        return files

    monkeypatch.setattr(keying_run, 'read_run', watched)
    progress = scene.progress(_limits())

    assert progress.pairs_keyed == 1
    assert len(live_when_read) >= 2
    assert live_when_read == [0] * len(live_when_read)


@pytest.mark.medium
class TestMeasureFigures:
    def test_the_figures_carry_the_keying_runs_progress(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        read = read_store(two.scene.store, lambda module: None)
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(two.scene, _limits(pairs=2)), read)

        assert isinstance(figures.progress, KeyingProgress)
        assert (figures.progress.pairs_keyed, figures.progress.pairs_remaining) == (2, 4)

    def test_with_no_producer_the_figures_key_nothing(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)

        figures = measure_figures(_inputs(scene, _limits()), NoProducer())

        assert figures.progress == NothingToKey()


def _inputs(scene: Scene, limits: KeyingLimits) -> FigureInputs:
    return FigureInputs(
        tree=scene.repo.lane, main_checkout=scene.repo.checkout, runs_db=scene.runs_db, keying=limits, now=NOW,
        main_ref=scene.main_ref,
    )
