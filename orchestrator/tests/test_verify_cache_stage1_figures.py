"""The stage-1 report's key figures (task 13330, PRD A7 leaf R2).

Part 1: the bounded incremental keying run. Each run keys at most a budget of units, each a (usable observed
pass, commit) pair or a comparison of two observations, newest pass's head first, stores them in the pass's record, and leaves the rest for the next run.

Part 2: the figures as pure functions over KeyedPass and landing records built in memory, and the state each
figure takes when there is nothing to measure.

Part 3: end to end through measure_figures and figure_lines, on fixture stores and fixture repositories: rows 42
and 44, the state each section prints, and the keying and Limits blocks.
"""

from __future__ import annotations

import gc
import json
import re
import shutil
import weakref
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

import pytest
from _scene_git import git
from _stage1_figures_fixtures import (
    FixtureRepo,
    MergeVerifyRow,
    observed_pass_at,
    plain_pass_at,
    write_merge_verifies,
)
from _stage1_report_fixtures import (
    PassSpec,
    budget_spent_once,
    memo_beside,
    observed_load,
    observed_test,
    path_access,
    spent_budget,
)
from df_access_classes import Row
from df_observation_file import FunctionId, ModuleOwner, ObservationFile, Record

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import RunReason
from orchestrator.merge_test_schedule.plan import enumerate_test_files, enumeration_digest
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    encode_run_reasons,
)
from orchestrator.verify_cache.keyed_pairs import (
    KeyedPass,
    KeyedTree,
    LoadOwner,
    LoadRecordSummary,
    OwnerKind,
    PassWindow,
    Population,
    RecordAbsent,
    Sample,
    SampleSpec,
    TestKeys,
    TreeRef,
    TreeRole,
    UnreadableTree,
    keyed_directory,
    read_record,
    record_path,
)
from orchestrator.verify_cache.landing_places import (
    Landing,
    LandingPlaces,
    LandingsRecord,
    UnreadableLanding,
    landings_path,
    read_landings,
)
from orchestrator.verify_cache.merge_verified_trees import (
    EventsUnreadable,
    MergeVerifies,
    MergeVerify,
    NoEvents,
)
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    StoredPass,
    TestRef,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import RULE_VERSION, FallbackReason, Place
from orchestrator.verify_cache.stage1 import keying_run
from orchestrator.verify_cache.stage1.keying_run import (
    KeyingLimits,
    KeyingProgress,
    KeyingRun,
    NothingToKey,
    advance,
)
from orchestrator.verify_cache.stage1.passes import NoProducer, ReadPasses, read_store
from orchestrator.verify_cache.stage1.run_reasons import (
    FileReasons,
    MergeVerifyReasons,
    NoBlock,
    Undecodable,
)
from orchestrator.verify_cache.stage1_figures import (
    KEY_HELD_BY_REASON_HEADING,
    KEY_HELD_HEADING,
    KEYING_HEADING,
    LANDINGS_HEADING,
    LIMITS,
    LIMITS_HEADING,
    PLACE_MARK_SHARE,
    AddedPlace,
    BlockedAtLoadFigure,
    FigureInputs,
    Figures,
    KeyedWindow,
    KeyHeldByReasonFigure,
    KeyHeldFigure,
    KeyVariant,
    LandingsFigure,
    LoadRecordsFigure,
    Measure,
    ModuleShares,
    SameKeyFigure,
    SampleKind,
    Share,
    WidestKeyTable,
    blocked_at_load,
    compare_at_merge_verifies,
    differing_load_records,
    figure_lines,
    key_held,
    key_held_by_reason,
    measure_figures,
    places_per_landing,
    same_key_different_inputs,
    widest_key_table,
)
from orchestrator.verify_cache.stage1_states import (
    STATE_TEXT,
    FigureState,
    InputUnreadable,
    NotYetKeyed,
    NoUsablePass,
    SectionState,
    Unproduced,
    state_lines,
)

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


def _key_held(windows: Sequence[KeyedWindow], variant: KeyVariant) -> KeyHeldFigure | FigureState:
    return key_held(compare_at_merge_verifies(windows), variant)


def _key_held_by_reason(
    windows: Sequence[KeyedWindow], variant: KeyVariant, reasons: dict[int, MergeVerifyReasons],
) -> KeyHeldByReasonFigure | FigureState:
    return key_held_by_reason(compare_at_merge_verifies(windows), variant, reasons)


def _limits(units: int = 100, landings: int = 50) -> KeyingLimits:
    return KeyingLimits(units_per_run=units, landings_per_run=landings, files_per_module=FILES_PER_MODULE)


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

    def advance(self, limits: KeyingLimits, budget: RunBudget | None = None) -> KeyingRun:
        return advance(
            self.store.passes(), self.runs_db, self.repo.lane, self.repo.checkout, GitCli(self.repo.checkout), limits,
            now=NOW, main_ref=self.main_ref, budget=budget or RunBudget.unbounded(),
        )

    def progress(self, limits: KeyingLimits, budget: RunBudget | None = None) -> KeyingProgress:
        found = self.advance(limits, budget)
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

    @property
    def every_pair(self) -> set[tuple[str, str]]:
        """Every (pass directory, commit) a run that keys every due unit leaves keyed."""
        return {
            (self.p1.name, self.h0), (self.p1.name, self.a), (self.p1.name, self.b), (self.p1.name, self.h1),
            (self.p2.name, self.h1), (self.p2.name, self.c),
        }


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

        progress = two.scene.progress(_limits(units=2))

        assert (progress.units_keyed, progress.units_remaining) == (2, 4)
        assert len(two.scene.keyed()) == 2

    def test_each_run_keys_only_pairs_the_runs_before_it_did_not(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        seen: set[tuple[str, str]] = set()
        added: list[set[tuple[str, str]]] = []
        for _ in range(3):
            two.scene.progress(_limits(units=2))
            now_held = two.scene.keyed()
            added.append(now_held - seen)
            seen = now_held

        assert [len(batch) for batch in added] == [2, 2, 2]
        assert seen == two.every_pair

    def test_once_none_remain_a_run_keys_none_and_rewrites_no_record(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        for _ in range(3):
            two.scene.progress(_limits(units=2))
        before = two.scene.stamps()

        last = two.scene.progress(_limits(units=2))

        assert (last.units_keyed, last.units_remaining) == (0, 0)
        assert (last.landings_computed, last.landings_remaining) == (0, 0)
        assert two.scene.stamps() == before
        assert record_path(two.scene.repo.checkout, two.p1) in before

    def test_landings_from_the_oldest_head_to_main_are_computed_within_their_budget(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        first = two.scene.progress(_limits(units=1, landings=3))
        second = two.scene.progress(_limits(units=1, landings=3))

        assert (first.landings_computed, first.landings_remaining) == (3, 1)
        assert (second.landings_computed, second.landings_remaining) == (1, 0)

    def test_the_merge_verifies_read_are_reported(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        progress = two.scene.progress(_limits(units=1))

        assert isinstance(progress.events, MergeVerifies)
        assert [verify.merge_sha for verify in progress.events.verifies] == [two.a, two.b, two.c]

    def test_a_spent_budget_keys_no_unit_computes_no_landing_and_says_why(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        budget = spent_budget()

        stopped = two.scene.progress(_limits(), budget)

        assert two.scene.keyed() == set()
        assert two.scene.stamps() == {}
        assert (stopped.units_keyed, stopped.landings_computed) == (0, 0)
        assert stopped.stopped == budget.ran_out('every due unit and landing was done')
        unbounded = two.scene.progress(_limits())
        assert (stopped.units_remaining, stopped.landings_remaining) == (
            unbounded.units_keyed, unbounded.landings_computed,
        )

    def test_a_unit_cut_part_way_through_its_sample_read_stores_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        run_dir = observed_pass_at(scene.store, PassSpec(observations={
            MODULE: [observed_test(NODE_T, functions=[TEST_T, F])],
            'beta': [observed_test('tests/test_b.py::test_b')],
        }), h0, T0)
        write_merge_verifies(scene.runs_db, [])
        modules_read: list[str] = []
        real = keying_run.read_run

        def watched(stored: StoredPass, run: PassRun, module: str) -> tuple[ObservationFile, ...] | str:
            modules_read.append(module)
            return real(stored, run, module)

        monkeypatch.setattr(keying_run, 'read_run', watched)
        progress = scene.progress(_limits(), budget_spent_once(lambda: bool(modules_read)))

        assert modules_read == [MODULE]
        assert (progress.units_keyed, progress.units_remaining) == (0, 1)
        assert scene.keyed() == set()
        assert not record_path(scene.repo.checkout, run_dir).exists()

    def test_a_run_with_time_left_says_nothing_stopped_it_though_units_remain(self, tmp_path: Path) -> None:
        progress = _two_passes(tmp_path).scene.progress(_limits(units=2))

        assert progress.units_remaining > 0
        assert progress.stopped is None

    def test_a_run_with_time_left_says_nothing_stopped_it_though_its_landing_limit_left_landings(
        self, tmp_path: Path,
    ) -> None:
        progress = _two_passes(tmp_path).scene.progress(_limits(landings=1))

        assert (progress.units_remaining, progress.landings_computed) == (0, 1)
        assert progress.landings_remaining > 0
        assert progress.stopped is None

    def test_a_budget_spent_once_every_unit_is_keyed_computes_no_landing_and_says_why(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        budget = budget_spent_once(lambda: two.scene.keyed() == two.every_pair)

        progress = two.scene.progress(_limits(), budget)

        assert two.scene.keyed() == two.every_pair
        assert (progress.units_remaining, progress.landings_computed) == (0, 0)
        assert progress.landings_remaining > 0
        assert progress.stopped == budget.ran_out('every due unit and landing was done')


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

        assert progress.units_keyed == 4
        assert set(two.scene.record(two.p1).trees) == {two.h0, two.a, two.b, two.h1}
        assert current.stat().st_mtime_ns == current_stamp

    def test_a_malformed_record_is_rebuilt_and_reported(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.progress(_limits())
        broken = record_path(two.scene.repo.checkout, two.p2)
        broken.write_text('{not json')

        progress = two.scene.progress(_limits())

        assert progress.units_keyed == 2
        assert any(str(broken) in reason for reason in progress.rebuilt)
        assert set(two.scene.record(two.p2).trees) == {two.h1, two.c}

    def test_a_merge_verify_of_a_commit_not_in_the_repository_is_stored_unreadable_and_counted_once(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path, extra_verifies=[MergeVerifyRow(T0 + 3 * HOUR, NOT_IN_REPO)])

        first = two.scene.progress(_limits())
        again = two.scene.progress(_limits())

        assert first.units_keyed == 7
        assert isinstance(two.scene.record(two.p1).trees[NOT_IN_REPO], UnreadableTree)
        assert (again.units_keyed, again.units_remaining) == (0, 0)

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

        two.scene.progress(_limits(units=1))

        assert two.scene.keyed() == {(two.p2.name, two.h1)}
        record = two.scene.record(two.p2)
        assert record.blocked_at_load == {REF_T: frozenset({LoadOwner(OwnerKind.MODULE, 'pkg/m.py')})}
        assert record.load_records is not None
        assert isinstance(read_record(two.scene.repo.checkout, two.p1, SPEC), RecordAbsent)

    def test_the_sample_carries_the_spec_the_population_and_each_sampled_test_s_seconds(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        two.scene.progress(_limits(units=1))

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

    def test_a_next_pass_at_a_commit_already_keyed_as_a_merge_verify_still_gets_its_comparison(
        self, tmp_path: Path,
    ) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        x = scene.commit('x')
        p1 = observed_pass_at(scene.store, _spec(TEST_T, F), h0, T0)
        write_merge_verifies(scene.runs_db, [MergeVerifyRow(T0 + HOUR, x)])
        scene.progress(_limits())
        assert (p1.name, x) in scene.keyed()

        observed_pass_at(scene.store, _spec(TEST_T, F, G, loads=[_defect_load()]), x, T0 + DAY)
        first = scene.progress(_limits())
        last = scene.progress(_limits())

        assert scene.record(p1).next_pass_differs == {REF_T: ('executed', 'worker_loaded')}
        assert (first.units_keyed, last.units_keyed, last.units_remaining) == (2, 0, 0)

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

        first = scene.progress(_limits(units=1))
        assert (first.units_keyed, first.units_remaining) == (1, 1)
        assert scene.record(p1).second_run_differs is None

        second = scene.progress(_limits(units=1))
        assert (second.units_keyed, second.units_remaining) == (1, 0)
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

    assert progress.units_keyed == 1
    assert len(live_when_read) >= 2
    assert live_when_read == [0] * len(live_when_read)


@pytest.mark.medium
class TestMeasureFigures:
    def test_the_figures_carry_the_keying_runs_progress(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        read = read_store(
            two.scene.store, lambda module: None, memo=memo_beside(two.scene.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(two.scene, _limits(units=2)), read)

        assert isinstance(figures.progress, KeyingProgress)
        assert (figures.progress.units_keyed, figures.progress.units_remaining) == (2, 4)

    def test_with_no_producer_the_figures_key_nothing(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)

        figures = measure_figures(_inputs(scene, _limits()), NoProducer())

        assert figures.progress == NothingToKey()


def _inputs(scene: Scene, limits: KeyingLimits) -> FigureInputs:
    return FigureInputs(
        tree=scene.repo.lane, main_checkout=scene.repo.checkout, runs_db=scene.runs_db, keying=limits, now=NOW,
        main_ref=scene.main_ref,
    )


# Part 2: the figures over records built in memory.

H0, A, B, H1 = 'h0' * 20, 'aa' * 20, 'bb' * 20, 'h1' * 20
L1, L2, L3 = 'l1' * 20, 'l2' * 20, 'l3' * 20
T1, T2, T3 = TestRef(MODULE, 'tests/test_1.py::t'), TestRef(MODULE, 'tests/test_2.py::t'), TestRef(MODULE, 'tests/test_3.py::t')
B1 = TestRef('beta', 'tests/test_b.py::t')
_F = TypeVar('_F')
P = Place('pkg/m.py', 'f', FallbackReason.COMPUTED_GETATTR)
Q = Place('pkg/m.py', 'g', FallbackReason.EVAL)
R = Place('pkg/n.py', 'h', FallbackReason.VARS)


def _keys(narrow: str, *places: Place, worker: str | None = None, imports: str | None = None) -> TestKeys:
    return TestKeys(narrow, worker or f'{narrow}-w', imports or f'{narrow}-i', frozenset(places))


def _window(name: str, head: str, *verifies: str, next_head: str | None = None) -> PassWindow:
    closing = () if next_head is None else (TreeRef(TreeRole.NEXT_HEAD, next_head),)
    trees = (TreeRef(TreeRole.HEAD, head), *(TreeRef(TreeRole.MERGE_VERIFY, commit) for commit in verifies), *closing)
    return PassWindow(Path('/store') / name, head, T0, trees)


def _record(
    trees: dict[str, KeyedTree | UnreadableTree],
    seconds: dict[TestRef, float],
    population: dict[str, Population] | None = None,
    **summaries: Any,
) -> KeyedPass:
    if population is None:
        population = {
            module: Population(
                sum(ref.module == module for ref in seconds),
                sum(value for ref, value in seconds.items() if ref.module == module),
            )
            for module in {ref.module for ref in seconds}
        }
    return KeyedPass(Sample(SPEC, population, seconds), trees, **summaries)


def _measured(figure: object, kind: type[_F]) -> _F:
    assert isinstance(figure, kind), figure
    return figure


def _tally(share: Share) -> tuple[float, float, float, float]:
    return (share.part.tests, share.whole.tests, share.part.seconds, share.whole.seconds)


class TestKeyHeld:
    def test_a_merge_verify_counts_a_test_held_when_its_key_equals_the_heads(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k1'), T2: _keys('k2')}), A: KeyedTree({T1: _keys('k1'), T2: _keys('k2x')})},
            {T1: 2.0, T2: 3.0},
        )

        figure = _measured(_key_held([KeyedWindow(_window('p1', H0, A), record)], KeyVariant.NARROW), KeyHeldFigure)

        assert _tally(figure.held.modules[MODULE]) == (1, 2, 2.0, 5.0)
        assert (figure.passes, figure.merge_verifies, figure.unreadable) == (1, 1, ())
        assert figure.rule_version == RULE_VERSION
        assert figure.not_yet_keyed == 0

    def test_a_merge_verify_not_yet_keyed_beside_a_compared_one_is_counted_not_yet_keyed(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k0')}), A: KeyedTree({T1: _keys('k0')})}, {T1: 2.0})

        figure = _measured(_key_held([KeyedWindow(_window('p1', H0, A, B), record)], KeyVariant.NARROW), KeyHeldFigure)

        assert (figure.merge_verifies, figure.not_yet_keyed) == (1, 1)

    def test_a_merge_verify_after_a_tree_not_yet_keyed_waits_for_it_rather_than_comparing_across_it(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k0')}), A: KeyedTree({T1: _keys('k0')}), L1: KeyedTree({T1: _keys('k1')})},
            {T1: 2.0},
        )

        figure = _measured(
            _key_held([KeyedWindow(_window('p1', H0, A, B, L1), record)], KeyVariant.NARROW), KeyHeldFigure,
        )

        assert _tally(figure.held.modules[MODULE]) == (1, 1, 2.0, 2.0)
        assert (figure.merge_verifies, figure.not_yet_keyed) == (1, 2)

    def test_each_merge_verify_is_compared_with_the_previous_tree_of_its_window(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k0')}), A: KeyedTree({T1: _keys('k1')}), B: KeyedTree({T1: _keys('k1')})},
            {T1: 2.0},
        )

        figure = _measured(_key_held([KeyedWindow(_window('p1', H0, A, B), record)], KeyVariant.NARROW), KeyHeldFigure)

        assert _tally(figure.held.modules[MODULE]) == (1, 2, 2.0, 4.0)
        assert figure.merge_verifies == 2

    def test_an_unreadable_previous_tree_is_passed_over_for_the_last_readable_one(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k0')}), A: UnreadableTree('a: gone'), B: KeyedTree({T1: _keys('k0')})},
            {T1: 2.0},
        )

        figure = _measured(_key_held([KeyedWindow(_window('p1', H0, A, B), record)], KeyVariant.NARROW), KeyHeldFigure)

        assert _tally(figure.held.modules[MODULE]) == (1, 1, 2.0, 2.0)
        assert (figure.merge_verifies, figure.unreadable) == (1, ('a: gone',))

    def test_each_variant_compares_its_own_key(self) -> None:
        record = _record(
            {
                H0: KeyedTree({T1: _keys('k', P, worker='w0', imports='i')}),
                A: KeyedTree({T1: _keys('k', P, worker='w1', imports='i')}),
            },
            {T1: 2.0},
        )
        windows = [KeyedWindow(_window('p1', H0, A), record)]

        held = {
            variant: _measured(_key_held(windows, variant), KeyHeldFigure).held.pooled.part.tests
            for variant in KeyVariant
        }

        assert held == {KeyVariant.NARROW: 1, KeyVariant.WIDEST_WORKER: 0, KeyVariant.WIDEST_IMPORTS: 1}

    def test_the_pooled_share_weights_each_module_by_its_population_not_its_sample(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k1'), B1: _keys('b')}), A: KeyedTree({T1: _keys('k1'), B1: _keys('b2')})},
            {T1: 1.0, B1: 1.0},
            population={MODULE: Population(10, 100.0), 'beta': Population(30, 20.0)},
        )

        pooled = _measured(
            _key_held([KeyedWindow(_window('p1', H0, A), record)], KeyVariant.NARROW), KeyHeldFigure,
        ).held.pooled

        assert pooled.ratio(Measure.COUNT) == pytest.approx(10 / 40)
        assert pooled.ratio(Measure.SECONDS) == pytest.approx(100 / 120)

    def test_the_tests_on_the_widest_key_are_those_reaching_a_place_at_the_merge_verify(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k1'), T2: _keys('k2')}), A: KeyedTree({T1: _keys('k1', P), T2: _keys('k2')})},
            {T1: 2.0, T2: 3.0},
        )

        figure = _measured(_key_held([KeyedWindow(_window('p1', H0, A), record)], KeyVariant.WIDEST_WORKER), KeyHeldFigure)

        assert _tally(figure.on_widest.modules[MODULE]) == (1, 2, 2.0, 5.0)

    def test_without_a_merge_verify_in_any_window_the_figure_is_unproduced(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})

        assert isinstance(_key_held([KeyedWindow(_window('p1', H0), record)], KeyVariant.NARROW), Unproduced)

    def test_a_merge_verify_not_yet_keyed_leaves_the_figure_not_yet_keyed(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})

        assert isinstance(_key_held([KeyedWindow(_window('p1', H0, A), record)], KeyVariant.NARROW), NotYetKeyed)
        assert isinstance(_key_held([KeyedWindow(_window('p1', H0, A), None)], KeyVariant.NARROW), NotYetKeyed)

    def test_merge_verifies_whose_trees_could_not_be_read_leave_the_figure_unreadable(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')}), A: UnreadableTree('a: gone')}, {T1: 2.0})

        found = _key_held([KeyedWindow(_window('p1', H0, A), record)], KeyVariant.NARROW)

        assert isinstance(found, InputUnreadable)
        assert 'a: gone' in found.error


CHANGED = FileRunCode(RunReason.CHANGED)
VALUE = FileRunCode(RunReason.VALUE)
VALUE_BOUND = FileRunCode(RunReason.VALUE, bound_due=True)
VALUE_TURN = FileRunCode(RunReason.VALUE, rotation_turn=True)
VALUE_BOTH = FileRunCode(RunReason.VALUE, bound_due=True, rotation_turn=True)
F1, F2, F3 = (f'{MODULE}/tests/test_{n}.py' for n in (1, 2, 3))


def _event_window(name: str, head: str, *verifies: tuple[str, int]) -> PassWindow:
    """A window whose merge verify trees carry their events, so the split can find each one's run reasons."""
    trees = (
        TreeRef(TreeRole.HEAD, head),
        *(TreeRef(TreeRole.MERGE_VERIFY, sha, MergeVerify(event_id, T0, None, sha)) for sha, event_id in verifies),
    )
    return PassWindow(Path('/store') / name, head, T0, trees)


def _held_and_moved() -> list[KeyedWindow]:
    """At A (event 1) T1 and T3 hold and T2 moves; at B (event 2) T2 and T3 hold and T1 moves."""
    record = _record(
        {
            H0: KeyedTree({T1: _keys('k1'), T2: _keys('k2'), T3: _keys('k3')}),
            A: KeyedTree({T1: _keys('k1'), T2: _keys('k2x'), T3: _keys('k3')}),
            B: KeyedTree({T1: _keys('k1b'), T2: _keys('k2x'), T3: _keys('k3')}),
        },
        {T1: 2.0, T2: 3.0, T3: 4.0},
    )
    return [KeyedWindow(_event_window('p1', H0, (A, 1), (B, 2)), record)]


def _split(
    windows: Sequence[KeyedWindow], reasons: dict[int, MergeVerifyReasons], variant: KeyVariant = KeyVariant.NARROW,
) -> KeyHeldByReasonFigure:
    return _measured(_key_held_by_reason(windows, variant, reasons), KeyHeldByReasonFigure)


class TestKeyHeldByReason:
    def test_without_a_block_at_any_compared_merge_verify_the_split_has_no_producer(self) -> None:
        split = _key_held_by_reason(_held_and_moved(), KeyVariant.NARROW, {1: NoBlock(), 2: NoBlock()})

        assert isinstance(split, Unproduced)
        (line,) = state_lines(split)
        assert line.startswith(f'  {STATE_TEXT[SectionState.NO_PRODUCER]}')

    def test_each_compared_test_counts_under_its_files_run_reason_at_that_merge_verify(self) -> None:
        split = _split(_held_and_moved(), {
            1: FileReasons({F1: CHANGED, F2: VALUE_BOUND, F3: VALUE_TURN}),
            2: FileReasons({F1: VALUE, F2: VALUE_BOTH, F3: VALUE_TURN}),
        })

        assert {code: _tally(shares.modules[MODULE]) for code, shares in split.held.items()} == {
            CHANGED: (1, 1, 2.0, 2.0),
            VALUE_BOUND: (0, 1, 0.0, 3.0),
            VALUE_TURN: (2, 2, 8.0, 8.0),
            VALUE: (0, 1, 0.0, 2.0),
            VALUE_BOTH: (1, 1, 3.0, 3.0),
        }
        assert (split.merge_verifies, split.compared_without_block, split.undecodable) == (2, 0, {})
        assert split.rule_version == RULE_VERSION

    @pytest.mark.parametrize('variant', list(KeyVariant))
    def test_one_category_holds_the_share_key_held_gives_for_the_same_tests(self, variant: KeyVariant) -> None:
        every_file = FileReasons({F1: CHANGED, F2: CHANGED, F3: CHANGED})

        split = _split(_held_and_moved(), {1: every_file, 2: every_file}, variant)

        assert split.held == {CHANGED: _measured(_key_held(_held_and_moved(), variant), KeyHeldFigure).held}

    def test_an_undecodable_block_is_left_out_and_counted_with_its_reason(self) -> None:
        split = _split(_held_and_moved(), {
            1: FileReasons({F1: CHANGED, F2: CHANGED, F3: CHANGED}),
            2: Undecodable('written over enumeration x, this enumeration is y'),
        })

        assert _tally(split.held[CHANGED].modules[MODULE]) == (2, 3, 6.0, 9.0)
        assert split.undecodable == {'written over enumeration x, this enumeration is y': 1}
        assert split.merge_verifies == 1

    def test_when_every_block_is_undecodable_the_split_is_unreadable_naming_the_reasons(self) -> None:
        split = _key_held_by_reason(
            _held_and_moved(), KeyVariant.NARROW, {1: Undecodable('reason one'), 2: Undecodable('reason two')},
        )

        assert isinstance(split, InputUnreadable)
        assert 'reason one' in split.error
        assert 'reason two' in split.error

    def test_comparisons_at_merge_verifies_without_a_block_are_counted_apart(self) -> None:
        split = _split(_held_and_moved(), {1: FileReasons({F1: CHANGED, F2: CHANGED, F3: CHANGED}), 2: NoBlock()})

        assert _tally(split.held[CHANGED].modules[MODULE]) == (2, 3, 6.0, 9.0)
        assert split.compared_without_block == 3

    def test_a_test_whose_file_its_block_does_not_name_is_counted_apart(self) -> None:
        split = _split(_held_and_moved(), {1: FileReasons({F1: CHANGED, F2: CHANGED}), 2: NoBlock()})

        assert _tally(split.held[CHANGED].modules[MODULE]) == (1, 2, 2.0, 5.0)
        assert split.compared_without_file == 1

    def test_a_key_held_figure_in_a_state_leaves_the_split_in_the_same_state(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})
        reasons: dict[int, MergeVerifyReasons] = {1: FileReasons({F1: CHANGED})}
        cases = [
            [KeyedWindow(_event_window('p1', H0, (A, 1)), record)],
            [KeyedWindow(_event_window('p1', H0, (A, 1)), None)],
            [KeyedWindow(_event_window('p1', H0), record)],
        ]

        for windows in cases:
            assert _key_held_by_reason(windows, KeyVariant.NARROW, reasons) == _key_held(windows, KeyVariant.NARROW)
        assert [type(_key_held(windows, KeyVariant.NARROW)) for windows in cases] == [
            NotYetKeyed, NotYetKeyed, Unproduced,
        ]


class TestSameKeyDifferentInputs:
    def test_tests_whose_key_held_to_the_next_pass_are_counted_by_the_fields_that_differ(self) -> None:
        record = _record(
            {
                H0: KeyedTree({T1: _keys('k1'), T2: _keys('k2'), T3: _keys('k3')}),
                H1: KeyedTree({T1: _keys('k1'), T2: _keys('k2x'), T3: _keys('k3')}),
            },
            {T1: 2.0, T2: 3.0, T3: 5.0},
            next_pass_differs={T1: ('executed',), T2: ('executed',), T3: ()},
        )

        figure = _measured(
            same_key_different_inputs(
                [KeyedWindow(_window('p1', H0, next_head=H1), record)], KeyVariant.NARROW, SampleKind.CONSECUTIVE_PASSES,
            ),
            SameKeyFigure,
        )

        assert set(figure.by_field) == {'executed'}
        assert _tally(figure.by_field['executed'].modules[MODULE]) == (1, 3, 2.0, 10.0)
        assert _tally(figure.any_field.modules[MODULE]) == (1, 3, 2.0, 10.0)
        assert (figure.passes, figure.not_yet_keyed) == (1, 0)

    def test_a_comparison_not_yet_made_beside_a_made_one_is_counted_not_yet_keyed(self) -> None:
        made = _record(
            {H0: KeyedTree({T1: _keys('k1')}), H1: KeyedTree({T1: _keys('k1')})},
            {T1: 2.0},
            next_pass_differs={T1: ('executed',)},
        )
        waiting = _record({H1: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})
        windows = [
            KeyedWindow(_window('p1', H0, next_head=H1), made),
            KeyedWindow(_window('p2', H1, next_head=L1), waiting),
        ]

        figure = _measured(
            same_key_different_inputs(windows, KeyVariant.NARROW, SampleKind.CONSECUTIVE_PASSES), SameKeyFigure,
        )

        assert (figure.passes, figure.not_yet_keyed) == (1, 1)

    def test_the_second_run_is_its_own_sample(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k1'), T2: _keys('k2')})},
            {T1: 2.0, T2: 3.0},
            second_run_differs={T1: ('executed', 'worker_loaded'), T2: ()},
        )
        windows = [KeyedWindow(_window('p1', H0), record, second_run=True)]

        second = _measured(same_key_different_inputs(windows, KeyVariant.NARROW, SampleKind.SECOND_RUN), SameKeyFigure)

        assert _tally(second.by_field['worker_loaded'].modules[MODULE]) == (1, 2, 2.0, 5.0)
        assert isinstance(
            same_key_different_inputs(windows, KeyVariant.NARROW, SampleKind.CONSECUTIVE_PASSES), Unproduced,
        )

    def test_a_comparison_not_yet_made_leaves_the_figure_not_yet_keyed(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})
        windows = [KeyedWindow(_window('p1', H0, next_head=H1), record, second_run=True)]

        for kind in SampleKind:
            assert isinstance(same_key_different_inputs(windows, KeyVariant.NARROW, kind), NotYetKeyed)


class TestLoadSummaries:
    def test_blocked_at_load_reads_the_newest_passes_sampled_tests(self) -> None:
        older = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0}, blocked_at_load={})
        newest = _record(
            {H1: KeyedTree({T1: _keys('k1'), T2: _keys('k2')})},
            {T1: 2.0, T2: 3.0},
            blocked_at_load={T2: frozenset({LoadOwner(OwnerKind.MODULE, 'pkg/m.py')})},
        )
        windows = [KeyedWindow(_window('p1', H0), older), KeyedWindow(_window('p2', H1), newest)]

        figure = _measured(blocked_at_load(windows), BlockedAtLoadFigure)

        assert _tally(figure.blocked.modules[MODULE]) == (1, 2, 3.0, 5.0)
        assert figure.blocked.pooled.ratio(Measure.SECONDS) == pytest.approx(3 / 5)

    def test_the_newest_passes_head_not_yet_keyed_leaves_both_summaries_not_yet_keyed(self) -> None:
        older = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0}, blocked_at_load={})
        windows = [KeyedWindow(_window('p1', H0), older), KeyedWindow(_window('p2', H1), None)]

        assert isinstance(blocked_at_load(windows), NotYetKeyed)
        assert isinstance(differing_load_records(windows), NotYetKeyed)

    def test_differing_load_records_reads_the_newest_passes_summary(self) -> None:
        summary = LoadRecordSummary(4, 1, {'globals_after': 1}, 0, 2)
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0}, blocked_at_load={}, load_records=summary)

        figure = _measured(differing_load_records([KeyedWindow(_window('p1', H0), record)]), LoadRecordsFigure)

        assert figure.summary == summary


class TestWidestKeyTable:
    def test_rows_are_the_places_a_sampled_test_reaches_at_the_head_scaled_and_largest_first(self) -> None:
        record = _record(
            {H0: KeyedTree(
                {T1: _keys('k1', P), T2: _keys('k2', Q), T3: _keys('k3')}, places_in_tree=5,
            )},
            {T1: 1.0, T2: 9.0, T3: 10.0},
            population={MODULE: Population(40, 200.0)},
        )

        table = _measured(widest_key_table([KeyedWindow(_window('p1', H0), record)]), WidestKeyTable)

        assert [(row.place, row.module, row.tests) for row in table.rows] == [(Q, MODULE, 1), (P, MODULE, 1)]
        assert [row.seconds for row in table.rows] == pytest.approx([90.0, 10.0])
        assert [row.share for row in table.rows] == pytest.approx([0.45, 0.05])
        assert [row.marked for row in table.rows] == [True, False]
        assert table.unreached == 3

    def test_a_place_reaching_the_mark_share_of_a_modules_test_time_is_marked(self) -> None:
        record = _record(
            {H0: KeyedTree({T1: _keys('k1', P), T2: _keys('k2')}, places_in_tree=1)},
            {T1: 1.0, T2: 9.0},
        )

        table = _measured(widest_key_table([KeyedWindow(_window('p1', H0), record)]), WidestKeyTable)

        assert PLACE_MARK_SHARE == 0.10
        assert [(row.share, row.marked) for row in table.rows] == [(pytest.approx(0.10), True)]

    def test_the_newest_passes_head_not_yet_keyed_leaves_the_table_not_yet_keyed(self) -> None:
        assert isinstance(widest_key_table([KeyedWindow(_window('p1', H0), None)]), NotYetKeyed)


CC, DD = 'cc' * 20, 'dd' * 20
_LINE = (Landing(H0, CC), Landing(CC, A), Landing(A, B))
_STORED_SORTED = {
    A: LandingPlaces(CC, A, (R,), ()),
    B: UnreadableLanding(A, B, 'git could not diff'),
    CC: LandingPlaces(H0, CC, (P,), (Q,)),
}


def _keyed_at_cc() -> list[KeyedWindow]:
    record = _record(
        {H0: KeyedTree({T1: _keys('k1')}), CC: KeyedTree({T1: _keys('k1', P), T2: _keys('k2', P)})},
        {T1: 2.0, T2: 3.0},
    )
    return [KeyedWindow(_window('p1', H0, CC), record)]


@pytest.mark.defect('review:13330:ea5bc213446c')
class TestPlacesPerLanding:
    def test_rows_follow_the_lines_order_not_the_stored_order(self) -> None:
        assert list(_STORED_SORTED) == sorted(_STORED_SORTED)

        figure = _measured(places_per_landing(_LINE, _STORED_SORTED, _keyed_at_cc()), LandingsFigure)

        assert [row.landing.commit for row in figure.rows] == [CC, A, B]
        assert figure.rows[0].added == (AddedPlace(P, 5.0),)
        assert figure.rows[1].added == (AddedPlace(R, NotYetKeyed()),)
        assert figure.rows[2].added == ()
        assert figure.not_yet_keyed == 0

    def test_a_stored_landing_not_on_the_line_is_not_listed(self) -> None:
        stored = {**_STORED_SORTED, DD: LandingPlaces('ee' * 20, DD, (P,), ())}

        figure = _measured(places_per_landing(_LINE, stored, _keyed_at_cc()), LandingsFigure)

        assert [row.landing.commit for row in figure.rows] == [CC, A, B]

    def test_line_landings_not_stored_are_not_listed_and_are_counted(self) -> None:
        stored = {CC: _STORED_SORTED[CC]}

        figure = _measured(places_per_landing(_LINE, stored, _keyed_at_cc()), LandingsFigure)

        assert [row.landing.commit for row in figure.rows] == [CC]
        assert figure.not_yet_keyed == 2

    def test_a_line_with_none_of_its_landings_stored_is_not_yet_keyed(self) -> None:
        assert isinstance(places_per_landing(_LINE, {DD: LandingPlaces(CC, DD, (), ())}, _keyed_at_cc()), NotYetKeyed)

    def test_with_no_landing_the_figure_is_unproduced(self) -> None:
        record = _record({H0: KeyedTree({T1: _keys('k1')})}, {T1: 2.0})

        assert isinstance(places_per_landing([], {}, [KeyedWindow(_window('p1', H0), record)]), Unproduced)


def _every_figure(figures: Figures) -> list[object]:
    return [
        *figures.key_held.values(), *figures.key_held_by_reason.values(), *figures.same_key.values(),
        figures.blocked, figures.load_records, figures.widest_key_table, figures.landings,
    ]


@pytest.mark.medium
class TestFigureStates:
    def test_with_no_producer_every_figure_is_unproduced(self, tmp_path: Path) -> None:
        figures = measure_figures(_inputs(Scene.create(tmp_path), _limits()), NoProducer())

        assert all(isinstance(figure, Unproduced) for figure in _every_figure(figures))
        assert set(figures.key_held) == set(KeyVariant)
        assert set(figures.key_held_by_reason) == set(KeyVariant)
        assert set(figures.same_key) == {(variant, kind) for variant in KeyVariant for kind in SampleKind}

    def test_with_only_an_unusable_observed_pass_every_figure_names_its_reasons(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        observed_pass_at(scene.store, _spec(TEST_T, F, incomplete=True), h0, T0)
        read = read_store(
            scene.store, lambda module: None, memo=memo_beside(scene.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(scene, _limits()), read)

        states = _every_figure(figures)
        assert all(isinstance(figure, NoUsablePass) and figure.reasons for figure in states), states

    def test_without_a_runs_db_only_the_merge_verify_figure_is_unproduced(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.runs_db.unlink()
        read = read_store(
            two.scene.store, lambda module: None, memo=memo_beside(two.scene.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(two.scene, _limits()), read)

        assert all(isinstance(figure, Unproduced) for figure in figures.key_held.values())
        assert isinstance(figures.blocked, BlockedAtLoadFigure)
        assert isinstance(figures.widest_key_table, WidestKeyTable)

    def test_an_unreadable_runs_db_leaves_the_merge_verify_figure_unreadable_naming_it(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.runs_db.write_bytes(b'this is not a database' * 100)
        read = read_store(
            two.scene.store, lambda module: None, memo=memo_beside(two.scene.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(two.scene, _limits()), read)

        for figure in figures.key_held.values():
            assert isinstance(figure, InputUnreadable)
            assert figure.source == str(two.scene.runs_db)

    def test_a_keyed_store_measures_every_figure_from_its_records(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        read = read_store(
            two.scene.store, lambda module: None, memo=memo_beside(two.scene.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)

        figures = measure_figures(_inputs(two.scene, _limits()), read)

        held = _measured(figures.key_held[KeyVariant.NARROW], KeyHeldFigure)
        assert (held.passes, held.merge_verifies) == (2, 3)
        assert isinstance(held.held, ModuleShares)
        assert isinstance(figures.landings, LandingsFigure)


# Part 3: end to end through measure_figures and figure_lines, on fixture stores and fixture repositories.

_DYNAMIC_M = 'def f(x=None, name="real"):\n    return getattr(x, name)\n\n\ndef g():\n    return 2\n'
_PLACE_F = Place('pkg/m.py', 'f', FallbackReason.COMPUTED_GETATTR)
_FILING = re.compile(r'\bfil(ed|ing)\b', re.IGNORECASE)
_NOT_FIGURES = (KEYING_HEADING, LIMITS_HEADING)


def _figures(scene: Scene, limits: KeyingLimits | None = None) -> Figures:
    read = read_store(
        scene.store, lambda module: None, memo=memo_beside(scene.store), budget=RunBudget.unbounded(),
    )
    assert isinstance(read, ReadPasses), read
    return measure_figures(_inputs(scene, limits or _limits()), read)


def _sections(lines: Sequence[str]) -> dict[str, list[str]]:
    """Each heading (an unindented line) with the indented lines under it."""
    sections: dict[str, list[str]] = {}
    body: list[str] = []
    for line in lines:
        if line.startswith(' '):
            body.append(line)
        else:
            assert line not in sections, f'heading printed twice: {line}'
            body = sections.setdefault(line, [])
    return sections


def _figure_sections(figures: Figures) -> dict[str, list[str]]:
    sections = _sections(list(figure_lines(figures)))
    found = {heading: body for heading, body in sections.items() if heading not in _NOT_FIGURES}
    assert len(found) == len(_every_figure(figures)), list(found)
    return found


def _carries(body: Sequence[str], text: str) -> bool:
    return any(text in line for line in body)


def _row_42(tmp_path: Path) -> tuple[Scene, str]:
    scene = Scene.create(tmp_path)
    h0 = scene.repo.commit_on_main(_SEED, 'seed')
    l1 = scene.repo.commit_on_main({'pkg/m.py': _DYNAMIC_M}, 'L1: f looks a computed name up')
    observed_pass_at(scene.store, _spec(TEST_T, F), h0, T0)
    write_merge_verifies(scene.runs_db, [MergeVerifyRow(T0 + HOUR, l1)])
    return scene, l1


@pytest.mark.medium
class TestRow42:
    def test_the_landing_lists_the_one_place_it_added_with_the_seconds_reaching_it(self, tmp_path: Path) -> None:
        scene, l1 = _row_42(tmp_path)

        landings = _measured(_figures(scene).landings, LandingsFigure)

        (row,) = landings.rows
        assert isinstance(row.landing, LandingPlaces)
        assert (row.landing.commit, row.landing.added, row.landing.removed) == (l1, (_PLACE_F,), ())
        assert row.added == (AddedPlace(_PLACE_F, 2.0),)

    @pytest.mark.parametrize('variant', [KeyVariant.WIDEST_WORKER, KeyVariant.WIDEST_IMPORTS])
    def test_the_merge_verify_counts_the_test_on_the_widest_key(self, tmp_path: Path, variant: KeyVariant) -> None:
        scene, _ = _row_42(tmp_path)

        held = _measured(_figures(scene).key_held[variant], KeyHeldFigure)

        assert held.merge_verifies == 1
        assert _tally(held.on_widest.modules[MODULE]) == (1, 1, 2.0, 2.0)

    def test_no_line_of_the_figures_names_a_filing(self, tmp_path: Path) -> None:
        scene, _ = _row_42(tmp_path)

        lines = list(figure_lines(_figures(scene)))

        assert lines
        assert not [line for line in lines if _FILING.search(line)]


def _block_at(scene: Scene, commit: str, code: FileRunCode) -> dict[str, object]:
    """A schedule block giving every test file of *commit*'s tree *code*, over that tree's own enumeration."""
    tree = GitCli(scene.repo.checkout).tree_entries(commit)
    assert tree is not None
    enumeration = enumerate_test_files(tree)
    return {
        'enumeration_digest': enumeration_digest(enumeration),
        RUN_REASONS_FIELD: encode_run_reasons([code] * len(enumeration)),
    }


@pytest.mark.medium
class TestKeyHeldByReasonEndToEnd:
    def test_a_block_on_one_merge_verify_splits_its_comparisons_and_counts_the_other_apart(
        self, tmp_path: Path,
    ) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        a, b = scene.commit('a'), scene.commit('b')
        observed_pass_at(scene.store, _spec(TEST_T, F), h0, T0)
        write_merge_verifies(scene.runs_db, [
            MergeVerifyRow(T0 + HOUR, a, schedule=_block_at(scene, a, CHANGED)),
            MergeVerifyRow(T0 + 2 * HOUR, b),
        ])

        figures = _figures(scene)

        assert set(figures.key_held_by_reason) == set(KeyVariant)
        for split in figures.key_held_by_reason.values():
            split = _measured(split, KeyHeldByReasonFigure)
            assert _tally(split.held[CHANGED].modules[MODULE]) == (1, 1, 2.0, 2.0)
            assert (split.merge_verifies, split.compared_without_block) == (1, 1)
        sections = _figure_sections(figures)
        for variant in KeyVariant:
            body = sections[f'{KEY_HELD_BY_REASON_HEADING}, {variant} key']
            assert _carries(body, 'held, changed')
            assert _carries(body, 'compared at merge verifies with no schedule block: 1')

    def test_without_a_block_each_split_section_says_no_producer(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        sections = _figure_sections(_figures(two.scene))

        for variant in KeyVariant:
            body = sections[f'{KEY_HELD_BY_REASON_HEADING}, {variant} key']
            assert _carries(body, STATE_TEXT[SectionState.NO_PRODUCER])


@pytest.mark.medium
class TestRow44:
    def test_a_test_whose_key_held_to_the_next_pass_is_counted_under_the_field_that_differed(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path)

        figures = _figures(two.scene)

        for variant in KeyVariant:
            same = _measured(figures.same_key[variant, SampleKind.CONSECUTIVE_PASSES], SameKeyFigure)
            assert _tally(same.by_field['executed'].modules[MODULE]) == (1, 1, 2.0, 2.0)
        assert not [line for line in figure_lines(figures) if _FILING.search(line)]


def _unsorted_landings(scene: Scene) -> tuple[str, list[str]]:
    """The seed, then landings on main until their shas, in landing order, are not in sorted order."""
    seed = scene.repo.commit_on_main(_SEED, 'seed')
    shas: list[str] = []
    while len(shas) < 3 or shas == sorted(shas):
        shas.append(scene.commit(f'landing-{len(shas)}'))
    return seed, shas


def _commit_order(body: Sequence[str], commits: Sequence[str]) -> list[str]:
    printed = [(index, commit) for index, line in enumerate(body) for commit in commits if line.startswith(f'  {commit}')]
    return [commit for _, commit in sorted(printed)]


@pytest.mark.medium
@pytest.mark.defect('review:13330:ea5bc213446c')
class TestLandingsFollowTheLine:
    def test_landings_are_listed_oldest_first_across_runs(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        seed, shas = _unsorted_landings(scene)
        observed_pass_at(scene.store, _spec(TEST_T, F), seed, T0)
        write_merge_verifies(scene.runs_db, [])

        first = _figures(scene, _limits(landings=2))

        early = _measured(first.landings, LandingsFigure)
        assert [row.landing.commit for row in early.rows] == shas[:2]
        assert early.not_yet_keyed == len(shas) - 2
        body = _sections(list(figure_lines(first)))[LANDINGS_HEADING]
        assert _carries(body, f'{STATE_TEXT[SectionState.NOT_YET_KEYED]}: {len(shas) - 2} landings')

        second = _figures(scene)

        late = _measured(second.landings, LandingsFigure)
        assert [row.landing.commit for row in late.rows] == shas
        assert late.not_yet_keyed == 0
        assert _commit_order(_sections(list(figure_lines(second)))[LANDINGS_HEADING], shas) == shas

    def test_landings_before_the_oldest_pass_still_held_are_not_listed(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        _figures(two.scene)
        shutil.rmtree(two.p1)

        figure = _measured(_figures(two.scene).landings, LandingsFigure)

        assert [row.landing.commit for row in figure.rows] == [two.c]
        stored = read_landings(two.scene.repo.checkout)
        assert isinstance(stored, LandingsRecord)
        assert set(stored.landings) == {two.c}


def _with_second_run(tmp_path: Path) -> Scene:
    """Two observed passes as _two_passes, the newest with a second run, and no runs.db."""
    scene = Scene.create(tmp_path)
    h0 = scene.repo.commit_on_main(_SEED, 'seed')
    h1 = scene.commit('h1')
    scene.commit('c')
    observed_pass_at(scene.store, _spec(TEST_T, F), h0, T0)
    observed_pass_at(
        scene.store, _spec(TEST_T, F, G, loads=[_defect_load()]), h1, T0 + DAY,
        second={MODULE: [observed_test(NODE_T, seconds=2.0, functions=[TEST_T])]},
    )
    return scene


@pytest.mark.medium
class TestStateLines:
    def test_with_no_observed_pass_every_figure_prints_no_producer(self, tmp_path: Path) -> None:
        figures = measure_figures(_inputs(Scene.create(tmp_path), _limits()), NoProducer())

        for heading, body in _figure_sections(figures).items():
            assert _carries(body, STATE_TEXT[SectionState.NO_PRODUCER]), heading

    def test_without_a_runs_db_only_the_merge_verify_figures_print_no_producer(self, tmp_path: Path) -> None:
        figures = _figures(_with_second_run(tmp_path))

        carrying = {
            heading for heading, body in _figure_sections(figures).items()
            if _carries(body, STATE_TEXT[SectionState.NO_PRODUCER])
        }
        assert carrying
        assert all(heading.startswith(KEY_HELD_HEADING) for heading in carrying), carrying
        assert len(carrying) == len(figures.key_held) + len(figures.key_held_by_reason)

    def test_with_only_an_unusable_observed_pass_every_figure_prints_its_reasons(self, tmp_path: Path) -> None:
        scene = Scene.create(tmp_path)
        h0 = scene.repo.commit_on_main(_SEED, 'seed')
        observed_pass_at(scene.store, _spec(TEST_T, F, incomplete=True), h0, T0)
        figures = _figures(scene)
        reasons = _measured(figures.blocked, NoUsablePass).reasons
        assert reasons

        for heading, body in _figure_sections(figures).items():
            assert _carries(body, STATE_TEXT[SectionState.NO_USABLE_PASS]), heading
            assert all(_carries(body, reason) for reason in reasons), heading

    def test_a_figure_whose_work_remains_prints_not_yet_keyed(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        figures = _figures(two.scene, _limits(units=1))

        assert isinstance(figures.key_held[KeyVariant.NARROW], NotYetKeyed)
        body = _figure_sections(figures)[f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key']
        assert _carries(body, STATE_TEXT[SectionState.NOT_YET_KEYED])

    def test_a_measured_figure_whose_work_remains_prints_how_much(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)

        figures = _figures(two.scene, _limits(units=3))

        held = _measured(figures.key_held[KeyVariant.NARROW], KeyHeldFigure)
        assert held.not_yet_keyed == 2
        body = _figure_sections(figures)[f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key']
        assert _carries(body, f'{STATE_TEXT[SectionState.NOT_YET_KEYED]}: 2 merge verifies')

    def test_an_unreadable_runs_db_prints_input_unreadable_naming_it(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        two.scene.runs_db.write_bytes(b'this is not a database' * 100)

        sections = _figure_sections(_figures(two.scene))

        body = sections[f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key']
        assert _carries(body, STATE_TEXT[SectionState.INPUT_UNREADABLE])
        assert _carries(body, str(two.scene.runs_db))


@pytest.mark.medium
class TestFigureLines:
    def test_a_measured_figure_prints_by_test_time_and_by_count_per_module_and_pooled(self, tmp_path: Path) -> None:
        two = _two_passes(tmp_path)
        figures = _figures(two.scene)
        held = _measured(figures.key_held[KeyVariant.NARROW], KeyHeldFigure)

        body = _figure_sections(figures)[f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key']

        for text in ('by test time', 'by count', MODULE, 'pooled', f'rule version {RULE_VERSION}'):
            assert _carries(body, text), (text, body)
        assert _carries(body, f'{held.passes} observed passes')
        assert _carries(body, f'{held.merge_verifies} merge verifies')

    def test_every_measured_figure_names_its_rule_version(self, tmp_path: Path) -> None:
        figures = _figures(_with_second_run(tmp_path))

        for heading, body in _figure_sections(figures).items():
            if not _carries(body, STATE_TEXT[SectionState.NO_PRODUCER]):
                assert _carries(body, f'rule version {RULE_VERSION}'), heading

    def test_the_keying_block_prints_the_sample_the_units_the_landings_and_the_unreadable_trees(
        self, tmp_path: Path,
    ) -> None:
        two = _two_passes(tmp_path, extra_verifies=[MergeVerifyRow(T0 + 3 * HOUR, NOT_IN_REPO)])
        figures = _figures(two.scene, _limits(units=7, landings=1))
        progress = figures.progress
        assert isinstance(progress, KeyingProgress)
        assert progress.landings_remaining > 0

        body = _sections(list(figure_lines(figures)))[KEYING_HEADING]

        assert _carries(body, f'every test of {FILES_PER_MODULE} files per module')
        assert _carries(body, f'units keyed this run: {progress.units_keyed}')
        assert _carries(body, f'units remaining: {progress.units_remaining}')
        assert _carries(body, f'landings remaining: {progress.landings_remaining}')
        assert _carries(body, 'could not be read')
        assert _carries(body, NOT_IN_REPO)

    def test_the_keying_block_says_why_keying_stopped_only_when_it_did(self, tmp_path: Path) -> None:
        figures = _figures(_two_passes(tmp_path).scene)
        progress = figures.progress
        assert isinstance(progress, KeyingProgress)
        reason = spent_budget().ran_out('every due unit and landing was done')
        stopped = replace(figures, progress=replace(progress, stopped=reason))

        assert not _carries(_sections(list(figure_lines(figures)))[KEYING_HEADING], 'keying stopped')
        assert _carries(_sections(list(figure_lines(stopped)))[KEYING_HEADING], f'keying stopped: {reason}')

    def test_the_limits_block_states_each_limit(self, tmp_path: Path) -> None:
        figures = _figures(_two_passes(tmp_path).scene)

        body = _sections(list(figure_lines(figures)))[LIMITS_HEADING]

        assert all(_carries(body, sentence) for sentence in LIMITS)

    def test_every_line_is_lane_inert(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        scene, _ = _row_42(tmp_path)
        figures = _figures(scene)
        capsys.readouterr()

        for line in figure_lines(figures):
            say(line)

        printed = capsys.readouterr().out.splitlines()
        assert printed
        for line in printed:
            assert line.startswith('# ')
            assert '::' not in line
