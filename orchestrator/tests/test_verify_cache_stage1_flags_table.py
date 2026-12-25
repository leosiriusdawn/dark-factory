"""Table 3 of the stage-1 report: tests that fail only under observation, and the list of those that failed unobserved too."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import timedelta
from pathlib import Path

import pytest
from _stage1_report_fixtures import (
    STARTED,
    Flags,
    PassSpec,
    memo_beside,
    observed_pass,
    observed_test,
)

from orchestrator.verify_cache.defect_filing import CodeSite, DefectTable
from orchestrator.verify_cache.observation_store import ObservationStore, TestRef
from orchestrator.verify_cache.observed_pass import NO_LONGER_OBSERVED_AFTER
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.stage1.flags_table import (
    FlagsTableRow,
    flags_table,
    unobserved_too_list,
)
from orchestrator.verify_cache.stage1.passes import (
    ModuleObservations,
    NoProducer,
    ReadPasses,
    read_store,
)

MODULE = 'orchestrator'
P1 = 'tests/test_a.py::TestX::test_y[p1]'
P2 = 'tests/test_a.py::TestX::test_y[p2]'
OTHER = 'tests/test_a.py::test_other'


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path / 'store')


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    tree = tmp_path / 'tree'
    (tree / MODULE / 'tests').mkdir(parents=True)
    (tree / MODULE / 'tests' / 'test_a.py').write_text('')
    return tree


def _refs(*tests: str) -> frozenset[TestRef]:
    return frozenset(TestRef(MODULE, test) for test in tests)


def _pass(
    store: ObservationStore,
    day: int,
    *,
    only: Iterable[str] = (),
    too: Iterable[str] = (),
    carried: Iterable[str] = (),
    seconds: dict[str, float] | None = None,
) -> None:
    records = tuple(observed_test(test, seconds=spent) for test, spent in (seconds or {}).items())
    flags = Flags(failed_only_observed=_refs(*only), failed_unobserved_too=_refs(*too), no_longer_observed=_refs(*carried))
    observed_pass(store, PassSpec(started_at=STARTED + timedelta(days=day), observations={MODULE: records}, flags=flags))


def _read(store: ObservationStore) -> ReadPasses:
    read = read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded())
    assert isinstance(read, ReadPasses)
    return read


def _drop(module: ModuleObservations) -> None:
    del module


def _only_row(store: ObservationStore, tree: Path) -> FlagsTableRow:
    [row] = flags_table(_read(store), tree)
    return row


class TestCounts:
    def test_a_row_counts_each_flag_over_the_store_s_passes_and_gives_their_days(
        self, store: ObservationStore, tree: Path,
    ) -> None:
        _pass(store, 0, only=[OTHER])
        _pass(store, 1, too=[OTHER])
        _pass(store, 2)
        _pass(store, 3, only=[OTHER])
        row = _only_row(store, tree)
        [flagged] = row.tests
        assert flagged.ref == TestRef(MODULE, OTHER)
        assert (flagged.only_observed_passes, flagged.unobserved_too_passes) == (2, 1)
        assert flagged.first_day == STARTED.date()
        assert flagged.last_day == (STARTED + timedelta(days=3)).date()
        assert flagged.likely_flake

    def test_a_test_flagged_only_under_observation_is_not_marked_a_flake(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, only=[OTHER])
        [flagged] = _only_row(store, tree).tests
        assert not flagged.likely_flake

    def test_a_test_that_only_failed_unobserved_too_is_not_in_the_table(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, too=[OTHER])
        assert flags_table(_read(store), tree) == ()


class TestFileability:
    def test_three_passes_running_is_fileable(self, store: ObservationStore, tree: Path) -> None:
        for day in range(NO_LONGER_OBSERVED_AFTER):
            _pass(store, day, only=[OTHER])
        row = _only_row(store, tree)
        assert row.hold is None
        assert row.unfileable_reason is None
        assert row.fileable

    @pytest.mark.parametrize(
        ('flagged_days', 'running'),
        [((2,), 1), ((1, 2), 2), ((0, 2), 1)],
        ids=['one', 'two', 'not-consecutive'],
    )
    def test_fewer_than_three_running_is_held_saying_how_many(
        self, store: ObservationStore, tree: Path, flagged_days: tuple[int, ...], running: int,
    ) -> None:
        for day in range(3):
            _pass(store, day, only=[OTHER] if day in flagged_days else [])
        row = _only_row(store, tree)
        assert row.hold is not None
        assert f'{running} observed pass' in row.hold
        assert str(NO_LONGER_OBSERVED_AFTER) in row.hold

    def test_a_test_not_flagged_in_the_newest_pass_is_held_saying_so_rather_than_zero_running(
        self, store: ObservationStore, tree: Path,
    ) -> None:
        _pass(store, 0, only=[OTHER])
        _pass(store, 1, only=[OTHER])
        _pass(store, 2)
        row = _only_row(store, tree)
        assert row.hold is not None
        assert '0 observed pass' not in row.hold
        assert 'newest observed pass' in row.hold
        assert str(NO_LONGER_OBSERVED_AFTER) in row.hold

    def test_a_row_with_one_parametrisation_flagged_in_the_newest_pass_counts_its_streak(
        self, store: ObservationStore, tree: Path,
    ) -> None:
        _pass(store, 0, only=[P1])
        _pass(store, 1, only=[P2])
        row = _only_row(store, tree)
        assert row.hold is not None
        assert '1 observed pass' in row.hold

    def test_a_test_the_newest_pass_carries_as_no_longer_observed_is_fileable(
        self, store: ObservationStore, tree: Path,
    ) -> None:
        _pass(store, 0, carried=[OTHER])
        row = _only_row(store, tree)
        assert row.hold is None
        assert [flagged.ref for flagged in row.tests] == [TestRef(MODULE, OTHER)]


class TestAnchor:
    def test_the_anchor_is_the_test_function_in_the_file_the_tree_holds(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, only=[P1])
        assert _only_row(store, tree).site == CodeSite('orchestrator/tests/test_a.py::TestX.test_y')

    def test_a_module_rooted_at_the_tree_takes_the_second_candidate(self, store: ObservationStore, tmp_path: Path) -> None:
        tree = tmp_path / 'flat'
        (tree / 'tests').mkdir(parents=True)
        (tree / 'tests' / 'test_a.py').write_text('')
        _pass(store, 0, only=[P1])
        assert _only_row(store, tree).site == CodeSite('tests/test_a.py::TestX.test_y')

    def test_two_parametrisations_are_one_row_summing_their_observed_seconds(
        self, store: ObservationStore, tree: Path,
    ) -> None:
        _pass(store, 0, only=[P1, P2], seconds={P1: 2.0, P2: 3.5})
        row = _only_row(store, tree)
        assert {flagged.ref for flagged in row.tests} == _refs(P1, P2)
        assert row.seconds == 5.5

    def test_a_test_with_no_observation_counts_no_seconds(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, only=[P1])
        assert _only_row(store, tree).seconds == 0.0

    def test_a_test_whose_file_the_tree_does_not_hold_is_not_fileable(
        self, store: ObservationStore, tmp_path: Path,
    ) -> None:
        _pass(store, 0, only=[P1])
        row = _only_row(store, tmp_path / 'empty')
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert 'tests/test_a.py' in row.unfileable_reason
        assert row.site_text == P1

    def test_a_flagged_file_node_is_anchored_at_its_module(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, only=['tests/test_a.py'])
        row = _only_row(store, tree)
        assert row.site == CodeSite('orchestrator/tests/test_a.py')
        assert row.unfileable_reason is None
        assert row.fileable

    def test_an_anchor_f1_refuses_is_not_fileable_rather_than_raised(self, store: ObservationStore, tree: Path) -> None:
        (tree / MODULE / 'test_b.py').write_text('')
        _pass(store, 0, only=['tests/../test_b.py::test_z'])
        row = _only_row(store, tree)
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert '..' in row.unfileable_reason
        assert 'F1 cannot write this code site' in row.unfileable_reason


class TestToDefectRow:
    def test_a_row_becomes_an_f1_row_of_table_3(self, store: ObservationStore, tree: Path) -> None:
        _pass(store, 0, only=[P1], seconds={P1: 2.0})
        row = _only_row(store, tree)
        filed = row.to_defect_row()
        assert filed.table is DefectTable.FAILS_ONLY_UNDER_OBSERVATION
        assert filed.site == CodeSite('orchestrator/tests/test_a.py::TestX.test_y')
        assert filed.tests == (f'{MODULE}::{P1}',)
        assert filed.seconds == 2.0
        assert filed.hold == row.hold
        assert 'observ' in filed.statement

    def test_a_row_that_is_not_fileable_refuses_to_become_an_f1_row(self, store: ObservationStore, tmp_path: Path) -> None:
        _pass(store, 0, only=[P1])
        row = _only_row(store, tmp_path / 'empty')
        with pytest.raises(ValueError, match='not fileable'):
            row.to_defect_row()


class TestUnobservedTooList:
    def test_the_list_is_the_newest_pass_s_failed_unobserved_too(self, store: ObservationStore) -> None:
        _pass(store, 0, too=[P1])
        _pass(store, 1, too=[OTHER, P2])
        assert unobserved_too_list(_read(store)) == tuple(sorted(_refs(OTHER, P2)))

    def test_the_list_is_empty_when_the_newest_pass_has_none(self, store: ObservationStore) -> None:
        _pass(store, 0, too=[P1])
        _pass(store, 1)
        assert unobserved_too_list(_read(store)) == ()

    def test_an_empty_store_is_no_producer_not_an_empty_list(self, store: ObservationStore) -> None:
        assert read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded()) == NoProducer()
