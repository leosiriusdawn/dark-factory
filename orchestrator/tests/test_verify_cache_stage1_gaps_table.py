"""Table 2 of the stage-1 report: where the observer could not see what tests did (A7.4, row 33)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from _stage1_report_fixtures import (
    PassSpec,
    child,
    child_access,
    child_read,
    header,
    observed_pass,
    observed_test,
    path_access,
    write_observations,
)
from df_access_classes import Connection, Row
from df_observation_file import (
    ChildAccess,
    ChildRoute,
    ChildTrace,
    FunctionId,
    Record,
    UnplacedAccess,
)

from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    TestRef,
    observation_dir,
)
from orchestrator.verify_cache.stage1.gaps_table import (
    GapsTableBuilder,
    GapsTableRow,
    ToolGap,
    WorkerSession,
)
from orchestrator.verify_cache.stage1.passes import ReadPasses, read_store
from orchestrator.verify_cache.stage1.sites import site_text

SPAWNER = FunctionId('orchestrator/src/orchestrator/run.py', 'Runner.spawn', 7)
T = 'tests/test_x.py::test_t'
T2 = 'tests/test_x.py::test_t2'
MODULE = 'orchestrator'


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path / 'store')


def _read(store: ObservationStore) -> ReadPasses:
    read = read_store(store)
    assert isinstance(read, ReadPasses)
    return read


def _table(store: ObservationStore, records: Sequence[Record]) -> tuple[GapsTableRow, ...]:
    return _table_of(store, {MODULE: records})


def _table_of(store: ObservationStore, observations: Mapping[str, Sequence[Record]]) -> tuple[GapsTableRow, ...]:
    observed_pass(store, PassSpec(observations=observations))
    return _rows(store)


def _rows(store: ObservationStore) -> tuple[GapsTableRow, ...]:
    read = _read(store)
    builder = GapsTableBuilder()
    for module in read.modules:
        builder.add(module)
    return builder.rows(read.tables_seconds)


def _ref(test: str) -> TestRef:
    return TestRef(MODULE, test)


class TestRow33:
    def test_a_child_whose_trace_was_not_final_is_a_child_not_final_row(self, store: ObservationStore) -> None:
        records = (observed_test(T, seconds=3.0, children=(child(SPAWNER, trace=ChildTrace.NOT_FINAL),)),)
        [row] = _table(store, records)
        assert row.gap is ToolGap.CHILD_NOT_FINAL
        assert row.site == SPAWNER
        assert row.site_text == site_text(SPAWNER)
        assert row.tests == frozenset({_ref(T)})
        assert row.seconds == 3.0

    def test_a_gap_at_one_site_in_two_modules_is_one_row_with_both_modules_tests(
        self, store: ObservationStore,
    ) -> None:
        not_final = (child(SPAWNER, trace=ChildTrace.NOT_FINAL),)
        observations = {
            MODULE: (observed_test(T, seconds=1.0, children=not_final),),
            'shared': (observed_test(T, seconds=2.5, children=not_final),),
        }
        [row] = _table_of(store, observations)
        assert row.gap is ToolGap.CHILD_NOT_FINAL
        assert row.site == SPAWNER
        assert row.tests == frozenset({_ref(T), TestRef('shared', T)})
        assert row.seconds == 3.5


class TestGapKinds:
    @pytest.mark.parametrize(
        ('route', 'trace', 'gap'),
        [
            (ChildRoute.SUBPROCESS, ChildTrace.MISSING, ToolGap.CHILD_TRACE_MISSING),
            (ChildRoute.SUBPROCESS, ChildTrace.UNTRACED, ToolGap.CHILD_NOT_TRACED),
            (ChildRoute.FORK, ChildTrace.UNTRACED, ToolGap.UNWRAPPED_ROUTE),
            (ChildRoute.EXEC, ChildTrace.UNTRACED, ToolGap.UNWRAPPED_ROUTE),
            (ChildRoute.SYSTEM, ChildTrace.UNTRACED, ToolGap.UNWRAPPED_ROUTE),
            (ChildRoute.POSIX_SPAWN, ChildTrace.UNTRACED, ToolGap.UNWRAPPED_ROUTE),
        ],
    )
    def test_a_child_gap_is_one_row_at_the_child_s_site(
        self, store: ObservationStore, route: ChildRoute, trace: ChildTrace, gap: ToolGap,
    ) -> None:
        [row] = _table(store, (observed_test(T, children=(child(SPAWNER, route=route, trace=trace),)),))
        assert (row.gap, row.site) == (gap, SPAWNER)

    def test_an_unplaced_access_is_an_unplaced_row(self, store: ObservationStore) -> None:
        unplaced = UnplacedAccess('Read relative path data.txt', SPAWNER, 'no working directory')
        [row] = _table(store, (observed_test(T, unplaced=(unplaced,)),))
        assert (row.gap, row.site) == (ToolGap.UNPLACED_ACCESS, SPAWNER)
        assert any('data.txt' in detail for detail in row.details)

    def test_a_defect_access_with_no_site_is_an_unplaced_row(self, store: ObservationStore) -> None:
        records = (observed_test(T, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, None),)),)
        [row] = _table(store, records)
        assert (row.gap, row.site) == (ToolGap.UNPLACED_ACCESS, None)
        assert any('/srv/data' in detail for detail in row.details)

    def test_a_child_s_defect_connection_with_no_child_site_is_an_unplaced_row(self, store: ObservationStore) -> None:
        reach = child_access(Connection('10.0.0.1', 443), Row.OTHER_CONNECTION, '/usr/bin/curl')
        [row] = _table(store, (observed_test(T, children=(child(None, accesses=(reach,)),)),))
        assert (row.gap, row.site) == (ToolGap.UNPLACED_ACCESS, None)
        assert row.tests == {TestRef(MODULE, T)}
        assert any('10.0.0.1' in detail for detail in row.details)

    @pytest.mark.parametrize(
        'reach',
        [
            child_access(Connection('10.0.0.1', 443), Row.OTHER_CONNECTION, '/usr/bin/curl'),
            child_read('/srv/data', Row.UNLISTED_OUTSIDE_PATH),
        ],
        ids=['connection-at-a-sited-child', 'path-read'],
    )
    def test_a_child_s_defect_access_table_1_places_is_no_gap(self, store: ObservationStore, reach: ChildAccess) -> None:
        site = SPAWNER if isinstance(reach.access, Connection) else None
        assert _table(store, (observed_test(T, children=(child(site, accesses=(reach,)),)),)) == ()

    def test_an_access_with_no_row_is_an_unclassified_row(self, store: ObservationStore) -> None:
        [row] = _table(store, (observed_test(T, accesses=(path_access('/srv/data', None, SPAWNER),)),))
        assert (row.gap, row.site) == (ToolGap.UNCLASSIFIED_ACCESS, SPAWNER)

    def test_a_child_access_with_no_row_is_an_unclassified_row_at_the_child_s_site(self, store: ObservationStore) -> None:
        records = (observed_test(T, children=(child(SPAWNER, accesses=(child_read('/srv/data', None),)),)),)
        [row] = _table(store, records)
        assert (row.gap, row.site) == (ToolGap.UNCLASSIFIED_ACCESS, SPAWNER)

    def test_a_child_with_unparsed_trace_lines_is_an_unparsed_row(self, store: ObservationStore) -> None:
        records = (observed_test(T, children=(child(SPAWNER, unparsed=('12 openat(... = 3',)),)),)
        [row] = _table(store, records)
        assert (row.gap, row.site) == (ToolGap.UNPARSED_TRACE, SPAWNER)

    @pytest.mark.parametrize(
        'failure',
        [{'layout_failure': 'git ls-files failed'}, {'tracer_failure': 'no strace on PATH'}],
        ids=['layout', 'tracer'],
    )
    def test_an_observer_failure_in_a_header_is_charged_to_that_file_s_tests(
        self, store: ObservationStore, failure: dict[str, str],
    ) -> None:
        run_dir = observed_pass(store, PassSpec(observations={MODULE: (observed_test(T, seconds=2.0),)}))
        write_observations(run_dir, MODULE, (observed_test(T2, seconds=5.0),), worker_header=header('gw1', **failure))
        [row] = _rows(store)
        assert row.gap is ToolGap.OBSERVER_FAILURE
        assert row.site == WorkerSession(MODULE, 'gw1')
        assert row.tests == frozenset({_ref(T2)})
        assert row.seconds == 5.0
        assert any(next(iter(failure.values())) in detail for detail in row.details)

    def test_a_torn_tail_is_an_observer_failure(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, PassSpec(observations={MODULE: (observed_test(T),)}))
        [path] = observation_dir(run_dir, PassRun.FIRST, MODULE).iterdir()
        with path.open('a') as stream:
            stream.write('{"record": "te')
        [row] = _rows(store)
        assert row.gap is ToolGap.OBSERVER_FAILURE
        assert row.site == WorkerSession(MODULE, 'gw0')
        assert row.tests == frozenset({_ref(T)})


class TestTableShape:
    def test_a_clean_pass_gives_an_empty_table(self, store: ObservationStore) -> None:
        records = (
            observed_test(
                T,
                accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, SPAWNER),),
                children=(child(SPAWNER, accesses=(child_read('/etc/hosts', Row.PLATFORM),)),),
            ),
        )
        assert _table(store, records) == ()

    def test_two_tests_at_one_gap_and_site_are_one_row_with_summed_seconds(self, store: ObservationStore) -> None:
        not_final = child(SPAWNER, trace=ChildTrace.NOT_FINAL)
        records = (
            observed_test(T, seconds=1.0, children=(not_final,)),
            observed_test(T2, seconds=2.5, children=(not_final,)),
        )
        [row] = _table(store, records)
        assert row.tests == frozenset({_ref(T), _ref(T2)})
        assert row.seconds == 3.5

    def test_rows_come_largest_first(self, store: ObservationStore) -> None:
        records = (
            observed_test(T, seconds=1.0, children=(child(SPAWNER, trace=ChildTrace.NOT_FINAL),)),
            observed_test(T2, seconds=4.0, children=(child(SPAWNER, trace=ChildTrace.MISSING),)),
        )
        assert [row.gap for row in _table(store, records)] == [ToolGap.CHILD_TRACE_MISSING, ToolGap.CHILD_NOT_FINAL]

    def test_rows_of_equal_seconds_and_gap_come_in_site_text_order(self, store: ObservationStore) -> None:
        records = (
            observed_test(
                T,
                unplaced=(UnplacedAccess('Read relative path data.txt', SPAWNER, 'no working directory'),),
                accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, None),),
            ),
        )
        rows = _table(store, records)
        assert [(row.gap, row.seconds) for row in rows] == [(ToolGap.UNPLACED_ACCESS, rows[0].seconds)] * 2
        assert [row.site for row in rows] == [None, SPAWNER]
        assert [row.site_text for row in rows] == sorted(row.site_text for row in rows)
