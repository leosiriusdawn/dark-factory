"""Merge-gate red nodes attributed to the task-role selection before them and to their cause (task 8403)."""

from __future__ import annotations

import logging
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeOccurrenceRow,
    FlakeSuppression,
    FlakeVerdict,
    ensure_schema,
    read_occurrences,
    record_flake_occurrence,
)
from orchestrator.red_node_attribution import (
    DiffCause,
    PrevRoleSelection,
    RedNodeAttribution,
    attribute_red_node,
    diff_cause,
    read_attributions,
    record_attributions,
    resolve_test_file,
)
from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    TaskSelectionRecord,
)

pytestmark = pytest.mark.medium

_TOUCHED = 'orchestrator/tests/test_touched.py'
_NARROWED_OUT = 'orchestrator/tests/test_other.py'
_PARTLY_RUN = 'orchestrator/tests/test_screened.py'
_COLD = 'orchestrator/tests/test_cold.py'
_OBSERVED_AT = '2026-12-01T10:00:00+00:00'


def _occurrence(db: Path, verdict: FlakeVerdict, test_id: str = 'tests/test_other.py::test_x') -> FlakeOccurrenceRow:
    record_flake_occurrence(
        db, 'dark_factory',
        FlakeSuppression(
            verdict=verdict, test_ids=(test_id,), observed_at=_OBSERVED_AT, call_site=FlakeCallSite.merge_gate,
            runner='local', psi_cpu_some10=None,
            unconfirmable_reason='no rerun' if verdict is FlakeVerdict.unconfirmable else None,
        ),
        merge_sha='m' * 40, task_id='8403',
    )
    return next(row for row in read_occurrences(db) if row.test_id == test_id)


def _prev(event_id: int = 77) -> PrevRoleSelection:
    record = TaskSelectionRecord(FLOOR_SELECTOR, (
        LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (
            SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
        )),
    ))
    return PrevRoleSelection(event_id=event_id, record=record)


def _logged_prev(event_id: int = 78) -> PrevRoleSelection:
    """_prev's selection under a logging selector that would also keep _NARROWED_OUT."""
    selector = SelectorContext(
        'task-c1-v1', SelectorMode.LOG, 'g' * 40, 'r' * 64, 28,
        would_select=(LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (
            SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),
            SelectedFile(_NARROWED_OUT, SelectionReason.WINDOW_KEPT),
        )),),
        full_reasons={},
    )
    return PrevRoleSelection(event_id, TaskSelectionRecord(selector, _prev().record.legs))


@pytest.fixture
def db(tmp_path: Path) -> Path:
    path = tmp_path / 'data' / 'orchestrator' / 'runs.db'
    ensure_schema(path)
    return path


class TestResolveTestFile:
    def test_a_module_relative_id_resolves_under_its_module(self):
        exists = {'orchestrator/tests/test_x.py'}.__contains__

        assert resolve_test_file('tests/test_x.py::t', ('orchestrator', 'shared'), exists) == 'orchestrator/tests/test_x.py'

    def test_a_repo_relative_id_resolves_as_is(self):
        exists = {'scripts/tests/test_y.py'}.__contains__

        assert resolve_test_file('scripts/tests/test_y.py::C::t[p]', ('orchestrator',), exists) == 'scripts/tests/test_y.py'

    def test_no_existing_candidate_is_unresolved(self):
        assert resolve_test_file('tests/test_x.py::t', ('orchestrator',), lambda _path: False) is None

    def test_an_ambiguous_id_is_unresolved(self):
        exists = {'orchestrator/tests/test_x.py', 'shared/tests/test_x.py'}.__contains__

        assert resolve_test_file('tests/test_x.py::t', ('orchestrator', 'shared'), exists) is None

    def test_the_root_module_adds_no_second_candidate(self):
        exists = {'tests/test_x.py'}.__contains__

        assert resolve_test_file('tests/test_x.py::t', ('', 'orchestrator'), exists) == 'tests/test_x.py'


class TestDiffCause:
    @pytest.mark.parametrize(('verdict', 'expected'), [
        (FlakeVerdict.fails_in_isolation, DiffCause.DET),
        (FlakeVerdict.passes_in_isolation, DiffCause.FLAKY),
    ])
    def test_the_verdict_decides_without_a_side_cause(self, verdict, expected):
        assert diff_cause(verdict, main_side=False, runner_fault=False) is expected

    @pytest.mark.parametrize('verdict', [FlakeVerdict.fails_in_isolation, FlakeVerdict.passes_in_isolation])
    def test_main_side_overrides_the_verdict(self, verdict):
        assert diff_cause(verdict, main_side=True, runner_fault=False) is DiffCause.MAIN_SIDE

    @pytest.mark.parametrize('main_side', [False, True])
    @pytest.mark.parametrize('verdict', [FlakeVerdict.fails_in_isolation, FlakeVerdict.passes_in_isolation])
    def test_a_runner_fault_overrides_everything(self, verdict, main_side):
        assert diff_cause(verdict, main_side=main_side, runner_fault=True) is DiffCause.RUNNER

    @pytest.mark.parametrize(('main_side', 'runner_fault'), [(False, False), (True, False), (False, True), (True, True)])
    def test_unconfirmable_never_enters_a_window(self, main_side, runner_fault):
        assert diff_cause(FlakeVerdict.unconfirmable, main_side=main_side, runner_fault=runner_fault) is None

    def test_an_unknown_verdict_is_none_and_warns(self, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.red_node_attribution'):
            assert diff_cause('fails_sometimes', main_side=False, runner_fault=False) is None

        assert 'fails_sometimes' in caplog.text


class TestAttributeRedNode:
    def test_a_narrowed_out_file_was_skipped(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)

        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_prev(), main_side=False, runner_fault=False,
        )

        assert attribution == RedNodeAttribution(
            occurrence_id=occurrence.id, task_id='8403', merge_sha='m' * 40, observed_at=_OBSERVED_AT,
            test_file=_NARROWED_OUT, prev_role_plan_id=77, skipped_at_prev_role=True,
            skip_reason_at_prev_role=SelectionReason.NARROWED_OUT, diff_caused=DiffCause.DET,
        )

    def test_a_touched_file_was_selected(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation, 'tests/test_touched.py::test_y')

        attribution = attribute_red_node(occurrence, test_file=_TOUCHED, prev=_prev(), main_side=True, runner_fault=False)

        assert attribution.skipped_at_prev_role is False
        assert attribution.skip_reason_at_prev_role is SelectionReason.TOUCHED_KEPT
        assert attribution.diff_caused is DiffCause.MAIN_SIDE

    def _partly_run_prev(self) -> PrevRoleSelection:
        return PrevRoleSelection(77, TaskSelectionRecord(FLOOR_SELECTOR, (
            LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (
                SelectedFile(_PARTLY_RUN, SelectionReason.REPO_WIDE_KEPT, (f'{_PARTLY_RUN}::test_pinned',)),
            )),
        )))

    def test_a_test_a_partly_run_file_did_not_run_was_skipped(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation, 'tests/test_screened.py::test_other[1]')

        attribution = attribute_red_node(
            occurrence, test_file=_PARTLY_RUN, prev=self._partly_run_prev(), main_side=False, runner_fault=False,
        )

        assert attribution.skipped_at_prev_role is True
        assert attribution.skip_reason_at_prev_role is SelectionReason.NARROWED_OUT

    def test_a_test_a_partly_run_file_ran_was_selected(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation, 'tests/test_screened.py::test_pinned[1]')

        attribution = attribute_red_node(
            occurrence, test_file=_PARTLY_RUN, prev=self._partly_run_prev(), main_side=False, runner_fault=False,
        )

        assert attribution.skipped_at_prev_role is False
        assert attribution.skip_reason_at_prev_role is SelectionReason.REPO_WIDE_KEPT

    def test_no_prior_task_verify_is_unknown_not_selected(self, db):
        occurrence = _occurrence(db, FlakeVerdict.passes_in_isolation)

        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=None, main_side=False, runner_fault=False,
        )

        assert attribution.occurrence_id == occurrence.id
        assert attribution.skipped_at_prev_role is None
        assert attribution.skip_reason_at_prev_role is None
        assert attribution.prev_role_plan_id is None
        assert attribution.diff_caused is DiffCause.FLAKY

    def test_an_unresolved_file_is_unknown_not_selected(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)

        attribution = attribute_red_node(occurrence, test_file=None, prev=_prev(), main_side=False, runner_fault=False)

        assert attribution.occurrence_id == occurrence.id
        assert attribution.test_file is None
        assert attribution.skipped_at_prev_role is None
        assert attribution.skip_reason_at_prev_role is None

    def test_an_off_selector_leaves_the_would_be_unknown(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)

        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_prev(), main_side=False, runner_fault=False,
        )

        assert attribution.would_skip_at_prev_role is None
        assert attribution.would_reason_at_prev_role is None

    def test_a_logging_selector_records_a_file_it_would_have_kept(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)

        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_logged_prev(), main_side=False, runner_fault=False,
        )

        assert attribution.skipped_at_prev_role is True
        assert attribution.would_skip_at_prev_role is False
        assert attribution.would_reason_at_prev_role is SelectionReason.WINDOW_KEPT

    def test_a_logging_selector_records_a_file_it_would_have_skipped(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation, 'tests/test_cold.py::test_z')

        attribution = attribute_red_node(
            occurrence, test_file=_COLD, prev=_logged_prev(), main_side=False, runner_fault=False,
        )

        assert attribution.would_skip_at_prev_role is True
        assert attribution.would_reason_at_prev_role is SelectionReason.UNREACHABLE

    def test_the_attribution_keys_on_the_file_not_the_test_id(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)

        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_prev(), main_side=False, runner_fault=False,
        )

        assert occurrence.test_id not in {
            value for value in vars(attribution).values() if isinstance(value, str)
        }


class TestAttributionTable:
    def _attribution(self, db: Path, cause: DiffCause | None) -> RedNodeAttribution:
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)
        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_prev(), main_side=False, runner_fault=False,
        )
        return RedNodeAttribution(**{**vars(attribution), 'diff_caused': cause})

    def test_recorded_rows_read_back_typed(self, db):
        attribution = self._attribution(db, DiffCause.DET)

        record_attributions(db, [attribution])

        assert read_attributions(db, since='2026-12-01T00:00:00+00:00') == [attribution]

    def test_since_bounds_the_read(self, db):
        record_attributions(db, [self._attribution(db, DiffCause.DET)])

        assert read_attributions(db, since='2026-12-02T00:00:00Z') == []

    def test_an_unknown_attribution_round_trips(self, db):
        occurrence = _occurrence(db, FlakeVerdict.unconfirmable)
        attribution = attribute_red_node(occurrence, test_file=None, prev=None, main_side=False, runner_fault=False)

        record_attributions(db, [attribution])

        assert read_attributions(db) == [attribution]

    def test_a_late_verdict_reattributes_in_place(self, db):
        first = self._attribution(db, DiffCause.DET)
        record_attributions(db, [first])

        record_attributions(db, [RedNodeAttribution(**{**vars(first), 'diff_caused': DiffCause.MAIN_SIDE})])

        rows = read_attributions(db)
        assert len(rows) == 1
        assert rows[0].diff_caused is DiffCause.MAIN_SIDE


_PRE_WOULD_BE_SCHEMA = """\
CREATE TABLE red_node_attribution (
    occurrence_id             INTEGER PRIMARY KEY,
    task_id                   TEXT,
    merge_sha                 TEXT,
    observed_at               TEXT NOT NULL,
    test_file                 TEXT,
    prev_role_plan_id         INTEGER,
    skipped_at_prev_role      INTEGER,
    skip_reason_at_prev_role  TEXT,
    diff_caused               TEXT,
    attributed_at             TEXT NOT NULL
);
"""


class TestWouldBeColumns:
    def test_a_logged_attribution_round_trips(self, db):
        occurrence = _occurrence(db, FlakeVerdict.fails_in_isolation)
        attribution = attribute_red_node(
            occurrence, test_file=_NARROWED_OUT, prev=_logged_prev(), main_side=False, runner_fault=False,
        )

        record_attributions(db, [attribution])

        assert read_attributions(db) == [attribution]

    def test_a_table_predating_the_would_be_columns_gains_them_and_keeps_its_rows(self, tmp_path):
        db = tmp_path / 'runs.db'
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.executescript(_PRE_WOULD_BE_SCHEMA)
            conn.execute(
                'INSERT INTO red_node_attribution VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (7, '8403', 'm' * 40, _OBSERVED_AT, _NARROWED_OUT, 77, 1, 'narrowed_out', 'det', _OBSERVED_AT),
            )

        rows = read_attributions(db)

        assert rows == [RedNodeAttribution(
            occurrence_id=7, task_id='8403', merge_sha='m' * 40, observed_at=_OBSERVED_AT,
            test_file=_NARROWED_OUT, prev_role_plan_id=77, skipped_at_prev_role=True,
            skip_reason_at_prev_role=SelectionReason.NARROWED_OUT, diff_caused=DiffCause.DET,
            would_skip_at_prev_role=None, would_reason_at_prev_role=None,
        )]
        with closing(sqlite3.connect(db)) as conn:
            columns = {row[1] for row in conn.execute('PRAGMA table_info(red_node_attribution)')}
        assert {'would_skip_at_prev_role', 'would_reason_at_prev_role'} <= columns

    def test_a_migrated_table_records_the_would_be(self, tmp_path):
        db = tmp_path / 'runs.db'
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.executescript(_PRE_WOULD_BE_SCHEMA)
        ensure_schema(db)
        attribution = attribute_red_node(
            _occurrence(db, FlakeVerdict.fails_in_isolation), test_file=_NARROWED_OUT, prev=_logged_prev(),
            main_side=False, runner_fault=False,
        )

        assert record_attributions(db, [attribution]) == 1
        assert read_attributions(db) == [attribution]


class TestNeverRaises:
    def test_recording_into_an_unopenable_path_returns_none_and_warns(self, db, tmp_path, caplog):
        attribution = attribute_red_node(
            _occurrence(db, FlakeVerdict.fails_in_isolation), test_file=None, prev=None,
            main_side=False, runner_fault=False,
        )
        directory = tmp_path / 'not-a-db'
        directory.mkdir()

        with caplog.at_level(logging.WARNING, logger='orchestrator.red_node_attribution'):
            assert record_attributions(directory, [attribution]) is None

        assert str(directory) in caplog.text

    def test_reading_a_db_without_the_table_returns_nothing(self, db):
        assert read_attributions(db) == []

    def test_reading_an_unopenable_path_returns_nothing(self, tmp_path):
        directory = tmp_path / 'not-a-db'
        directory.mkdir()

        assert read_attributions(directory) == []
