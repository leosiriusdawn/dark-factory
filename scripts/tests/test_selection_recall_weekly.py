"""The weekly task-role change-recall report: its pure layer (task 8403)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.red_node_attribution import DiffCause, RedNodeAttribution
from orchestrator.verify_selection import (
    FLOOR_SELECTOR,
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    TaskSelectionRecord,
)
from selection_recall_weekly import (
    MAIN_SIDE_AFTER,
    MAIN_SIDE_BEFORE,
    RUNNER_FAULT_WINDOW,
    HostSkew,
    MainHealthRed,
    WeeklyMetrics,
    cause_facts,
    render_markdown,
    resolve_test_file,
    weekly_metrics,
)

_AT = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
_TOUCHED = 'orchestrator/tests/test_touched.py'
_OTHER = 'orchestrator/tests/test_other.py'
_SIBLING = 'shared/tests/test_sibling.py'


def _occurrence(*, task_id: str = '8403', runner: str = 'laptop', observed_at: datetime = _AT) -> FlakeOccurrenceRow:
    return FlakeOccurrenceRow(
        id=1, observed_at=observed_at.isoformat(), test_id='tests/test_other.py::test_x', project_id='dark_factory',
        verdict='fails_in_isolation', call_site='merge_gate', runner=runner, merge_sha='m' * 40, task_id=task_id,
        psi_cpu_some10=None, detail='{}',
    )


def _attribution(
    occurrence_id: int,
    *,
    merge_sha: str = 'm1',
    test_file: str | None = _OTHER,
    skipped: bool | None = True,
    cause: DiffCause | None = DiffCause.DET,
) -> RedNodeAttribution:
    return RedNodeAttribution(
        occurrence_id=occurrence_id, task_id='8403', merge_sha=merge_sha, observed_at=_AT.isoformat(),
        test_file=test_file, prev_role_plan_id=None if skipped is None else 5, skipped_at_prev_role=skipped,
        skip_reason_at_prev_role=None if skipped is None else (
            SelectionReason.NARROWED_OUT if skipped else SelectionReason.TOUCHED_KEPT
        ),
        diff_caused=cause,
    )


def _narrowed_verify() -> TaskSelectionRecord:
    return TaskSelectionRecord(FLOOR_SELECTOR, (
        LegSelection('orchestrator', LegDisposition.RAN_NARROWED, (SelectedFile(_TOUCHED, SelectionReason.TOUCHED_KEPT),)),
        LegSelection('shared', LegDisposition.NOT_RUN),
    ))


def _metrics(**overrides) -> WeeklyMetrics:
    inputs = {
        'verifies': [_narrowed_verify()],
        'runtimes': {_TOUCHED: 2.0, _OTHER: 3.0, _SIBLING: 5.0},
        'attributions': [],
        'landings': 50,
        'task_role_reds': 0,
        'guard_member': lambda _sha, _path: True,
        **overrides,
    }
    return weekly_metrics(**inputs)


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


class TestCauseFacts:
    def test_windows_are_the_named_constants(self):
        expected = (timedelta(minutes=10), timedelta(hours=6), timedelta(hours=1))

        assert expected == (MAIN_SIDE_BEFORE, MAIN_SIDE_AFTER, RUNNER_FAULT_WINDOW)

    @pytest.mark.parametrize(('offset', 'expected'), [
        (-MAIN_SIDE_BEFORE, True),
        (-MAIN_SIDE_BEFORE - timedelta(seconds=1), False),
        (MAIN_SIDE_AFTER, True),
        (MAIN_SIDE_AFTER + timedelta(seconds=1), False),
        (timedelta(0), True),
    ])
    def test_main_side_is_a_same_task_main_health_red_in_window(self, offset, expected):
        main_side, _ = cause_facts(_occurrence(), [MainHealthRed('8403', _AT + offset)], [])

        assert main_side is expected

    def test_a_main_health_red_on_another_task_is_not_main_side(self):
        main_side, _ = cause_facts(_occurrence(), [MainHealthRed('9999', _AT)], [])

        assert main_side is False

    @pytest.mark.parametrize(('offset', 'expected'), [
        (-RUNNER_FAULT_WINDOW, True),
        (RUNNER_FAULT_WINDOW, True),
        (RUNNER_FAULT_WINDOW + timedelta(seconds=1), False),
        (-RUNNER_FAULT_WINDOW - timedelta(seconds=1), False),
    ])
    def test_runner_fault_is_a_skew_on_the_occurrence_runner_in_window(self, offset, expected):
        _, runner_fault = cause_facts(_occurrence(), [], [HostSkew('laptop', _AT + offset)])

        assert runner_fault is expected

    def test_a_skew_on_another_host_is_no_runner_fault(self):
        _, runner_fault = cause_facts(_occurrence(), [], [HostSkew('desktop', _AT)])

        assert runner_fault is False


class TestSkipShare:
    def test_skip_share_prices_every_verify_and_file(self):
        metrics = _metrics()

        assert metrics.skip_share_by_runtime == pytest.approx(8.0 / 10.0)
        assert metrics.cpu_saved_s == pytest.approx(8.0)
        assert metrics.seconds_by_reason == {
            SelectionReason.NARROWED_OUT: pytest.approx(3.0),
            SelectionReason.POLICY_LEG_NOT_RUN: pytest.approx(5.0),
        }

    def test_two_verifies_count_twice(self):
        metrics = _metrics(verifies=[_narrowed_verify(), _narrowed_verify()])

        assert metrics.cpu_saved_s == pytest.approx(16.0)
        assert metrics.skip_share_by_runtime == pytest.approx(0.8)

    def test_no_priced_file_has_no_share(self):
        metrics = _metrics(runtimes={})

        assert metrics.skip_share_by_runtime is None
        assert metrics.cpu_saved_s is None

    def test_no_verify_has_no_share(self):
        metrics = _metrics(verifies=[])

        assert metrics.skip_share_by_runtime is None
        assert metrics.cpu_saved_s is None


class TestEscapes:
    def test_escapes_count_per_cause_and_per_100_landings(self):
        metrics = _metrics(attributions=[
            _attribution(1, cause=DiffCause.DET),
            _attribution(2, cause=DiffCause.FLAKY),
            _attribution(3, cause=DiffCause.DET, skipped=False),
        ])

        assert metrics.escapes_by_cause == {
            DiffCause.DET: 1, DiffCause.FLAKY: 1, DiffCause.MAIN_SIDE: 0, DiffCause.RUNNER: 0,
        }
        assert metrics.escapes_per_100_landings[DiffCause.DET] == pytest.approx(2.0)
        assert metrics.escapes_per_100_landings[DiffCause.MAIN_SIDE] == pytest.approx(0.0)

    def test_extra_lane_verifies_are_distinct_merges_with_a_det_escape(self):
        metrics = _metrics(attributions=[
            _attribution(1, merge_sha='m1'),
            _attribution(2, merge_sha='m1', test_file='orchestrator/tests/test_b.py'),
            _attribution(3, merge_sha='m2'),
            _attribution(4, merge_sha='m3', cause=DiffCause.FLAKY),
        ])

        assert metrics.extra_lane_verifies == 2

    def test_zero_landings_has_no_rate(self):
        metrics = _metrics(landings=0, attributions=[_attribution(1)])

        assert all(rate is None for rate in metrics.escapes_per_100_landings.values())

    def test_unconfirmable_counts_only_as_excluded(self):
        metrics = _metrics(attributions=[_attribution(1, cause=None), _attribution(2, skipped=None, cause=None)])

        assert metrics.excluded_unconfirmable == 2
        assert sum(metrics.escapes_by_cause.values()) == 0
        assert metrics.unattributable == 0
        assert metrics.change_recall is None

    def test_an_unknown_selection_counts_only_as_unattributable(self):
        metrics = _metrics(attributions=[_attribution(1, skipped=None)])

        assert metrics.unattributable == 1
        assert sum(metrics.escapes_by_cause.values()) == 0
        assert metrics.extra_lane_verifies == 0
        assert metrics.change_recall is None


class TestChangeRecall:
    def test_recall_counts_merges_whose_det_files_the_task_role_ran(self):
        metrics = _metrics(task_role_reds=3, attributions=[
            _attribution(1, merge_sha='caught', skipped=False),
            _attribution(2, merge_sha='missed', skipped=True),
            _attribution(3, merge_sha='missed', skipped=False, test_file='orchestrator/tests/test_b.py'),
            _attribution(4, merge_sha='flaky', skipped=True, cause=DiffCause.FLAKY),
        ])

        assert metrics.change_recall == pytest.approx((3 + 1) / (3 + 2))

    def test_task_role_reds_alone_recall_everything(self):
        assert _metrics(task_role_reds=2).change_recall == pytest.approx(1.0)

    def test_no_red_anywhere_has_no_recall(self):
        assert _metrics().change_recall is None


class TestRegistryDrift:
    def test_drift_counts_distinct_escaped_files_outside_the_guard_registry(self):
        guards = {('m1', 'orchestrator/tests/test_guard.py')}
        metrics = _metrics(
            guard_member=lambda sha, path: (sha, path) in guards,
            attributions=[
                _attribution(1, merge_sha='m1', test_file=_OTHER),
                _attribution(2, merge_sha='m2', test_file=_OTHER),
                _attribution(3, merge_sha='m1', test_file='orchestrator/tests/test_guard.py'),
                _attribution(4, merge_sha='m1', test_file=_SIBLING, cause=DiffCause.FLAKY),
            ],
        )

        assert metrics.registry_drift == 1


class TestRenderMarkdown:
    def test_the_summary_names_the_project_and_the_task_role(self):
        text = render_markdown('dark_factory', _metrics(attributions=[_attribution(1)]))

        assert '| dark_factory | task |' in text

    def test_one_row_per_diff_cause(self):
        text = render_markdown('dark_factory', _metrics(attributions=[_attribution(1)]))

        rows = {line.split('|')[1].strip(): line for line in text.splitlines() if line.startswith('| ')}
        for cause in DiffCause:
            assert str(cause) in rows
        assert '| det | 1 | 2.00 |' in text

    def test_a_skip_reason_table(self):
        text = render_markdown('dark_factory', _metrics())

        assert '| narrowed_out | 3.0 |' in text
        assert '| policy_leg_not_run | 5.0 |' in text

    def test_none_renders_as_no_data_never_zero(self):
        text = render_markdown('dark_factory', _metrics(landings=0, verifies=[], attributions=[_attribution(1)]))

        assert 'no data' in text
        assert '| det | 1 | no data |' in text
