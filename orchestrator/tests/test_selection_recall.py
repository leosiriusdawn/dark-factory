"""The task-role change-recall metrics: the pure window metrics, and one window read from a real project (tasks 8403, 8396)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from _selection_recall_scene import (
    AT,
    COLD,
    FLAKY,
    OTHER,
    SCENE_MODULE,
    SIBLING,
    TOUCHED,
    RecallScene,
    attribution,
    bare_landing_project,
    logged_verify,
    metrics,
    narrowed_verify,
    occurrence,
)
from shared.project_layout import runs_db, verify_outcomes_db

from orchestrator.red_node_attribution import DiffCause, read_attributions
from orchestrator.selection_recall import (
    MAIN_SIDE_AFTER,
    MAIN_SIDE_BEFORE,
    RUNNER_FAULT_WINDOW,
    HostSkew,
    MainHealthRed,
    WindowReading,
    WouldLegSeconds,
    cause_facts,
    window_metrics,
)
from orchestrator.verify_selection import SelectionReason

pytestmark = pytest.mark.medium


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
        main_side, _ = cause_facts(occurrence(), [MainHealthRed('8403', AT + offset)], [])

        assert main_side is expected

    def test_a_main_health_red_on_another_task_is_not_main_side(self):
        main_side, _ = cause_facts(occurrence(), [MainHealthRed('9999', AT)], [])

        assert main_side is False

    @pytest.mark.parametrize(('offset', 'expected'), [
        (-RUNNER_FAULT_WINDOW, True),
        (RUNNER_FAULT_WINDOW, True),
        (RUNNER_FAULT_WINDOW + timedelta(seconds=1), False),
        (-RUNNER_FAULT_WINDOW - timedelta(seconds=1), False),
    ])
    def test_runner_fault_is_a_skew_on_the_occurrence_runner_in_window(self, offset, expected):
        _, runner_fault = cause_facts(occurrence(), [], [HostSkew('laptop', AT + offset)])

        assert runner_fault is expected

    def test_a_skew_on_another_host_is_no_runner_fault(self):
        _, runner_fault = cause_facts(occurrence(), [], [HostSkew('desktop', AT)])

        assert runner_fault is False


class TestSkipShare:
    def test_skip_share_prices_every_verify_and_file(self):
        result = metrics()

        assert result.skip_share_by_runtime == pytest.approx(8.0 / 10.0)
        assert result.cpu_saved_s == pytest.approx(8.0)
        assert result.seconds_by_reason == {
            SelectionReason.NARROWED_OUT: pytest.approx(3.0),
            SelectionReason.POLICY_LEG_NOT_RUN: pytest.approx(5.0),
        }

    def test_two_verifies_count_twice(self):
        result = metrics(verifies=[narrowed_verify(), narrowed_verify()])

        assert result.cpu_saved_s == pytest.approx(16.0)
        assert result.skip_share_by_runtime == pytest.approx(0.8)

    def test_no_priced_file_has_no_share(self):
        result = metrics(runtimes={})

        assert result.skip_share_by_runtime is None
        assert result.cpu_saved_s is None

    def test_no_verify_has_no_share(self):
        result = metrics(verifies=[])

        assert result.skip_share_by_runtime is None
        assert result.cpu_saved_s is None


class TestEscapes:
    def test_escapes_count_per_cause_and_per_100_landings(self):
        result = metrics(attributions=[
            attribution(1, cause=DiffCause.DET),
            attribution(2, cause=DiffCause.FLAKY),
            attribution(3, cause=DiffCause.DET, skipped=False),
        ])

        assert result.escapes_by_cause == {
            DiffCause.DET: 1, DiffCause.FLAKY: 1, DiffCause.MAIN_SIDE: 0, DiffCause.RUNNER: 0,
        }
        assert result.escapes_per_100_landings[DiffCause.DET] == pytest.approx(2.0)
        assert result.escapes_per_100_landings[DiffCause.MAIN_SIDE] == pytest.approx(0.0)

    def test_extra_lane_verifies_are_distinct_merges_with_a_det_escape(self):
        result = metrics(attributions=[
            attribution(1, merge_sha='m1'),
            attribution(2, merge_sha='m1', test_file='orchestrator/tests/test_b.py'),
            attribution(3, merge_sha='m2'),
            attribution(4, merge_sha='m3', cause=DiffCause.FLAKY),
        ])

        assert result.extra_lane_verifies == 2

    def test_zero_landings_has_no_rate(self):
        result = metrics(landings=0, attributions=[attribution(1)])

        assert all(rate is None for rate in result.escapes_per_100_landings.values())

    def test_unconfirmable_counts_only_as_excluded(self):
        result = metrics(attributions=[attribution(1, cause=None), attribution(2, skipped=None, cause=None)])

        assert result.excluded_unconfirmable == 2
        assert sum(result.escapes_by_cause.values()) == 0
        assert result.unattributable == 0
        assert result.change_recall is None

    def test_an_unknown_selection_counts_only_as_unattributable(self):
        result = metrics(attributions=[attribution(1, skipped=None)])

        assert result.unattributable == 1
        assert sum(result.escapes_by_cause.values()) == 0
        assert result.extra_lane_verifies == 0
        assert result.change_recall is None


class TestChangeRecall:
    def test_recall_counts_merges_whose_det_files_the_task_role_ran(self):
        result = metrics(task_role_reds=3, attributions=[
            attribution(1, merge_sha='caught', skipped=False),
            attribution(2, merge_sha='missed', skipped=True),
            attribution(3, merge_sha='missed', skipped=False, test_file='orchestrator/tests/test_b.py'),
            attribution(4, merge_sha='flaky', skipped=True, cause=DiffCause.FLAKY),
        ])

        assert result.change_recall == pytest.approx((3 + 1) / (3 + 2))

    def test_task_role_reds_alone_recall_everything(self):
        assert metrics(task_role_reds=2).change_recall == pytest.approx(1.0)

    def test_no_red_anywhere_has_no_recall(self):
        assert metrics().change_recall is None

    def test_no_task_role_red_count_has_no_recall(self):
        result = metrics(task_role_reds=None, attributions=[attribution(1, skipped=False)])

        assert result.change_recall is None


class TestMergeSideRecall:
    def test_merge_side_recall_counts_only_det_red_merges(self):
        result = metrics(task_role_reds=30, attributions=[
            attribution(1, merge_sha='caught', skipped=False),
            attribution(2, merge_sha='missed', skipped=True),
            attribution(3, merge_sha='missed', skipped=False, test_file='orchestrator/tests/test_b.py'),
            attribution(4, merge_sha='flaky', skipped=True, cause=DiffCause.FLAKY),
        ])

        assert result.merge_side_recall == pytest.approx(1 / 2)

    def test_it_needs_no_task_role_red_count(self):
        result = metrics(task_role_reds=None, attributions=[attribution(1, skipped=False)])

        assert result.merge_side_recall == pytest.approx(1.0)

    def test_no_det_red_merge_has_no_merge_side_recall(self):
        result = metrics(task_role_reds=4, attributions=[attribution(1, cause=DiffCause.FLAKY)])

        assert result.merge_side_recall is None


class TestRegistryDrift:
    def test_drift_counts_distinct_escaped_files_outside_the_guard_registry(self):
        guards = {('m1', 'orchestrator/tests/test_guard.py')}
        result = metrics(
            guard_member=lambda sha, path: (sha, path) in guards,
            attributions=[
                attribution(1, merge_sha='m1', test_file=OTHER),
                attribution(2, merge_sha='m2', test_file=OTHER),
                attribution(3, merge_sha='m1', test_file='orchestrator/tests/test_guard.py'),
                attribution(4, merge_sha='m1', test_file=SIBLING, cause=DiffCause.FLAKY),
            ],
        )

        assert result.registry_drift == 1


class TestWouldBeSelection:
    def test_a_window_with_no_logging_selector_has_no_would_be_metrics(self):
        result = metrics(attributions=[attribution(1, would_skip=True)])

        assert result.would_escapes_by_cause is None
        assert result.would_escapes_per_100_landings is None
        assert result.would_seconds_by_leg is None

    def test_would_escapes_are_labelled_reds_the_selector_would_have_skipped(self):
        result = metrics(verifies=[logged_verify()], attributions=[
            attribution(1, would_skip=True),
            attribution(2, would_skip=False),
            attribution(3, cause=DiffCause.FLAKY, would_skip=True),
            attribution(4, would_skip=None),
            attribution(5, cause=None, would_skip=True),
        ])

        assert result.would_escapes_by_cause == {
            DiffCause.DET: 1, DiffCause.FLAKY: 1, DiffCause.MAIN_SIDE: 0, DiffCause.RUNNER: 0,
        }
        assert result.would_escapes_per_100_landings is not None
        assert result.would_escapes_per_100_landings[DiffCause.DET] == pytest.approx(2.0)
        assert result.would_escapes_per_100_landings[DiffCause.RUNNER] == pytest.approx(0.0)

    def test_zero_landings_has_no_would_rate(self):
        result = metrics(verifies=[logged_verify()], landings=0, attributions=[attribution(1, would_skip=True)])

        assert result.would_escapes_per_100_landings is not None
        assert all(rate is None for rate in result.would_escapes_per_100_landings.values())

    def test_each_would_be_leg_prices_what_it_would_skip_and_add(self):
        result = metrics(verifies=[logged_verify()], runtimes={TOUCHED: 2.0, OTHER: 3.0, SIBLING: 5.0, COLD: 7.0})

        assert result.would_seconds_by_leg == {
            'orchestrator': WouldLegSeconds(would_skip_s=pytest.approx(7.0), would_add_s=pytest.approx(3.0)),
        }

    def test_only_the_logged_records_are_priced(self):
        result = metrics(
            verifies=[narrowed_verify(), logged_verify(), logged_verify()], runtimes={OTHER: 3.0, COLD: 7.0},
        )

        assert result.would_seconds_by_leg == {
            'orchestrator': WouldLegSeconds(would_skip_s=pytest.approx(14.0), would_add_s=pytest.approx(6.0)),
        }


def _window(scene: RecallScene, runtimes: dict[str, float]) -> WindowReading:
    return window_metrics(
        scene.root, since=datetime.fromisoformat(scene.since), until=datetime.fromisoformat(scene.until),
        runtimes=runtimes, prefixes=(SCENE_MODULE.prefix,),
    )


@pytest.fixture(scope='module')
def scene(tmp_path_factory: pytest.TempPathFactory) -> RecallScene:
    return RecallScene(tmp_path_factory.mktemp('recall') / 'project')


@pytest.fixture(scope='module')
def reading(scene: RecallScene) -> WindowReading:
    return _window(scene, {TOUCHED: 2.0, OTHER: 3.0})


class TestWindowMetrics:
    def test_each_labelled_red_is_attributed_to_the_task_verify_before_it(self, scene, reading):
        rows = [row for row in reading.attributions if row.diff_caused is not None]

        assert [(row.task_id, row.test_file, row.diff_caused) for row in rows] == [
            ('A', OTHER, DiffCause.DET),
            ('A', TOUCHED, DiffCause.DET),
            ('B', FLAKY, DiffCause.MAIN_SIDE),
        ]
        assert [row.prev_role_plan_id for row in rows] == [
            scene.verify_ids['A'], scene.verify_ids['A'], scene.verify_ids['B'],
        ]
        assert [row.skipped_at_prev_role for row in rows] == [True, False, True]
        assert {row.merge_sha for row in rows} == {scene.merge_sha}

    def test_the_unconfirmable_red_is_returned_unlabelled(self, reading):
        unlabelled = [row for row in reading.attributions if row.diff_caused is None]

        assert [(row.task_id, row.test_file) for row in unlabelled] == [('A', OTHER)]
        assert reading.metrics.excluded_unconfirmable == 1

    def test_the_window_counts_escapes_landings_and_drift(self, reading):
        result = reading.metrics

        assert result.landings == 2
        assert result.escapes_by_cause[DiffCause.DET] == 1
        assert result.escapes_by_cause[DiffCause.MAIN_SIDE] == 1
        assert result.escapes_per_100_landings[DiffCause.DET] == pytest.approx(50.0)
        assert result.extra_lane_verifies == 1
        assert result.registry_drift == 1

    def test_task_role_reds_are_the_distinct_red_task_stage_runs(self, reading):
        result = reading.metrics

        assert result.task_role_reds == 1
        assert result.change_recall == pytest.approx(0.5)
        assert result.merge_side_recall == pytest.approx(0.0)

    def test_the_skip_share_prices_the_given_runtimes(self, reading):
        assert reading.metrics.verifies == 2
        assert reading.metrics.skip_share_by_runtime == pytest.approx(0.6)

    def test_with_no_runtimes_only_the_runtime_metrics_are_missing(self, scene):
        result = _window(scene, {}).metrics

        assert result.skip_share_by_runtime is None
        assert result.cpu_saved_s is None
        assert result.escapes_by_cause[DiffCause.DET] == 1
        assert result.change_recall == pytest.approx(0.5)
        assert result.merge_side_recall == pytest.approx(0.0)
        assert result.registry_drift == 1

    def test_reading_a_window_records_no_attribution(self, scene, reading):
        assert read_attributions(runs_db(scene.root)) == []


def test_a_project_without_an_outcome_store_has_no_task_role_red_count(tmp_path):
    root = bare_landing_project(tmp_path / 'no-outcomes')
    until = datetime.now(UTC)

    result = window_metrics(
        root, since=until - timedelta(days=7), until=until, runtimes={}, prefixes=(),
    ).metrics

    assert result.landings == 1
    assert result.task_role_reds is None
    assert result.change_recall is None
    assert not verify_outcomes_db(root).exists()
