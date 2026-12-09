"""The weekly task-role change-recall report: its pure layer, and one end-to-end pass (task 8403)."""

from __future__ import annotations

import subprocess
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from orchestrator.config import ModuleConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeOccurrenceRow,
    FlakeSuppression,
    FlakeVerdict,
    record_flake_occurrence,
)
from orchestrator.red_node_attribution import DiffCause, RedNodeAttribution, read_attributions
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import VerifySite, workflow_verify_event_data
from orchestrator.verify_outcome_store import NodeExecution, Outcome, RunIdentity, Stage, record_leg
from orchestrator.verify_plan import derive_verify_plan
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
    main,
    render_markdown,
    resolve_test_file,
    weekly_metrics,
)
from shared.project_layout import runs_db, verify_outcomes_db
from suite_census_fixtures import git_tree, junit_xml, write_gz

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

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

    def test_no_task_role_red_count_has_no_recall(self):
        metrics = _metrics(task_role_reds=None, attributions=[_attribution(1, skipped=False)])

        assert metrics.change_recall is None


class TestMergeSideRecall:
    def test_merge_side_recall_counts_only_det_red_merges(self):
        metrics = _metrics(task_role_reds=30, attributions=[
            _attribution(1, merge_sha='caught', skipped=False),
            _attribution(2, merge_sha='missed', skipped=True),
            _attribution(3, merge_sha='missed', skipped=False, test_file='orchestrator/tests/test_b.py'),
            _attribution(4, merge_sha='flaky', skipped=True, cause=DiffCause.FLAKY),
        ])

        assert metrics.merge_side_recall == pytest.approx(1 / 2)

    def test_it_needs_no_task_role_red_count(self):
        metrics = _metrics(task_role_reds=None, attributions=[_attribution(1, skipped=False)])

        assert metrics.merge_side_recall == pytest.approx(1.0)

    def test_no_det_red_merge_has_no_merge_side_recall(self):
        metrics = _metrics(task_role_reds=4, attributions=[_attribution(1, cause=DiffCause.FLAKY)])

        assert metrics.merge_side_recall is None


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

    def test_an_unknown_task_role_red_count_renders_as_no_data(self):
        summary = _summary(render_markdown('dark_factory', _metrics(task_role_reds=None)))

        assert summary['task-role reds'] == 'no data'
        assert summary['change recall'] == 'no data'

    def test_merge_side_recall_renders_beside_change_recall(self):
        summary = _summary(render_markdown('dark_factory', _metrics(
            task_role_reds=None, attributions=[_attribution(1, skipped=False), _attribution(2, merge_sha='m2')],
        )))

        assert summary['merge-side recall'] == '50.00%'


_E2E_TOUCHED = 'orchestrator/tests/test_touched.py'
_E2E_OTHER = 'orchestrator/tests/test_other.py'
_E2E_FLAKY = 'orchestrator/tests/test_flaky.py'
_E2E_GUARD = 'orchestrator/tests/test_guard.py'
_E2E_SOURCE = 'orchestrator/src/orchestrator/core.py'
_E2E_TREE = {
    'orchestrator/orchestrator.yaml': '',
    _E2E_SOURCE: 'X = 1\n',
    _E2E_TOUCHED: 'def test_touched():\n    pass\n',
    _E2E_OTHER: 'def test_other():\n    pass\n',
    _E2E_FLAKY: 'def test_flaky():\n    pass\n',
    _E2E_GUARD: 'import pytest\npytestmark = pytest.mark.whole_tree_guard\n\n\ndef test_tree():\n    pass\n',
}
_E2E_MODULE = ModuleConfig(prefix='orchestrator', test_command='uv run --project orchestrator pytest orchestrator/tests')


def _task_verify_data() -> dict:
    plan = derive_verify_plan(
        [_E2E_SOURCE, _E2E_TOUCHED], [_E2E_MODULE], None, _E2E_TREE.get, role='task',
        list_pkg_tests=lambda prefix: sorted(path for path in _E2E_TREE if path.startswith(f'{prefix}/tests/')),
    )
    result = VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='', plan=plan.to_dict(), duration_secs=4.0,
    )
    return workflow_verify_event_data(
        True, tip_sha='t' * 40, base_sha='b' * 40, branch='task/x', result=result, site=VerifySite.IMPLEMENT,
        runner='local',
    )


def _red(root: Path, task_id: str, test_id: str, verdict: FlakeVerdict, at: datetime, merge_sha: str, runner: str) -> None:
    record_flake_occurrence(
        runs_db(root), 'fixture',
        FlakeSuppression(
            verdict=verdict, test_ids=(test_id,), observed_at=at.isoformat(), call_site=FlakeCallSite.merge_gate,
            runner=runner, psi_cpu_some10=None,
            unconfirmable_reason='could not re-run' if verdict is FlakeVerdict.unconfirmable else None,
        ),
        merge_sha=merge_sha, task_id=task_id,
    )


class _Project:
    def __init__(self, root: Path) -> None:
        git_tree(root, _E2E_TREE)
        self.root = root
        self.merge_sha = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=root, check=True, capture_output=True, text=True,
        ).stdout.strip()
        store = EventStore(runs_db(root), run_id='weekly-fixture')
        self.verify_ids = {
            task: store.emit(EventType.workflow_verify, task_id=task, data=_task_verify_data()) for task in ('A', 'B')
        }
        for task in ('A', 'B'):
            store.emit(EventType.merge_attempt, task_id=task, data={'outcome': 'done'})
        store.emit(EventType.merge_attempt, task_id='B', data={'outcome': 'main_health_red'})
        store.emit(EventType.verify_host_skew, data={'host': 'laptop', 'kind': 'disk_full'})
        now = datetime.now(UTC)
        self.since = (now - timedelta(minutes=1)).isoformat()
        self.until = (now + timedelta(hours=1)).isoformat()
        sha = self.merge_sha
        _red(root, 'A', 'tests/test_other.py::test_other', FlakeVerdict.fails_in_isolation, now + timedelta(minutes=1), sha, 'local')
        _red(root, 'A', 'tests/test_touched.py::test_touched', FlakeVerdict.fails_in_isolation, now + timedelta(minutes=2), sha, 'local')
        _red(root, 'B', 'tests/test_flaky.py::test_flaky', FlakeVerdict.passes_in_isolation, now + timedelta(minutes=3), sha, 'local')
        _red(root, 'A', 'tests/test_other.py::test_other', FlakeVerdict.unconfirmable, now + timedelta(minutes=4), sha, 'laptop')
        self._record_task_outcomes(root, now)
        write_gz(
            root / 'data' / 'verify-logs' / 'A' / 'attempt-1.orchestrator.junit-20261201T000000_1Z.xml.gz',
            junit_xml(now.isoformat(), [
                ('tests.test_touched', 'test_touched', 2.0, 'pass'),
                ('tests.test_other', 'test_other', 3.0, 'pass'),
            ]),
        )

    @staticmethod
    def _record_task_outcomes(root: Path, now: datetime) -> None:
        """One red task-stage run failing twice, one green task-stage run, and one red merge-stage run."""
        runs = [
            (Stage.TASK, 'red-task', [Outcome.FAIL, Outcome.ERROR]),
            (Stage.TASK, 'green-task', [Outcome.PASS, Outcome.PASS]),
            (Stage.MERGE, 'red-merge', [Outcome.FAIL, Outcome.PASS]),
        ]
        for stage, run_key, outcomes in runs:
            identity = RunIdentity(
                run_key, stage, 'local', 'A', 1, 't' * 40, 'b' * 40 if stage is Stage.TASK else None, None,
            )
            executions = [
                NodeExecution(
                    f'orchestrator/tests/test_touched.py::test_{index}', outcome, 1.0,
                    exc_type='AssertionError' if outcome is not Outcome.PASS else None,
                )
                for index, outcome in enumerate(outcomes)
            ]
            assert record_leg(
                verify_outcomes_db(root), identity, leg='orchestrator', segment=None, executions=executions,
                recorded_at=now,
            )

    def run(self, out: Path, *, until: str | None = None) -> int:
        return main([
            '--project-root', str(self.root), '--until', until or self.until, '--days', '7', '--out', str(out),
        ])


def _summary(text: str) -> dict[str, str]:
    lines = [line for line in text.splitlines() if line.startswith('| ')]
    header = [cell.strip() for cell in lines[0].strip('|').split('|')]
    values = [cell.strip() for cell in lines[2].strip('|').split('|')]
    return dict(zip(header, values, strict=True))


@pytest.fixture(scope='module')
def project(tmp_path_factory: pytest.TempPathFactory) -> _Project:
    return _Project(tmp_path_factory.mktemp('weekly') / 'project')


@pytest.fixture(scope='module')
def report(project: _Project, tmp_path_factory: pytest.TempPathFactory) -> str:
    out = tmp_path_factory.mktemp('report') / 'weekly.md'
    assert project.run(out) == 0
    return out.read_text()


class TestWeeklyPass:
    def test_the_report_counts_the_det_escape_and_its_rate(self, report):
        assert '| det | 1 | 50.00 |' in report
        assert '| main_side | 1 | 50.00 |' in report

    def test_the_summary_row(self, report):
        summary = _summary(report)

        assert summary['project'] == 'project'
        assert summary['role'] == 'task'
        assert summary['landings'] == '2'
        assert summary['extra lane verifies'] == '1'
        assert summary['registry drift'] == '1'
        assert summary['excluded unconfirmable'] == '1'
        assert summary['skip share (runtime)'] == '60.00%'
        assert summary['task-role reds'] == '1'
        assert summary['change recall'] == '50.00%'
        assert summary['merge-side recall'] == '0.00%'

    def test_an_until_with_a_non_utc_offset_keeps_rows_at_the_window_start(self, project, tmp_path):
        until = (datetime.fromisoformat(project.since) + timedelta(days=7)).astimezone(timezone(timedelta(hours=5)))
        out = tmp_path / 'offset.md'

        assert project.run(out, until=until.isoformat()) == 0

        summary = _summary(out.read_text())
        assert summary['landings'] == '2'
        assert summary['task-role reds'] == '1'

    def test_one_attribution_per_labelled_red(self, project, report):
        rows = read_attributions(runs_db(project.root), since=project.since)

        assert [(row.task_id, row.test_file, row.diff_caused) for row in rows] == [
            ('A', _E2E_OTHER, DiffCause.DET),
            ('A', _E2E_TOUCHED, DiffCause.DET),
            ('B', _E2E_FLAKY, DiffCause.MAIN_SIDE),
        ]
        assert [row.prev_role_plan_id for row in rows] == [
            project.verify_ids['A'], project.verify_ids['A'], project.verify_ids['B'],
        ]
        assert [row.skipped_at_prev_role for row in rows] == [True, False, True]
        assert {row.merge_sha for row in rows} == {project.merge_sha}

    def test_a_second_pass_leaves_the_same_rows(self, project, report, tmp_path):
        before = read_attributions(runs_db(project.root), since=project.since)

        assert project.run(tmp_path / 'again.md') == 0

        assert read_attributions(runs_db(project.root), since=project.since) == before

    def test_a_project_without_an_outcome_store_has_no_task_role_red_count(self, tmp_path):
        root = git_tree(tmp_path / 'no-outcomes', {'README.md': 'x\n'})
        EventStore(runs_db(root), run_id='weekly-fixture').emit(
            EventType.merge_attempt, task_id='A', data={'outcome': 'done'},
        )
        out = tmp_path / 'out.md'

        assert main(['--project-root', str(root), '--out', str(out)]) == 0

        summary = _summary(out.read_text())
        assert summary['task-role reds'] == 'no data'
        assert summary['change recall'] == 'no data'
        assert not verify_outcomes_db(root).exists()

    def test_a_project_without_runs_db_fails_naming_the_path(self, tmp_path, capsys):
        root = git_tree(tmp_path / 'bare', {'README.md': 'x\n'})

        assert main(['--project-root', str(root), '--out', str(tmp_path / 'out.md')]) != 0

        assert str(runs_db(root)) in capsys.readouterr().err
