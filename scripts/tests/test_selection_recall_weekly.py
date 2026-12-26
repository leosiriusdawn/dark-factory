"""The weekly task-role change-recall report: its rendering, and one end-to-end pass (tasks 8403, 8396).

The metrics it renders are orchestrator/src/orchestrator/selection_recall.py's, tested
in orchestrator/tests/test_selection_recall.py; both read the builders in
orchestrator/tests/cross_suite_helpers/_selection_recall_scene.py.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

# The shared builders' directory is APPENDED, never inserted, as tests/scripts/test_spawn_claude.py does.
sys.path.append(str(Path(__file__).resolve().parents[2] / 'orchestrator' / 'tests' / 'cross_suite_helpers'))

from _selection_recall_scene import (
    COLD,
    FLAKY,
    OTHER,
    SCENE_MODULE,
    TOUCHED,
    RecallScene,
    attribution,
    bare_landing_project,
    logged_verify,
    metrics,
)
from orchestrator.red_node_attribution import DiffCause, read_attributions
from selection_recall_weekly import main, render_markdown
from shared.project_layout import runs_db, verify_outcomes_db
from suite_census_fixtures import git_tree, junit_xml, write_gz

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


class TestRenderMarkdown:
    def test_the_summary_names_the_project_and_the_task_role(self):
        text = render_markdown('dark_factory', metrics(attributions=[attribution(1)]))

        assert '| dark_factory | task |' in text

    def test_one_row_per_diff_cause(self):
        text = render_markdown('dark_factory', metrics(attributions=[attribution(1)]))

        rows = {line.split('|')[1].strip(): line for line in text.splitlines() if line.startswith('| ')}
        for cause in DiffCause:
            assert str(cause) in rows
        assert '| det | 1 | 2.00 |' in text

    def test_a_skip_reason_table(self):
        text = render_markdown('dark_factory', metrics())

        assert '| narrowed_out | 3.0 |' in text
        assert '| policy_leg_not_run | 5.0 |' in text

    def test_none_renders_as_no_data_never_zero(self):
        text = render_markdown('dark_factory', metrics(landings=0, verifies=[], attributions=[attribution(1)]))

        assert 'no data' in text
        assert '| det | 1 | no data |' in text

    def test_an_unknown_task_role_red_count_renders_as_no_data(self):
        summary = _summary(render_markdown('dark_factory', metrics(task_role_reds=None)))

        assert summary['task-role reds'] == 'no data'
        assert summary['change recall'] == 'no data'

    def test_merge_side_recall_renders_beside_change_recall(self):
        summary = _summary(render_markdown('dark_factory', metrics(
            task_role_reds=None, attributions=[attribution(1, skipped=False), attribution(2, merge_sha='m2')],
        )))

        assert summary['merge-side recall'] == '50.00%'

    def test_a_logging_window_renders_the_would_be_section(self):
        text = render_markdown('dark_factory', metrics(
            verifies=[logged_verify()], runtimes={OTHER: 3.0, COLD: 7.0},
            attributions=[attribution(1, would_skip=True)],
        ))

        section = _would_be_section(text)
        assert '| det | 1 | 2.00 |' in section
        assert '| orchestrator | 7.0 | 3.0 |' in section
        assert 'no data' not in section

    def test_a_window_without_a_logging_selector_renders_no_data(self):
        section = _would_be_section(render_markdown('dark_factory', metrics(attributions=[attribution(1)])))

        assert 'no data' in section
        assert '| det |' not in section


def _would_be_section(text: str) -> str:
    heading = '### Would-be selection (log mode)'
    assert heading in text
    return text.split(heading, 1)[1]


def _register_module(root: Path) -> None:
    """Give the scene's module config a field, without which the orchestrator registers no module there."""
    (root / 'orchestrator' / 'orchestrator.yaml').write_text(f'test_command: "{SCENE_MODULE.test_command}"\n')


class _Project(RecallScene):
    """The shared scene with its module registered, plus the junit archive that prices its test files, run through the script's main."""

    def __init__(self, root: Path, *, registered: bool = True) -> None:
        super().__init__(root)
        if registered:
            _register_module(root)
        write_gz(
            root / 'data' / 'verify-logs' / 'A' / 'attempt-1.orchestrator.junit-20261201T000000_1Z.xml.gz',
            junit_xml(self.now.isoformat(), [
                ('tests.test_touched', 'test_touched', 2.0, 'pass'),
                ('tests.test_other', 'test_other', 3.0, 'pass'),
            ]),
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
            ('A', OTHER, DiffCause.DET),
            ('A', TOUCHED, DiffCause.DET),
            ('B', FLAKY, DiffCause.MAIN_SIDE),
        ]
        assert [row.prev_role_plan_id for row in rows] == [
            project.verify_ids['A'], project.verify_ids['A'], project.verify_ids['B'],
        ]
        assert [row.skipped_at_prev_role for row in rows] == [True, False, True]
        assert {row.merge_sha for row in rows} == {project.merge_sha}

    def test_a_red_under_a_module_the_orchestrator_does_not_register_is_unattributed(self, tmp_path):
        unregistered = _Project(tmp_path / 'unregistered', registered=False)

        assert unregistered.run(tmp_path / 'unregistered.md') == 0

        rows = read_attributions(runs_db(unregistered.root), since=unregistered.since)
        assert {row.test_file for row in rows} == {None}

    def test_a_second_pass_leaves_the_same_rows(self, project, report, tmp_path):
        before = read_attributions(runs_db(project.root), since=project.since)

        assert project.run(tmp_path / 'again.md') == 0

        assert read_attributions(runs_db(project.root), since=project.since) == before

    def test_a_project_without_an_outcome_store_has_no_task_role_red_count(self, tmp_path):
        root = bare_landing_project(tmp_path / 'no-outcomes')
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
