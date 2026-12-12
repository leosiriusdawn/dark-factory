"""`orchestrator eval-shadow report`: the per-project CLI over the C5 shadow report."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta

import pytest
from _shadow_report_seed import (
    CANDIDATE,
    CONTRACTED_COLUMNS,
    OPENED_AT,
    OTHER_CANDIDATE,
    PROJECT_ID,
    STEWARD_ARM,
    SeededProject,
    make_project,
    seed_cell,
    seed_production_cost,
    seed_production_steward_handling,
    seed_steward_cell,
    seed_two_lines,
    table_header,
    table_row,
    table_rows,
    write_config,
)
from click.testing import CliRunner, Result
from shared.project_layout import runs_db

from orchestrator.cli import main
from orchestrator.evals.shadow_report import UnsupportedShapeError
from orchestrator.shadow_types import ReferenceKind


@pytest.fixture
def project(tmp_path, monkeypatch) -> SeededProject:
    seeded = make_project(tmp_path)
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(seeded.project_root))
    return seeded


def _report(*args: str) -> Result:
    return CliRunner().invoke(main, ['eval-shadow', 'report', *args])


def _tags(cell: str) -> list[str]:
    return [] if cell == '-' else cell.split(',')


@pytest.mark.parametrize(('n_min', 'underpowered'), [(4, False), (5, True)])
def test_the_table_prints_the_contracted_columns_and_reads_n_min_from_the_config(
    project, tmp_path, n_min, underpowered,
):
    seed_two_lines(project)

    result = _report('--config', str(write_config(tmp_path, project.project_root, n_min)))

    assert result.exit_code == 0, result.output
    assert table_header(result.stdout) == CONTRACTED_COLUMNS
    assert ('UNDERPOWERED' in table_row(result.stdout, CANDIDATE)['tags']) is underpowered
    assert 'UNDERPOWERED' in table_row(result.stdout, OTHER_CANDIDATE)['tags']


def test_production_spend_is_read_from_the_selected_projects_store(project, tmp_path):
    paired = seed_two_lines(project)
    asyncio.run(seed_production_cost(
        project.db_path, PROJECT_ID, paired.task_id, 4.0, OPENED_AT + timedelta(hours=1),
    ))

    result = _report('--config', str(write_config(tmp_path, project.project_root, 3)))

    assert result.exit_code == 0, result.output
    assert table_row(result.stdout, CANDIDATE)['$/usable inc'] == '1.00'


def test_the_json_form_parses_and_carries_the_tables_lines(project, tmp_path):
    seed_two_lines(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _report('--config', config)
    as_json = _report('--config', config, '--json')

    assert as_json.exit_code == 0, as_json.output
    payload = json.loads(as_json.stdout)
    assert [(line['candidate'], line['tags']) for line in payload['lines']] == [
        (row['candidate'], _tags(row['tags'])) for row in table_rows(text.stdout)
    ]


def test_a_missing_result_fails_both_forms_and_names_the_cell(project, tmp_path):
    gone = seed_two_lines(project)
    assert gone.result_path is not None
    gone.result_path.unlink()
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _report('--config', config)
    as_json = _report('--config', config, '--json')

    assert text.exit_code != 0
    assert 'result_missing' in text.stdout
    assert gone.cell_id in text.stdout
    assert as_json.exit_code != 0
    payload = json.loads(as_json.stdout)
    assert payload['complete'] is False
    missing = [gap['cell_id'] for line in payload['lines'] for gap in line['result_missing']]
    assert missing == [gone.cell_id]


def test_a_candidate_filter_limits_both_forms_to_that_candidate(project, tmp_path):
    seed_two_lines(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _report('--config', config, '--candidate', OTHER_CANDIDATE)
    as_json = _report('--config', config, '--candidate', OTHER_CANDIDATE, '--json')

    assert [row['candidate'] for row in table_rows(text.stdout)] == [OTHER_CANDIDATE]
    assert [line['candidate'] for line in json.loads(as_json.stdout)['lines']] == [OTHER_CANDIDATE]


def test_a_project_that_has_no_runs_db_is_refused_and_left_without_one(tmp_path):
    result = _report('--config', str(write_config(tmp_path, tmp_path, 3)))

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


def test_a_shape_without_a_report_rule_is_refused_naming_the_supported_shapes(project, tmp_path):
    result = _report(
        '--config', str(write_config(tmp_path, project.project_root, 3)), '--shape', 'architect',
    )

    assert result.exit_code == 1
    assert 'Error:' in result.output
    assert 'implementer' in result.output


def test_a_corrupt_row_escapes_rather_than_reading_as_a_usage_error(project, tmp_path):
    incoherent = seed_cell(project.store, reference_kind=ReferenceKind.LANDED, reference_sha=None)

    result = _report('--config', str(write_config(tmp_path, project.project_root, 3)))

    assert isinstance(result.exception, ValueError)
    assert not isinstance(result.exception, UnsupportedShapeError)
    assert incoherent.cell_id in str(result.exception)
    assert 'Error:' not in result.output


def test_the_group_and_its_report_command_are_listed():
    assert 'eval-shadow' in CliRunner().invoke(main, ['--help']).output
    group = CliRunner().invoke(main, ['eval-shadow', '--help'])
    assert group.exit_code == 0, group.output
    assert 'report' in group.output


def test_no_usable_config_is_refused_as_every_sibling_refuses_it(tmp_path, monkeypatch):
    absent = tmp_path / 'absent.yaml'
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(absent))

    result = _report()

    assert result.exit_code == 1
    assert f'Config file not found: {absent}' in result.output


def _seed_steward_pairs(project: SeededProject) -> None:
    for candidate, incumbent in ((STEWARD_ARM, 'fresh_per_l0'), ('fresh_per_l0', 'resume')):
        cell = seed_steward_cell(project, candidate=candidate, incumbent=incumbent, cost_usd=1.0)
        seed_production_steward_handling(project.db_path, cell, cost_usd=2.0)


def test_the_steward_shape_renders_the_steward_view_in_both_forms(project, tmp_path):
    _seed_steward_pairs(project)
    config = str(write_config(tmp_path, project.project_root, 1))

    text = _report('--config', config, '--shape', 'steward')
    as_json = _report('--config', config, '--shape', 'steward', '--json')

    assert text.exit_code == 0, text.output
    assert 'agreement' in text.stdout
    assert 'null memory' in text.stdout
    assert as_json.exit_code == 0, as_json.output
    payload = json.loads(as_json.stdout)
    assert payload['shape'] == 'steward'
    assert sorted(line['candidate'] for line in payload['lines']) == ['fresh_per_l0', STEWARD_ARM]
    assert all(line['pairs'] == 1 for line in payload['lines'])


def test_the_steward_view_filters_by_arm(project, tmp_path):
    _seed_steward_pairs(project)
    config = str(write_config(tmp_path, project.project_root, 1))

    as_json = _report('--config', config, '--shape', 'steward', '--candidate', 'fresh_per_l0', '--json')

    assert as_json.exit_code == 0, as_json.output
    assert [line['candidate'] for line in json.loads(as_json.stdout)['lines']] == ['fresh_per_l0']


def test_an_incomplete_steward_view_exits_1_in_both_forms(project, tmp_path):
    gone = seed_steward_cell(project)
    seed_production_steward_handling(project.db_path, gone, cost_usd=1.0)
    assert gone.result_path is not None
    gone.result_path.unlink()
    config = str(write_config(tmp_path, project.project_root, 1))

    text = _report('--config', config, '--shape', 'steward')
    as_json = _report('--config', config, '--shape', 'steward', '--json')

    assert text.exit_code == 1
    assert gone.cell_id in text.stdout
    assert as_json.exit_code == 1
    assert json.loads(as_json.stdout)['complete'] is False


def test_the_steward_view_refuses_a_project_with_no_runs_db(tmp_path):
    result = _report('--config', str(write_config(tmp_path, tmp_path, 1)), '--shape', 'steward')

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()
