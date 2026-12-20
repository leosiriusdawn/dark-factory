"""`orchestrator eval-shadow`: the per-project CLI over the C5 shadow report, the landed-test check
and the side-by-side judging."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import _landed_test_rig as landed_rig
import _shadow_all_in_seed as all_in_seed
import _shadow_full_report_seed as golden
import jsonschema
import pytest
from _eval_refusal import answered
from _shadow_judge_seed import (
    judging_rows,
    seat,
    seed_judged_arm,
    seed_judged_task,
    write_judgement,
)
from _shadow_report_seed import (
    CANDIDATE,
    CONTRACTED_COLUMNS,
    OPENED_AT,
    OTHER_CANDIDATE,
    PROJECT_ID,
    STEWARD_ARM,
    SeededProject,
    all_settled_rows,
    failing_landed_test,
    landed_table_rows,
    make_project,
    passing_landed_test,
    project_at,
    seed_cell,
    seed_production_cost,
    seed_production_steward_handling,
    seed_scored_cell,
    seed_steward_cell,
    seed_tipped_cell,
    seed_two_lines,
    table_header,
    table_row,
    table_rows,
    write_config,
    write_landed_record,
)
from click.testing import CliRunner, Result
from shared.cli_result import AgentResult, SubprocessResult
from shared.project_layout import runs_db

from orchestrator.cli import main
from orchestrator.config import ShadowEvalConfig
from orchestrator.evals import shadow_judging
from orchestrator.evals import shadow_report as shadow_report_module
from orchestrator.evals.cli import JudgeSeatsHook
from orchestrator.evals.judge import PairwiseJudge
from orchestrator.evals.landed_test_records import ArmRecord, ArmUnmeasured, landed_tests_path
from orchestrator.evals.landed_test_report import build_landed_test_report
from orchestrator.evals.shadow_all_in import ALL_IN_TITLE
from orchestrator.evals.shadow_arms import ARM_PAIRS_TITLE, HEADLINE_TITLE
from orchestrator.evals.shadow_cell_readings import UnsupportedShapeError
from orchestrator.evals.shadow_judge_records import (
    JudgeName,
    PairJudgement,
    SeatJudgement,
    Side,
    judgements_path,
    swap_sampled,
)
from orchestrator.evals.shadow_judge_report import build_judging_report
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_types import ReferenceKind

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate


@pytest.fixture
def project(tmp_path, monkeypatch) -> SeededProject:
    seeded = make_project(tmp_path)
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(seeded.project_root))
    return seeded


def _report(*args: str) -> Result:
    return CliRunner().invoke(main, ['eval-shadow', 'report', *args])


def _implementer(payload: dict[str, Any]) -> dict[str, Any]:
    """The implementer shape's entry of the full report's JSON form."""
    [entry] = [entry for entry in payload['shapes'] if entry['shape'] == 'implementer']
    return entry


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
    assert [(line['candidate'], line['tags']) for line in _implementer(payload)['lines']] == [
        (row['candidate'], _tags(row['tags'])) for row in table_rows(text.stdout)
    ]


def test_the_cli_prints_the_all_settled_line_in_text_and_json(project, tmp_path):
    seed_two_lines(project)
    seed_scored_cell(project, reference_kind=ReferenceKind.NONE, cost_usd=1.0)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _report('--config', config)
    as_json = _report('--config', config, '--json')

    assert text.exit_code == 0, text.output
    assert table_header(text.stdout) == CONTRACTED_COLUMNS
    [row] = [row for row in all_settled_rows(text.stdout) if row['candidate'] == CANDIDATE]
    assert (row['settled'], row['usable']) == ('5', '5')
    assert as_json.exit_code == 0, as_json.output
    [line] = [line for line in _implementer(json.loads(as_json.stdout))['lines'] if line['candidate'] == CANDIDATE]
    assert (line['all_settled']['settled'], line['all_settled']['usable']) == (5, 5)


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
    missing = [gap['cell_id'] for line in _implementer(payload)['lines'] for gap in line['result_missing']]
    assert missing == [gone.cell_id]


def test_a_candidate_filter_limits_both_forms_to_that_candidate(project, tmp_path):
    seed_two_lines(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _report('--config', config, '--candidate', OTHER_CANDIDATE)
    as_json = _report('--config', config, '--candidate', OTHER_CANDIDATE, '--json')

    assert [row['candidate'] for row in table_rows(text.stdout)] == [OTHER_CANDIDATE]
    assert [line['candidate'] for line in _implementer(json.loads(as_json.stdout))['lines']] == [OTHER_CANDIDATE]


def test_a_project_that_has_no_runs_db_is_refused_and_left_without_one(tmp_path):
    result = _report('--config', str(write_config(tmp_path, tmp_path, 3)))

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


def test_the_architect_shape_is_reported_in_its_own_section(project, tmp_path):
    # Every phase shape now has a report rule and the steward shape is routed
    # to its own view, so no --shape value reaches the unsupported-shape refusal.
    result = _report(
        '--config', str(write_config(tmp_path, project.project_root, 3)), '--shape', 'architect',
    )

    assert result.exit_code == 0, result.output
    assert 'Error:' not in result.output
    assert 'shapes architect' in result.output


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
    assert 'landed-tests' in group.output
    assert any(line.split()[:1] == ['judge'] for line in group.output.splitlines())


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


@pytest.mark.parametrize('option', [
    ['--running-from', '2026-10-01'], ['--running-before', '2026-10-01'], ['--served-model', 'glm-5.3'],
])
def test_the_steward_view_refuses_a_window_rather_than_dropping_it(project, tmp_path, option):
    # The steward view reads no window yet; an ignored filter would print an
    # unwindowed view as if it were windowed (INV-11).
    _seed_steward_pairs(project)
    config = str(write_config(tmp_path, project.project_root, 1))

    result = _report('--config', config, '--shape', 'steward', *option)

    assert result.exit_code == 2, result.output
    assert option[0] in result.output and 'steward' in result.output


def test_the_served_model_help_says_a_consequence_chain_is_kept_by_leg_one():
    for command in ('report', 'consequence-view'):
        result = CliRunner().invoke(main, ['eval-shadow', command, '--help'])

        assert result.exit_code == 0, result.output
        assert 'leg 1' in ' '.join(result.output.split()), command


def test_the_steward_view_refuses_a_project_with_no_runs_db(tmp_path):
    result = _report('--config', str(write_config(tmp_path, tmp_path, 1)), '--shape', 'steward')

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


CONTROL = ShadowEvalConfig().consequence_implementer
_LANDED_TASK = '7001'


def _landed(*args: str) -> Result:
    return CliRunner().invoke(main, ['eval-shadow', 'landed-tests', *args])


def _seed_landed_task(project: SeededProject, *, unmeasured: ArmUnmeasured | None = None) -> list[ArmRecord]:
    """One landed task with the control's and CANDIDATE's kept tips, each with a record beside its result."""
    control = seed_tipped_cell(project, candidate=CONTROL, task_id=_LANDED_TASK)
    arm = seed_tipped_cell(project, candidate=CANDIDATE, task_id=_LANDED_TASK)
    arm_tests = () if unmeasured else (passing_landed_test('test_mul'), failing_landed_test('test_div'))
    return [
        write_landed_record(control, passing_landed_test('test_mul'), passing_landed_test('test_div')),
        write_landed_record(arm, *arm_tests, unmeasured=unmeasured),
    ]


def test_landed_tests_report_only_prints_each_arm_against_the_configured_control(project, tmp_path):
    _seed_landed_task(project)

    result = _landed('--config', str(write_config(tmp_path, project.project_root, 3)), '--report-only')

    assert result.exit_code == 0, result.output
    assert f'against the control {CONTROL}' in result.stdout
    rows = landed_table_rows(result.stdout)
    assert set(rows) == {CONTROL, CANDIDATE}
    assert (rows[CANDIDATE]['unmod'], rows[CANDIDATE]['fail'], rows[CANDIDATE]['ctl unmod']) == (
        '50.0%', '50.0%', '100.0%',
    )


def test_landed_tests_control_option_overrides_the_configured_control(project, tmp_path):
    _seed_landed_task(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _landed('--config', config, '--report-only', '--control', CANDIDATE)

    assert result.exit_code == 0, result.output
    assert f'against the control {CANDIDATE}' in result.stdout
    assert landed_table_rows(result.stdout)[CONTROL]['ctl unmod'] == '50.0%'


def test_landed_tests_json_form_is_the_reports_dict(project, tmp_path):
    records = _seed_landed_task(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _landed('--config', config, '--report-only', '--json')

    assert result.exit_code == 0, result.output
    expected = build_landed_test_report(records, control=CONTROL).to_dict()
    assert json.loads(result.stdout) == json.loads(json.dumps(expected))


def test_landed_tests_with_an_unmeasured_arm_record_exits_1_in_both_forms(project, tmp_path):
    _seed_landed_task(project, unmeasured=ArmUnmeasured.PROVISIONING_FAILED)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _landed('--config', config, '--report-only')
    as_json = _landed('--config', config, '--report-only', '--json')

    assert text.exit_code == 1, text.output
    assert f'unmeasured arm records: {CANDIDATE} 1' in text.stdout
    assert as_json.exit_code == 1, as_json.output
    assert json.loads(as_json.stdout)['complete'] is False


def test_landed_tests_with_no_landed_cell_skips_the_check_and_reports_zero_tasks(project, tmp_path):
    seed_tipped_cell(project, candidate=CONTROL, reference_kind=ReferenceKind.NONE)
    seed_tipped_cell(project, reference_kind=ReferenceKind.NONE)

    result = _landed('--config', str(write_config(tmp_path, project.project_root, 3)))

    assert result.exit_code == 0, result.output
    assert 'Landed tasks with records: 0' in result.stdout
    assert landed_table_rows(result.stdout)[CONTROL]['tests'] == '0'


def test_landed_tests_refuses_a_zero_task_limit_as_a_usage_error(project, tmp_path):
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _landed('--config', config, '--limit-tasks', '0')

    assert result.exit_code == 2
    assert 'Invalid value' in result.output


@pytest.mark.medium
@pytest.mark.defect('review:11772:b63c72e43f2e')
def test_landed_tests_a_task_whose_base_fails_to_provision_is_listed_and_exits_1(tmp_path, monkeypatch):
    rig = landed_rig.build_landed_rig(tmp_path / 'rigs' / PROJECT_ID)
    project = project_at(rig.root, tmp_path / 'results')
    cells = [
        seed_tipped_cell(
            project, candidate=candidate, task_id=landed_rig.TASK_ID,
            base_sha=rig.base_sha, reference_sha=rig.reference_sha, tip_sha=tip,
        )
        for candidate, tip in ((landed_rig.CONTROL, rig.control_tip), (landed_rig.CANDIDATE, rig.candidate_tip))
    ]
    config = write_config(tmp_path, rig.root, 3, usage_cap={'enabled': False})
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(rig.root))
    monkeypatch.setenv('ORCH_VERIFY_COLD_PREPROVISION_COMMAND', 'false')

    result = _landed('--config', str(config), '--json')

    assert result.exit_code == 1, result.output
    data = json.loads(result.stdout)
    assert (data['base_unprovisioned'], data['complete']) == ([landed_rig.TASK_ID], False)
    assert 'checked 0 task(s), no landed tests 0, base unprovisioned 1;' in result.stderr
    for cell in cells:
        assert cell.result_path is not None
        assert not landed_tests_path(cell.result_path).exists()


def test_landed_tests_refuses_a_project_with_no_runs_db_and_leaves_it_without_one(tmp_path):
    result = _landed('--config', str(write_config(tmp_path, tmp_path, 3)), '--report-only')

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


# ---------------------------------------------------------------------------
# eval-shadow judge: blind side-by-side judging of each candidate against the
# control (plans/live-shadow-eval-prd.md §"Blind side-by-side judging (task 11771)").
# ---------------------------------------------------------------------------

_JUDGED_TASKS = ('8101', '8102')


def _judge(seats: _RecordingSeats, *args: str) -> Result:
    """The command run with every judge built by *seats*, through the hook the command reads."""
    return CliRunner().invoke(main, ['eval-shadow', 'judge', *args], obj=JudgeSeatsHook(seats))


def _complete_seat(cell: ShadowCell, judge: JudgeName, winner: Side | None) -> SeatJudgement:
    """*judge*'s seat naming *winner*, with the agreeing swap check a complete record needs when sampled."""
    sampled = winner is not None and swap_sampled(cell.task_id, cell.candidate)
    return seat(cell, judge, winner, swap=winner if sampled else None)


def _seed_judgements(project: SeededProject, *, sol_unmeasured: bool = False) -> list[PairJudgement]:
    """CANDIDATE and OTHER_CANDIDATE judged against CONTROL on two tasks, every record complete.

    Opus prefers CANDIDATE and sol calls it a tie; both prefer the control
    over OTHER_CANDIDATE, unless *sol_unmeasured*, when sol's verdict on
    OTHER_CANDIDATE's first pair is unmeasured.
    """
    records = []
    for index, task_id in enumerate(_JUDGED_TASKS):
        control, arms = seed_judged_task(project, task_id)
        candidate, other = arms[CANDIDATE], arms[OTHER_CANDIDATE]
        records.append(write_judgement(
            candidate, control,
            _complete_seat(candidate, JudgeName.OPUS, Side.CANDIDATE), _complete_seat(candidate, JudgeName.SOL, Side.TIE),
        ))
        sol = None if sol_unmeasured and index == 0 else Side.CONTROL
        records.append(write_judgement(
            other, control,
            _complete_seat(other, JudgeName.OPUS, Side.CONTROL), _complete_seat(other, JudgeName.SOL, sol),
        ))
    return records


class _RecordingSeats:
    """A seats factory: the real seats over a recording invoke that always answers A, and the gates it was given."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.usage_gates: list[object] = []

    async def invoke(self, **kwargs: Any) -> AgentResult:
        self.calls.append(kwargs)
        return answered({'winner': 'A', 'confidence': 0.7, 'reasoning': 'A reads better'})

    async def runner(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)

    def __call__(self, *, usage_gate: UsageGate | None = None) -> Mapping[JudgeName, PairwiseJudge]:
        self.usage_gates.append(usage_gate)
        return shadow_judging.judging_seats(usage_gate=None, invoke=self.invoke, cli_runner=self.runner)


@pytest.fixture
def seats() -> _RecordingSeats:
    """No test here reaches a real judge: every seat the command builds answers through a recording invoke."""
    return _RecordingSeats()


def test_judge_report_only_prints_each_candidate_against_the_control(project, tmp_path, seats):
    _seed_judgements(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _judge(seats, '--config', config, '--report-only', '--control', CONTROL)

    assert result.exit_code == 0, result.output
    rows = judging_rows(result.stdout)
    assert set(rows) == {CANDIDATE, OTHER_CANDIDATE}
    assert {row['control'] for row in rows.values()} == {CONTROL}
    assert (rows[CANDIDATE]['opus W/L/T/U'], rows[CANDIDATE]['sol W/L/T/U']) == ('2/0/0/0', '0/0/2/0')
    assert (rows[CANDIDATE]['agree'], rows[OTHER_CANDIDATE]['agree']) == ('0/2 (0%)', '2/2 (100%)')
    assert seats.calls == []


@pytest.mark.medium  # the codex seat's empty repo is a real `git init`
def test_judge_defaults_to_shadow_eval_control(project, tmp_path, seats):
    seeded = [seed_judged_task(project, task_id, candidates=(CANDIDATE,)) for task_id in _JUDGED_TASKS]
    config = write_config(
        tmp_path, project.project_root, 3,
        shadow_eval={'n_min': 3, 'candidates': [CONTROL, CANDIDATE], 'control': CONTROL},
        usage_cap={'enabled': False},
    )

    result = _judge(seats, '--config', str(config))

    assert result.exit_code == 0, result.output
    assert 'judge: judged 2 pair(s)' in result.stderr
    assert seats.calls and len(seats.usage_gates) == 1
    for _control, arms in seeded:
        result_path = arms[CANDIDATE].result_path
        assert result_path is not None
        assert judgements_path(result_path).is_file()
    row = judging_rows(result.stdout)[CANDIDATE]
    assert (row['control'], row['tasks']) == (CONTROL, '2')


def test_judge_refuses_when_no_control_is_configured_or_given(project, tmp_path, seats):
    seeded = [seed_judged_task(project, task_id) for task_id in _JUDGED_TASKS]

    result = _judge(seats, '--config', str(write_config(tmp_path, project.project_root, 3)))

    assert result.exit_code != 0
    assert 'shadow_eval.control' in result.output and '--control' in result.output
    assert seats.calls == [] and seats.usage_gates == []
    for _control, arms in seeded:
        for cell in arms.values():
            assert cell.result_path is not None
            assert not judgements_path(cell.result_path).exists()


def test_judge_json_form_is_the_reports_dict(project, tmp_path, seats):
    records = _seed_judgements(project)
    seed_judged_arm(project, candidate=CANDIDATE, task_id='8199', diff_text='+no control here\n')
    population = shadow_judging.judging_population(project.store, PROJECT_ID, CONTROL)
    assert len(population.skipped) == 1
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _judge(seats, '--config', config, '--report-only', '--control', CONTROL, '--json')

    assert result.exit_code == 0, result.output
    expected = build_judging_report(records, skipped=population.skipped).to_dict()
    assert json.loads(result.stdout) == json.loads(json.dumps(expected))


def test_judge_with_an_unmeasured_verdict_exits_1_in_both_forms(project, tmp_path, seats):
    _seed_judgements(project, sol_unmeasured=True)
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _judge(seats, '--config', config, '--report-only', '--control', CONTROL)
    as_json = _judge(seats, '--config', config, '--report-only', '--control', CONTROL, '--json')

    assert text.exit_code == 1, text.output
    assert 'unmeasured verdicts: 1' in text.stdout
    assert judging_rows(text.stdout)[OTHER_CANDIDATE]['sol W/L/T/U'] == '0/1/0/1'
    assert as_json.exit_code == 1, as_json.output
    assert json.loads(as_json.stdout)['complete'] is False


@pytest.mark.defect('review:11771:7a5f18a11264')
def test_judge_report_only_names_an_unjudged_pair_and_exits_1_in_both_forms(project, tmp_path, seats):
    seeded = [seed_judged_task(project, task_id, candidates=(CANDIDATE,)) for task_id in _JUDGED_TASKS]
    (first_control, first_arms), (_second_control, second_arms) = seeded
    judged, unjudged = first_arms[CANDIDATE], second_arms[CANDIDATE]
    write_judgement(
        judged, first_control,
        _complete_seat(judged, JudgeName.OPUS, Side.CANDIDATE), _complete_seat(judged, JudgeName.SOL, Side.TIE),
    )
    config = str(write_config(tmp_path, project.project_root, 3))

    text = _judge(seats, '--config', config, '--report-only', '--control', CONTROL)
    as_json = _judge(seats, '--config', config, '--report-only', '--control', CONTROL, '--json')

    assert text.exit_code == 1, text.output
    assert as_json.exit_code == 1, as_json.output
    assert seats.calls == []
    named = [line for line in text.stdout.splitlines() if line.startswith('unjudged:')]
    assert len(named) == 1
    assert unjudged.cell_id in named[0] and unjudged.task_id in named[0] and CANDIDATE in named[0]
    data = json.loads(as_json.stdout)
    assert data['complete'] is False
    assert data['unjudged'] == [{'cell_id': unjudged.cell_id, 'task_id': unjudged.task_id, 'candidate': CANDIDATE}]


def test_judge_with_an_empty_population_runs_no_judge_and_reports_no_lines(project, tmp_path, seats):
    for task_id in _JUDGED_TASKS:
        seed_judged_task(project, task_id, candidates=())
    config = str(write_config(tmp_path, project.project_root, 3, usage_cap={'enabled': False}))

    result = _judge(seats, '--config', config, '--control', CONTROL, '--json')

    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    assert (data['lines'], data['skipped'], data['complete']) == ([], [], True)
    assert seats.calls == [] and seats.usage_gates == []
    assert 'judge: judged' not in result.stderr


def test_judge_refuses_a_zero_task_limit_as_a_usage_error(project, tmp_path, seats):
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _judge(seats, '--config', config, '--control', CONTROL, '--limit-tasks', '0')

    assert result.exit_code == 2
    assert 'Invalid value' in result.output


def test_judge_refuses_a_project_with_no_runs_db_and_leaves_it_without_one(tmp_path, seats):
    result = _judge(seats, '--config', str(write_config(tmp_path, tmp_path, 3)), '--report-only', '--control', CONTROL)

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


# ---------------------------------------------------------------------------
# The full report over every phase shape, its window options, and the
# Fable-as-architect consequence view (task 5392).
# ---------------------------------------------------------------------------

_SCHEMA = json.loads(Path(shadow_report_module.__file__).with_name('shadow_report.schema.json').read_text())
_CHANGE = OPENED_AT + timedelta(minutes=30)
_PHASE_SHAPE_NAMES = [shape.value for shape in golden.PHASE_SHAPES]


def _validator(definition: str | None = None) -> jsonschema.Draft202012Validator:
    """The committed schema, or its *definition* under ``$defs`` resolved against the whole schema."""
    schema = _SCHEMA if definition is None else {
        '$schema': _SCHEMA['$schema'], '$defs': _SCHEMA['$defs'], '$ref': f'#/$defs/{definition}',
    }
    return jsonschema.Draft202012Validator(schema)


def _golden_config(tmp_path: Path, project: SeededProject) -> str:
    """The golden store seeded, with a config naming its control arm."""
    asyncio.run(golden.seed_golden_store(project))
    return str(write_config(
        tmp_path, project.project_root, golden.N_MIN,
        shadow_eval={'n_min': golden.N_MIN, 'candidates': [golden.CONTROL], 'control': golden.CONTROL},
    ))


def _consequence_view(*args: str) -> Result:
    return CliRunner().invoke(main, ['eval-shadow', 'consequence-view', *args])


def test_no_shape_reports_every_phase_shape_against_the_configured_control(project, tmp_path):
    config = _golden_config(tmp_path, project)

    result = _report('--config', config)

    assert result.exit_code == 0, result.output
    assert f'shapes {", ".join(_PHASE_SHAPE_NAMES)}' in result.stdout
    assert f'control: {golden.CONTROL}' in result.stdout
    headline = result.stdout.split(HEADLINE_TITLE, 1)[1].split('\n\n', 1)[0]
    assert golden.CONTROL in headline and 'HEADLINE' in headline


def test_the_architect_shape_renders_the_architect_section(project, tmp_path):
    config = _golden_config(tmp_path, project)

    result = _report('--config', config, '--shape', 'architect')

    assert result.exit_code == 0, result.output
    assert 'shapes architect\n' in result.stdout
    assert 'architect (leg 1)' in result.stdout
    assert golden.FABLE in result.stdout


def test_the_json_form_is_the_full_report_and_validates_against_the_schema(project, tmp_path):
    config = _golden_config(tmp_path, project)

    result = _report('--config', config, '--json')

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    _validator().validate(payload)
    assert payload['kind'] == 'shadow_report'
    assert payload['control'] == golden.CONTROL
    assert [entry['shape'] for entry in payload['shapes']] == _PHASE_SHAPE_NAMES


def _seed_either_side_of_the_change(project: SeededProject) -> None:
    """Two cells before the change on one model, three after it on another."""
    for _ in range(2):
        seed_scored_cell(
            project, running_at=_CHANGE - timedelta(minutes=5), run_ended_at=_CHANGE,
            served_model='glm-5.2',
        )
    for _ in range(3):
        seed_scored_cell(
            project, running_at=_CHANGE + timedelta(minutes=5), run_ended_at=_CHANGE + timedelta(minutes=15),
            served_model='glm-5.3',
        )


@pytest.mark.parametrize(('options', 'pairs', 'window'), [
    (
        ['--running-from', _CHANGE.strftime('%Y-%m-%dT%H:%M:%S')], 3,
        {'running_from': _CHANGE.isoformat(), 'running_before': None, 'served_model': None},
    ),
    (
        ['--running-before', _CHANGE.strftime('%Y-%m-%dT%H:%M:%S')], 2,
        {'running_from': None, 'running_before': _CHANGE.isoformat(), 'served_model': None},
    ),
    (
        ['--running-before', (_CHANGE + timedelta(days=1)).strftime('%Y-%m-%d')], 5,
        {'running_from': None, 'running_before': '2026-10-02T00:00:00+00:00', 'served_model': None},
    ),
    (
        ['--served-model', 'glm-5.2'], 2,
        {'running_from': None, 'running_before': None, 'served_model': 'glm-5.2'},
    ),
])
def test_the_window_options_restrict_both_forms_and_are_echoed(project, tmp_path, options, pairs, window):
    _seed_either_side_of_the_change(project)
    config = str(write_config(tmp_path, project.project_root, 1))

    text = _report('--config', config, '--shape', 'implementer', *options)
    as_json = _report('--config', config, '--shape', 'implementer', '--json', *options)

    assert text.exit_code == 0, text.output
    assert f'window: {", ".join(f"{k} {v}" for k, v in window.items() if v is not None)}' in text.stdout
    assert table_row(text.stdout, CANDIDATE)['pairs'] == str(pairs)
    assert as_json.exit_code == 0, as_json.output
    payload = json.loads(as_json.stdout)
    assert payload['window'] == window
    [line] = _implementer(payload)['lines']
    assert line['pairs'] == pairs


def test_an_empty_date_window_is_refused_as_a_usage_error(project, tmp_path):
    config = str(write_config(tmp_path, project.project_root, 1))
    at = _CHANGE.strftime('%Y-%m-%dT%H:%M:%S')

    result = _report('--config', config, '--running-from', at, '--running-before', at)

    assert result.exit_code == 2
    assert 'running_from' in result.output


def test_an_incomplete_full_report_exits_1_in_both_forms(project, tmp_path):
    config = _golden_config(tmp_path, project)
    gone = project.store.get_shadow_cell(f'{golden.FABLE}-9201-leg2')
    assert gone is not None and gone.result_path is not None
    gone.result_path.unlink()

    text = _report('--config', config)
    as_json = _report('--config', config, '--json')

    assert text.exit_code == 1, text.output
    assert gone.cell_id in text.stdout
    assert as_json.exit_code == 1, as_json.output
    assert json.loads(as_json.stdout)['complete'] is False


def test_the_consequence_view_renders_the_gate_view_in_both_forms(project, tmp_path):
    config = _golden_config(tmp_path, project)
    pair = ('--candidate', golden.FABLE, '--against', golden.OPUS)

    text = _consequence_view('--config', config, *pair)
    as_json = _consequence_view('--config', config, *pair, '--json')

    assert text.exit_code == 0, text.output
    assert text.stdout.startswith(
        f'consequence view (architect-consequence): {golden.FABLE} against {golden.OPUS}, project {PROJECT_ID}\n'
    )
    assert 'pairs 2' in text.stdout
    assert as_json.exit_code == 0, as_json.output
    payload = json.loads(as_json.stdout)
    _validator().validate(payload)
    assert (payload['kind'], payload['pairs']) == ('consequence_view', 2)
    assert (payload['arm']['candidate'], payload['against']['candidate']) == (golden.FABLE, golden.OPUS)


def test_the_consequence_view_honours_the_window_options(project, tmp_path):
    config = _golden_config(tmp_path, project)

    as_json = _consequence_view(
        '--config', config, '--candidate', golden.FABLE, '--against', golden.OPUS,
        '--served-model', 'no-such-model', '--json',
    )

    assert as_json.exit_code == 0, as_json.output
    payload = json.loads(as_json.stdout)
    assert payload['window']['served_model'] == 'no-such-model'
    assert payload['pairs'] == 0


def test_an_incomplete_consequence_view_exits_1_in_both_forms(project, tmp_path):
    config = _golden_config(tmp_path, project)
    gone = project.store.get_shadow_cell(f'{golden.FABLE}-9201-leg2')
    assert gone is not None and gone.result_path is not None
    gone.result_path.unlink()
    pair = ('--candidate', golden.FABLE, '--against', golden.OPUS)

    text = _consequence_view('--config', config, *pair)
    as_json = _consequence_view('--config', config, *pair, '--json')

    assert text.exit_code == 1, text.output
    assert gone.cell_id in text.stdout
    assert as_json.exit_code == 1, as_json.output
    assert json.loads(as_json.stdout)['complete'] is False


def test_the_consequence_view_refuses_a_project_with_no_runs_db(tmp_path):
    result = _consequence_view(
        '--config', str(write_config(tmp_path, tmp_path, 3)),
        '--candidate', golden.FABLE, '--against', golden.OPUS,
    )

    assert result.exit_code == 1
    assert str(runs_db(tmp_path)) in result.output
    assert not runs_db(tmp_path).exists()


@pytest.mark.parametrize('given', [('--candidate', golden.FABLE), ('--against', golden.OPUS)])
def test_the_consequence_view_needs_both_arms(project, tmp_path, given):
    result = _consequence_view('--config', str(write_config(tmp_path, project.project_root, 3)), *given)

    assert result.exit_code == 2
    assert 'Missing option' in result.output


def test_the_judge_json_form_validates_against_the_schemas_judging_definition(project, tmp_path, seats):
    _seed_judgements(project)
    config = str(write_config(tmp_path, project.project_root, 3))

    result = _judge(seats, '--config', config, '--report-only', '--control', CONTROL, '--json')

    assert result.exit_code == 0, result.output
    _validator('judging_report').validate(json.loads(result.stdout))


def _all_in_config(tmp_path: Path, project: SeededProject) -> str:
    """The all-in store (a control and two candidates on six tasks), with a config naming its control."""
    all_in_seed.seed_all_in_store(project)
    return str(write_config(
        tmp_path, project.project_root, 3,
        shadow_eval={'n_min': 3, 'candidates': [all_in_seed.CONTROL], 'control': all_in_seed.CONTROL},
    ))


def test_the_all_in_section_follows_the_headline_with_both_bases(project, tmp_path):
    config = _all_in_config(tmp_path, project)
    sheet = all_in_seed.write_sheet_file(tmp_path)

    result = _report('--config', config, '--price-sheet', str(sheet))

    assert result.exit_code == 0, result.output
    text = result.stdout
    assert text.index(HEADLINE_TITLE) < text.index(ALL_IN_TITLE) < text.index(ARM_PAIRS_TITLE)
    assert f'price sheet: {sheet}' in text
    row = all_in_seed.all_in_rows(text)[all_in_seed.DEEPSEEK]
    for basis in ('plan', 'list'):
        assert float(row[f'{basis} $/finished cand']) > 0
        assert float(row[f'{basis} $/finished ctl']) > 0
        ratio, interval = row[f'{basis} ratio [90% CI]'].split(' ', 1)
        assert float(ratio) > 0 and interval.startswith('[') and interval.endswith(']')


def test_without_a_sheet_the_list_basis_prints_and_the_plan_basis_is_unavailable(project, tmp_path):
    config = _all_in_config(tmp_path, project)

    result = _report('--config', config)

    assert result.exit_code == 0, result.output
    assert 'plan basis unavailable: no eval price sheet at /nonexistent/df-eval-price-sheet.yaml' in result.stdout
    row = all_in_seed.all_in_rows(result.stdout)[all_in_seed.DEEPSEEK]
    assert float(row['list $/finished cand']) > 0
    assert row['plan $/finished cand'].startswith('unpriced: ')


def test_the_price_sheet_variable_is_honoured_without_the_flag(project, tmp_path, monkeypatch):
    config = _all_in_config(tmp_path, project)
    sheet = all_in_seed.write_sheet_file(tmp_path)
    monkeypatch.setenv('ORCH_EVAL_PRICE_SHEET', str(sheet))

    result = _report('--config', config)

    assert result.exit_code == 0, result.output
    assert f'price sheet: {sheet}' in result.stdout


def test_a_malformed_sheet_exits_non_zero_naming_the_file_and_field(project, tmp_path):
    config = _all_in_config(tmp_path, project)
    sheet = all_in_seed.write_sheet_file(tmp_path, verify_usd_per_hour=-1)

    result = _report('--config', config, '--price-sheet', str(sheet))

    assert result.exit_code != 0
    assert str(sheet) in result.output and 'verify_usd_per_hour' in result.output
    assert 'shadow-eval report' not in result.output


def test_a_report_without_the_implementer_shape_never_reads_the_sheet(project, tmp_path):
    config = _all_in_config(tmp_path, project)
    sheet = all_in_seed.write_sheet_file(tmp_path, verify_usd_per_hour=-1)

    result = _report('--config', config, '--shape', 'architect', '--price-sheet', str(sheet))

    assert 'shadow-eval report' in result.output, result.output
    assert 'verify_usd_per_hour' not in result.output
    assert 'all-in cost per finished task' not in result.output


def test_the_json_form_carries_the_all_in_object_and_validates(project, tmp_path):
    config = _all_in_config(tmp_path, project)
    sheet = all_in_seed.write_sheet_file(tmp_path)

    result = _report('--config', config, '--price-sheet', str(sheet), '--json')

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    _validator().validate(payload)
    all_in = payload['all_in']
    assert all_in['control'] == all_in_seed.CONTROL
    assert {line['arm']['candidate'] for line in all_in['lines']} == {all_in_seed.DEEPSEEK, all_in_seed.CODEX}


def test_the_architect_shape_carries_no_all_in_section(project, tmp_path):
    config = _all_in_config(tmp_path, project)

    text = _report('--config', config, '--shape', 'architect')
    as_json = _report('--config', config, '--shape', 'architect', '--json')

    assert text.exit_code == 0, text.output
    assert ALL_IN_TITLE not in text.stdout
    assert json.loads(as_json.stdout)['all_in'] is None
