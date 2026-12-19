"""All-in dollars per finished task for each candidate against the control (evals/shadow_all_in.py).

The expected figures are derived here from the seeded per-arm inputs with the
formula of plans/live-shadow-eval-prd.md C5 "All-in cost per finished task":
direct = priced roles (judge excluded) + verify; a task the candidate failed
adds the control's all-in on it plus E x s; the control's own failure adds its
direct cost again plus E x s.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from _shadow_all_in_seed import (
    ALL_IN_TITLE_START,
    CODEX,
    CODEX_ARM,
    CONTROL,
    CONTROL_ARM,
    DEEPSEEK,
    DEEPSEEK_ARM,
    ESCALATION_CHARGE,
    GLM,
    GLM_ARM,
    LEVEL_TWO_SHARE,
    RULES,
    SEAT_RATE,
    SHEET,
    TASKS,
    VERIFY_USD_PER_HOUR,
    SeededArm,
    all_in_rows,
    seed_all_in_store,
    seed_arm_cell,
)
from _shadow_judge_seed import seat, write_judgement
from _shadow_report_seed import (
    PROJECT_ID,
    UNREVIEWED_METRICS,
    SeededProject,
    make_project,
    passing_landed_test,
    write_landed_record,
)

from orchestrator.evals import configs
from orchestrator.evals.landed_test_records import landed_tests_path
from orchestrator.evals.paired_stats import bootstrap_ratio_of_sums
from orchestrator.evals.price_sheet import MissingPriceSheet
from orchestrator.evals.shadow_all_in import (
    ADOPTION_CONFIDENCE,
    AllInLine,
    AllInPricing,
    AllInReport,
    build_all_in,
    render_all_in,
)
from orchestrator.evals.shadow_arms import ArmKey
from orchestrator.evals.shadow_cell_pricing import PriceBasis
from orchestrator.evals.shadow_cell_readings import read_shape_cells
from orchestrator.evals.shadow_judge_records import JudgeName, Side, judgements_path
from orchestrator.shadow_types import CostBasis, ShadowShape

SHEET_PATH = Path('/sheets/eval-price-sheet.yaml')
PRICING = AllInPricing(sheet=SHEET, rules=RULES, path=SHEET_PATH)
MISSING = MissingPriceSheet(Path('/nowhere/sheet.yaml'), 'no eval price sheet at /nowhere/sheet.yaml')
E_S = ESCALATION_CHARGE * LEVEL_TWO_SHARE

Pricer = Callable[[SeededArm], float]


def verify_usd(arm: SeededArm) -> float:
    return arm.verify_wall_secs / 3600 * VERIFY_USD_PER_HOUR


def list_direct(arm: SeededArm) -> float:
    return arm.model_spend + verify_usd(arm)


def plan_direct(arm: SeededArm) -> float:
    """Opus at the seat rate; deepseek pay-as-you-go at its metered dollars."""
    total = 0.0
    for model, dollars, _ in arm.roles.values():
        total += dollars * (SEAT_RATE if model == 'opus' else 1.0)
    return total + verify_usd(arm)


def control_all_in(task: str, direct: Pricer, escalation: float = E_S) -> float:
    cost = direct(CONTROL_ARM)
    if task in CONTROL_ARM.not_usable:
        cost += direct(CONTROL_ARM) + escalation
    return cost


def arm_all_in(arm: SeededArm, task: str, direct: Pricer, escalation: float = E_S) -> float:
    cost = direct(arm)
    if task in arm.not_usable:
        cost += control_all_in(task, direct, escalation) + escalation
    return cost


@pytest.fixture
def project(tmp_path: Path) -> SeededProject:
    seeded = make_project(tmp_path)
    seed_all_in_store(seeded)
    return seeded


def report_of(
    project: SeededProject,
    *,
    pricing: AllInPricing = PRICING,
    control: str | None = CONTROL,
    candidate: str | None = None,
) -> AllInReport:
    cells = read_shape_cells(project.store, PROJECT_ID, ShadowShape.IMPLEMENTER, None)
    return build_all_in(cells, control=control, candidate=candidate, pricing=pricing)


def line_of(report: AllInReport, candidate: str) -> AllInLine:
    [line] = [line for line in report.lines if line.arm.candidate == candidate]
    return line


class TestPerFinishedTask:
    @pytest.mark.parametrize(('basis', 'direct'), [
        (PriceBasis.LIST, list_direct), (PriceBasis.PLAN, plan_direct),
    ])
    def test_the_candidate_and_control_figures_follow_the_formula(
        self, project: SeededProject, basis: PriceBasis, direct: Pricer,
    ) -> None:
        figure = line_of(report_of(project), DEEPSEEK).basis(basis)

        arm = [arm_all_in(DEEPSEEK_ARM, task, direct) for task in TASKS]
        control = [control_all_in(task, direct) for task in TASKS]
        assert figure.arm_per_task == pytest.approx(math.fsum(arm) / len(TASKS))
        assert figure.control_per_task == pytest.approx(math.fsum(control) / len(TASKS))
        assert figure.unpriced is None
        assert figure.partial is False

    def test_the_ratio_and_its_interval_are_the_ratio_of_sums_bootstrap(
        self, project: SeededProject,
    ) -> None:
        figure = line_of(report_of(project), DEEPSEEK).basis(PriceBasis.LIST)

        units = [
            (arm_all_in(DEEPSEEK_ARM, task, list_direct), control_all_in(task, list_direct))
            for task in TASKS
        ]
        expected = bootstrap_ratio_of_sums(units, confidence=ADOPTION_CONFIDENCE)
        assert ADOPTION_CONFIDENCE == 0.90
        assert figure.ratio is not None
        assert figure.ratio.ratio == pytest.approx(expected.ratio)
        assert (figure.ratio.ci_low, figure.ratio.ci_high) == pytest.approx(
            (expected.ci_low, expected.ci_high),
        )
        assert expected.ci_high is not None
        assert figure.interval_below_one is (expected.ci_high < 1)

    def test_an_interval_wholly_above_one_is_not_below_one(self, project: SeededProject) -> None:
        # On the plan basis the deepseek arm's direct cost (pay-as-you-go
        # dollars) is above the control's seat-rated one on every task.
        plan = line_of(report_of(project), DEEPSEEK).basis(PriceBasis.PLAN)
        assert plan.ratio is not None and plan.ratio.ci_low is not None
        assert plan.ratio.ci_low > 1
        assert plan.interval_below_one is False

    def test_an_interval_wholly_below_one_is_stated(self, tmp_path: Path) -> None:
        # 10 credits (0.10) + an opus reviewer at the seat rate (0.24) + verify
        # (1.00) is below the control's seat-rated 1.84 on every task, and the
        # cheap arm passes every task, so every resample's ratio is below 1.
        cheap = replace(GLM_ARM, cost_credits=10.0, not_usable=frozenset())
        project = make_project(tmp_path)
        seed_all_in_store(project, arms=(CONTROL_ARM, cheap))
        report = report_of(project)

        plan = line_of(report, GLM).basis(PriceBasis.PLAN)

        assert plan.ratio is not None and plan.ratio.ci_high is not None
        assert plan.ratio.ci_high < 1
        assert plan.interval_below_one is True
        row = all_in_rows('\n'.join(render_all_in(report)))[f'{GLM} (subscription)']
        assert row['plan below 1'] == 'yes'


class TestPopulation:
    def test_unshared_and_unreviewed_tasks_are_left_out_and_counted(
        self, project: SeededProject,
    ) -> None:
        seed_arm_cell(project, DEEPSEEK_ARM, '7201', metrics=UNREVIEWED_METRICS)
        seed_arm_cell(project, CONTROL_ARM, '7201')
        seed_arm_cell(project, DEEPSEEK_ARM, '7202')

        line = line_of(report_of(project), DEEPSEEK)

        assert line.tasks == TASKS
        assert line.not_shared == 2

    def test_an_unmeasured_task_is_counted_by_cell_and_left_out_of_the_figures(
        self, project: SeededProject,
    ) -> None:
        unmeasured = seed_arm_cell(project, DEEPSEEK_ARM, '7203', metrics={'role_usage': None})
        seed_arm_cell(project, CONTROL_ARM, '7203')

        line = line_of(report_of(project), DEEPSEEK)

        assert line.tasks == TASKS
        assert line.unmeasured == (unmeasured.cell_id,)
        arm = [arm_all_in(DEEPSEEK_ARM, task, list_direct) for task in TASKS]
        assert line.basis(PriceBasis.LIST).arm_per_task == pytest.approx(math.fsum(arm) / len(TASKS))


class TestUnpriced:
    def test_a_codex_arm_is_unpriced_on_the_plan_basis_and_priced_on_the_list_basis(
        self, project: SeededProject,
    ) -> None:
        line = line_of(report_of(project), CODEX)

        plan = line.basis(PriceBasis.PLAN)
        assert plan.unpriced is not None and 'ChatGPT login' in plan.unpriced
        assert (plan.arm_per_task, plan.ratio) == (None, None)
        listed = line.basis(PriceBasis.LIST)
        arm = [arm_all_in(CODEX_ARM, task, list_direct) for task in TASKS]
        assert listed.arm_per_task == pytest.approx(math.fsum(arm) / len(TASKS))
        assert configs.CODEX_SOL_MODEL in RULES.chatgpt_login_models

    def test_without_a_sheet_the_plan_basis_is_unavailable_and_the_list_basis_partial(
        self, project: SeededProject,
    ) -> None:
        report = report_of(project, pricing=AllInPricing(sheet=MISSING, rules=RULES, path=MISSING.path))
        line = line_of(report, DEEPSEEK)

        assert line.basis(PriceBasis.PLAN).unpriced == MISSING.reason
        listed = line.basis(PriceBasis.LIST)
        assert listed.partial is True

        def spend(arm: SeededArm) -> float:
            return arm.model_spend

        arm = [arm_all_in(DEEPSEEK_ARM, task, spend, escalation=0.0) for task in TASKS]
        control = [control_all_in(task, spend, escalation=0.0) for task in TASKS]
        assert listed.arm_per_task == pytest.approx(math.fsum(arm) / len(TASKS))
        assert listed.control_per_task == pytest.approx(math.fsum(control) / len(TASKS))


class TestControlLine:
    def test_the_controls_own_line_has_its_all_in_and_no_ratio(self, project: SeededProject) -> None:
        report = report_of(project)

        [line] = report.control_lines
        assert line.arm == ArmKey(CONTROL, CostBasis.METERED)
        listed = line.basis(PriceBasis.LIST)
        control = [control_all_in(task, list_direct) for task in TASKS]
        assert listed.arm_per_task == pytest.approx(math.fsum(control) / len(TASKS))
        assert (listed.ratio, listed.interval_below_one, listed.control_per_task) == (None, None, None)

    def test_no_control_names_the_config_key(self, project: SeededProject) -> None:
        report = report_of(project, control=None)
        assert report.lines == () and report.control_lines == ()
        assert report.no_control is not None and 'shadow_eval.control' in report.no_control

    def test_the_candidate_filter_keeps_that_line_and_the_controls(self, project: SeededProject) -> None:
        report = report_of(project, candidate=CODEX)
        assert [line.arm.candidate for line in report.lines] == [CODEX]
        assert [line.arm.candidate for line in report.control_lines] == [CONTROL]


class TestActiveTime:
    def test_active_minutes_follow_the_fallback_rule(self, project: SeededProject) -> None:
        line = line_of(report_of(project), DEEPSEEK)

        def active(arm: SeededArm) -> float:
            return arm.active_secs

        minutes = [arm_all_in(DEEPSEEK_ARM, task, active, escalation=0.0) / 60 for task in TASKS]
        assert line.active_minutes == pytest.approx(math.fsum(minutes) / len(TASKS))

    def test_a_missing_active_time_leaves_the_figure_unmeasured(self, project: SeededProject) -> None:
        seed_arm_cell(project, DEEPSEEK_ARM, '7204', metrics={'active_secs': None})
        seed_arm_cell(project, CONTROL_ARM, '7204')

        assert line_of(report_of(project), DEEPSEEK).active_minutes is None


class TestJudgingBeside:
    def test_the_candidates_judging_win_rates_sit_on_its_line(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        cells = seed_all_in_store(project)
        for task in TASKS[:3]:
            candidate = cells[(DEEPSEEK, task)]
            write_judgement(
                candidate, cells[(CONTROL, task)],
                seat(candidate, JudgeName.OPUS, Side.CANDIDATE), seat(candidate, JudgeName.SOL, Side.CONTROL),
            )

        report = report_of(project)
        judging = line_of(report, DEEPSEEK).judging
        assert judging is not None
        assert judging.tallies[JudgeName.OPUS].win_rate.mean == 1.0
        assert judging.tallies[JudgeName.SOL].win_rate.n == 3
        rows = all_in_rows('\n'.join(render_all_in(report)))
        assert (rows[DEEPSEEK]['opus win (n)'], rows[DEEPSEEK]['sol win (n)']) == ('1.00 (n=3)', '0.00 (n=3)')
        assert (rows[CODEX]['opus win (n)'], rows[CODEX]['sol win (n)']) == ('-', '-')
        assert line_of(report, CODEX).judging is None

    def test_only_the_lines_own_tasks_are_judged(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        cells = seed_all_in_store(project)
        unreviewed = seed_arm_cell(project, DEEPSEEK_ARM, '7201', metrics=UNREVIEWED_METRICS)
        control = seed_arm_cell(project, CONTROL_ARM, '7201')
        for candidate, against in ((cells[(DEEPSEEK, TASKS[0])], cells[(CONTROL, TASKS[0])]), (unreviewed, control)):
            write_judgement(
                candidate, against,
                seat(candidate, JudgeName.OPUS, Side.CANDIDATE), seat(candidate, JudgeName.SOL, Side.CONTROL),
            )

        line = line_of(report_of(project), DEEPSEEK)

        assert '7201' not in line.tasks
        assert line.judging is not None and line.judging.tasks == 1

    def test_an_unreadable_judgement_is_named_and_marked(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        cells = seed_all_in_store(project)
        candidate = cells[(DEEPSEEK, TASKS[0])]
        write_judgement(
            candidate, cells[(CONTROL, TASKS[0])],
            seat(candidate, JudgeName.OPUS, Side.CANDIDATE), seat(candidate, JudgeName.SOL, Side.CONTROL),
        )
        broken = cells[(DEEPSEEK, TASKS[1])]
        assert broken.result_path is not None
        judgements_path(broken.result_path).write_text('{not json')

        report = report_of(project)

        line = line_of(report, DEEPSEEK)
        assert line.judging_unreadable == (broken.cell_id,)
        assert line.to_dict()['judging_unreadable'] == [broken.cell_id]
        rows = all_in_rows('\n'.join(render_all_in(report)))
        assert rows[DEEPSEEK]['opus win (n)'] == '1.00 (n=1) [1 unreadable]'
        assert rows[CODEX]['opus win (n)'] == '-'


class TestLandedBeside:
    def test_the_candidates_and_controls_landed_shares_sit_on_its_line(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        cells = seed_all_in_store(project)
        for candidate in (DEEPSEEK, CONTROL):
            write_landed_record(cells[(candidate, TASKS[0])], passing_landed_test('test_sum'))

        report = report_of(project)
        landed = line_of(report, DEEPSEEK).landed
        assert landed is not None
        assert (landed.arm.pass_unmodified, landed.control.pass_unmodified) == (1.0, 1.0)
        rows = all_in_rows('\n'.join(render_all_in(report)))
        assert rows[DEEPSEEK]['landed cand unmod/adapt/np/fail'] == '100.0%/100.0%/0.0%/0.0%'
        assert rows[DEEPSEEK]['landed ctl unmod/adapt/np/fail'] == '100.0%/100.0%/0.0%/0.0%'
        assert rows[CODEX]['landed cand unmod/adapt/np/fail'] == '-'

    def test_an_unreadable_landed_record_is_named_and_marked(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        cells = seed_all_in_store(project)
        for candidate in (DEEPSEEK, CONTROL):
            write_landed_record(cells[(candidate, TASKS[0])], passing_landed_test('test_sum'))
        broken = cells[(CONTROL, TASKS[1])]
        assert broken.result_path is not None
        landed_tests_path(broken.result_path).write_text('{not json')

        report = report_of(project)

        assert line_of(report, DEEPSEEK).landed_unreadable == (broken.cell_id,)
        assert line_of(report, CODEX).landed_unreadable == (broken.cell_id,)
        rows = all_in_rows('\n'.join(render_all_in(report)))
        assert rows[DEEPSEEK]['landed cand unmod/adapt/np/fail'] == '100.0%/100.0%/0.0%/0.0% [1 unreadable]'
        assert rows[DEEPSEEK]['landed ctl unmod/adapt/np/fail'] == '100.0%/100.0%/0.0%/0.0% [1 unreadable]'
        assert rows[CODEX]['landed cand unmod/adapt/np/fail'] == '- [1 unreadable]'


class TestRendered:
    def test_the_section_names_the_measure_and_every_term_it_used(self, project: SeededProject) -> None:
        lines = render_all_in(report_of(project))

        assert lines[0].startswith(ALL_IN_TITLE_START)
        text = '\n'.join(lines)
        assert str(SHEET_PATH) in text
        assert 'escalation charge 10.00' in text
        assert 'level-2 share 0.50 (2026-11-01 to 2026-12-01, n=8)' in text
        assert 'verify 2.00/hour' in text
        assert 'adopt' not in text.lower()

    def test_one_row_per_arm_with_both_bases_side_by_side_and_active_time_last(
        self, project: SeededProject,
    ) -> None:
        rows = all_in_rows('\n'.join(render_all_in(report_of(project))))

        assert set(rows) == {CONTROL, DEEPSEEK, CODEX}
        row = rows[DEEPSEEK]
        arm = [arm_all_in(DEEPSEEK_ARM, task, list_direct) for task in TASKS]
        assert row['list $/finished cand'] == f'{math.fsum(arm) / len(TASKS):.2f}'
        assert row['control'] == CONTROL
        assert row['tasks'] == '6'
        assert row['plan below 1'] == 'no'
        assert row['list ratio [90% CI]'].count('[') == 1
        assert rows[CONTROL]['list ratio [90% CI]'] == '-'

    def test_an_unpriced_basis_prints_its_reason_never_a_number(self, project: SeededProject) -> None:
        row = all_in_rows('\n'.join(render_all_in(report_of(project))))[CODEX]

        assert row['plan $/finished cand'].startswith('unpriced: ')
        assert 'ChatGPT login' in row['plan $/finished cand']
        for column in ('plan $/finished ctl', 'plan ratio [90% CI]', 'plan below 1'):
            assert not any(character.isdigit() for character in row[column])

    def test_a_subscription_arms_list_dollars_are_tagged_imputed(self, tmp_path: Path) -> None:
        project = make_project(tmp_path)
        seed_all_in_store(project, arms=(CONTROL_ARM, GLM_ARM))

        row = all_in_rows('\n'.join(render_all_in(report_of(project))))[f'{GLM_ARM.candidate} (subscription)']

        assert row['list $/finished cand'].endswith('[imputed]')
        assert not row['plan $/finished cand'].endswith('[imputed]')
        assert not row['list $/finished ctl'].endswith('[imputed]')

    def test_without_a_sheet_the_plan_basis_is_said_unavailable(self, project: SeededProject) -> None:
        report = report_of(project, pricing=AllInPricing(sheet=MISSING, rules=RULES, path=MISSING.path))
        text = '\n'.join(render_all_in(report))

        assert f'plan basis unavailable: {MISSING.reason}' in text
        assert 'verify and escalation terms excluded' in text

    def test_no_control_says_why(self, project: SeededProject) -> None:
        lines = render_all_in(report_of(project, control=None))
        assert lines[0].startswith(ALL_IN_TITLE_START)
        assert any('shadow_eval.control' in line for line in lines)


class TestMachineForm:
    def test_every_figure_is_in_the_dict(self, project: SeededProject) -> None:
        document = report_of(project).to_dict()

        assert document['control'] == CONTROL
        assert document['confidence'] == ADOPTION_CONFIDENCE
        assert document['price_sheet']['path'] == str(SHEET_PATH)
        assert document['price_sheet']['level_two_share']['share'] == LEVEL_TWO_SHARE
        [line] = [line for line in document['lines'] if line['arm']['candidate'] == DEEPSEEK]
        assert line['tasks'] == list(TASKS)
        assert set(line) >= {'plan', 'list', 'active_minutes', 'judging', 'landed', 'not_shared', 'unmeasured'}
        assert line['list']['ratio']['n'] == len(TASKS)
        assert line['plan']['interval_below_one'] is False
        [control] = document['control_lines']
        assert control['list']['ratio'] is None
