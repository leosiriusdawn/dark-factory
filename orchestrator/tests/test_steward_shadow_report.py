"""The steward view of the shadow report: paired cost and action agreement per L0 (task 5820).

A steward pair is a settled steward cell whose result loads and whose L0 has
at least one production steward ``invocation_end`` row. Seeded through the
public stores on a real runs.db (``_shadow_report_seed.py``).
"""

from __future__ import annotations

import json

import pytest
from _shadow_report_seed import (
    PROJECT_ID,
    STEWARD_ARM,
    STEWARD_INCUMBENT,
    SeededProject,
    make_project,
    seed_production_steward_handling,
    seed_steward_cell,
)
from shared.project_layout import runs_db

from orchestrator.evals.paired_stats import bootstrap_mean_ci
from orchestrator.evals.shadow_report import RunsDbMissingError
from orchestrator.evals.steward_shadow_report import (
    StewardLine,
    StewardReport,
    read_steward_report,
    render_steward_text,
)
from orchestrator.event_store import EventStore
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, StewardAction


@pytest.fixture
def project(tmp_path) -> SeededProject:
    return make_project(tmp_path)


def _read(project: SeededProject, *, n_min: int = 2, candidate: str | None = None) -> StewardReport:
    return read_steward_report(
        project.db_path, project_id=PROJECT_ID, candidate=candidate, n_min=n_min,
    )


def _line(report: StewardReport, candidate: str = STEWARD_ARM) -> StewardLine:
    [line] = [line for line in report.lines if line.candidate == candidate]
    return line


class TestPairing:
    def test_a_pair_is_a_readable_result_with_a_production_handling(self, project):
        paired = [seed_steward_cell(project, cost_usd=1.0) for _ in range(2)]
        for cell in paired:
            seed_production_steward_handling(project.db_path, cell, cost_usd=2.0)
        seed_steward_cell(project, cost_usd=1.0)
        for state in (ShadowCellState.CAP_EXCLUDED, ShadowCellState.EXPIRED, ShadowCellState.FAILED):
            seed_steward_cell(project, state=state)

        line = _line(_read(project))

        assert (line.pairs, line.unpaired) == (2, 1)
        assert (line.cap_excluded, line.expired, line.failed) == (1, 1, 1)

    def test_one_line_per_candidate_arm_and_incumbent_mode(self, project):
        seed_steward_cell(project)
        seed_steward_cell(project, candidate='fresh_per_l0', incumbent='resume')

        report = _read(project)

        assert [(line.candidate, line.incumbent) for line in report.lines] == [
            ('fresh_per_l0', 'resume'), (STEWARD_ARM, STEWARD_INCUMBENT),
        ]

    def test_other_roles_and_other_l0s_are_not_production_handlings_of_this_l0(self, project):
        cell = seed_steward_cell(project)
        seed_production_steward_handling(project.db_path, cell, cost_usd=2.0, role='implementer')
        seed_production_steward_handling(
            project.db_path, cell, cost_usd=2.0, escalation_id='esc-elsewhere-1',
        )

        line = _line(_read(project))

        assert (line.pairs, line.unpaired) == (0, 1)

    def test_a_tasks_invocation_end_rows_are_read_once_however_many_cells_it_has(
        self, project, monkeypatch,
    ):
        for task_id, cost in (('7', 2.0), ('8', 5.0)):
            cells = [seed_steward_cell(project, task_id=task_id) for _ in range(2)]
            cells.append(seed_steward_cell(project, task_id=task_id, escalation_id='esc-shared-1'))
            for cell in cells:
                seed_production_steward_handling(project.db_path, cell, cost_usd=cost)
        reads: list[str] = []
        fetch = EventStore.fetch_events_by_type_all_runs

        def counting_fetch(self, *args, **kwargs):
            reads.append(kwargs['task_id'])
            return fetch(self, *args, **kwargs)

        monkeypatch.setattr(EventStore, 'fetch_events_by_type_all_runs', counting_fetch)

        line = _line(_read(project))

        assert (line.pairs, sorted(reads)) == (6, ['7', '8'])
        assert [(task.task_id, task.spend_usd.production) for task in line.tasks] == [
            ('7', 6.0), ('8', 15.0),
        ]

    def test_a_candidate_filter_reports_only_that_arm(self, project):
        seed_steward_cell(project)
        seed_steward_cell(project, candidate='fresh_per_l0', incumbent='resume')

        report = _read(project, candidate='fresh_per_l0')

        assert [line.candidate for line in report.lines] == ['fresh_per_l0']


class TestPairedFigures:
    @pytest.fixture
    def line(self, project) -> StewardLine:
        first = seed_steward_cell(
            project, cost_usd=1.0,
            result={'turns': 4, 'duration_ms': 1_000, 'budget_killed': True, 'fresh_fallbacks': 1,
                    'committed': True, 'verify_passed': True},
        )
        seed_production_steward_handling(
            project.db_path, first, cost_usd=0.5, turns=3, duration_ms=500, resume_fallbacks=2,
        )
        seed_production_steward_handling(
            project.db_path, first, cost_usd=1.5, turns=3, duration_ms=500, budget_killed=True,
        )
        second = seed_steward_cell(
            project, cost_usd=3.0,
            result={'turns': 8, 'duration_ms': 3_000, 'committed': True, 'verify_passed': False},
        )
        seed_production_steward_handling(
            project.db_path, second, cost_usd=1.0, turns=10, duration_ms=2_000, resume_fallbacks=1,
        )
        return _line(_read(project))

    def test_the_cost_delta_is_shadow_minus_production_per_l0_summed_over_its_handlings(self, line):
        assert line.cost_delta == bootstrap_mean_ci([1.0 - 2.0, 3.0 - 1.0])

    def test_turns_and_duration_are_meaned_per_arm(self, line):
        assert (line.mean_turns.shadow, line.mean_turns.production) == (6.0, 8.0)
        assert (line.mean_duration_ms.shadow, line.mean_duration_ms.production) == (2_000.0, 1_500.0)

    def test_budget_kills_and_fresh_fallbacks_are_counted_per_arm(self, line):
        assert (line.budget_kills.shadow, line.budget_kills.production) == (1, 1)
        assert (line.fresh_fallbacks.shadow, line.fresh_fallbacks.production) == (1, 3)

    def test_shadow_verify_passes_are_counted_over_committed_l0s(self, line):
        assert (line.verify_passed, line.committed) == (1, 2)


class TestAgreement:
    def test_agreement_compares_the_shadow_action_with_productions_and_lists_each_disagreement(
        self, project,
    ):
        agreeing = seed_steward_cell(project, reference_kind=ReferenceKind.L0_RESOLVED)
        disagreeing = seed_steward_cell(
            project, reference_kind=ReferenceKind.L0_ESCALATED,
            result={'action': StewardAction.DISMISS},
        )
        for cell in (agreeing, disagreeing):
            seed_production_steward_handling(project.db_path, cell, cost_usd=1.0)

        line = _line(_read(project))

        assert line.agreement_rate == 0.5
        [entry] = line.disagreements
        assert (
            entry.cell_id, entry.task_id, entry.escalation_id,
            entry.shadow_action, entry.production_action,
        ) == (
            disagreeing.cell_id, disagreeing.task_id, disagreeing.escalation_id,
            StewardAction.DISMISS, StewardAction.ESCALATE,
        )

    def test_spend_and_give_ups_are_reported_per_task_and_arm(self, project):
        gave_up = seed_steward_cell(
            project, cost_usd=1.0, reference_kind=ReferenceKind.L0_ABANDONED,
            result={'action': StewardAction.NONE},
        )
        same_task = seed_steward_cell(
            project, cost_usd=2.0, task_id=gave_up.task_id,
            reference_kind=ReferenceKind.L0_ESCALATED,
        )
        for cell, cost in ((gave_up, 0.5), (same_task, 0.25)):
            seed_production_steward_handling(project.db_path, cell, cost_usd=cost)

        [task] = _line(_read(project)).tasks

        assert task.task_id == gave_up.task_id
        assert (task.spend_usd.shadow, task.spend_usd.production) == (3.0, 0.75)
        assert (task.give_ups.shadow, task.give_ups.production) == (1, 2)

    def test_handing_the_l0_to_a_human_is_a_give_up_in_either_arm(self, project):
        both_escalated = seed_steward_cell(
            project, reference_kind=ReferenceKind.L0_ESCALATED,
            result={'action': StewardAction.ESCALATE},
        )
        shadow_escalated = seed_steward_cell(
            project, task_id=both_escalated.task_id, reference_kind=ReferenceKind.L0_RESOLVED,
            result={'action': StewardAction.ESCALATE},
        )
        for cell in (both_escalated, shadow_escalated):
            seed_production_steward_handling(project.db_path, cell, cost_usd=0.5)

        [task] = _line(_read(project)).tasks

        assert (task.give_ups.shadow, task.give_ups.production) == (2, 1)


class TestCompleteness:
    def test_an_unreadable_result_is_listed_and_makes_the_report_incomplete(self, project):
        gone = seed_steward_cell(project)
        seed_production_steward_handling(project.db_path, gone, cost_usd=1.0)
        assert gone.result_path is not None
        gone.result_path.write_text('{not json')

        report = _read(project)
        line = _line(report)

        assert report.complete is False
        assert [gap.cell_id for gap in line.result_missing] == [gone.cell_id]
        assert (line.pairs, line.unpaired) == (0, 0)
        assert 'result_missing' in line.tags
        assert gone.cell_id in render_steward_text(report)
        assert 'INCOMPLETE' in render_steward_text(report)

    def test_a_missing_runs_db_is_refused_and_not_created(self, tmp_path):
        with pytest.raises(RunsDbMissingError):
            read_steward_report(runs_db(tmp_path), project_id=PROJECT_ID, candidate=None, n_min=2)

        assert not runs_db(tmp_path).exists()


class TestRendering:
    @pytest.mark.parametrize(('n_min', 'underpowered'), [(1, False), (2, True)])
    def test_a_line_with_fewer_pairs_than_n_min_is_underpowered(self, project, n_min, underpowered):
        cell = seed_steward_cell(project)
        seed_production_steward_handling(project.db_path, cell, cost_usd=1.0)

        report = _read(project, n_min=n_min)

        assert ('UNDERPOWERED' in _line(report).tags) is underpowered
        assert ('UNDERPOWERED' in render_steward_text(report).split('\n\n', 1)[1]) is underpowered

    def test_the_preamble_words_n_min_as_the_c5_report_does_and_names_the_confounds(self, project):
        seed_steward_cell(project)

        text = render_steward_text(_read(project, n_min=3))
        preamble = text.split('\n\n', 1)[0]

        assert 'n_min 3: a line with fewer pairs is UNDERPOWERED' in preamble
        assert 'not a power calculation' in preamble
        for confound in ('null memory', 'recording escalation stub', 'sandbox', 'lifetime budget'):
            assert confound in preamble

    def test_the_text_lists_each_disagreement(self, project):
        cell = seed_steward_cell(
            project, reference_kind=ReferenceKind.L0_DISMISSED,
            result={'action': StewardAction.RESOLVE},
        )
        seed_production_steward_handling(project.db_path, cell, cost_usd=1.0)

        text = render_steward_text(_read(project))

        [listing] = [row for row in text.splitlines() if cell.cell_id in row]
        assert cell.escalation_id is not None
        for part in (cell.task_id, cell.escalation_id, 'resolve', 'dismiss'):
            assert part in listing

    def test_to_dict_round_trips_the_same_figures(self, project):
        cell = seed_steward_cell(project, cost_usd=2.0, result={'action': StewardAction.ESCALATE})
        seed_production_steward_handling(project.db_path, cell, cost_usd=1.5, budget_killed=True)
        report = _read(project)
        line = _line(report)

        payload = json.loads(json.dumps(report.to_dict()))
        [as_dict] = payload['lines']

        assert payload['complete'] is True
        assert payload['shape'] == 'steward'
        assert (as_dict['candidate'], as_dict['incumbent']) == (STEWARD_ARM, STEWARD_INCUMBENT)
        assert as_dict['pairs'] == line.pairs == 1
        assert as_dict['cost_delta']['mean_difference'] == line.cost_delta.mean == 0.5
        assert as_dict['budget_kills'] == {'shadow': 0, 'production': 1}
        assert as_dict['agreement_rate'] == line.agreement_rate == 0.0
        assert [entry['cell_id'] for entry in as_dict['disagreements']] == [cell.cell_id]
        assert [task['task_id'] for task in as_dict['tasks']] == [cell.task_id]
        assert as_dict['tags'] == list(line.tags)
