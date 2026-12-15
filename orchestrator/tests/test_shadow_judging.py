"""The side-by-side judging's population and run (evals/shadow_judging.py), over a real RunStore.

Cells are seeded through ``_shadow_judge_seed``, so each judged arm has its
result written and its diff and fixture kept beside it as a workflow cell
keeps them. The rules are pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import re
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _eval_reader_doubles import pairwise_sections
from _eval_refusal import answered, refused_agent_result
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, wait_responsive
from _shadow_judge_seed import (
    CANDIDATE,
    CONTROL,
    OTHER_CANDIDATE,
    candidate_line,
    default_fixture,
    seat,
    seed_judged_arm,
    seed_judged_task,
    task_ids,
    write_judgement,
)
from _shadow_report_seed import BLOCKED_REVIEW_METRICS, PROJECT_ID, SETTLED_AT, make_project
from shared.cli_invoke import AgentResult, SubprocessResult

from orchestrator.agents.code_quality import guidance
from orchestrator.evals import configs
from orchestrator.evals.configs import EvalConfig, registered_configs
from orchestrator.evals.shadow_judge_records import (
    JudgeName,
    JudgingSkip,
    PairJudgement,
    Side,
    UnjudgedArm,
    candidate_first,
    judgements_path,
    load_judgement,
)
from orchestrator.evals.shadow_judging import (
    JudgingDeps,
    judging_population,
    judging_seats,
    read_population_judgements,
    run_judging,
)
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_scoring import CellVerdict
from orchestrator.shadow_types import ShadowCellState

pytestmark = pytest.mark.medium


def _population(project, **kwargs):
    return judging_population(project.store, PROJECT_ID, CONTROL, **kwargs)


def test_population_pairs_each_candidate_cell_with_the_control_cell_of_its_task(tmp_path):
    project = make_project(tmp_path)
    seeded = {task_id: seed_judged_task(project, task_id) for task_id in ('101', '102', '103')}

    population = _population(project)

    assert len(population.pairs) == 6
    assert population.skipped == ()
    for pair in population.pairs:
        control, arms = seeded[pair.candidate_cell.task_id]
        assert pair.control_cell == control
        assert pair.candidate_cell == arms[pair.candidate_cell.candidate]
        assert pair.candidate_cell.candidate != CONTROL
    assert {(pair.candidate_cell.task_id, pair.candidate_cell.candidate) for pair in population.pairs} == {
        (task_id, candidate) for task_id in seeded for candidate in (CANDIDATE, OTHER_CANDIDATE)
    }


def test_only_finished_runs_enter(tmp_path):
    project = make_project(tmp_path)
    finished = {
        ShadowCellState.AWAITING_REFERENCE: '201', ShadowCellState.SETTLED: '202', ShadowCellState.EXPIRED: '203',
    }
    unfinished = {ShadowCellState.CAP_EXCLUDED: '204', ShadowCellState.FAILED: '205', ShadowCellState.RUNNING: '206'}
    for state, task_id in {**finished, **unfinished}.items():
        seed_judged_arm(project, candidate=CONTROL, task_id=task_id, diff_text='+control\n')
        overrides: dict[str, Any] = {'tip_sha': None, 'run_ended_at': None} if state is ShadowCellState.RUNNING else {}
        seed_judged_arm(project, candidate=CANDIDATE, task_id=task_id, diff_text='+cand\n', state=state, **overrides)

    population = _population(project)

    assert sorted(pair.candidate_cell.task_id for pair in population.pairs) == sorted(finished.values())
    assert {pair.candidate_cell.state for pair in population.pairs} == set(finished)
    assert population.skipped == ()


def test_unjudgeable_cells_are_counted_under_their_reason(tmp_path):
    project = make_project(tmp_path)
    no_control = seed_judged_arm(project, candidate=CANDIDATE, task_id='301', diff_text='+c\n')
    seed_judged_arm(project, candidate=CONTROL, task_id='302', diff_text='+ctl\n')
    no_tip = seed_judged_arm(project, candidate=CANDIDATE, task_id='302', diff_text='+c\n', tip_sha=None)
    no_fixture = seed_judged_arm(project, candidate=OTHER_CANDIDATE, task_id='302', diff_text='+o\n', keep_fixture=False)
    seed_judged_arm(project, candidate=CONTROL, task_id='303', diff_text='+ctl\n', keep_diff=False)
    behind_control = [
        seed_judged_arm(project, candidate=candidate, task_id='303', diff_text='+x\n')
        for candidate in (CANDIDATE, OTHER_CANDIDATE)
    ]

    population = _population(project)

    assert population.pairs == ()
    skipped = {(arm.cell_id, arm.task_id, arm.candidate, arm.reason) for arm in population.skipped}
    assert skipped == {
        (no_control.cell_id, '301', CANDIDATE, JudgingSkip.NO_CONTROL),
        (no_tip.cell_id, '302', CANDIDATE, JudgingSkip.NO_TIP),
        (no_fixture.cell_id, '302', OTHER_CANDIDATE, JudgingSkip.INPUTS_MISSING),
        *((cell.cell_id, '303', cell.candidate, JudgingSkip.INPUTS_MISSING) for cell in behind_control),
    }


def test_limit_tasks_takes_the_first_tasks_by_the_controls_run_end(tmp_path):
    project = make_project(tmp_path)
    ended = {'401': 3, '402': 1, '403': 2}
    for task_id, hours in ended.items():
        seed_judged_task(project, task_id, candidates=(CANDIDATE,), run_ended_at=SETTLED_AT - timedelta(hours=hours))

    population = _population(project, limit_tasks=2)

    assert sorted(pair.candidate_cell.task_id for pair in population.pairs) == ['401', '403']
    with pytest.raises(ValueError, match='limit_tasks'):
        _population(project, limit_tasks=0)


def test_population_refuses_a_pair_whose_cells_disagree_on_base(tmp_path):
    project = make_project(tmp_path)
    control = seed_judged_arm(project, candidate=CONTROL, task_id='501', diff_text='+ctl\n', base_sha='a' * 40)
    candidate = seed_judged_arm(project, candidate=CANDIDATE, task_id='501', diff_text='+c\n', base_sha='c' * 40)

    with pytest.raises(ValueError) as raised:
        _population(project)

    for named in (control.cell_id, candidate.cell_id, 'a' * 40, 'c' * 40):
        assert named in str(raised.value)


# ---------------------------------------------------------------------------
# The run: both seats, the hash-fixed order, the swap re-judge, resumable records.
# ---------------------------------------------------------------------------

_CREDENTIALS = ('OPENAI_API_KEY', 'CODEX_API_KEY', 'CODEX_ACCESS_TOKEN')


def _a_wins(_call: dict[str, Any]) -> AgentResult:
    return answered({'winner': 'A', 'confidence': 0.7, 'reasoning': 'A reads better'})


class _Judges:
    """judging_seats over a recording invoke and a recording CLI runner; *answer* answers each call."""

    def __init__(self, answer: Callable[[dict[str, Any]], AgentResult] = _a_wins) -> None:
        self.calls: list[dict[str, Any]] = []
        self.runner_envs: list[dict[str, str]] = []
        self._answer = answer

    async def invoke(self, **kwargs: Any) -> AgentResult:
        self.calls.append(kwargs)
        return self._answer(kwargs)

    async def runner(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        self.runner_envs.append(env)
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)

    def deps(self) -> JudgingDeps:
        return JudgingDeps(seats=judging_seats(invoke=self.invoke, cli_runner=self.runner))

    def backend(self, name: str) -> list[dict[str, Any]]:
        return [call for call in self.calls if call['backend'] == name]


def _task_of(call: dict[str, Any]) -> str:
    match = re.search(r'Title of task (\d+)', call['prompt'])
    assert match is not None, call['prompt'][:300]
    return match.group(1)


async def _run(project, judges: _Judges, **kwargs: Any):
    return await run_judging(_population(project), judges.deps(), **kwargs)


def _result_of(cell: ShadowCell) -> Path:
    assert cell.result_path is not None
    return cell.result_path


def _record(cell) -> PairJudgement:
    record = load_judgement(cell.result_path)
    assert record is not None
    return record


@pytest.mark.asyncio
async def test_the_judge_prompt_carries_no_model_or_candidate_name(tmp_path):
    project = make_project(tmp_path)
    arms = {CONTROL: ('claude-opus-4-9', 'claude-opus-4-9-20261201'), CANDIDATE: ('glm-5.3', 'glm-5.3-0815'),
            OTHER_CANDIDATE: ('kimi-k2', 'kimi-k2-turbo-0901')}
    every_name = [name for arm, models in arms.items() for name in (arm, *models)]
    seeded = []
    for task_id in ('801', '802', '803'):
        for index, (arm, (configured, served)) in enumerate(arms.items()):
            loud = ' '.join([arm, configured, served, 'gpt-6.2-sol', 'claude-opus-high'])
            fixture = default_fixture(task_id)
            fixture['task_definition']['details'] = f'Compare against {loud}.'
            fixture['plan']['steps'].append({'id': 'step-2', 'type': 'impl', 'description': f'Mention {loud}'})
            seeded.append(seed_judged_arm(
                project, candidate=arm, task_id=task_id, fixture=fixture,
                diff_text=f'+# written by {loud}\n+{candidate_line(task_id, index)}\n',
                configured_model=configured, served_model=served, cost_usd=1.2345,
            ))
    judges = _Judges()

    await _run(project, judges)

    registry = {name for config in registered_configs() for name in (config.name, config.model) if name}
    forbidden = {*every_name, 'gpt-6.2-sol', 'claude-opus-high', *registry}
    renderings = {
        token for cell in seeded for token in (
            cell.cell_id, str(cell.cost_usd), cell.opened_at.isoformat(), str(cell.run_ended_at),
        )
    }
    guidance_title = guidance().strip().splitlines()[0]
    assert len(judges.calls) >= 12
    for call in judges.calls:
        text = call['prompt'] + call['system_prompt']
        lowered = text.lower()
        assert not [name for name in forbidden if name.lower() in lowered]
        assert not [token for token in renderings if token in text]
        task_id = _task_of(call)
        assert f'Title of task {task_id}' in text
        assert candidate_line(task_id, 0) in text  # the control's name-free line
        assert any(candidate_line(task_id, index) in text for index in (1, 2))
        assert f'Write the failing test for task {task_id}' in text
        assert guidance_title in call['system_prompt']


@pytest.mark.asyncio
async def test_a_run_walks_the_config_registry_once_however_many_pairs_it_judges(tmp_path, monkeypatch):
    """Walking the registry builds every endpoint bundle, each logging its missing-credential WARNING."""
    project = make_project(tmp_path)
    for task_id in task_ids(CANDIDATE, 3, sampled=False):
        seed_judged_task(project, task_id)
    walks: list[int] = []

    def counted() -> Iterator[EvalConfig]:
        walks.append(1)
        return registered_configs()

    monkeypatch.setattr(configs, 'registered_configs', counted)
    judges = _Judges()

    run = await _run(project, judges)

    assert len(run.judged) == 6
    assert len(walks) == 1


@pytest.mark.asyncio
async def test_each_pair_is_judged_by_both_seats_in_the_hash_fixed_order(tmp_path):
    project = make_project(tmp_path)
    for task_id in task_ids(CANDIDATE, 3, sampled=False):
        seed_judged_task(project, task_id, candidates=(CANDIDATE,))
    judges = _Judges()

    await _run(project, judges)

    opus, sol = judges.backend('claude'), judges.backend('codex')
    assert len(opus) == len(sol) == 3
    assert {(c['model'], c['effort']) for c in opus} == {('opus', 'xhigh')}
    assert {(c['model'], c['effort']) for c in sol} == {('gpt-6.2-sol', 'xhigh')}
    assert all('runner' in call for call in sol)
    for judge, calls in ((JudgeName.OPUS, opus), (JudgeName.SOL, sol)):
        for call in calls:
            task_id = _task_of(call)
            first = candidate_first(task_id, CANDIDATE, judge)
            assert (candidate_line(task_id, 0) in pairwise_sections(call['prompt'])[0]) is first
            [cell] = project.store.find_shadow_cells(ShadowCellQuery(PROJECT_ID, task_id=task_id, candidate=CANDIDATE))
            judged = _record(cell).seat(judge)
            assert judged is not None
            assert judged.verdict.winner is (Side.CANDIDATE if first else Side.CONTROL)


@pytest.mark.asyncio
async def test_a_swap_sampled_pair_is_rejudged_in_the_opposite_order_by_each_judge(tmp_path):
    project = make_project(tmp_path)
    [sampled] = task_ids(CANDIDATE, 1, sampled=True)
    [unsampled] = task_ids(CANDIDATE, 1, sampled=False)
    cells = {task_id: seed_judged_task(project, task_id, candidates=(CANDIDATE,))[1][CANDIDATE]
             for task_id in (sampled, unsampled)}
    judges = _Judges()

    await _run(project, judges)

    for judge, backend in ((JudgeName.OPUS, 'claude'), (JudgeName.SOL, 'codex')):
        on_sampled = [call for call in judges.backend(backend) if _task_of(call) == sampled]
        assert len(on_sampled) == 2
        shown_first = {candidate_line(sampled, 0) in pairwise_sections(call['prompt'])[0] for call in on_sampled}
        assert shown_first == {True, False}
        assert len([call for call in judges.backend(backend) if _task_of(call) == unsampled]) == 1
        sampled_seat = _record(cells[sampled]).seat(judge)
        unsampled_seat = _record(cells[unsampled]).seat(judge)
        assert sampled_seat is not None and sampled_seat.swap_check is not None
        assert sampled_seat.swap_check.measured
        assert unsampled_seat is not None and unsampled_seat.swap_check is None


@pytest.mark.asyncio
async def test_records_are_saved_beside_the_candidate_result_with_both_cells_verdicts(tmp_path):
    project = make_project(tmp_path)
    [task_id] = task_ids(CANDIDATE, 1, sampled=False)
    control = seed_judged_arm(project, candidate=CONTROL, task_id=task_id, diff_text='+control\n')
    candidate = seed_judged_arm(
        project, candidate=CANDIDATE, task_id=task_id, diff_text='+candidate\n', metrics=BLOCKED_REVIEW_METRICS,
    )

    run = await _run(project, _Judges())

    assert run.judged == (judgements_path(_result_of(candidate)),)
    record = _record(candidate)
    assert (record.candidate_verdict, record.control_verdict) == (CellVerdict.NOT_USABLE, CellVerdict.USABLE)
    assert (record.candidate_cell_id, record.control_cell_id) == (candidate.cell_id, control.cell_id)
    assert (record.candidate, record.control) == (CANDIDATE, CONTROL)
    assert record.complete


def _sol_refuses(call: dict[str, Any]) -> AgentResult:
    return refused_agent_result() if call['backend'] == 'codex' else _a_wins(call)


@pytest.mark.asyncio
async def test_a_rerun_keeps_measured_verdicts_and_rejudges_only_the_unmeasured(tmp_path):
    project = make_project(tmp_path)
    tasks = [*task_ids(CANDIDATE, 1, sampled=True), *task_ids(CANDIDATE, 2, sampled=False)]
    cells = [seed_judged_task(project, task_id, candidates=(CANDIDATE,))[1][CANDIDATE] for task_id in tasks]
    expected_calls = len(tasks) + 1  # one verdict per pair, one swap check on the sampled pair

    first = _Judges(_sol_refuses)
    await _run(project, first)
    opus_after_first = [_record(cell).seat(JudgeName.OPUS) for cell in cells]
    assert not any(_record(cell).complete for cell in cells)

    second = _Judges()
    await _run(project, second)
    assert len(second.calls) == expected_calls
    assert {call['backend'] for call in second.calls} == {'codex'}
    assert [_record(cell).seat(JudgeName.OPUS) for cell in cells] == opus_after_first
    assert all(_record(cell).complete for cell in cells)

    third = _Judges()
    run = await _run(project, third)
    assert third.calls == []
    assert set(run.kept) == {judgements_path(_result_of(cell)) for cell in cells}

    forced = _Judges()
    await _run(project, forced, force=True)
    assert len(forced.calls) == 2 * expected_calls


@pytest.mark.asyncio
async def test_a_record_naming_another_control_cell_is_replaced(tmp_path):
    project = make_project(tmp_path)
    [task_id] = task_ids(CANDIDATE, 1, sampled=False)
    control, arms = seed_judged_task(project, task_id, candidates=(CANDIDATE,))
    candidate = arms[CANDIDATE]
    stale_control = dataclasses.replace(control, cell_id='cell-stale-control')
    write_judgement(
        candidate, stale_control, *(seat(candidate, judge, Side.TIE) for judge in JudgeName),
    )
    judges = _Judges()

    await _run(project, judges)

    assert len(judges.calls) == 2
    assert _record(candidate).control_cell_id == control.cell_id


@pytest.mark.asyncio
async def test_an_unreadable_record_is_named_in_a_warning_before_it_is_replaced(tmp_path, caplog):
    project = make_project(tmp_path)
    [task_id] = task_ids(CANDIDATE, 1, sampled=False)
    candidate = seed_judged_task(project, task_id, candidates=(CANDIDATE,))[1][CANDIDATE]
    path = judgements_path(_result_of(candidate))
    path.write_text('{not json')
    judges = _Judges()

    with caplog.at_level(logging.WARNING, logger='orchestrator.evals.shadow_judging'):
        run = await _run(project, judges)

    assert run.judged == (path,)
    assert _record(candidate).complete
    [warning] = [r for r in caplog.records if r.name == 'orchestrator.evals.shadow_judging']
    assert warning.levelno == logging.WARNING
    assert str(path) in warning.getMessage() and 'JSONDecodeError' in warning.getMessage()


class _Overlapping(_Judges):
    """Each call waits for the other backend's first call to begin: only concurrent seats overlap.

    Sequential seats never see the other begin, so the wait gives up and fails the test by its label.
    """

    def __init__(self) -> None:
        super().__init__()
        self.started = {'claude': asyncio.Event(), 'codex': asyncio.Event()}
        self.overlapped: list[bool] = []

    async def invoke(self, **kwargs: Any) -> AgentResult:
        backend = kwargs['backend']
        self.started[backend].set()
        other = self.started['codex' if backend == 'claude' else 'claude']
        await wait_responsive(
            other.wait(),
            timeout=MERGE_GATE_BARRIER_TIMEOUT,
            label=f'the {backend} seat waiting for the other seat to begin',
        )
        self.overlapped.append(True)
        return await super().invoke(**kwargs)


@pytest.mark.asyncio
async def test_the_two_seats_judge_a_pair_concurrently(tmp_path):
    project = make_project(tmp_path)
    [task_id] = task_ids(CANDIDATE, 1, sampled=False)
    candidate = seed_judged_task(project, task_id, candidates=(CANDIDATE,))[1][CANDIDATE]
    judges = _Overlapping()

    await _run(project, judges)

    assert judges.overlapped == [True, True]
    record = _record(candidate)
    assert [seat.judge for seat in record.seats] == list(JudgeName)
    assert record.complete


def test_reading_a_population_sorts_each_pair_into_a_record_an_unreadable_or_an_unjudged(tmp_path):
    project = make_project(tmp_path)
    judged_task, broken_task, bare_task, stale_task = task_ids(CANDIDATE, 4, sampled=False)
    cells = {}
    for task_id in (judged_task, broken_task, bare_task, stale_task):
        control, arms = seed_judged_task(project, task_id, candidates=(CANDIDATE,))
        cells[task_id] = (control, arms[CANDIDATE])
    judged_control, judged = cells[judged_task]
    record = write_judgement(judged, judged_control, *(seat(judged, judge, Side.TIE) for judge in JudgeName))
    judgements_path(_result_of(cells[broken_task][1])).write_text('{not json')
    stale_control, stale = cells[stale_task]
    write_judgement(
        stale, dataclasses.replace(stale_control, cell_id='cell-stale-control'),
        *(seat(stale, judge, Side.TIE) for judge in JudgeName),
    )

    stored = read_population_judgements(_population(project))

    assert stored.records == (record,)
    [unreadable] = stored.unreadable
    broken = cells[broken_task][1]
    assert (unreadable.cell_id, unreadable.task_id) == (broken.cell_id, broken.task_id)
    assert set(stored.unjudged) == {
        UnjudgedArm(cell.cell_id, cell.task_id, CANDIDATE) for cell in (cells[bare_task][1], stale)
    }


@pytest.mark.asyncio
async def test_the_sol_seats_runner_strips_the_codex_api_credentials(tmp_path):
    project = make_project(tmp_path)
    [task_id] = task_ids(CANDIDATE, 1, sampled=False)
    seed_judged_task(project, task_id, candidates=(CANDIDATE,))
    judges = _Judges()
    await _run(project, judges)
    [sol] = judges.backend('codex')

    await sol['runner'](
        ['codex'], Path('/x'), {**{name: 'secret' for name in _CREDENTIALS}, 'PATH': '/usr/bin'},
        backend='codex', model='m',
    )

    assert judges.runner_envs == [{'PATH': '/usr/bin'}]


@pytest.mark.asyncio
async def test_a_pair_whose_result_cannot_be_read_is_reported_not_judged(tmp_path):
    project = make_project(tmp_path)
    good, bad = task_ids(CANDIDATE, 2, sampled=False)
    seed_judged_task(project, good, candidates=(CANDIDATE,))
    _control, arms = seed_judged_task(project, bad, candidates=(CANDIDATE,))
    broken = arms[CANDIDATE]
    _result_of(broken).write_text('{not json')
    judges = _Judges()

    run = await _run(project, judges)

    assert {_task_of(call) for call in judges.calls} == {good}
    [unreadable] = run.unreadable
    assert (unreadable.cell_id, unreadable.task_id) == (broken.cell_id, bad)
    assert str(broken.result_path) in unreadable.detail
    assert load_judgement(_result_of(broken)) is None
