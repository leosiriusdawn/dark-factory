"""Blind side-by-side judging of each finished candidate cell's change against the control cell's, by two judges.

Every parameter is pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol

from shared.cli_invoke import CliRunner, run_cli_subprocess

from orchestrator.agents.code_quality import guidance
from orchestrator.evals import configs
from orchestrator.evals.judge import (
    ClaudeJudge,
    CodexJudge,
    Invoke,
    JudgeBrief,
    PairwiseCase,
    PairwiseJudge,
    pairwise_prompt,
    strip_metadata,
)
from orchestrator.evals.measurement import Unmeasured
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.evals.results import ResultLoadError, load_result
from orchestrator.evals.shadow_cell import cell_diff_path, cell_kept_fixture_path
from orchestrator.evals.shadow_judge_records import (
    JudgementLoadError,
    JudgeName,
    JudgingSkip,
    PairJudgement,
    SeatJudgement,
    SeatVerdict,
    SkippedArm,
    UnjudgedArm,
    UnreadableArm,
    candidate_first,
    judgements_path,
    load_judgement,
    save_judgement,
    swap_sampled,
)
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_scoring import CellVerdict, implementer_verdict
from orchestrator.shadow_types import ShadowCellState, ShadowShape

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

logger = logging.getLogger(__name__)

__all__ = [
    'JUDGE_BUDGET_USD',
    'JUDGE_EFFORT',
    'OPUS_JUDGE_MODEL',
    'JudgingDeps',
    'JudgingPair',
    'JudgingPopulation',
    'JudgingRun',
    'PopulationJudgements',
    'SeatsFactory',
    'blinded_case',
    'judging_population',
    'judging_seats',
    'read_population_judgements',
    'redacted_names',
    'registry_names',
    'run_judging',
    'shadow_brief',
]

# The two seats, pre-registered in the PRD section named in the module docstring.
OPUS_JUDGE_MODEL = 'opus'
JUDGE_EFFORT = 'xhigh'
JUDGE_BUDGET_USD = 5.0

_FINISHED = frozenset({ShadowCellState.AWAITING_REFERENCE, ShadowCellState.SETTLED, ShadowCellState.EXPIRED})
"""Runs that finished; a cap-excluded or failed run did not, and its pass or fail is undecided."""

_NEVER_ENDED = datetime.min.replace(tzinfo=UTC)
"""The sort key of a task with no control run end; it sorts last, behind the ``ended is None`` flag."""


@dataclass(frozen=True)
class JudgingPair:
    """A candidate cell and the control's cell on the same task, both judgeable."""

    candidate_cell: ShadowCell
    control_cell: ShadowCell


@dataclass(frozen=True)
class JudgingPopulation:
    pairs: tuple[JudgingPair, ...]
    skipped: tuple[SkippedArm, ...]


def judging_population(
    store: RunStore, project_id: str, control: str, *, limit_tasks: int | None = None,
) -> JudgingPopulation:
    """Each finished implementer candidate cell paired with *control*'s cell on its task.

    Tasks are taken in the order of their control cell's run end, then task
    id, the first *limit_tasks* of them (all when None); a task with no
    control cell comes last. A cell that cannot be judged is skipped under
    its reason.
    """
    if limit_tasks is not None and limit_tasks < 1:
        raise ValueError(f'limit_tasks must be None or at least 1 (got {limit_tasks!r})')
    query = ShadowCellQuery(project_id, states=_FINISHED, shape=ShadowShape.IMPLEMENTER)
    by_task: dict[str, list[ShadowCell]] = {}
    for cell in store.find_shadow_cells(query):
        by_task.setdefault(cell.task_id, []).append(cell)
    tasks = sorted(by_task.items(), key=lambda item: _task_order(item[0], _control_cell(item[1], control)))
    pairs: list[JudgingPair] = []
    skipped: list[SkippedArm] = []
    for _task_id, cells in tasks[:limit_tasks]:
        task_pairs, task_skipped = _task_population(cells, control)
        pairs.extend(task_pairs)
        skipped.extend(task_skipped)
    return JudgingPopulation(tuple(pairs), tuple(skipped))


def _control_cell(cells: list[ShadowCell], control: str) -> ShadowCell | None:
    return next((cell for cell in cells if cell.candidate == control), None)


def _task_order(task_id: str, control_cell: ShadowCell | None) -> tuple[bool, datetime, str]:
    ended = None if control_cell is None else control_cell.run_ended_at
    return (ended is None, ended or _NEVER_ENDED, task_id)


def _task_population(cells: list[ShadowCell], control: str) -> tuple[list[JudgingPair], list[SkippedArm]]:
    candidates = [cell for cell in cells if cell.candidate != control]
    control_cell = _control_cell(cells, control)
    if control_cell is None:
        return [], [_skipped(cell, _own_skip_reason(cell) or JudgingSkip.NO_CONTROL) for cell in candidates]
    control_reason = _own_skip_reason(control_cell)
    if control_reason is not None:
        return [], [_skipped(cell, _own_skip_reason(cell) or control_reason) for cell in candidates]
    pairs: list[JudgingPair] = []
    skipped: list[SkippedArm] = []
    for cell in candidates:
        reason = _own_skip_reason(cell)
        if reason is not None:
            skipped.append(_skipped(cell, reason))
            continue
        _require_same_base(cell, control_cell)
        pairs.append(JudgingPair(cell, control_cell))
    return pairs, skipped


def _skipped(cell: ShadowCell, reason: JudgingSkip) -> SkippedArm:
    return SkippedArm(cell.cell_id, cell.task_id, cell.candidate, reason)


def _own_skip_reason(cell: ShadowCell) -> JudgingSkip | None:
    if cell.tip_sha is None:
        return JudgingSkip.NO_TIP
    if cell.result_path is None:
        return JudgingSkip.NO_RESULT_PATH
    if not (cell_diff_path(cell.result_path).is_file() and cell_kept_fixture_path(cell.result_path).is_file()):
        return JudgingSkip.INPUTS_MISSING
    return None


def _require_same_base(candidate: ShadowCell, control: ShadowCell) -> None:
    if candidate.base_sha != control.base_sha:
        raise ValueError(
            f'task {candidate.task_id!r}: candidate cell {candidate.cell_id!r} and control cell '
            f'{control.cell_id!r} disagree on base_sha ({candidate.base_sha!r} vs {control.base_sha!r}), '
            f'so their diffs are not from the same tree'
        )


class SeatsFactory(Protocol):
    """What builds a run's two judges over the campaign's usage gate: :func:`judging_seats` in production."""

    def __call__(self, *, usage_gate: UsageGate | None = None) -> Mapping[JudgeName, PairwiseJudge]: ...


def judging_seats(
    *, usage_gate: UsageGate | None = None, invoke: Invoke | None = None,
    cli_runner: CliRunner = run_cli_subprocess,
) -> Mapping[JudgeName, PairwiseJudge]:
    """The two judges: opus at xhigh on claude, and gpt-6.2-sol at xhigh on codex under the ChatGPT login."""
    return MappingProxyType({
        JudgeName.OPUS: ClaudeJudge(
            model=OPUS_JUDGE_MODEL, effort=JUDGE_EFFORT, max_budget_usd=JUDGE_BUDGET_USD,
            invoke=invoke, usage_gate=usage_gate,
        ),
        JudgeName.SOL: CodexJudge(
            model=configs.CODEX_SOL_MODEL, effort=JUDGE_EFFORT, max_budget_usd=JUDGE_BUDGET_USD,
            invoke=invoke, usage_gate=usage_gate, cli_runner=cli_runner,
        ),
    })


_SHADOW_SYSTEM_PROMPT = """\
You compare two changes made for the same software task, from the same plan,
on the same starting tree. You are not told who or what made either change.
Judge which change better does the task, against the definition of code
quality below, and cite by name the heuristics you rely on. Judge only what
you are shown. Reply with only the JSON object you are asked for.
"""

_SHADOW_CRITERIA = (
    'Which change better does the task, judged against the code-quality definition in your instructions? '
    'Name the winner (A, B, or tie when neither is better), your confidence from 0 to 1, and your reasons, '
    'citing the heuristics by name.'
)


def shadow_brief() -> JudgeBrief:
    """The side-by-side brief, its system prompt carrying the normative code-quality doc as rendered now."""
    return JudgeBrief(system_prompt=f'{_SHADOW_SYSTEM_PROMPT}\n{guidance()}', criteria=_SHADOW_CRITERIA)


def registry_names() -> tuple[str, ...]:
    """Every registered config's name and model, the names that could identify an arm of any pair.

    Walking the registry builds every endpoint bundle, each logging its
    missing-credential WARNING, so a run takes these once, not once per pair.
    """
    return _distinct(name for config in configs.registered_configs() for name in (config.name, config.model))


def redacted_names(pair: JudgingPair, registry: Sequence[str]) -> tuple[str, ...]:
    """Every name that could identify an arm: both cells' own, and every name in *registry*."""
    own = (
        name
        for cell in (pair.candidate_cell, pair.control_cell)
        for name in (cell.candidate, cell.configured_model, cell.served_model)
    )
    return _distinct((*own, *registry))


def _distinct(names: Iterable[str | None]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(name for name in names if name and name.strip()))


def blinded_case(pair: JudgingPair, registry: Sequence[str]) -> PairwiseCase:
    """The pair as the judge sees it: the control's kept task text and plan, the candidate's diff as A.

    *registry* is :func:`registry_names`, taken once by the caller.
    """
    fixture = json.loads(cell_kept_fixture_path(_result_path(pair.control_cell)).read_text(encoding='utf-8'))
    definition = fixture['task_definition']
    plan = fixture.get('plan')
    names = redacted_names(pair, registry)

    def blind(text: str) -> str:
        return strip_metadata(text, names=names)

    description = str(definition['description'])
    details = str(definition.get('details') or '')
    return PairwiseCase(
        task_name=blind(str(definition['title'])),
        task_description=blind(f'{description}\n\nDetails:\n{details}' if details.strip() else description),
        diff_a=blind(cell_diff_path(_result_path(pair.candidate_cell)).read_text(encoding='utf-8')),
        diff_b=blind(cell_diff_path(_result_path(pair.control_cell)).read_text(encoding='utf-8')),
        plan=None if not plan else blind(json.dumps({k: v for k, v in plan.items() if k != 'task_id'}, indent=2)),
    )


def _result_path(cell: ShadowCell) -> Path:
    if cell.result_path is None:
        raise ValueError(f'cell {cell.cell_id!r} has no result_path, so it has no kept artifacts')
    return cell.result_path


@dataclass(frozen=True)
class JudgingDeps:
    seats: Mapping[JudgeName, PairwiseJudge]


@dataclass(frozen=True)
class JudgingRun:
    """What a run did: records written, complete records left alone, pairs it could not judge, cells skipped."""

    judged: tuple[Path, ...]
    kept: tuple[Path, ...]
    unreadable: tuple[UnreadableArm, ...]
    skipped: tuple[SkippedArm, ...]


async def run_judging(population: JudgingPopulation, deps: JudgingDeps, *, force: bool = False) -> JudgingRun:
    """Judge every pair of *population* by both seats, saving each record beside the candidate's result.

    The two seats judge a pair concurrently, on their own backends. A
    complete record naming the same control cell is kept unless *force*.
    Otherwise its measured verdicts and swap checks are kept (unless
    *force*) and only the rest are asked for; an unreadable record is
    replaced, with a WARNING naming it. A pair whose result or kept inputs
    cannot be read is reported and never judged.
    """
    brief = shadow_brief()
    registry = registry_names()
    judged: list[Path] = []
    kept: list[Path] = []
    unreadable: list[UnreadableArm] = []
    for pair in population.pairs:
        path = judgements_path(_result_path(pair.candidate_cell))
        stored = None if force else _stored_for(pair)
        if stored is not None and stored.complete:
            kept.append(path)
            continue
        try:
            verdicts = (_cell_verdict(pair.candidate_cell), _cell_verdict(pair.control_cell))
            case = blinded_case(pair, registry)
        except (ResultLoadError, OSError, ValueError, KeyError, TypeError) as e:
            cell = pair.candidate_cell
            unreadable.append(UnreadableArm(cell.cell_id, cell.task_id, path, f'{type(e).__name__}: {e}'))
            continue
        seats = await asyncio.gather(*(
            _judge_seat(judge, deps.seats[judge], pair, case, brief, None if stored is None else stored.seat(judge))
            for judge in JudgeName
        ))
        save_judgement(_record(pair, verdicts, tuple(seats)), _result_path(pair.candidate_cell))
        judged.append(path)
    return JudgingRun(tuple(judged), tuple(kept), tuple(unreadable), population.skipped)


def _pair_record(pair: JudgingPair) -> PairJudgement | None:
    """The pair's stored record, None when absent or naming another control cell.

    One that cannot be read raises :class:`JudgementLoadError`.
    """
    stored = load_judgement(_result_path(pair.candidate_cell))
    if stored is None or stored.control_cell_id != pair.control_cell.cell_id:
        return None
    return stored


def _stored_for(pair: JudgingPair) -> PairJudgement | None:
    """The pair's stored record, None when absent, unreadable or naming another control cell.

    An unreadable one is named in a WARNING, because the run replaces it.
    """
    try:
        return _pair_record(pair)
    except JudgementLoadError as e:
        logger.warning('%s: unreadable judgement record, re-judging the pair and replacing it: %s', e.path, e.detail)
        return None


@dataclass(frozen=True)
class PopulationJudgements:
    """A population's stored judgements: each pair is a record, an unreadable or an unjudged."""

    records: tuple[PairJudgement, ...]
    unreadable: tuple[UnreadableArm, ...]
    unjudged: tuple[UnjudgedArm, ...]


def read_population_judgements(population: JudgingPopulation) -> PopulationJudgements:
    """Each pair's stored judgement, each that cannot be read, and each pair with none: every pair in exactly one."""
    records: list[PairJudgement] = []
    unreadable: list[UnreadableArm] = []
    unjudged: list[UnjudgedArm] = []
    for pair in population.pairs:
        cell = pair.candidate_cell
        try:
            record = _pair_record(pair)
        except JudgementLoadError as e:
            unreadable.append(UnreadableArm(cell.cell_id, cell.task_id, e.path, e.detail))
            continue
        if record is None:
            unjudged.append(UnjudgedArm(cell.cell_id, cell.task_id, cell.candidate))
        else:
            records.append(record)
    return PopulationJudgements(tuple(records), tuple(unreadable), tuple(unjudged))


def _cell_verdict(cell: ShadowCell) -> CellVerdict:
    return implementer_verdict(EvalMetrics.from_dict(load_result(_result_path(cell)).metrics))


async def _judge_seat(
    judge: JudgeName, seat: PairwiseJudge, pair: JudgingPair, case: PairwiseCase, brief: JudgeBrief,
    previous: SeatJudgement | None,
) -> SeatJudgement:
    """*judge*'s verdict, and its swap check on a sampled pair, keeping whatever *previous* measured."""
    cell = pair.candidate_cell
    first = candidate_first(cell.task_id, cell.candidate, judge)
    label = f'Side-by-side judge {judge.value}, task {cell.task_id}, cell {cell.cell_id}'
    verdict = previous.verdict if previous is not None and previous.verdict.measured else None
    if verdict is None:
        verdict = await _ask(seat, case, brief, candidate_first=first, label=label)
    swap_check = None
    if swap_sampled(cell.task_id, cell.candidate):
        earlier = None if previous is None else previous.swap_check
        swap_check = earlier if earlier is not None and earlier.measured else await _ask(
            seat, case, brief, candidate_first=not first, label=f'{label}, swapped',
        )
    return SeatJudgement(judge, verdict, swap_check=swap_check)


async def _ask(
    seat: PairwiseJudge, case: PairwiseCase, brief: JudgeBrief, *, candidate_first: bool, label: str,
) -> SeatVerdict:
    shown = case if candidate_first else case.swapped()
    outcome = await seat.answer(pairwise_prompt(shown, brief), brief.system_prompt, label=label)
    if isinstance(outcome, Unmeasured):
        return SeatVerdict.from_unmeasured(outcome, candidate_first=candidate_first)
    return SeatVerdict.from_answer(outcome.value, candidate_first=candidate_first, cost_usd=outcome.cost_usd)


def _record(
    pair: JudgingPair, verdicts: tuple[CellVerdict, CellVerdict], seats: tuple[SeatJudgement, ...],
) -> PairJudgement:
    candidate, control = pair.candidate_cell, pair.control_cell
    return PairJudgement(
        project_id=candidate.project_id, task_id=candidate.task_id,
        candidate_cell_id=candidate.cell_id, control_cell_id=control.cell_id,
        candidate=candidate.candidate, control=control.candidate,
        candidate_tip=_tip(candidate), control_tip=_tip(control),
        candidate_verdict=verdicts[0], control_verdict=verdicts[1], seats=seats,
    )


def _tip(cell: ShadowCell) -> str:
    if cell.tip_sha is None:
        raise ValueError(f'cell {cell.cell_id!r} has no kept tip, so it cannot be judged')
    return cell.tip_sha
