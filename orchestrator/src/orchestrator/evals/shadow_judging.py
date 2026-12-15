"""Blind side-by-side judging of each finished candidate cell's change against the control cell's, by two judges.

Every parameter is pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from orchestrator.evals.shadow_cell import cell_diff_path, cell_kept_fixture_path
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_types import ShadowCellState, ShadowShape

__all__ = [
    'JudgingPair',
    'JudgingPopulation',
    'JudgingSkip',
    'SkippedArm',
    'judging_population',
]

_FINISHED = frozenset({ShadowCellState.AWAITING_REFERENCE, ShadowCellState.SETTLED, ShadowCellState.EXPIRED})
"""Runs that finished; a cap-excluded or failed run did not, and its pass or fail is undecided."""

_NEVER_ENDED = datetime.min.replace(tzinfo=UTC)
"""The sort key of a task with no control run end; it sorts last, behind the ``ended is None`` flag."""


class JudgingSkip(StrEnum):
    """Why a finished candidate cell is not judged: counted, never dropped."""

    NO_CONTROL = 'no_control'
    NO_TIP = 'no_tip'
    NO_RESULT_PATH = 'no_result_path'
    INPUTS_MISSING = 'inputs_missing'


@dataclass(frozen=True)
class SkippedArm:
    cell_id: str
    task_id: str
    candidate: str
    reason: JudgingSkip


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
    control_cell = _control_cell(cells, control)
    control_reason = JudgingSkip.NO_CONTROL if control_cell is None else _own_skip_reason(control_cell)
    pairs: list[JudgingPair] = []
    skipped: list[SkippedArm] = []
    for cell in cells:
        if cell.candidate == control:
            continue
        reason = _own_skip_reason(cell) or control_reason
        if control_cell is None or reason is not None:
            # Without a control cell control_reason is NO_CONTROL, so a reason is always named.
            skipped.append(SkippedArm(cell.cell_id, cell.task_id, cell.candidate, reason or JudgingSkip.NO_CONTROL))
            continue
        _require_same_base(cell, control_cell)
        pairs.append(JudgingPair(cell, control_cell))
    return pairs, skipped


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
