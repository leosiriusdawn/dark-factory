"""Seeds judgeable shadow cells and their judgement records for the side-by-side judging tests.

Builds on ``_shadow_report_seed.seed_tipped_cell``: a judged arm is a cell
with its result written, its final tip kept, and its diff and fixture kept
beside its result as ``shadow_cell.keep_cell_tip`` keeps them. A judgement
record is saved beside the candidate's result through ``save_judgement``.
A module rather than ``conftest.py`` for the reason ``_briefing_helpers.py``
gives.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from _shadow_report_seed import (
    CANDIDATE,
    OTHER_CANDIDATE,
    SETTLED_AT,
    SeededProject,
    seed_tipped_cell,
)

from orchestrator.config import ShadowEvalConfig
from orchestrator.evals.measurement import MeasurementStage, Unmeasured, UnmeasuredCause
from orchestrator.evals.shadow_cell import cell_diff_path, cell_kept_fixture_path
from orchestrator.evals.shadow_judge_records import (
    JudgeName,
    PairJudgement,
    SeatJudgement,
    SeatVerdict,
    Side,
    candidate_first,
    save_judgement,
    swap_sampled,
)
from orchestrator.evals.shadow_judge_report import JUDGING_TITLE
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_scoring import CellVerdict

__all__ = [
    'CANDIDATE',
    'CONTROL',
    'OTHER_CANDIDATE',
    'candidate_line',
    'control_line',
    'default_fixture',
    'judging_rows',
    'seat',
    'seed_judged_arm',
    'seed_judged_task',
    'task_ids',
    'write_judgement',
]

CONTROL = ShadowEvalConfig().consequence_implementer
"""The control arm's name in these tests: the incumbent implementer's config name."""


def default_fixture(task_id: str) -> dict[str, Any]:
    """A kept fixture as ``build_live_fixture`` renders one, with production's plan."""
    return {
        'id': f'shadow_{task_id}_cell',
        'name': f'Title of task {task_id}',
        'task_definition': {
            'title': f'Title of task {task_id}',
            'description': f'Description of task {task_id}',
            'details': f'Details of task {task_id}',
        },
        'plan': {
            'task_id': task_id,
            'title': f'Title of task {task_id}',
            'steps': [{'id': 'step-1', 'type': 'test', 'description': f'Write the failing test for task {task_id}'}],
        },
    }


def seed_judged_arm(
    project: SeededProject,
    *,
    candidate: str,
    task_id: str,
    diff_text: str,
    fixture: Mapping[str, Any] | None = None,
    metrics: Mapping[str, Any] | None = None,
    keep_diff: bool = True,
    keep_fixture: bool = True,
    **overrides: Any,
) -> ShadowCell:
    """A finished implementer cell of *candidate* on *task_id*, its diff and fixture kept beside its result."""
    if overrides.get('served_model') is not None:
        overrides.setdefault('running_at', SETTLED_AT - timedelta(hours=1))
    cell = seed_tipped_cell(project, candidate=candidate, task_id=task_id, metrics=metrics, **overrides)
    if cell.result_path is not None:
        if keep_diff:
            cell_diff_path(cell.result_path).write_text(diff_text)
        if keep_fixture:
            cell_kept_fixture_path(cell.result_path).write_text(json.dumps(fixture or default_fixture(task_id)))
    return cell


def control_line(task_id: str) -> str:
    """The line of the control's seeded diff on *task_id* that names no arm."""
    return f'control_line_{task_id} = 1'


def candidate_line(task_id: str, index: int) -> str:
    """The line of the *index*-th candidate's seeded diff on *task_id* that names no arm."""
    return f'candidate_{index}_line_{task_id} = 1'


def seed_judged_task(
    project: SeededProject, task_id: str, *, candidates: tuple[str, ...] = (CANDIDATE, OTHER_CANDIDATE),
    **overrides: Any,
) -> tuple[ShadowCell, dict[str, ShadowCell]]:
    """The control's cell on *task_id* and one cell per candidate.

    Each diff has a line naming its arm and a line that names none
    (``control_line``, ``candidate_line``).
    """
    control = seed_judged_arm(
        project, candidate=CONTROL, task_id=task_id,
        diff_text=f'+# by {CONTROL}\n+{control_line(task_id)}\n', **overrides,
    )
    arms = {
        candidate: seed_judged_arm(
            project, candidate=candidate, task_id=task_id,
            diff_text=f'+# by {candidate}\n+{candidate_line(task_id, index)}\n', **overrides,
        )
        for index, candidate in enumerate(candidates)
    }
    return control, arms


def task_ids(candidate: str, count: int, *, sampled: bool, prefix: str = '7') -> list[str]:
    """*count* task ids whose pair with *candidate* is (or is not) in the swap sample."""
    found = [f'{prefix}{n:03d}' for n in range(1000) if swap_sampled(f'{prefix}{n:03d}', candidate) is sampled]
    return found[:count]


def _verdict(task_id: str, candidate: str, judge: JudgeName, winner: Side | None, *, swapped: bool) -> SeatVerdict:
    first = candidate_first(task_id, candidate, judge) is not swapped
    if winner is None:
        refused = Unmeasured(MeasurementStage.PAIRWISE_JUDGE, UnmeasuredCause.CAP_HIT, 'seeded refusal', cost_usd=0.0)
        return SeatVerdict.from_unmeasured(refused, candidate_first=first)
    return SeatVerdict(winner=winner, confidence=0.8, reasoning='seeded', candidate_first=first, cost_usd=0.5)


def seat(
    cell: ShadowCell, judge: JudgeName, winner: Side | None, *,
    swap: Side | None = None, swap_unmeasured: bool = False,
) -> SeatJudgement:
    """*judge*'s seat on *cell*'s pair: *winner*, None for an unmeasured verdict, in the hash-fixed order.

    A swap check, in the opposite order, is recorded when *swap* names its
    winner, or unmeasured when *swap_unmeasured*; otherwise there is none.
    """
    check = None
    if swap is not None or swap_unmeasured:
        check = _verdict(cell.task_id, cell.candidate, judge, swap, swapped=True)
    return SeatJudgement(judge, _verdict(cell.task_id, cell.candidate, judge, winner, swapped=False), swap_check=check)


def write_judgement(
    candidate_cell: ShadowCell,
    control_cell: ShadowCell,
    *seats: SeatJudgement,
    candidate_verdict: CellVerdict = CellVerdict.USABLE,
    control_verdict: CellVerdict = CellVerdict.USABLE,
) -> PairJudgement:
    """The pair's record over *seats*, saved beside the candidate's result."""
    assert candidate_cell.result_path is not None
    assert candidate_cell.tip_sha is not None and control_cell.tip_sha is not None
    record = PairJudgement(
        project_id=candidate_cell.project_id, task_id=candidate_cell.task_id,
        candidate_cell_id=candidate_cell.cell_id, control_cell_id=control_cell.cell_id,
        candidate=candidate_cell.candidate, control=control_cell.candidate,
        candidate_tip=candidate_cell.tip_sha, control_tip=control_cell.tip_sha,
        candidate_verdict=candidate_verdict, control_verdict=control_verdict, seats=seats,
    )
    save_judgement(record, candidate_cell.result_path)
    return record


def judging_rows(text: str, title: str = JUDGING_TITLE) -> dict[str, dict[str, str]]:
    """The first judging table after the *title* line in *text*, each row keyed by its header, by candidate.

    The default title is the judging section's; ``BOTH_PASSED_TITLE`` reads the both-usable table.
    """
    lines = text.splitlines()
    titled = lines.index(title)
    start = next(index for index in range(titled, len(lines)) if lines[index].startswith('candidate'))
    header = re.split(r'\s{2,}', lines[start].strip())
    rows = {}
    for line in lines[start + 2:]:
        if not line.strip():
            break
        cells = re.split(r'\s{2,}', line.strip())
        rows[cells[0]] = dict(zip(header, cells, strict=True))
    return rows
