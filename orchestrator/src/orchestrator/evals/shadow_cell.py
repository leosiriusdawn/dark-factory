"""The cell mechanics every shadow runner shares (``plans/live-shadow-eval-prd.md``).

A cell is prepared as a detached eval worktree at the cell's base with its
fixture beside it in a directory of the cell's own, and released by removing
that whole directory. Before that, a workflow cell's final tip is kept under a
bookkeeping ref and its diff and fixture beside its result. A runner refuses a cell of a
shape it does not run, and charges a subscription cell the credits of its
candidate's own tokens.
"""

from __future__ import annotations

import json
import logging
import shutil
from collections.abc import Collection
from datetime import datetime
from pathlib import Path

from shared.git_async import run_git

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.evals.configs import antigravity_plan_models
from orchestrator.evals.credits import credits_for_usage
from orchestrator.evals.snapshots import (
    cleanup_eval_worktree,
    create_eval_worktree,
    eval_worktree_root,
)
from orchestrator.shadow_run_contract import CellRequest
from orchestrator.shadow_types import CostBasis, ShadowShape
from orchestrator.tree_removal import remove_tree

__all__ = [
    'CELL_TIP_REF_NAMESPACE',
    'ShapeNotWired',
    'cell_diff_path',
    'cell_fixture_path',
    'cell_kept_fixture_path',
    'charged_credits',
    'keep_cell_tip',
    'open_cell_worktree',
    'refuse_other_shapes',
    'release_cell',
    'remove_cell_directory',
]

logger = logging.getLogger(__name__)

_FIXTURE_NAME = 'fixture.json'
_WORKTREE_GLOB = 'run-*'
_DIFF_SUFFIX = '.diff'
_KEPT_FIXTURE_SUFFIX = '.fixture.json'

CELL_TIP_REF_NAMESPACE = 'refs/dark-factory/shadow-cell-tips/'
"""Where each workflow cell's final tip is kept, outside ``refs/heads`` so no branch listing sees it."""


class ShapeNotWired(ValueError):
    """The cell's shape is not among the shapes *runner* runs."""

    def __init__(self, runner: str, wired: Collection[ShadowShape], shape: ShadowShape) -> None:
        names = ', '.join(sorted(each.value for each in wired)) or 'no'
        super().__init__(f'{runner} runs the {names} shape(s) only (got {shape.value!r})')
        self.shape = shape


def refuse_other_shapes(runner: object, wired: ShadowShape, request: CellRequest) -> None:
    """Raise ``ShapeNotWired`` unless the cell is of the one shape *runner* runs."""
    if request.cell.shape is not wired:
        raise ShapeNotWired(type(runner).__name__, (wired,), request.cell.shape)


def cell_fixture_path(worktree: Path) -> Path:
    """Where a prepared cell's fixture sits: beside its worktree, in the cell's own directory."""
    return worktree.parent / _FIXTURE_NAME


def _worktrees_in(cell_directory: Path) -> list[Path]:
    return [path for path in cell_directory.glob(_WORKTREE_GLOB) if path.is_dir()]


async def remove_cell_directory(project_root: Path, cell_directory: Path) -> None:
    """Remove the cell's worktree, if one was cut, then its directory, fixture included.

    When git refuses to let the worktree go, the directory is left whole, so
    the worktree, its registration and its fixture stay coherent for a later
    ``git worktree remove``.
    """
    for worktree in _worktrees_in(cell_directory):
        await cleanup_eval_worktree(project_root, worktree)
    if _worktrees_in(cell_directory):
        return
    await remove_tree(cell_directory, ignore_errors=True)


async def open_cell_worktree(project_root: Path, fixture: dict, base_sha: str) -> Path:
    """A detached eval worktree at *base_sha* with *fixture* beside it; nothing is left behind on a raise."""
    try:
        worktree, _run_id = await create_eval_worktree(project_root, fixture['id'], base_sha)
        cell_fixture_path(worktree).write_text(json.dumps(fixture, indent=2))
    except Exception:
        await remove_cell_directory(project_root, eval_worktree_root(project_root) / fixture['id'])
        raise
    return worktree


def cell_diff_path(result_path: Path) -> Path:
    """Where a cell's diff sits: beside its result, named after it."""
    return result_path.with_suffix(_DIFF_SUFFIX)


def cell_kept_fixture_path(result_path: Path) -> Path:
    """Where a cell's fixture is kept: beside its result, named after it."""
    return result_path.with_suffix(_KEPT_FIXTURE_SUFFIX)


async def keep_cell_tip(
    project_root: Path, worktree: Path, cell_id: str, base_sha: str, result_path: Path,
) -> str:
    """Keep *worktree*'s final tip under the cell's ref, and its diff from *base_sha* and fixture beside the result.

    Returns the tip sha. The ref is written last, so a ref exists only once
    the cell's diff and fixture do and its tip sha is returned for the row.
    A missing fixture raises ``OSError``. Nothing prunes the ref, the diff or
    the fixture: they outlive the worktree so the campaign's ruling, and the
    side-by-side judging, can read what each cell was handed and produced.
    """
    tip = (await _git(worktree, 'rev-parse', '--verify', 'HEAD')).strip()
    diff = cell_diff_path(result_path)
    diff.parent.mkdir(parents=True, exist_ok=True)
    await _git(project_root, 'diff', f'--output={diff}', base_sha, tip)
    shutil.copyfile(cell_fixture_path(worktree), cell_kept_fixture_path(result_path))
    await _git(project_root, 'update-ref', f'{CELL_TIP_REF_NAMESPACE}{cell_id}', tip)
    return tip


async def _git(cwd: Path, *args: str) -> str:
    result = await run_git(['git', *args], cwd=cwd)
    if not result.ok:
        raise RuntimeError(f'git {" ".join(args)} failed (rc={result.returncode}): {result.stderr.strip()}')
    return result.stdout


async def release_cell(project_root: Path, worktree: Path) -> None:
    """Remove a prepared cell: its worktree, the meta root beside it and its fixture."""
    await remove_cell_directory(project_root, worktree.parent)


def charged_credits(
    request: CellRequest, tokens: TokenUsage | None, started_at: datetime, ended_at: datetime,
) -> float:
    """The credits the candidate's own *tokens* cost on its plan; 0.0 for a metered cell.

    An Antigravity-plan cell is 0.0 too: that plan bills an opaque quota, not
    credits, and its plan-basis dollars come from the private price sheet.
    """
    cell_id = request.cell.cell_id
    if request.cell.cost_basis is not CostBasis.SUBSCRIPTION:
        return 0.0
    if tokens is None:
        logger.warning(f'Shadow cell {cell_id}: no candidate usage recorded, its credits are unmeasured (0.0)')
        return 0.0
    model = request.candidate.model
    if model in antigravity_plan_models():
        logger.info(
            f"Shadow cell {cell_id}: {model} bills the Antigravity plan's opaque quota, not credits; "
            'its plan-basis dollars come from the price sheet'
        )
        return 0.0
    charge = credits_for_usage(model, tokens, started_at=started_at, ended_at=ended_at)
    logger.info(
        f'Shadow cell {cell_id}: {model} charged {charge.credits} credits at coefficient {charge.coefficient}'
    )
    return charge.credits
