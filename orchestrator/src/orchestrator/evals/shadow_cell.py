"""The cell mechanics every shadow runner shares (``plans/live-shadow-eval-prd.md``).

A cell is prepared as a detached eval worktree at the cell's base with its
fixture beside it in a directory of the cell's own, and released by removing
that whole directory. A runner refuses a cell of a shape it does not run, runs
within one wall-clock ceiling, and charges a subscription cell the credits of
its candidate's own tokens.
"""

from __future__ import annotations

import json
import logging
import math
from collections.abc import Collection
from datetime import datetime
from pathlib import Path

from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.evals.credits import credits_for_usage
from orchestrator.evals.snapshots import (
    cleanup_eval_worktree,
    create_eval_worktree,
    eval_worktree_root,
)
from orchestrator.shadow_eval import CellRequest
from orchestrator.shadow_types import CostBasis, ShadowShape
from orchestrator.tree_removal import remove_tree

__all__ = [
    'SHADOW_CELL_CEILING_MINUTES',
    'ShapeNotWired',
    'cell_fixture_path',
    'charged_credits',
    'open_cell_worktree',
    'refuse_other_shapes',
    'release_cell',
    'remove_cell_directory',
]

logger = logging.getLogger(__name__)

SHADOW_CELL_CEILING_MINUTES = math.ceil(DEFAULT_CAP_WAIT_SANITY_SECS / 60)
"""A cell's wall-clock ceiling: never shorter than a cap wait the gate may legitimately sit out (task 11768 replaces it)."""

_FIXTURE_NAME = 'fixture.json'
_WORKTREE_GLOB = 'run-*'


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


async def release_cell(project_root: Path, worktree: Path) -> None:
    """Remove a prepared cell: its worktree, the meta root beside it and its fixture."""
    await remove_cell_directory(project_root, worktree.parent)


def charged_credits(
    request: CellRequest, tokens: TokenUsage | None, started_at: datetime, ended_at: datetime,
) -> float:
    """The credits the candidate's own *tokens* cost on its plan; 0.0 for a metered cell."""
    cell_id = request.cell.cell_id
    if request.cell.cost_basis is not CostBasis.SUBSCRIPTION:
        return 0.0
    if tokens is None:
        logger.warning(f'Shadow cell {cell_id}: no candidate usage recorded, its credits are unmeasured (0.0)')
        return 0.0
    model = request.candidate.model
    charge = credits_for_usage(model, tokens, started_at=started_at, ended_at=ended_at)
    logger.info(
        f'Shadow cell {cell_id}: {model} charged {charge.credits} credits at coefficient {charge.coefficient}'
    )
    return charge.credits
