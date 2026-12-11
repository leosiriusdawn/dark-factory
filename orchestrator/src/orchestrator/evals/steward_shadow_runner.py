"""The steward shape's runner: one eval worktree per production steward lineage.

Implements ``shadow_eval.ShadowRunner`` for steward cells
(``plans/live-shadow-eval-prd.md``, task 5820). A lineage is one production
``TaskSteward`` instance, and its L0s are paired in order: the resume arm keeps
one session across them, which needs a stable cwd, so the lineage owns a single
eval worktree that each cell reseeds to its own base. The lineage also carries
what the arm remembers between L0s: the resume arm's session and reported
total, and the handled digest a fresh arm is briefed with.

The lineage registry is this runner's process state, with one owner. A
lineage's worktree is its only shared resource, and a per-lineage lock held
from ``prepare`` to ``release`` serialises the lineage's cells. Ending a
lineage never drops a cell already queued on it: the lineage, its carried
memory and its worktree live until the last such cell has released.

Rationale: ``plans/live-shadow-eval-prd.md`` §"Steward shape (task 5820)".
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Protocol

from shared.usage_gate import UsageGate

from orchestrator.agents.steward_digest import HandledL0
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.shadow_cell import (
    charged_credits,
    open_cell_worktree,
    refuse_other_shapes,
    remove_cell_directory,
)
from orchestrator.evals.snapshots import eval_worktree_root, reseed_eval_worktree
from orchestrator.evals.steward_shadow import StewardL0Outcome, StewardL0Run, run_steward_l0
from orchestrator.shadow_eval import CellRequest, CellRunOutcome
from orchestrator.shadow_types import ShadowShape
from orchestrator.steward_session_mode import (
    STEWARD_SESSION_MODES,
    StewardSessionMode,
    carries_session_across_l0s,
)
from orchestrator.time_sources import resolve_wall_time_source
from orchestrator.workflow_types import StewardL0

__all__ = [
    'EvalLineageWorkspace',
    'StewardShadowRunner',
    'StewardWorkspace',
    'is_lineage_directory',
    'lineage_fixture_cell_id',
]

_LINEAGE_MARK = 'lineage'
_LINEAGE_DIRECTORY_RE = re.compile(rf'^shadow_\S+_{_LINEAGE_MARK}[0-9A-Za-z]+$')
_ENDED_LINEAGE_MEMORY = 1024


def lineage_fixture_cell_id(lineage_id: str) -> str:
    """The fixture cell id a lineage's worktree directory is named by.

    Marked, so a lineage directory can never be taken for a per-cell directory
    of another shape, whose cell id is a ulid or a hex uuid.
    """
    return f'{_LINEAGE_MARK}{lineage_id}'


def is_lineage_directory(path: Path) -> bool:
    return bool(_LINEAGE_DIRECTORY_RE.fullmatch(path.name))


class StewardWorkspace(Protocol):
    """The eval worktree operations a steward lineage needs."""

    async def create(self, project_root: Path, fixture: dict, sha: str) -> Path: ...

    async def reseed(self, worktree: Path, sha: str) -> None: ...

    async def remove(self, project_root: Path, lineage_dir: Path) -> None: ...

    def list_lineage_dirs(self, project_root: Path) -> list[Path]: ...


class EvalLineageWorkspace:
    """The real workspace: shadow cell worktrees under ``snapshots.eval_worktree_root``."""

    async def create(self, project_root: Path, fixture: dict, sha: str) -> Path:
        return await open_cell_worktree(project_root, fixture, sha)

    async def reseed(self, worktree: Path, sha: str) -> None:
        await reseed_eval_worktree(worktree, sha)

    async def remove(self, project_root: Path, lineage_dir: Path) -> None:
        await remove_cell_directory(project_root, lineage_dir)

    def list_lineage_dirs(self, project_root: Path) -> list[Path]:
        root = eval_worktree_root(project_root)
        if not root.is_dir():
            return []
        return sorted(path for path in root.iterdir() if path.is_dir() and is_lineage_directory(path))


@dataclass
class _Lineage:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    worktree: Path | None = None
    session_id: str | None = None
    reported_total_usd: float | None = None
    last_arm: StewardSessionMode | None = None
    handled: tuple[HandledL0, ...] = ()
    ended: bool = False
    cells: int = 0
    """The cells between ``prepare`` and ``release``, the lock holder included."""

    def session_for(self, arm: StewardSessionMode) -> tuple[str | None, float | None]:
        """The session a cell of *arm* is handed: the resume arm's own, never another arm's."""
        if carries_session_across_l0s(arm) and self.last_arm == arm:
            return self.session_id, self.reported_total_usd
        return None, None

    def carry(self, arm: StewardSessionMode, outcome: StewardL0Outcome) -> None:
        """Keep what the arm remembers after a completed L0: its session, or its digest entry."""
        self.session_id = outcome.session_id
        self.reported_total_usd = outcome.reported_total_usd
        self.last_arm = arm
        if not carries_session_across_l0s(arm) and outcome.handled_entry is not None:
            self.handled = (*self.handled, outcome.handled_entry)


RunL0 = Callable[..., Awaitable[StewardL0Outcome]]


def _l0_of(request: CellRequest) -> StewardL0:
    if request.steward is None:
        raise ValueError(f'Steward shadow cell {request.cell.cell_id}: the request carries no L0')
    return request.steward


def _arm_of(request: CellRequest) -> StewardSessionMode:
    for arm in STEWARD_SESSION_MODES:
        if request.cell.candidate == arm:
            return arm
    raise ValueError(
        f'Steward shadow cell {request.cell.cell_id}: candidate {request.cell.candidate!r} '
        f'names no session mode; expected one of {STEWARD_SESSION_MODES}'
    )


class StewardShadowRunner:
    """Runs steward cells, one lineage worktree and one carried memory per production steward."""

    def __init__(
        self,
        base_config: OrchestratorConfig,
        *,
        usage_gate: UsageGate | None,
        results_dir: Path,
        workspace: StewardWorkspace | None = None,
        run_l0: RunL0 = run_steward_l0,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results_dir = results_dir
        self._workspace = workspace or EvalLineageWorkspace()
        self._run_l0 = run_l0
        self._clock = resolve_wall_time_source(clock)
        self._lineages: dict[str, _Lineage] = {}
        self._ended_ids: dict[str, None] = {}

    async def prepare(self, request: CellRequest) -> Path:
        refuse_other_shapes(self, ShadowShape.STEWARD, request)
        l0 = _l0_of(request)
        lineage = self._lineages.get(l0.lineage_id)
        if lineage is None:
            lineage = _Lineage(ended=l0.lineage_id in self._ended_ids)
            self._lineages[l0.lineage_id] = lineage
        lineage.cells += 1
        try:
            await lineage.lock.acquire()
        except BaseException:
            lineage.cells -= 1
            await self._retire_if_unused_locking(l0.lineage_id, lineage)
            raise
        try:
            if lineage.worktree is None:
                lineage.worktree = await self._workspace.create(
                    self._base_config.project_root, self._lineage_fixture(request, l0),
                    request.cell.base_sha,
                )
            else:
                await self._workspace.reseed(lineage.worktree, request.cell.base_sha)
        except BaseException:
            await self._leave(l0.lineage_id, lineage)
            raise
        return lineage.worktree

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        l0 = _l0_of(request)
        lineage = self._lineages[l0.lineage_id]
        arm = _arm_of(request)
        session_id, reported_total_usd = lineage.session_for(arm)
        started_at = self._clock()
        outcome = await self._run_l0(
            StewardL0Run(
                cell=request.cell,
                l0=l0,
                candidate=request.candidate,
                worktree=worktree,
                carried_session_id=session_id,
                carried_total_usd=reported_total_usd,
                handled=lineage.handled,
            ),
            base_config=self._base_config,
            usage_gate=self._usage_gate,
            results_dir=self._results_dir,
        )
        if outcome.result is None:
            return CellRunOutcome(end=outcome.end)
        lineage.carry(arm, outcome)
        return CellRunOutcome(
            end=outcome.end,
            steward=outcome.result,
            result_path=outcome.result_path,
            cost_usd=outcome.result.cost_usd,
            cost_credits=charged_credits(request, None, started_at, self._clock()),
            served_model=outcome.result.served_model,
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        l0 = _l0_of(request)
        await self._leave(l0.lineage_id, self._lineages[l0.lineage_id])

    async def end_lineage(self, lineage_id: str) -> None:
        """End the lineage; it goes now when no cell is on it, else when its last cell releases.

        A lineage this runner does not know yet is remembered as ended, so a
        cell that reaches it later runs once and removes its worktree at release.
        """
        self._ended_ids[lineage_id] = None
        while len(self._ended_ids) > _ENDED_LINEAGE_MEMORY:
            del self._ended_ids[next(iter(self._ended_ids))]
        lineage = self._lineages.get(lineage_id)
        if lineage is None:
            return
        lineage.ended = True
        await self._retire_if_unused_locking(lineage_id, lineage)

    async def reclaim_orphans(self) -> None:
        """Remove the lineage directories a previous process left; no other shape's cells are touched."""
        live = {lineage.worktree.parent for lineage in self._lineages.values() if lineage.worktree}
        for lineage_dir in self._workspace.list_lineage_dirs(self._base_config.project_root):
            if is_lineage_directory(lineage_dir) and lineage_dir not in live:
                await self._workspace.remove(self._base_config.project_root, lineage_dir)

    async def aclose(self) -> None:
        lineages, self._lineages = list(self._lineages.values()), {}
        for lineage in lineages:
            await self._remove(lineage)

    async def _leave(self, lineage_id: str, lineage: _Lineage) -> None:
        """A cell holding the lineage's lock leaves it; the last cell out retires an ended lineage."""
        lineage.cells -= 1
        try:
            await self._retire_if_unused_while_held(lineage_id, lineage)
        finally:
            lineage.lock.release()

    async def _retire_if_unused_locking(self, lineage_id: str, lineage: _Lineage) -> None:
        if lineage.ended and not lineage.cells:
            async with lineage.lock:
                await self._retire_if_unused_while_held(lineage_id, lineage)

    async def _retire_if_unused_while_held(self, lineage_id: str, lineage: _Lineage) -> None:
        """Remove an ended lineage no cell is on; a cell arriving meanwhile keeps it registered."""
        if not lineage.ended or lineage.cells:
            return
        await self._remove(lineage)
        if not lineage.cells:
            self._lineages.pop(lineage_id, None)

    async def _remove(self, lineage: _Lineage) -> None:
        if lineage.worktree is None:
            return
        worktree, lineage.worktree = lineage.worktree, None
        await self._workspace.remove(self._base_config.project_root, worktree.parent)

    def _lineage_fixture(self, request: CellRequest, l0: StewardL0) -> dict:
        return build_live_fixture(
            request.task,
            base_sha=request.cell.base_sha,
            project_root=self._base_config.project_root,
            plan=None,
            verify_commands=live_verify_commands(request.cell.project_id),
            shape=ShadowShape.STEWARD,
            cell_id=lineage_fixture_cell_id(l0.lineage_id),
        )
