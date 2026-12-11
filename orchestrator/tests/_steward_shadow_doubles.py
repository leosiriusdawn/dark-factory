"""Doubles for the steward shadow shape's run and runner (task 5820).

Imported by bare module name (``from _steward_shadow_doubles import ...``);
``orchestrator/tests/`` has no ``__init__.py``.

- ``FakeStewardAgent`` stands in for the agent subprocess: it records the
  kwargs it is invoked with and makes the escalation-tool calls it is scripted
  to make through the recorder's own writer, at the record path the recorder
  entry in its kwargs names. It also marks that recorder served, unless told
  its recorder never came up.
- ``FakeBriefing`` stands in for production's ``BriefingAssembler`` steward
  builders and records which builder ran with what.
- ``FakeWorkspace`` stands in for the eval worktree operations of the steward
  runner, and ``FakeRunL0`` for its one-L0 run.
- ``steward_l0`` and ``steward_cell`` build the values a steward cell is
  opened from; ``l0_of_cell`` the L0 a request for any shape's cell carries.
- ``session_mode_refusal`` is the pattern of the steward_session_mode axis's
  own refusal of a value, for a test pinning that a str boundary uses it.
"""

from __future__ import annotations

import asyncio
import re
import shutil
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from shared.cli_invoke import AgentResult

from orchestrator.agents.steward_digest import HandledL0
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.steward_shadow import StewardL0Outcome, StewardL0Run
from orchestrator.mcp.escalation_recorder import SERVER_NAME, mark_served, record_call
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_eval import RunEnd
from orchestrator.shadow_steward import StewardCellResult
from orchestrator.shadow_types import (
    CostBasis,
    ShadowCellState,
    ShadowShape,
    ShadowSubject,
    StewardAction,
)
from orchestrator.steward_session_mode import (
    STEWARD_SESSION_MODES,
    StewardSessionMode,
    other_session_mode,
    parse_session_mode,
)
from orchestrator.workflow_types import StewardL0, StewardResolved

OPENED_AT = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
BASE_SHA = 'a' * 40
TASK_ID = '4242'
LINEAGE_ID = 'f' * 32


def steward_task(task_id: str = TASK_ID) -> dict[str, Any]:
    return {
        'id': task_id,
        'title': 'Add a steward shadow',
        'description': 'Pair the steward arms.',
        'details': 'd',
        'metadata': {},
    }


def escalation_record(escalation_id: str, task_id: str = TASK_ID) -> dict[str, Any]:
    return {
        'id': escalation_id,
        'task_id': task_id,
        'agent_role': 'implementer',
        'severity': 'blocking',
        'category': 'design_concern',
        'summary': f'L0 {escalation_id}',
        'detail': 'the implementer needs a ruling',
        'level': 0,
        'status': 'pending',
    }


def steward_l0(
    escalation_id: str = 'esc-4242-1',
    *,
    worktree: Path,
    lineage_id: str = LINEAGE_ID,
    task_id: str = TASK_ID,
    production_mode: StewardSessionMode = 'fresh_per_l0',
    pending: Sequence[Mapping[str, Any]] | None = None,
) -> StewardL0:
    escalation = escalation_record(escalation_id, task_id)
    return StewardL0(
        lineage_id=lineage_id,
        task_id=task_id,
        task=steward_task(task_id),
        escalation=escalation,
        escalation_id=escalation_id,
        worktree=worktree,
        production_mode=production_mode,
        pending_escalations=(escalation,) if pending is None else tuple(pending),
    )


def steward_cell(
    *,
    cell_id: str = '01JSTEWARDAAAAAAAAAAAAAAAA',
    escalation_id: str | None = 'esc-4242-1',
    candidate: str = 'resume',
    incumbent: StewardSessionMode = 'fresh_per_l0',
    base_sha: str = BASE_SHA,
    task_id: str = TASK_ID,
    project_id: str = 'dark_factory',
    **overrides: Any,
) -> ShadowCell:
    fields: dict[str, Any] = {
        'cell_id': cell_id,
        'project_id': project_id,
        'task_id': task_id,
        'shape': ShadowShape.STEWARD,
        'candidate': candidate,
        'incumbent': incumbent,
        'stratum': ('df', 'feature', 'full'),
        'base_sha': base_sha,
        'state': ShadowCellState.OPENED,
        'cost_basis': CostBasis.METERED,
        'configured_model': 'opus',
        'opened_at': OPENED_AT,
        'settle_deadline': OPENED_AT + timedelta(hours=168),
        'escalation_id': escalation_id,
    }
    fields.update(overrides)
    return ShadowCell(**fields)


def session_mode_refusal(value: object) -> str:
    """The pattern matching exactly the steward_session_mode axis's own refusal of *value*."""
    with pytest.raises(ValueError) as refused:
        parse_session_mode(value)
    return re.escape(str(refused.value))


def l0_of_cell(cell: ShadowCell, *, worktree: Path) -> StewardL0 | None:
    """The L0 a ``CellRequest`` for *cell* carries: one for an L0-subject shape, none for a phase shape."""
    if cell.shape.subject is not ShadowSubject.L0:
        return None
    assert cell.escalation_id is not None
    return steward_l0(cell.escalation_id, worktree=worktree, task_id=cell.task_id)


def fake_linked_worktree(worktree: Path) -> Path:
    """A directory that reads as a linked git worktree: its ``.git`` is a gitdir file, as the write set requires."""
    worktree.mkdir(parents=True, exist_ok=False)
    admindir = worktree.parent / '.repo-git' / 'worktrees' / worktree.name
    (worktree / '.git').write_text(f'gitdir: {admindir}\n')
    return worktree


def recorder_paths_of(kwargs: Mapping[str, Any]) -> tuple[Path, Path]:
    """The (calls, snapshot) paths the recorder entry in an agent's kwargs names."""
    args = kwargs['mcp_config']['mcpServers'][SERVER_NAME]['args']
    return Path(args[args.index('--record-to') + 1]), Path(args[args.index('--snapshot') + 1])


def agent_result(**overrides: Any) -> AgentResult:
    fields: dict[str, Any] = {
        'success': True,
        'output': 'handled',
        'cost_usd': 0.75,
        'duration_ms': 4200,
        'turns': 7,
        'session_id': 'sess-1',
        'model_id': 'claude-opus-4-7',
        'reported_total_cost_usd': 0.75,
    }
    fields.update(overrides)
    return AgentResult(**fields)


@dataclass
class FakeStewardAgent:
    """The steward agent subprocess: records its kwargs and makes its scripted tool calls.

    Each invocation pops the next entry of ``replies``, when there is one; an
    entry is either an ``AgentResult``, a callable building one from the
    kwargs, or an exception to raise. Before replying it marks the recorder its
    kwargs name served and, on a successful reply, records ``calls`` to it.
    With ``recorder_serves`` false the recorder never came up: it is neither
    marked nor written. A list scripts that per invocation, popping one entry
    each time and serving once it runs out. ``started`` is set on every invocation;
    when ``block`` is set, each invocation waits on it before replying, so a
    test can observe a run in flight.
    """

    calls: Sequence[tuple[str, Mapping[str, Any]]] = ()
    replies: list[Any] = field(default_factory=list)
    default: AgentResult = field(default_factory=agent_result)
    invocations: list[dict[str, Any]] = field(default_factory=list)
    block: asyncio.Event | None = None
    started: asyncio.Event = field(default_factory=asyncio.Event)
    recorder_serves: bool | list[bool] = True

    async def __call__(self, **kwargs: Any) -> AgentResult:
        self.invocations.append(kwargs)
        self.started.set()
        if self.block is not None:
            await self.block.wait()
        scripted = self.replies.pop(0) if self.replies else self.default
        if isinstance(scripted, BaseException):
            raise scripted
        reply: AgentResult = scripted if isinstance(scripted, AgentResult) else scripted(kwargs)
        record_to, _snapshot = recorder_paths_of(kwargs)
        if not self._serves():
            return reply
        mark_served(record_to)
        if reply.success:
            for tool, arguments in self.calls:
                record_call(record_to, tool, arguments)
        return reply

    def _serves(self) -> bool:
        if isinstance(self.recorder_serves, bool):
            return self.recorder_serves
        return self.recorder_serves.pop(0) if self.recorder_serves else True


@dataclass
class FakeBriefing:
    """Production's steward briefing builders, recording which ran with what."""

    config: OrchestratorConfig
    built: list[tuple[str, dict[str, Any]]] = field(default_factory=list)

    async def build_steward_initial_prompt(
        self, task: dict, escalation: dict, pending_escalations: list[dict], worktree: Path,
        *, handled: Sequence[Any], earlier_attempts: Any,
    ) -> str:
        self.built.append(('initial', {
            'task': task, 'escalation': escalation, 'pending_escalations': pending_escalations,
            'worktree': worktree, 'handled': tuple(handled), 'earlier_attempts': earlier_attempts,
        }))
        return f"INITIAL {escalation['id']} handled={len(tuple(handled))}"

    async def build_steward_continuation_prompt(self, task: dict, escalation: dict) -> str:
        self.built.append(('continuation', {'task': task, 'escalation': escalation}))
        return f"CONTINUE {escalation['id']}"


@dataclass
class BriefingFactory:
    """The ``briefing_factory`` seam: builds one ``FakeBriefing`` per config and keeps them."""

    made: list[FakeBriefing] = field(default_factory=list)

    def __call__(self, config: OrchestratorConfig) -> FakeBriefing:
        briefing = FakeBriefing(config)
        self.made.append(briefing)
        return briefing


@dataclass
class FakeWorkspace:
    """The steward runner's eval worktree operations, recorded and done on plain directories.

    It keeps the real layout (``evals/shadow_cell.py::open_cell_worktree``): a
    worktree sits in a directory named by its fixture id, and removing a
    lineage removes that directory.
    """

    root: Path
    created: list[tuple[str, str]] = field(default_factory=list)
    reseeded: list[tuple[Path, str]] = field(default_factory=list)
    removed: list[Path] = field(default_factory=list)
    reseed_error: Exception | None = None

    async def create(self, project_root: Path, fixture: dict, sha: str) -> Path:
        worktree = fake_linked_worktree(self.root / fixture['id'] / 'run-0')
        self.created.append((fixture['id'], sha))
        return worktree

    async def reseed(self, worktree: Path, sha: str) -> None:
        if self.reseed_error is not None:
            raise self.reseed_error
        self.reseeded.append((worktree, sha))

    async def remove(self, project_root: Path, lineage_dir: Path) -> None:
        self.removed.append(lineage_dir)
        shutil.rmtree(lineage_dir, ignore_errors=True)

    def list_lineage_dirs(self, project_root: Path) -> list[Path]:
        if not self.root.exists():
            return []
        return sorted(path for path in self.root.iterdir() if path.is_dir())


def steward_result(
    escalation_id: str = 'esc-4242-1', *, arm: StewardSessionMode = 'resume', **overrides: Any,
) -> StewardCellResult:
    fields: dict[str, Any] = {
        'escalation_id': escalation_id,
        'arm': arm,
        'production_mode': other_session_mode(arm),
        'cost_usd': 0.75,
        'turns': 7,
        'duration_ms': 4200,
        'budget_killed': False,
        'fresh_fallbacks': 0,
        'resumed_session': False,
        'action': StewardAction.RESOLVE,
        'calls': (),
        'committed': False,
        'verify_passed': None,
        'served_model': 'claude-opus-4-7',
    }
    fields.update(overrides)
    return StewardCellResult(**fields)


@dataclass
class FakeRunL0:
    """The ``run_l0`` seam: records each ``StewardL0Run`` and reports a completed run.

    The n-th run (1-based) reports session ``s<n>`` with reported total ``n``
    and a resolved digest entry for its L0. ``hold`` makes every run wait on
    an event, so a test can observe a run in flight.
    """

    results_dir: Path
    runs: list[StewardL0Run] = field(default_factory=list)
    end: RunEnd = RunEnd.COMPLETED
    hold: asyncio.Event | None = None

    async def __call__(self, request: StewardL0Run, **kwargs: Any) -> StewardL0Outcome:
        self.runs.append(request)
        if self.hold is not None:
            await self.hold.wait()
        n = len(self.runs)
        if self.end is not RunEnd.COMPLETED:
            return StewardL0Outcome(
                end=self.end, result=None, result_path=None, session_id=None,
                reported_total_usd=None, handled_entry=None,
            )
        arm = _arm(request.cell.candidate)
        result = steward_result(request.l0.escalation_id, arm=arm)
        return StewardL0Outcome(
            end=RunEnd.COMPLETED,
            result=result,
            result_path=self.results_dir / f'steward-{request.cell.cell_id}.json',
            session_id=f's{n}',
            reported_total_usd=float(n),
            handled_entry=HandledL0(
                escalation_id=request.l0.escalation_id, category='design_concern',
                outcome=StewardResolved(resolution_text=f'ruling {n}'),
            ),
        )


def _arm(candidate: str) -> StewardSessionMode:
    for mode in STEWARD_SESSION_MODES:
        if candidate == mode:
            return mode
    raise ValueError(candidate)
