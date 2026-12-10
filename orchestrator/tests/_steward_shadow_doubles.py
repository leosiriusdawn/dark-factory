"""Doubles for the steward shadow shape's run and runner (task 5820).

Imported by bare module name (``from _steward_shadow_doubles import ...``);
``orchestrator/tests/`` has no ``__init__.py``.

- ``FakeStewardAgent`` stands in for the agent subprocess: it records the
  kwargs it is invoked with and makes the escalation-tool calls it is scripted
  to make through the recorder's own writer, at the record path the recorder
  entry in its kwargs names.
- ``FakeBriefing`` stands in for production's ``BriefingAssembler`` steward
  builders and records which builder ran with what.
- ``FakeWorkspace`` stands in for the eval worktree operations of the steward
  runner.
- ``steward_l0`` and ``steward_cell`` build the values a steward cell is
  opened from.
"""

from __future__ import annotations

import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shared.cli_invoke import AgentResult

from orchestrator.config import OrchestratorConfig
from orchestrator.mcp.escalation_recorder import SERVER_NAME, record_call
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape
from orchestrator.steward_session_mode import StewardSessionMode
from orchestrator.workflow_types import StewardL0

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
) -> StewardL0:
    return StewardL0(
        lineage_id=lineage_id,
        task_id=task_id,
        task=steward_task(task_id),
        escalation=escalation_record(escalation_id, task_id),
        escalation_id=escalation_id,
        worktree=worktree,
        production_mode=production_mode,
    )


def steward_cell(
    *,
    cell_id: str = '01JSTEWARDAAAAAAAAAAAAAAAA',
    escalation_id: str = 'esc-4242-1',
    candidate: StewardSessionMode = 'resume',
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
    kwargs, or an exception to raise. Before replying it records ``calls`` to
    the recorder file its kwargs name.
    """

    calls: Sequence[tuple[str, Mapping[str, Any]]] = ()
    replies: list[Any] = field(default_factory=list)
    default: AgentResult = field(default_factory=agent_result)
    invocations: list[dict[str, Any]] = field(default_factory=list)

    async def __call__(self, **kwargs: Any) -> AgentResult:
        self.invocations.append(kwargs)
        reply = self.replies.pop(0) if self.replies else self.default
        if isinstance(reply, BaseException):
            raise reply
        if callable(reply):
            reply = reply(kwargs)
        if reply.success:
            record_to, _snapshot = recorder_paths_of(kwargs)
            for tool, arguments in self.calls:
                record_call(record_to, tool, arguments)
        return reply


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
    """The steward runner's eval worktree operations, recorded and done on plain directories."""

    root: Path
    created: list[tuple[str, str]] = field(default_factory=list)
    reseeded: list[tuple[Path, str]] = field(default_factory=list)
    removed: list[Path] = field(default_factory=list)
    on_create: Callable[[], None] | None = None

    async def create(self, project_root: Path, fixture: dict, sha: str) -> Path:
        if self.on_create is not None:
            self.on_create()
        worktree = fake_linked_worktree(self.root / fixture['id'])
        self.created.append((fixture['id'], sha))
        return worktree

    async def reseed(self, worktree: Path, sha: str) -> None:
        self.reseeded.append((worktree, sha))

    async def remove(self, project_root: Path, worktree: Path) -> None:
        self.removed.append(worktree)
        if worktree.exists():
            shutil.rmtree(worktree)

    def list_lineage_dirs(self, project_root: Path) -> list[Path]:
        if not self.root.exists():
            return []
        return sorted(path for path in self.root.iterdir() if path.is_dir() and not path.name.startswith('.'))
