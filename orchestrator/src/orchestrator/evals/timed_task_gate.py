"""A cell's task gate whose every call is verifying time on the cell's ledger."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from shared.wait_ledger import SpanKind, TimeLedger

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.task_verify_dispatch import RetryKeyword, TaskVerifyPort
from orchestrator.verify import VerifyResult

if TYPE_CHECKING:
    from orchestrator.event_store import EventStore

__all__ = ['TimedTaskGate']


@dataclass(frozen=True)
class TimedTaskGate:
    """*gate*, each call recorded on *ledger* as verifying."""

    gate: TaskVerifyPort
    ledger: TimeLedger

    async def __call__(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        task_files: list[str] | None = None,
        *,
        attempt_id: int,
        task_id: str,
        archive_root: Path | None,
        force_workspace: bool = False,
        role: Literal['task'] = 'task',
        event_store: EventStore | None = None,
        retry: bool = False,
    ) -> VerifyResult:
        retried: RetryKeyword = {'retry': True} if retry else {}
        with self.ledger.span(SpanKind.VERIFY):
            return await self.gate(
                worktree, config, module_configs, task_files,
                attempt_id=attempt_id, task_id=task_id, archive_root=archive_root,
                force_workspace=force_workspace, role=role, event_store=event_store, **retried,
            )
