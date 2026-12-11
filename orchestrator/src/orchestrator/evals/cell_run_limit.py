"""The whole-run limit a workflow cell runs under, and the cell outcome a run, or the limit ending it, becomes."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from shared.wait_ledger import SpanKind, TimeLedger

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.task_verify_dispatch import TaskVerifyPort
from orchestrator.verify import VerifyResult
from orchestrator.workflow_types import TerminalReport, WorkflowOutcome

from .outcome import EvalOutcome

__all__ = [
    'PROVIDER_LIMIT_STATUSES',
    'ActiveTimeLimit',
    'CellRunLimit',
    'TimedTaskGate',
    'WallClockLimit',
]

logger = logging.getLogger(__name__)

PROVIDER_LIMIT_STATUSES = frozenset({402, 429})
"""The HTTP statuses a provider refuses with on a quota (429) or billing (402) limit."""

_MIN_RECHECK_SECS = 1.0
"""The shortest wait between two reads of the ledger, so a float-thin remainder cannot spin the loop."""


@dataclass(frozen=True)
class TimedTaskGate:
    """A cell's task gate, each call recorded on the cell's ledger as verifying."""

    gate: TaskVerifyPort
    ledger: TimeLedger

    async def __call__(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        module_configs: list[ModuleConfig],
        task_files: list[str] | None = None,
        **kwargs: Any,
    ) -> VerifyResult:
        with self.ledger.span(SpanKind.VERIFY):
            return await self.gate(worktree, config, module_configs, task_files, **kwargs)


class _Runnable(Protocol):
    async def run(self) -> TerminalReport: ...


class CellRunLimit(Protocol):
    async def await_outcome(
        self,
        workflow: _Runnable,
        ledger: TimeLedger,
        *,
        cell: str,
        config: OrchestratorConfig,
        timeout_minutes: float,
    ) -> EvalOutcome: ...

    def ceiling_minutes(self, config: OrchestratorConfig, timeout_minutes: float) -> float:
        """The limit the persisted cell records as its ``timeout_minutes``."""
        ...


class WallClockLimit:
    """The corpus limit: *timeout_minutes* of wall time, whatever the cell spent it on."""

    async def await_outcome(
        self,
        workflow: _Runnable,
        ledger: TimeLedger,
        *,
        cell: str,
        config: OrchestratorConfig,
        timeout_minutes: float,
    ) -> EvalOutcome:
        return await _await_outcome(workflow, timeout_minutes, cell)

    def ceiling_minutes(self, config: OrchestratorConfig, timeout_minutes: float) -> float:
        return timeout_minutes


class ActiveTimeLimit:
    """The shadow limit: ``shadow_eval.stuck_active_hours`` of active time, so no wait for a slot or a limit ends a cell."""

    async def await_outcome(
        self,
        workflow: _Runnable,
        ledger: TimeLedger,
        *,
        cell: str,
        config: OrchestratorConfig,
        timeout_minutes: float,
    ) -> EvalOutcome:
        limit = self._limit_secs(config)
        run = asyncio.create_task(workflow.run())
        try:
            while not run.done():
                await asyncio.wait({run}, timeout=max(limit - ledger.active(), _MIN_RECHECK_SECS))
                if not run.done() and ledger.active() >= limit:
                    return await _end_stuck(run, ledger, cell=cell, limit=limit)
        finally:
            if not run.done():
                run.cancel()
                await asyncio.wait({run})
        try:
            report = run.result()
        except Exception as e:
            logger.error(f'Eval {cell} failed: {e}')
            return EvalOutcome.BLOCKED
        return _report_outcome(report)

    def ceiling_minutes(self, config: OrchestratorConfig, timeout_minutes: float) -> float:
        return self._limit_secs(config) / 60

    @staticmethod
    def _limit_secs(config: OrchestratorConfig) -> float:
        return config.shadow_eval.stuck_active_hours * 3600


async def _end_stuck(run: asyncio.Task, ledger: TimeLedger, *, cell: str, limit: float) -> EvalOutcome:
    """Cancel the stuck *run*, let it finish its cancellation, and discard whatever it ends with."""
    run.cancel()
    await asyncio.wait({run})
    if not run.cancelled():
        run.exception()
    logger.error(
        f'Eval {cell} stuck: {ledger.active():.0f}s active (limit {limit:.0f}s), '
        f'{ledger.waited():.0f}s waited'
    )
    return EvalOutcome.STUCK


async def _await_outcome(workflow: _Runnable, timeout_minutes: float, cell: str) -> EvalOutcome:
    """The workflow's terminal outcome, where a ceiling that fired or a raise becomes the cell's outcome.

    A workflow can absorb the deadline's cancellation and return CANCELLED, or
    raise while finalising it, so a fired ceiling is read from the scope and
    not only from a TimeoutError.
    """
    deadline = asyncio.timeout(timeout_minutes * 60)
    try:
        async with deadline:
            report = await workflow.run()
    except TimeoutError:
        return _timed_out(cell, timeout_minutes)
    except Exception as e:
        if deadline.expired():
            return _timed_out(cell, timeout_minutes)
        logger.error(f'Eval {cell} failed: {e}')
        return EvalOutcome.BLOCKED
    if deadline.expired():
        return _timed_out(cell, timeout_minutes)
    return _report_outcome(report)


def _report_outcome(report: TerminalReport) -> EvalOutcome:
    """The cell outcome *report* states, read from its structured fields only."""
    if report.cap_patience_spent:
        return EvalOutcome.CAP_PATIENCE_SPENT
    outcome = report.outcome
    if outcome is not WorkflowOutcome.DONE and report.api_error_status in PROVIDER_LIMIT_STATUSES:
        return EvalOutcome.PROVIDER_LIMIT
    return EvalOutcome.of_workflow(outcome)


def _timed_out(cell: str, timeout_minutes: float) -> EvalOutcome:
    logger.error(f'Eval {cell} timed out after {timeout_minutes}m')
    return EvalOutcome.TIMEOUT
