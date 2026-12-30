"""A sealed dependency's delivered checks read at its branch tip, once per (task, tip, descriptor) for the life of the process.

``plans/start-on-queued-work-prd.md`` section 5.4: a dependent may start on a
sealed dependency only when the dependency's declared checks pass at its
branch tip.  A commit's tree is immutable, so a definitive verdict at a fixed
tip and descriptor is kept; ERRORED is not, so a transient git error is read
again on the next pass.

INV-15 (c), dropped (plans/start-on-queued-work-prd.md 5.8): the delivered
checks read at a tip are dropped at a restart and evaluated again.  Owner:
task 12588.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from shared.branch_names import canonical_queued_branch_name
from shared.declared_checks import declared_checks

from orchestrator.delivered_checks import (
    ChecksAtCommit,
    descriptor_digest,
    evaluate_delivered_checks_at,
)
from orchestrator.git_run import run_in_worktree_triple

logger = logging.getLogger(__name__)

__all__ = ['TipChecks']

_Runner = Callable[..., Awaitable[tuple[int, str, str]]]


class TipChecks:
    def __init__(
        self,
        project_root: str | Path,
        branch_prefix: str,
        *,
        runner: _Runner = run_in_worktree_triple,
    ) -> None:
        self._project_root = Path(project_root)
        self._branch_prefix = branch_prefix
        self._runner = runner
        self._kept: dict[tuple[str, str, str], ChecksAtCommit] = {}

    async def verdict(
        self, task_id: str, metadata: Mapping[str, Any] | None, *, check_timeout_secs: float,
    ) -> ChecksAtCommit:
        """*task_id*'s declared checks at its branch tip. Never raises."""
        declared = declared_checks(metadata)
        if declared.is_empty:
            return ChecksAtCommit.PASSED
        try:
            return await self._read(
                task_id, metadata, [*declared.checks, *declared.unreadable], check_timeout_secs,
            )
        except Exception:
            logger.warning('reading the checks of %s at its branch tip raised', task_id, exc_info=True)
            return ChecksAtCommit.ERRORED

    async def _read(
        self,
        task_id: str,
        metadata: Mapping[str, Any] | None,
        declared: list[object],
        check_timeout_secs: float,
    ) -> ChecksAtCommit:
        tip = await self._tip(task_id)
        if tip is None:
            return ChecksAtCommit.ERRORED
        key = (task_id, tip, descriptor_digest(declared))
        kept = self._kept.get(key)
        if kept is not None:
            return kept
        verdict = await evaluate_delivered_checks_at(
            metadata,
            commit=tip,
            project_root=self._project_root,
            check_timeout_secs=check_timeout_secs,
            runner=self._runner,
        )
        if verdict is not ChecksAtCommit.ERRORED:
            self._kept[key] = verdict
        return verdict

    async def _tip(self, task_id: str) -> str | None:
        branch = canonical_queued_branch_name(task_id, self._branch_prefix)
        rc, out, _err = await self._runner([
            'git', '-C', str(self._project_root),
            'rev-parse', '--verify', '--quiet', f'refs/heads/{branch}^{{commit}}',
        ])
        tip = out.strip()
        return tip if rc == 0 and tip else None
