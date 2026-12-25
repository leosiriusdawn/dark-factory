"""Which terminal owners' delivered checks one landing flips from DELIVERED to FAILED.

A check is a flip when it is DELIVERED at the landing's base and FAILED at its head. Only the
committed-tree kinds (grep, path) are read; a script check runs against the working checkout,
which is neither ref, so it is never run here. An ERRORED evaluation at either ref is no flip.

A scoped check the landing did not touch is skipped: git's own pathspec engine answers that,
through ``git diff --quiet``, so the check's paths are never matched a second way. A check with
no paths greps the whole tree and is always evaluated. Each distinct pathspec is diffed once per
landing, and a diff is bounded by the check timeout. The head is read first, and the base only
when the head FAILED, so a still-delivered check costs one evaluation.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from shared.declared_checks import declared_checks

from orchestrator.delivered_checks import DeliveredCheckResult, Runner, run_delivered_check_bounded
from orchestrator.git_run import run_in_worktree_triple

__all__ = ['MAX_CONCURRENT_EVALUATIONS', 'CheckFlip', 'CheckOwner', 'detect_check_flips']

logger = logging.getLogger(__name__)

_EVALUATED_KINDS = frozenset({'grep', 'path'})

MAX_CONCURRENT_EVALUATIONS = 6


@dataclass(frozen=True)
class CheckOwner:
    """A terminal task declaring delivered checks, with the open tasks that depend on it."""

    task_id: str
    metadata: Mapping[str, Any]
    open_dependents: tuple[str, ...]


@dataclass(frozen=True)
class CheckFlip:
    """One of *owner_id*'s checks that a landing turned from DELIVERED to FAILED."""

    owner_id: str
    check: Mapping[str, Any]
    open_dependents: tuple[str, ...]

    @property
    def check_name(self) -> str:
        return str(self.check.get('name', ''))


@dataclass(frozen=True)
class _Outcome:
    flip: CheckFlip | None = None
    evaluated: bool = False
    errored: bool = False


async def detect_check_flips(
    owners: Iterable[CheckOwner],
    *,
    base_sha: str,
    head_sha: str,
    project_root: str | Path,
    check_timeout_secs: float,
    runner: Runner = run_in_worktree_triple,
) -> tuple[CheckFlip, ...]:
    """Every (owner, check) the landing *base_sha*..*head_sha* flipped, sorted by
    (owner_id, check_name). Never raises."""
    candidates = [
        (owner, check)
        for owner in owners
        for check in declared_checks(owner.metadata).checks
        if check.get('kind') in _EVALUATED_KINDS
    ]
    gate = asyncio.Semaphore(MAX_CONCURRENT_EVALUATIONS)
    landing = _Landing(base_sha, head_sha, str(project_root), check_timeout_secs, runner)

    async def bounded(owner: CheckOwner, check: dict[str, Any]) -> _Outcome:
        async with gate:
            return await landing.classify(owner, check)

    results = await asyncio.gather(
        *(bounded(owner, check) for owner, check in candidates), return_exceptions=True,
    )
    outcomes = [result for result in results if isinstance(result, _Outcome)]
    flips = sorted(
        (outcome.flip for outcome in outcomes if outcome.flip is not None),
        key=lambda flip: (flip.owner_id, flip.check_name),
    )
    logger.info(
        'delivered-check flips %s..%s: %d considered, %d evaluated, %d errored, %d flipped',
        base_sha[:12], head_sha[:12], len(candidates),
        sum(outcome.evaluated for outcome in outcomes),
        sum(outcome.errored for outcome in outcomes) + len(results) - len(outcomes),
        len(flips),
    )
    return tuple(flips)


@dataclass(frozen=True)
class _Landing:
    base_sha: str
    head_sha: str
    project_root: str
    check_timeout_secs: float
    runner: Runner
    _diffs: dict[tuple[str, ...], asyncio.Task[bool]] = field(
        default_factory=dict, init=False, compare=False, repr=False,
    )

    async def classify(self, owner: CheckOwner, check: dict[str, Any]) -> _Outcome:
        if not await self._touches(check.get('paths')):
            return _Outcome()
        at_head = await self._evaluate(check, self.head_sha)
        if at_head is not DeliveredCheckResult.FAILED:
            return _Outcome(evaluated=True, errored=at_head is DeliveredCheckResult.ERRORED)
        at_base = await self._evaluate(check, self.base_sha)
        if at_base is not DeliveredCheckResult.DELIVERED:
            return _Outcome(evaluated=True, errored=at_base is DeliveredCheckResult.ERRORED)
        return _Outcome(CheckFlip(owner.task_id, check, owner.open_dependents), evaluated=True)

    async def _touches(self, paths: object) -> bool:
        """Whether the landing changed any of *paths*; no paths, or a git fault, reads as yes."""
        if not paths or not isinstance(paths, list):
            return True
        pathspec = tuple(str(path) for path in paths)
        diff = self._diffs.get(pathspec)
        if diff is None:
            diff = self._diffs[pathspec] = asyncio.create_task(self._diff(pathspec))
        return await asyncio.shield(diff)

    async def _diff(self, pathspec: tuple[str, ...]) -> bool:
        argv = [
            'git', '-C', self.project_root, 'diff', '--quiet', '--no-renames',
            self.base_sha, self.head_sha, '--', *pathspec,
        ]
        try:
            rc, _out, _err = await asyncio.wait_for(
                self.runner(argv), timeout=self.check_timeout_secs,
            )
        except TimeoutError:
            logger.warning('delivered-check flips: git diff timed out for %r', pathspec)
            return True
        except Exception:
            logger.warning('delivered-check flips: git diff raised for %r', pathspec, exc_info=True)
            return True
        return rc != 0

    async def _evaluate(self, check: dict[str, Any], ref: str) -> DeliveredCheckResult:
        return await run_delivered_check_bounded(
            check, project_root=self.project_root, ref=ref,
            timeout_secs=self.check_timeout_secs, runner=self.runner,
        )
