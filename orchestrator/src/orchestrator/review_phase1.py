"""A review checkpoint's Phase 1: mechanical verification of one commit, in its own throwaway worktree.

Phase 1 runs for hours, so it never measures the main checkout, which every
landing rewrites.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from shared.project_layout import verify_logs_dir

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.leg_logs import LegLogs
from orchestrator.review_pre_test import (
    PreTestCommandResult,
    render_pre_test_section,
    run_pre_test_commands,
)
from orchestrator.verify import VerifyResult, provision_background_tree, run_full_verification
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import module_leg_of

logger = logging.getLogger(__name__)

_TEST_TAIL_CHARS = 3000
_LINT_TAIL_CHARS = 2000
_TYPE_TAIL_CHARS = 2000
_KILLED_TAIL_CHARS = 3000
_MAX_TIMEOUT_RETRIES = 1  # docs/module-verify-budgets.md, rule (h)


@dataclass(frozen=True)
class KilledLeg:
    """A verify leg killed at its command timeout, with the end of what it had printed; ``log`` is its whole output."""

    unit: str
    reason: str
    output_tail: str
    log: Path | None

    def to_dict(self) -> dict[str, Any]:
        return {
            'unit': self.unit,
            'reason': self.reason,
            'output_tail': self.output_tail,
            'log': None if self.log is None else str(self.log),
        }


@dataclass(frozen=True)
class Phase1Result:
    """What Phase 1 found at *commit*; ``provisioned`` is False when the tree's provisioning command failed."""

    commit: str
    verify: VerifyResult
    provisioned: bool
    pre_test: tuple[PreTestCommandResult, ...] = ()
    killed_legs: tuple[KilledLeg, ...] = ()


Phase1Runner = Callable[[str | None, EventStore | None], Awaitable[Phase1Result]]
"""Runs Phase 1 at a commit, or at main's tip for None: ``run_phase1`` with its config and GitOps bound."""


async def run_phase1(
    config: OrchestratorConfig, git_ops: GitOps, commit: str | None, event_store: EventStore | None,
) -> Phase1Result:
    """Verify *commit*, or main's tip when it is None, in a worktree pinned at it.

    A failed provisioning or pre-test command is recorded and the checks run
    regardless.  Raises when there is no commit to measure or its worktree
    cannot be made; the main checkout is never measured instead.

    The worktree is gone when this returns, so each leg streams its output to
    ``data/verify-logs/review-phase1/<stamp>-<sha12>/`` in the main checkout.
    """
    sha = await _main_tip(config, git_ops) if commit is None else commit
    leg_logs = _new_leg_logs(config.project_root, sha)
    await git_ops.reclaim_leaked(WorktreeKind.REVIEW_PHASE1)
    async with git_ops.ephemeral_worktree(WorktreeKind.REVIEW_PHASE1, sha, warm_seed=True) as tree:
        logger.info('Review Phase 1: verifying %s in %s', sha, tree)
        provisioned = await provision_background_tree(tree, config)
        pre_test = await run_pre_test_commands(
            config.review.pre_test_commands,
            cwd=tree,
            timeout_secs=config.review.pre_test_timeout_secs,
            env=config.verify_env,
        )
        verify = await run_full_verification(
            tree, config, role='background',
            max_retries=min(config.verify_timeout_retries, _MAX_TIMEOUT_RETRIES),
            event_store=event_store, leg_logs=leg_logs,
        )
    killed_legs = await asyncio.to_thread(_killed_legs, verify, leg_logs)
    return Phase1Result(
        commit=sha, verify=verify, provisioned=provisioned, pre_test=pre_test, killed_legs=killed_legs,
    )


def _new_leg_logs(project_root: Path, sha: str) -> LegLogs:
    stamp = datetime.now(UTC).strftime('%Y%m%dT%H%M%S_%fZ')
    return LegLogs(verify_logs_dir(project_root) / 'review-phase1' / f'{stamp}-{sha[:12]}')


def _killed_legs(verify: VerifyResult, leg_logs: LegLogs) -> tuple[KilledLeg, ...]:
    killed = []
    for unit in verify.units or ():
        module_leg = module_leg_of(unit.unit)
        if module_leg is None or unit.failure is None or unit.failure.category is not FailureCategory.INFRA_TIMEOUT:
            continue
        log = leg_logs.last_run(*module_leg)
        killed.append(KilledLeg(
            unit=unit.unit, reason=unit.failure.cause_hint, output_tail=_log_tail(log), log=log,
        ))
    return tuple(killed)


def _log_tail(log: Path | None) -> str:
    if log is None:
        return ''
    try:
        return log.read_text(encoding='utf-8', errors='replace')[-_KILLED_TAIL_CHARS:]
    except OSError as exc:
        logger.warning('Review Phase 1: cannot read the killed leg log %s: %s', log, exc)
        return ''


async def _main_tip(config: OrchestratorConfig, git_ops: GitOps) -> str:
    branch = config.git.main_branch
    sha = await git_ops.resolve_branch_sha(branch)
    if sha is None:
        raise RuntimeError(
            f'review Phase 1: branch {branch!r} does not resolve to a commit in {config.project_root}'
        )
    return sha


def render_phase1(result: Phase1Result, *, checkout: Path) -> str:
    """The reviewer prompt's Phase 1 section; *checkout* is the live tree the reviewer reads."""
    verify = result.verify
    section = f"""\
## Phase 1 Results (Mechanical Verification)

These tests/lint/typecheck results were run automatically. Use them as input —
do NOT re-run these checks yourself.

They measure commit `{result.commit}` in its own throwaway worktree, now removed.
`{checkout}`, which you read, moves on as merges land: read a file a failure
names with `git show {result.commit}:<path>`.

**Status:** {'PASSED' if verify.passed else 'FAILED'}
**Summary:** {verify.summary}
"""
    if not result.provisioned:
        section += """
The worktree's provisioning command failed, so a failure may come from the
tree's environment and not from the code under review.
"""
    section += render_pre_test_section(result.pre_test)
    section += ''.join(_killed_leg_section(leg) for leg in result.killed_legs)
    if not verify.passed:
        section += _output_tail('Test Output', verify.test_output, _TEST_TAIL_CHARS)
        section += _output_tail('Lint Output', verify.lint_output, _LINT_TAIL_CHARS)
        section += _output_tail('Type Check Output', verify.type_output, _TYPE_TAIL_CHARS)
    return section


def _killed_leg_section(leg: KilledLeg) -> str:
    full_log = '' if leg.log is None else f'Full log: `{leg.log}`\n'
    return f"""
### Killed leg `{leg.unit}`

{leg.reason}

It was killed before it reported a result, so its output stops where it died.
{full_log}""" + (_output_tail(f'Output of `{leg.unit}`', leg.output_tail, _KILLED_TAIL_CHARS) or 'No output was kept.\n')


def _output_tail(title: str, output: str, limit: int) -> str:
    if not output:
        return ''
    return f"""
### {title} (last {limit} chars)
```
{output[-limit:]}
```
"""
