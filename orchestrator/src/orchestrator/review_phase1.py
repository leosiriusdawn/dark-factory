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

logger = logging.getLogger(__name__)

_KILLED_TAIL_CHARS = 3000
_MAX_TIMEOUT_RETRIES = 1  # docs/module-verify-budgets.md, rule (h)


@dataclass(frozen=True)
class KilledLeg:
    """One run of a verify leg killed at its command timeout, with the end of what it had printed.

    ``log`` is its whole output; ``run_again`` is True when a later run of the leg replaced its result.
    """

    unit: str
    reason: str
    output_tail: str
    log: Path | None
    run_again: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            'unit': self.unit,
            'reason': self.reason,
            'output_tail': self.output_tail,
            'log': None if self.log is None else str(self.log),
            'run_again': self.run_again,
        }


@dataclass(frozen=True)
class Phase1Result:
    """What Phase 1 found at *commit*.

    ``provisioned`` is False when the tree's provisioning command failed;
    ``log_dir`` is where each leg's whole output was streamed.
    """

    commit: str
    verify: VerifyResult
    provisioned: bool
    pre_test: tuple[PreTestCommandResult, ...] = ()
    killed_legs: tuple[KilledLeg, ...] = ()
    log_dir: Path | None = None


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
    killed_legs = await asyncio.to_thread(_killed_legs, verify)
    return Phase1Result(
        commit=sha, verify=verify, provisioned=provisioned, pre_test=pre_test, killed_legs=killed_legs,
        log_dir=leg_logs.root,
    )


def _new_leg_logs(project_root: Path, sha: str) -> LegLogs:
    stamp = datetime.now(UTC).strftime('%Y%m%dT%H%M%S_%fZ')
    return LegLogs(verify_logs_dir(project_root) / 'review-phase1' / f'{stamp}-{sha[:12]}')


def _killed_legs(verify: VerifyResult) -> tuple[KilledLeg, ...]:
    return tuple(
        KilledLeg(
            unit=run.unit, reason=run.reason, output_tail=_log_tail(run.log), log=run.log, run_again=run.run_again,
        )
        for run in verify.killed_runs
    )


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
    return f"""\
## Phase 1 Results (Mechanical Verification)

These tests/lint/typecheck results were run automatically. Use them as input —
do NOT re-run these checks yourself.

They measure commit `{result.commit}` in its own throwaway worktree, now removed.
`{checkout}`, which you read, moves on as merges land: read a file a failure
names with `git show {result.commit}:<path>`.

**Status:** {'PASSED' if verify.passed else 'FAILED'}
**Summary:** {verify.summary}
{render_phase1_evidence(result)}"""


def render_phase1_evidence(result: Phase1Result) -> str:
    """What Phase 1 recorded beyond its verdict: where its logs are, setup failures, killed legs and the failing output."""
    section = ''
    if result.log_dir is not None:
        section += f"""
Each check's whole output is under `{result.log_dir}`.
"""
    if not result.provisioned:
        section += """
The worktree's provisioning command failed, so a failure may come from the
tree's environment and not from the code under review.
"""
    section += render_pre_test_section(result.pre_test)
    section += ''.join(_killed_leg_section(leg) for leg in result.killed_legs)
    if not result.verify.passed:
        section += f'\n{result.verify.failure_report()}\n'
    return section


def _killed_leg_section(leg: KilledLeg) -> str:
    full_log = '' if leg.log is None else f'Full log: `{leg.log}`\n'
    superseded = (
        'It was run again, and the status above counts only the last run.' if leg.run_again
        else 'It was not run again.'
    )
    return f"""
### Killed leg `{leg.unit}`

{leg.reason}

It was killed before it reported a result, so its output stops where it died.
{superseded}
{full_log}""" + (_killed_output_tail(leg) or 'No output was kept.\n')


def _killed_output_tail(leg: KilledLeg) -> str:
    if not leg.output_tail:
        return ''
    return f"""
### Output of `{leg.unit}` (last {_KILLED_TAIL_CHARS} chars)
```
{leg.output_tail}
```
"""
