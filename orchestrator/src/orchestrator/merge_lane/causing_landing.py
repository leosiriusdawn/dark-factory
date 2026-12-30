"""The search for the landing that made a known-red file red, and the leak class its findings give.

Contract: plans/rotating-merge-test-schedule-prd.md §6.8, and §6.13 K11 for what proves a SCHEDULE class. This
module holds no lane state: it reads git and the schedule store. Every tree, the left end and the bisection alike, is one ``run_control`` call, so a
search takes 1 + ceil(log2(n + 1)) trees for n landings: four for five.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from shared.git_async import run_git
from shared.merge_subject import MergeSubject, parse_merge_subject

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeRun
from orchestrator.merge_lane.known_red_arm import ControlRunner
from orchestrator.merge_lane.root_control import ROOT_TREE, FileCheck, failed_twice, run_control
from orchestrator.merge_test_schedule.leaks import LeakClass
from orchestrator.merge_test_schedule.state import ScheduleStore, left_out_at

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Candidate:
    """One advance of main in the searched range; file_left_out is state.py::left_out_at's answer."""

    sha: str
    task_id: str | None
    via_lane: bool
    file_left_out: bool | None


def _landed_task(subject: str, branch_prefix: str, main_branch: str) -> str | None:
    """The task id of a lane landing's merge subject; None for any other advance of main."""
    match parse_merge_subject(subject):
        case MergeSubject(branch=branch, main_branch=target) if target == main_branch and branch.startswith(
            branch_prefix,
        ):
            return branch[len(branch_prefix):] or None
    return None


async def landing_candidates(
    repo: Path,
    store: ScheduleStore,
    *,
    last_green_sha: str,
    first_red_sha: str,
    file: str,
    branch_prefix: str,
    main_branch: str,
) -> tuple[Candidate, ...] | None:
    """Main's first-parent advances after *last_green_sha* up to *first_red_sha*, oldest first.

    None when *last_green_sha* is not an ancestor of *first_red_sha* or git cannot say.
    """
    ancestry = await run_git(['git', 'merge-base', '--is-ancestor', last_green_sha, first_red_sha], cwd=repo)
    if not ancestry.ok:
        return None
    listing = await run_git(
        ['git', 'log', '--first-parent', '--reverse', '-z', '--format=%H%x1f%s', f'{last_green_sha}..{first_red_sha}'],
        cwd=repo,
    )
    if not listing.ok:
        logger.warning('known-red search: no range %s..%s: %s', last_green_sha, first_red_sha, listing.stderr.strip())
        return None
    landed = [record.partition('\x1f') for record in listing.stdout.split('\0') if record.strip()]
    advances = [(sha.strip(), _landed_task(subject, branch_prefix, main_branch)) for sha, _, subject in landed]
    left_out = await asyncio.to_thread(lambda: [left_out_at(store, sha, file) for sha, _ in advances])
    return tuple(
        Candidate(sha=sha, task_id=task_id, via_lane=task_id is not None, file_left_out=answer)
        for (sha, task_id), answer in zip(advances, left_out, strict=True)
    )


def tree_status(run: TreeRun, checks: Collection[FileCheck]) -> CheckStatus:
    """One tree's answer for a file's checks: FAIL when any failed twice, PASS when all passed, ABSENT when none
    failed and some are not in the tree, ERROR otherwise (a problem, an error, or a fail then a pass)."""
    if failed_twice(run, checks):
        return CheckStatus.FAIL
    if run.problem is not None:
        return CheckStatus.ERROR
    statuses = {run.statuses.get(check.run_check) for check in checks}
    if statuses == {CheckStatus.PASS}:
        return CheckStatus.PASS
    if statuses and statuses <= {CheckStatus.PASS, CheckStatus.ABSENT}:
        return CheckStatus.ABSENT
    return CheckStatus.ERROR


@dataclass(frozen=True)
class SearchRun:
    """One tree of a search: run_control's TreeRun does not name its commit, so the search pairs it with *sha*."""

    sha: str
    run: TreeRun
    status: CheckStatus

    @classmethod
    def of(cls, sha: str, run: TreeRun, checks: Collection[FileCheck]) -> SearchRun:
        return cls(sha=sha, run=run, status=tree_status(run, checks))


class UnsettledReason(StrEnum):
    NO_LAST_GREEN = 'no_last_green'
    NO_RANGE = 'no_range'
    NO_CANDIDATES = 'no_candidates'
    LEFT_END_INCONCLUSIVE = 'left_end_inconclusive'
    TREE_INCONCLUSIVE = 'tree_inconclusive'
    NOT_REPRODUCED = 'not_reproduced'


@dataclass(frozen=True)
class LandingSearch:
    """What one search of one file found: candidates oldest first, runs in the order they ran."""

    episode_id: str
    file: str
    last_green_sha: str | None
    first_red_sha: str
    candidates: tuple[Candidate, ...]
    left_endpoint: CheckStatus | None
    cause: Candidate | None
    runs: tuple[SearchRun, ...]
    unsettled_reason: UnsettledReason | None

    def status_at(self, sha: str) -> CheckStatus | None:
        """The status of the search's last tree on *sha*; None when no tree ran on it."""
        found = [run.status for run in self.runs if run.sha == sha]
        return found[-1] if found else None


_NO_TREE = TreeRun(tree=ROOT_TREE, statuses={}, confirm={}, failure=None, secs=0.0, problem=None)


@dataclass(frozen=True)
class _Trees:
    """The search's one way to run a tree: every call is *run* with the same budget, never raising but to cancel."""

    git_ops: GitOps
    config: OrchestratorConfig
    module_configs: Mapping[str, ModuleConfig]
    checks: tuple[FileCheck, ...]
    budget_secs: float
    run: ControlRunner

    async def at(self, sha: str) -> SearchRun:
        try:
            tree = await self.run(
                self.git_ops, self.config, self.module_configs, sha, self.checks, budget_secs=self.budget_secs,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning('known-red search: the tree on %s raised; it reads as an error', sha, exc_info=True)
            tree = _NO_TREE
        return SearchRun.of(sha, tree, self.checks)


async def find_causing_landing(
    git_ops: GitOps,
    config: OrchestratorConfig,
    module_configs: Mapping[str, ModuleConfig],
    *,
    episode_id: str,
    file: str,
    last_green_sha: str | None,
    first_red_sha: str,
    checks: Sequence[FileCheck],
    candidates: Sequence[Candidate] | None,
    tree_budget_secs: float,
    run: ControlRunner = run_control,
) -> LandingSearch:
    """Search *candidates* (None: the range could not be read) for the first landing on which *checks* fail twice.

    The left end runs first; failing there, the cause is not a landing. Then a bisection in which 'none red' is
    one more outcome, so the arm's red on *first_red_sha* is re-proven rather than trusted. Never raises but for
    a cancellation.
    """
    listed = tuple(candidates or ())

    def ended(
        reason: UnsettledReason | None,
        runs: Sequence[SearchRun] = (),
        cause: Candidate | None = None,
    ) -> LandingSearch:
        return LandingSearch(
            episode_id=episode_id, file=file, last_green_sha=last_green_sha, first_red_sha=first_red_sha,
            candidates=listed, left_endpoint=runs[0].status if runs else None, cause=cause, runs=tuple(runs),
            unsettled_reason=reason,
        )

    if last_green_sha is None:
        return ended(UnsettledReason.NO_LAST_GREEN)
    if candidates is None:
        return ended(UnsettledReason.NO_RANGE)
    if not listed:
        return ended(UnsettledReason.NO_CANDIDATES)
    trees = _Trees(git_ops, config, module_configs, tuple(checks), tree_budget_secs, run)
    runs = [await trees.at(last_green_sha)]
    if runs[0].status is CheckStatus.FAIL:
        return ended(None, runs)
    if runs[0].status is CheckStatus.ERROR:
        return ended(UnsettledReason.LEFT_END_INCONCLUSIVE, runs)
    low, high = 0, len(listed)
    while low < high:
        middle = (low + high) // 2
        runs.append(await trees.at(listed[middle].sha))
        status = runs[-1].status
        if status is CheckStatus.FAIL:
            high = middle
        elif status in (CheckStatus.PASS, CheckStatus.ABSENT):
            low = middle + 1
        else:
            return ended(UnsettledReason.TREE_INCONCLUSIVE, runs)
    if low == len(listed):
        return ended(UnsettledReason.NOT_REPRODUCED, runs)
    return ended(None, runs, listed[low])


def _k11_holds(search: LandingSearch, cause: Candidate) -> bool:
    """K11 as the search's bracket: green on the left end, red twice on the cause, green just before it."""
    position = search.candidates.index(cause)
    before = search.last_green_sha if position == 0 else search.candidates[position - 1].sha
    return (
        search.left_endpoint is CheckStatus.PASS
        and search.status_at(cause.sha) is CheckStatus.FAIL
        and before is not None
        and search.status_at(before) is CheckStatus.PASS
    )


def _literal_k11_holds(search: LandingSearch) -> bool:
    """K11 read literally: green on the left end and red twice on first_red_sha."""
    return search.left_endpoint is CheckStatus.PASS and search.status_at(search.first_red_sha) is CheckStatus.FAIL


def classify(search: LandingSearch) -> LeakClass:
    """The leak class of *search*'s findings (§6.8); never PENDING, and never CACHE_REPLAY, which a Candidate
    cannot show. SCHEDULE is proven only under K11 (§6.13), whose one home is here."""
    if search.left_endpoint is CheckStatus.FAIL:
        return LeakClass.ENVIRONMENT
    cause = search.cause
    if cause is None:
        every_left_out = bool(search.candidates) and all(
            candidate.via_lane and candidate.file_left_out is True for candidate in search.candidates
        )
        return LeakClass.SCHEDULE if every_left_out and _literal_k11_holds(search) else LeakClass.UNSETTLED
    if not cause.via_lane:
        return LeakClass.DIRECT_COMMIT
    match cause.file_left_out:
        case True:
            return LeakClass.SCHEDULE if _k11_holds(search, cause) else LeakClass.UNSETTLED
        case False:
            return LeakClass.RAN_AND_PASSED
        case None:
            return LeakClass.UNSETTLED
