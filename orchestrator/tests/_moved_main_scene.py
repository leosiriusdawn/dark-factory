"""A real git repo whose main can be moved from inside a merge verify.

The moved-main scenarios for trains (test_train_moved_main.py) and single
branches (test_single_moved_main.py) share this scene: one seeded repo with
a 20-line ``shared.txt``, movers that commit straight onto main, and a verify
double that runs a mover in the window where a direct commit or a queued
landing really moves main.
"""
from __future__ import annotations

import asyncio
import dataclasses
import subprocess
import uuid
from collections.abc import Awaitable, Callable, Container
from pathlib import Path
from typing import Any

from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    delegates_to,
    lane_scene_config,
    make_lane,
    merge_through_lane,
)
from _orch_helpers import git_env_with_ceiling
from _recording_event_store import _RecordingEventStore
from df_pytest_isolation import git_redirect_env

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.merge_lane import MergeOutcome
from orchestrator.merge_lane.gates import note_queue_verified_main_tip
from orchestrator.verify import VerifyResult

SEED = RepoSeed(
    files=(
        ('README.md', '# Test\n'),
        ('shared.txt', ''.join(f'shared line {n}\n' for n in range(1, 21))),
    ),
    message='Initial commit',
)

Mover = Callable[[Path], str]


def git(cwd: Path, *args: str) -> str:
    env = git_env_with_ceiling(cwd)
    for key in git_redirect_env(env):
        del env[key]
    completed = subprocess.run(
        ['git', *args], cwd=cwd, env=env, check=True, capture_output=True, text=True,
    )
    return completed.stdout.strip()


def commit(cwd: Path, message: str, *paths: str) -> str:
    git(cwd, 'add', '--', *paths)
    git(cwd, 'commit', '-m', message)
    return git(cwd, 'rev-parse', 'HEAD')


def rewrite_shared_line(root: Path, line_no: int, text: str) -> None:
    path = root / 'shared.txt'
    lines = path.read_text().splitlines(keepends=True)
    lines[line_no - 1] = f'{text}\n'
    path.write_text(''.join(lines))


def main_sha(repo: Path) -> str:
    return git(repo, 'rev-parse', 'main')


def parents_of(repo: Path, rev: str) -> list[str]:
    return git(repo, 'rev-list', '--parents', '-n', '1', rev).split()[1:]


def files_at(repo: Path, rev: str) -> set[str]:
    return set(git(repo, 'ls-tree', '-r', '--name-only', rev).splitlines())


def shared_lines_at(repo: Path, rev: str) -> list[str]:
    return git(repo, 'show', f'{rev}:shared.txt').splitlines()


# ─── Drift movers: each commits straight onto main in project_root ──────────


def disjoint_drift(repo: Path) -> str:
    (repo / 'unrelated.txt').write_text(f'{uuid.uuid4().hex}\n')
    return commit(repo, 'drift: unrelated direct commit', 'unrelated.txt')


def shared_drift(repo: Path) -> str:
    """Edit shared.txt near its end, a region a line-2 edit rebases past."""
    rewrite_shared_line(repo, 18, f'shared line 18, edited on main {uuid.uuid4().hex}')
    return commit(repo, 'drift: shared.txt direct commit', 'shared.txt')


def queue_landed(mover: Mover) -> Mover:
    """*mover*, with its new tip registered as one this queue landed green."""
    def landed(repo: Path) -> str:
        sha = mover(repo)
        note_queue_verified_main_tip(repo, sha)
        return sha
    return landed


# ─── The repo ────────────────────────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class MovedMainRepo:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig


def seed_moved_main_repo(tmp_path: Path, **config_overrides: Any) -> MovedMainRepo:
    """The seeded repo, its GitOps, and a lane scene config over them."""
    repo = seed_repo(tmp_path / 'repo', SEED)
    git_config = GitConfig(
        main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
        push_after_advance=False,
    )
    return MovedMainRepo(
        repo=repo,
        git_ops=GitOps(git_config, repo),
        config=lane_scene_config(repo, git_config, **config_overrides),
    )


# ─── The merge verify ────────────────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class VerifyCall:
    head: str
    """HEAD of the worktree the verify was handed: the tree under test."""
    main: str
    """main in project_root when the verify ran."""


class VerifyDouble:
    """The lane's scoped verify, injected through ``FakeVerifier``'s
    ``delegates_to``, that can move main while it runs.

    Call *n* (1-based) records what it saw, then commits a drift with
    *mover* when *n* is in *move_on*, then answers red when *n* is in
    *fail_on* and green otherwise.
    """

    def __init__(
        self,
        repo: Path,
        *,
        mover: Mover | None = None,
        move_on: Container[int] = (1,),
        fail_on: Container[int] = (),
    ) -> None:
        self._repo = repo
        self._mover = mover
        self._move_on = move_on
        self._fail_on = fail_on
        self.calls: list[VerifyCall] = []
        self.drifts: list[str] = []

    async def run_scoped_verification(
        self, worktree: Path, *args: Any, **kwargs: Any,
    ) -> VerifyResult:
        self.calls.append(VerifyCall(
            head=git(worktree, 'rev-parse', 'HEAD'), main=main_sha(self._repo),
        ))
        n = len(self.calls)
        if self._mover is not None and n in self._move_on:
            self.drifts.append(self._mover(self._repo))
        if n in self._fail_on:
            return VerifyResult(
                passed=False, test_output='', lint_output='', type_output='',
                summary='re-verify red', category='pytest',
            )
        return VerifyResult(
            passed=True, test_output='ok', lint_output='', type_output='', summary='ok',
        )


async def run_through_lane(
    git_ops: GitOps, request: Any, verify: VerifyDouble, store: _RecordingEventStore,
) -> MergeOutcome:
    """Merge *request* through a production lane whose merge verify is *verify*."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        git_ops, queue,
        verifier=FakeVerifier(delegates_to(verify.run_scoped_verification)), event_store=store,
    )
    return await merge_through_lane(lane, queue, request)


def events(store: _RecordingEventStore, event_type: str) -> list[dict[str, Any]]:
    return [record['data'] for name, record in store.events if name == event_type]


# ─── A contended CAS ─────────────────────────────────────────────────────────


class ContendedAdvance:
    """An ``advance_main`` replacement that spends a landing's CAS retries.

    Its first *lost* calls lose the CAS outright, leaving main where it is.
    Each of the next *rebased* calls lands a queue-landed disjoint drift and
    then runs the real advance, which rebases the candidate onto it.  Later
    calls are the real advance.
    """

    def __init__(
        self,
        repo: Path,
        real: Callable[..., Awaitable[AdvanceOutcome]],
        *,
        lost: int,
        rebased: int,
    ) -> None:
        self._repo = repo
        self._real = real
        self._lost = lost
        self._rebased = rebased
        self.calls = 0
        self.drifts: list[str] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> AdvanceOutcome:
        self.calls += 1
        if self.calls <= self._lost:
            return AdvanceOutcome('cas_failed')
        if self.calls <= self._lost + self._rebased:
            self.drifts.append(queue_landed(disjoint_drift)(self._repo))
        return await self._real(*args, **kwargs)
