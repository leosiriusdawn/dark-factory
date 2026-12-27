"""Real-git helpers and test doubles the merge screen's test modules share.

The fixtures resolve ``repo`` from the requesting module, so each module
seeds its own repository. A consumer imports a fixture by redundant alias
(``from _screen_fixtures import git_ops as git_ops``), because pytest finds
fixtures only in the requesting module's namespace and its conftests.
"""

from __future__ import annotations

import asyncio
import fcntl
import os
import subprocess
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import git_env_with_ceiling

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps, ScreenLane
from orchestrator.verify import NodeIdResult
from orchestrator.verify_cancel import lane_lock_path

NodeVerdict = Callable[[Path, str], Any]


def head(cwd: Path) -> str:
    """The sha HEAD names in the checkout at *cwd*."""
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=cwd, env=git_env_with_ceiling(cwd),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def lane_git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


@pytest.fixture
def git_ops(repo: Path) -> GitOps:
    return GitOps(lane_git_config(), repo)


@contextmanager
def hold_screen_lane(git_ops: GitOps, lane: ScreenLane) -> Iterator[Path]:
    """Hold *lane*'s flock, as warm-lane-gc would; yields the lock path."""
    lock = lane_lock_path(git_ops.worktree_base / lane.value)
    lock.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lock
    finally:
        os.close(fd)


@pytest.fixture
def held_merger_lane(git_ops: GitOps) -> Iterator[Path]:
    """Hold the ``_screen-merger`` lane's flock; yields the lock path."""
    with hold_screen_lane(git_ops, ScreenLane.MERGER) as lock:
        yield lock


@pytest.fixture
def held_chain_lane(git_ops: GitOps) -> Iterator[Path]:
    """Hold the ``_screen-chain`` lane's flock; yields the lock path."""
    with hold_screen_lane(git_ops, ScreenLane.CHAIN) as lock:
        yield lock


@dataclass(frozen=True)
class RunnerCall:
    tree: Path
    sha: str
    ids: tuple[str, ...]
    prefixes: tuple[str, ...]
    concurrent_groups: bool


@dataclass
class ScriptedRunner:
    """A node-id runner that answers *verdict(tree, node_id)* for each id, recording each call."""

    verdict: NodeVerdict
    hangs: bool = False
    calls: list[RunnerCall] = field(default_factory=list)

    async def __call__(
        self, tree: Path, config: OrchestratorConfig, module_configs: Sequence[ModuleConfig],
        ids: Collection[str], *, concurrent_groups: bool = False,
    ) -> Mapping[str, NodeIdResult]:
        sha = head(tree) if (tree / '.git').exists() else ''
        self.calls.append(RunnerCall(
            tree, sha, tuple(ids), tuple(mc.prefix for mc in module_configs), concurrent_groups,
        ))
        if self.hangs:
            await asyncio.Event().wait()
        return {node_id: self.verdict(tree, node_id) for node_id in ids}

    def runs_at(self, sha: str) -> list[RunnerCall]:
        return [call for call in self.calls if call.sha == sha]


@dataclass
class RecordingEvents:
    emitted: list[tuple[EventType, str | None, dict[str, Any]]] = field(default_factory=list)

    def emit(self, event_type: EventType, *, task_id: str | None = None, data: dict | None = None, **_: Any) -> int:
        self.emitted.append((event_type, task_id, dict(data or {})))
        return len(self.emitted)

    def screens(self) -> list[dict[str, Any]]:
        return [data for event_type, _, data in self.emitted if event_type is EventType.merge_screen]
