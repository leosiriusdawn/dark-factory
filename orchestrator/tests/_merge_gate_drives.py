"""Drives for the merge gates over real git: a landed task branch, its finalize, and what the gates measured."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

from _merge_worker_drive import make_merge_request
from _reverify_gate_fixtures import git

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import (
    GateId,
    GateSettler,
    GateUnmeasuredReporter,
    OnUnmeasured,
)
from orchestrator.merge_lane.gates import (
    _check_post_merge_equivalence,
    _finalize_advanced_merge,
    files_dropped_by_merge,
)
from orchestrator.merge_lane.ports import VerifyPort
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.worker import PRODUCTION_VERIFIER

TASK_ID = '9139'
TASK_BRANCH = f'task/{TASK_ID}'

BRANCH_WORK: Mapping[str, str] = MappingProxyType({'feature.txt': 'branch work\n'})

BASE_MODULE = ''.join(f'line{number}\n' for number in range(1, 41))
BRANCH_MODULE = BASE_MODULE.replace('line2\n', 'line2\nBRANCH_EDIT\n')
MAIN_MODULE = BASE_MODULE.replace('line37\n', 'line37\nMAIN_EDIT\n')


def gate_reporter(event_store: EventStore | None = None) -> GateUnmeasuredReporter:
    return GateUnmeasuredReporter(event_store=event_store, escalations=None)


def gate_settler(
    event_store: EventStore | None = None, *, task_id: str | None = None,
) -> GateSettler:
    return GateSettler(gate_reporter(event_store), task_id=task_id)


def unmeasured_rows(event_store: EventStore) -> list[dict[str, Any]]:
    """The data of every ``merge_gate_unmeasured`` row, oldest first."""
    return [row['data'] for row in event_store.fetch_events_by_type(EventType.merge_gate_unmeasured)]


async def dropped_files(
    merge_sha: str,
    git_ops: GitOps,
    main_sha: str,
    *,
    task_id: str | None = None,
    event_store: EventStore | None = None,
) -> list[str]:
    """What the drop guard finds in merge *merge_sha*, settled as the lane settles it."""
    return await files_dropped_by_merge(
        merge_sha, git_ops, main_sha,
        settler=gate_settler(event_store, task_id=task_id), task_id=task_id,
    )


async def diverging_paths(
    worktree: Path,
    advanced_sha: str,
    git_ops: GitOps,
    main_sha: str,
    *,
    task_id: str | None = None,
    merged_tip: str | None = None,
    allow_worktree_head_fallback: bool = True,
    event_store: EventStore | None = None,
) -> list[str]:
    """What the equivalence gate finds in a landing; no paths when it could not measure."""
    settler = gate_settler(event_store, task_id=task_id)
    found = settler.settle(await _check_post_merge_equivalence(
        worktree, advanced_sha, git_ops, main_sha,
        settler=settler, task_id=task_id, merged_tip=merged_tip,
        allow_worktree_head_fallback=allow_worktree_head_fallback,
    ))
    return [] if isinstance(found, OnUnmeasured) else found


@dataclass(frozen=True)
class Landing:
    """A task branch landed on a main that had moved since the branch forked."""

    worktree: Path
    fork: str
    main_tip: str
    branch_tip: str
    landed: str


def commit(cwd: Path, files: Mapping[str, str | bytes], message: str) -> str:
    for relpath, content in files.items():
        target = cwd / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content.encode() if isinstance(content, str) else content)
    git(cwd, 'add', '-A')
    git(cwd, 'commit', '-q', '--allow-empty', '-m', message)
    return git(cwd, 'rev-parse', 'HEAD')


def _task_worktree(repo: Path, tmp_path: Path) -> Path:
    worktree = tmp_path / 'wt'
    git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    return worktree


def land_task(
    repo: Path,
    tmp_path: Path,
    *,
    branch_files: Mapping[str, str] = BRANCH_WORK,
    main_files: Mapping[str, str] = MappingProxyType({'main.txt': 'main work\n'}),
    merge_args: Sequence[str] = ('--no-ff',),
) -> Landing:
    """The branch commits *branch_files*, main *main_files*, and main then merges the branch."""
    fork = git(repo, 'rev-parse', 'HEAD')
    worktree = _task_worktree(repo, tmp_path)
    branch_tip = commit(worktree, branch_files, f'impl({TASK_ID}): work')
    main_tip = commit(repo, main_files, 'main moves on')
    git(repo, 'merge', '-q', *merge_args, '-m', f'Merge {TASK_BRANCH} into main', TASK_BRANCH)
    return Landing(worktree, fork, main_tip, branch_tip, git(repo, 'rev-parse', 'HEAD'))


def land_task_dropping_its_work(
    repo: Path, tmp_path: Path, branch_files: Mapping[str, str] = BRANCH_WORK,
) -> Landing:
    """A merge that names the branch tip as its second parent but keeps only main's own tree."""
    return land_task(
        repo, tmp_path, branch_files=branch_files, merge_args=('--no-ff', '-s', 'ours'),
    )


def land_task_linearly(repo: Path, tmp_path: Path) -> Landing:
    """The branch's work on main as a one-parent commit, as a rebase or squash leaves it."""
    fork = git(repo, 'rev-parse', 'HEAD')
    worktree = _task_worktree(repo, tmp_path)
    branch_tip = commit(worktree, BRANCH_WORK, f'impl({TASK_ID}): work')
    main_tip = commit(repo, {'main.txt': 'main work\n'}, 'main moves on')
    git(repo, 'merge', '-q', '--squash', TASK_BRANCH)
    landed = commit(repo, {}, f'Squash-land {TASK_BRANCH}')
    return Landing(worktree, fork, main_tip, branch_tip, landed)


def land_relocation(
    repo: Path,
    tmp_path: Path,
    *,
    branch_module: str = BRANCH_MODULE,
    main_module: str | bytes = MAIN_MODULE,
    drop: bool = False,
) -> Landing:
    """The branch moves ``a.py`` to ``b.py`` as *branch_module* while main edits ``a.py``.

    The merge carries both edits to ``b.py``; with *drop* its resolution
    deletes ``b.py`` outright.  The paths are top level on purpose: with no
    directory part, the relocated file's parent is the scratch directory the
    proof stages it in.
    """
    fork = commit(repo, {'a.py': BASE_MODULE}, 'add a.py')
    worktree = _task_worktree(repo, tmp_path)
    git(worktree, 'mv', 'a.py', 'b.py')
    branch_tip = commit(worktree, {'b.py': branch_module}, f'impl({TASK_ID}): move a.py')
    main_tip = commit(repo, {'a.py': main_module}, 'main edits a.py')
    git(repo, 'merge', '-q', '--no-ff', '--no-commit', TASK_BRANCH)
    if drop:
        git(repo, 'rm', '-q', '-f', 'b.py')
    landed = commit(repo, {}, f'Merge {TASK_BRANCH} into main')
    return Landing(worktree, fork, main_tip, branch_tip, landed)


def landing_request(
    config: OrchestratorConfig,
    landing: Landing,
    *,
    snapshot_tip: str | None = None,
    module_configs: Sequence[ModuleConfig] = (),
) -> MergeRequest:
    return replace(
        make_merge_request(TASK_ID, TASK_BRANCH, landing.worktree, config),
        snapshot_tip=snapshot_tip, module_configs=list(module_configs),
    )


async def finalize_landing(
    git_ops: GitOps,
    req: MergeRequest,
    landing: Landing,
    *,
    verifier: VerifyPort = PRODUCTION_VERIFIER,
    event_store: EventStore | None = None,
    gates_unmeasured: Sequence[GateId] = (),
    started_monotonic: float | None = None,
    **options: Any,
) -> MergeOutcome:
    """Finalize *landing* as the lane does once main has advanced onto it, by default asking the real checks."""
    return await _finalize_advanced_merge(
        git_ops, req, event_store,
        reporter=gate_reporter(event_store),
        verifier=verifier,
        gates_unmeasured=gates_unmeasured,
        merge_commit_fallback=landing.landed,
        advanced_sha=landing.landed,
        base_sha=landing.main_tip,
        started_monotonic=started_monotonic,
        cas_retries={},
        timeouts={},
        enospc_retries={},
        **options,
    )
