"""Indexes a merged completion's files: reads them from git and records them in the task store (PRD C5).

The done-write hook (``TaskInterceptor``) and ``scripts/rebuild_task_landed_files.py``
both go through :func:`index_landing`, so the files of a landing have one home.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime

from shared.git_async import GitResult
from shared.task_tags import DEFAULT_TAG
from shared.task_timestamp import format_task_timestamp

from fused_memory.backends.landed_files_index import Landing, check_commit_sha
from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
from fused_memory.middleware.done_provenance import GitProbeRunner

logger = logging.getLogger(__name__)

LANDING_GIT_TIMEOUT_SECONDS = 10.0


class LandingUnreadable(Exception):
    """Git could not say which files *commit* landed."""

    def __init__(self, commit: str, reason: str):
        super().__init__(f'cannot read the landing of {commit}: {reason}')
        self.commit = commit
        self.reason = reason


def merged_commit(provenance: object) -> str | None:
    """The commit of a completion record of kind ``merged``, else ``None``.

    Only merged completions are indexed: a ``found_on_main`` record often
    names another task's merge.
    """
    if not isinstance(provenance, Mapping) or provenance.get('kind') != 'merged':
        return None
    commit = provenance.get('commit')
    return commit if isinstance(commit, str) and commit else None


async def _git(
    git_runner: GitProbeRunner, project_root: str, commit: str, *args: str,
) -> str:
    try:
        result: GitResult = await git_runner(
            ['git', '-C', project_root, *args], timeout=LANDING_GIT_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        raise LandingUnreadable(commit, f'git {args[0]} could not run: {exc!r}') from exc
    if result.timed_out:
        raise LandingUnreadable(commit, f'git {args[0]} timed out')
    if result.returncode != 0:
        raise LandingUnreadable(commit, f'git {args[0]} exited {result.returncode}: {result.stderr}')
    return result.stdout


async def _landed_paths(git_runner: GitProbeRunner, project_root: str, commit: str) -> tuple[str, ...]:
    listing = await _git(
        git_runner, project_root, commit,
        'diff', '--no-renames', '--no-ext-diff', '--name-only', '-z', '--end-of-options',
        f'{commit}^1', commit,
    )
    return tuple(path for path in listing.split('\0') if path)


async def _landed_at(git_runner: GitProbeRunner, project_root: str, commit: str) -> str:
    stamp = await _git(
        git_runner, project_root, commit, 'show', '-s', '--format=%cI', '--end-of-options', commit,
    )
    try:
        return format_task_timestamp(datetime.fromisoformat(stamp.strip()))
    except ValueError as exc:
        raise LandingUnreadable(commit, f'unreadable committer date {stamp!r}') from exc


async def read_landing(
    project_root: str, task_id: int, commit: str, *, git_runner: GitProbeRunner,
) -> Landing:
    """The files *commit* landed against its first parent (a rename as removed + added), and when.

    A merge that changed no file against its first parent is a landing with
    no paths, which :func:`index_landing` still records, so the completion
    counts as indexed. A *commit* that is not a hex SHA is unreadable before
    any git call.
    """
    try:
        check_commit_sha(commit)
    except ValueError as exc:
        raise LandingUnreadable(commit, str(exc)) from exc
    paths = await _landed_paths(git_runner, project_root, commit)
    landed_at = await _landed_at(git_runner, project_root, commit)
    return Landing(task_id=task_id, commit_sha=commit, landed_at=landed_at, paths=paths)


async def index_landing(
    backend: TaskBackendProtocol,
    project_root: str,
    task_id: int,
    commit: str,
    *,
    git_runner: GitProbeRunner,
) -> int:
    """Read *commit*'s landing and record it for *task_id*; return the rows new to the index."""
    landing = await read_landing(project_root, task_id, commit, git_runner=git_runner)
    return await backend.record_landed_files(project_root, landing)


async def index_merged_completion(
    backend: TaskBackendProtocol,
    project_root: str,
    task_id: int,
    provenance: object,
    *,
    tag: str | None,
    git_runner: GitProbeRunner,
) -> None:
    """Index a fresh done write's landing when it is a merged completion in the default tag.

    Never raises: a failure is logged and the task stays counted as unindexed
    until ``scripts/rebuild_task_landed_files.py`` fills it.
    """
    commit = merged_commit(provenance)
    if commit is None or (tag or DEFAULT_TAG) != DEFAULT_TAG:
        return
    try:
        await index_landing(backend, project_root, task_id, commit, git_runner=git_runner)
    except Exception as exc:
        logger.warning('landed_files: indexing task %s merge %s failed: %s', task_id, commit, exc)
