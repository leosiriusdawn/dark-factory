#!/usr/bin/env python3
"""Did a systemd user unit start after a task's merge landed on main? A predicate.

Compares the unit's ExecMainStartTimestamp, read as systemd's ``@<epoch>``
(``systemctl --user show <unit> -p ExecMainStartTimestamp --timestamp=unix
--value``), with the committer time of the newest first-parent commit on main
whose subject is exactly ``Merge task/<id> into main``. Both are whole seconds.
A start in the landing's own second cannot be shown to have loaded the merged
tree, so it counts as not after. Read-only.

Exit codes (docs/task-authoring.md section 6):
  0   the unit started after the landing
  75  not yet: it started at or before the landing, or the task has not landed
  1   error: systemctl or git failed or answered in another shape (an empty
      start value means the unit is unknown or never started), or a bad argument
"""
from __future__ import annotations

import argparse
import enum
import os
import re
import shlex
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import _checkout as _checkout
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser
from dashboard.config import DEFAULT_FUSED_MEMORY_URLS
from git_env import scrubbed_git_env
from shared.mcp_session import SyncMcpSession
from shared.merge_subject import MergeSubject, merge_subject_pattern, parse_merge_subject
from shared.task_metadata import DoneProvenance
from shared.task_statuses import TaskStatus

EXIT_STARTED_AFTER = 0

MAIN_BRANCH = 'main'
TASK_BRANCH_PREFIX = 'task/'
FUSED_MEMORY_URL_ENV = 'FUSED_MEMORY_MCP_URL'
DONE_PROVENANCE_KEY = 'done_provenance'
_SYSTEMCTL_TIMEOUT_S = 10
_GIT_TIMEOUT_S = 30
_MCP_TIMEOUT_S = 30
_UNIX_TIMESTAMP = re.compile(r'@(\d+)')
_EPOCH = re.compile(r'\d+')


class PredicateUnanswered(Exception):
    """systemctl or git could not answer; the message names what was asked and the reply."""


class UnitStartUnreadable(PredicateUnanswered):
    pass


class LandingUnreadable(PredicateUnanswered):
    pass


class LandingEvidence(enum.StrEnum):
    MERGE_MARKER = 'merge marker'
    DONE_PROVENANCE = 'done_provenance commit'


@dataclass(frozen=True)
class Landing:
    """When a task's work reached main, and the commit that shows it."""

    at: datetime
    evidence: LandingEvidence
    commit: str


@dataclass(frozen=True)
class NotLanded:
    """The task has not landed on main; *reason* says what was found instead."""

    reason: str


def _completed(
    argv: Sequence[str], timeout_s: int, env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout_s, env=env)


def _git(
    repo: Path, *args: str, answers: frozenset[int] = frozenset({0}),
) -> subprocess.CompletedProcess[str]:
    """``git -C <repo> <args>``, whose exit status must be one of *answers*."""
    argv = ['git', '-C', str(repo), *args]
    try:
        completed = _completed(argv, _GIT_TIMEOUT_S, scrubbed_git_env(os.environ))
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise LandingUnreadable(f'{repo}: git {shlex.join(args)}: {exc}') from exc
    if completed.returncode not in answers:
        raise LandingUnreadable(
            f'{repo}: git {shlex.join(args)} exited {completed.returncode}: '
            f'{completed.stderr.strip()}'
        )
    return completed


def unit_main_start(unit: str) -> datetime:
    """When *unit*'s main process last started, from systemd's ``@<epoch>``."""
    argv = [
        'systemctl', '--user', 'show', unit, '-p', 'ExecMainStartTimestamp',
        '--timestamp=unix', '--value',
    ]
    try:
        completed = _completed(argv, _SYSTEMCTL_TIMEOUT_S)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise UnitStartUnreadable(f'{unit}: {shlex.join(argv)}: {exc}') from exc
    reply = completed.stdout.strip()
    if completed.returncode != 0:
        raise UnitStartUnreadable(
            f'{unit}: {shlex.join(argv)} exited {completed.returncode}: '
            f'{completed.stderr.strip() or reply!r}'
        )
    match = _UNIX_TIMESTAMP.fullmatch(reply)
    if match is None:
        raise UnitStartUnreadable(
            f'{unit}: ExecMainStartTimestamp is {reply!r}, not @<epoch>; an empty value means '
            'the unit is unknown or has never started'
        )
    return datetime.fromtimestamp(int(match.group(1)), UTC)


def merge_marker_time(repo: Path, task_id: int) -> Landing | None:
    """The newest first-parent main commit merging task/<task_id>, at its committer time, else None."""
    expected = MergeSubject(f'{TASK_BRANCH_PREFIX}{task_id}', MAIN_BRANCH)
    pattern = merge_subject_pattern(
        branch_prefix=TASK_BRANCH_PREFIX, task_id=str(task_id), main_branch=MAIN_BRANCH,
    )
    completed = _git(
        repo, 'log', MAIN_BRANCH, '--first-parent', '-E', f'--grep={pattern}',
        '--format=%H%x1f%ct%x1f%s',
    )
    for line in completed.stdout.splitlines():
        sha, committed_at, subject = line.split('\x1f', 2)
        if parse_merge_subject(subject) == expected:
            return Landing(
                datetime.fromtimestamp(int(committed_at), UTC), LandingEvidence.MERGE_MARKER, sha,
            )
    return None


def fused_memory_url(env: Mapping[str, str] = os.environ) -> str:
    return env.get(FUSED_MEMORY_URL_ENV, DEFAULT_FUSED_MEMORY_URLS[0])


def _task_status_and_metadata(repo: Path, task_id: int) -> tuple[object, Mapping[str, Any]]:
    """The task's status and metadata, read with fused-memory's get_task in *repo*'s project."""
    with SyncMcpSession(
        fused_memory_url(), client_name='unit-started-after-landing', timeout=_MCP_TIMEOUT_S,
    ) as session:
        reply = session.call_tool('get_task', {'id': str(task_id), 'project_root': str(repo.resolve())})
    return reply.get('status'), reply.get('metadata') or {}


def done_provenance_commit(repo: Path, task_id: int) -> str | NotLanded:
    """The commit a done task's done_provenance names, else why there is none."""
    status, metadata = _task_status_and_metadata(repo, task_id)
    if status != TaskStatus.DONE:
        return NotLanded(f'task {task_id} is {status}, not {TaskStatus.DONE}')
    if DONE_PROVENANCE_KEY not in metadata:
        return NotLanded(f'task {task_id} is done with no {DONE_PROVENANCE_KEY}')
    provenance = DoneProvenance.model_validate(metadata[DONE_PROVENANCE_KEY])
    if provenance.commit is None:
        return NotLanded(f'task {task_id} is done; its {provenance.kind} {DONE_PROVENANCE_KEY} names no commit')
    return provenance.commit


def provenance_landing(repo: Path, commit: str) -> Landing | NotLanded:
    """*commit*'s committer time, if it is an ancestor of main, else why it is not."""
    known = _git(repo, 'rev-parse', '--verify', '--quiet', f'{commit}^{{commit}}', answers=frozenset({0, 1}))
    if known.returncode == 1:
        return NotLanded(f'its {DONE_PROVENANCE_KEY} commit {commit} is not a commit known to {repo}')
    sha = known.stdout.strip()
    on_main = _git(repo, 'merge-base', '--is-ancestor', sha, MAIN_BRANCH, answers=frozenset({0, 1}))
    if on_main.returncode == 1:
        return NotLanded(f'its {DONE_PROVENANCE_KEY} commit {sha} is not on {MAIN_BRANCH}')
    committed_at = _git(repo, 'show', '-s', '--format=%ct', sha).stdout.strip()
    if _EPOCH.fullmatch(committed_at) is None:
        raise LandingUnreadable(f'{repo}: git show -s --format=%ct {sha} answered {committed_at!r}')
    return Landing(
        datetime.fromtimestamp(int(committed_at), UTC), LandingEvidence.DONE_PROVENANCE, sha,
    )


def landing_commit_time(repo: Path, task_id: int) -> Landing | NotLanded:
    """The task's merge marker on main, else the done_provenance commit of the task, if done and on main."""
    marker = merge_marker_time(repo, task_id)
    if marker is not None:
        return marker
    commit = done_provenance_commit(repo, task_id)
    if isinstance(commit, NotLanded):
        return commit
    return provenance_landing(repo, commit)


def _parser() -> PredicateParser:
    parser = PredicateParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument('unit', help='a systemd user unit, e.g. fused-memory.service')
    parser.add_argument('task_id', type=int, help='the task whose merge must land first')
    parser.add_argument(
        '--repo', type=Path, default=Path(__file__).resolve().parents[1],
        help=(
            "a checkout whose main is read and whose project's task store holds the task "
            '(default: this one; every worktree shares main and the store)'
        ),
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        started = unit_main_start(args.unit)
        landed = landing_commit_time(args.repo, args.task_id)
    except PredicateUnanswered as exc:
        print(f'unit_started_after_landing: {exc}', file=sys.stderr)
        return EXIT_ERROR
    branch = f'{TASK_BRANCH_PREFIX}{args.task_id}'
    if isinstance(landed, NotLanded):
        print(f'{args.unit} started {started.isoformat()}; {branch} has not landed on '
              f'{MAIN_BRANCH} ({landed.reason}): not yet')
        return EXIT_NOT_YET
    after = started > landed.at
    print(f'{args.unit} started {started.isoformat()}; {branch} landed on {MAIN_BRANCH} '
          f'{landed.at.isoformat()} ({landed.evidence} {landed.commit}): '
          f'{"started after" if after else "not yet"}')
    return EXIT_STARTED_AFTER if after else EXIT_NOT_YET


if __name__ == '__main__':
    sys.exit(main())
