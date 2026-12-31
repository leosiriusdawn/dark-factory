"""Turn an agent invocation's pytest session files into verify outcome store rows.

An agent spawned with ``shared.agent_pytest_recording.with_agent_pytest_recording``
writes one JSONL file per pytest session it runs into its invocation's record
dir (the format is in
``shared/src/shared/_pytest_agent_recorder/_df_agent_pytest_recorder.py``).
:func:`open_record_dir` allocates that dir under the worktree's gitignored
``.task/``; :func:`ingest_record_dir` writes each session of the worktree as a
stage ``worktree`` run and removes the dir once every session is stored.
"""

from __future__ import annotations

import json
import logging
import os
import posixpath
import shutil
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from shared.agent_pytest_recording import remove_recorder_dist_info, write_recorder_dist_info

from orchestrator.junit_executions import failure_summary
from orchestrator.verify_evidence import GLOBAL_MODULE
from orchestrator.verify_outcome_store import (
    LOCAL_RUNNER,
    NON_PASSING_OUTCOMES,
    NodeExecution,
    Outcome,
    RunIdentity,
    Stage,
    WorktreeSession,
    record_worktree_session,
)

__all__ = ['discard_record_dir', 'ingest_record_dir', 'open_record_dir', 'record_dirs', 'records_exist']

logger = logging.getLogger(__name__)

_RECORD_ROOT = ('.task', 'agent-pytest')
_WRITE_ERRORS = 'write-errors.jsonl'
#: Makes a record dir ignore itself, so an agent's ``git add -A`` never commits it, whatever the project ignores.
_SELF_IGNORE = '.gitignore'


def open_record_dir(worktree: Path) -> Path | None:
    """A fresh record dir for one agent invocation in *worktree*; ``None`` when it cannot be made.

    It never creates *worktree* itself: a missing worktree gives ``None``.
    """
    record_dir = worktree.joinpath(*_RECORD_ROOT, uuid.uuid4().hex)
    try:
        for depth in range(1, len(_RECORD_ROOT) + 1):
            worktree.joinpath(*_RECORD_ROOT[:depth]).mkdir(exist_ok=True)
        record_dir.mkdir()
        (record_dir / _SELF_IGNORE).write_text('*\n', encoding='utf-8')
        write_recorder_dist_info(record_dir)
    except OSError:
        logger.warning('agent_pytest_runs: cannot create record dir %s', record_dir, exc_info=True)
        discard_record_dir(record_dir)
        return None
    return record_dir


def record_dirs(worktree: Path) -> list[Path]:
    """Every record dir opened in *worktree*, in name order; a worktree that never had one has none."""
    root = worktree.joinpath(*_RECORD_ROOT)
    return sorted(root.iterdir()) if root.exists() else []


def records_exist(record_dir: Path) -> bool:
    """Whether *record_dir* holds any ``*.jsonl``, write errors included; a missing dir holds none."""
    try:
        return any(record_dir.glob('*.jsonl'))
    except OSError:
        return False


def discard_record_dir(record_dir: Path) -> None:
    """Remove a *record_dir* that holds no records, if it is there. Never raises.

    It undoes :func:`open_record_dir` entry by entry, without a recursive
    delete, so a coroutine may call it inline. A dir holding anything else
    stays, with a warning.
    """
    try:
        remove_recorder_dist_info(record_dir)
        (record_dir / _SELF_IGNORE).unlink(missing_ok=True)
        record_dir.rmdir()
    except FileNotFoundError:
        pass
    except OSError:
        logger.warning('agent_pytest_runs: cannot discard record dir %s', record_dir, exc_info=True)


def ingest_record_dir(
    record_dir: Path,
    *,
    worktree: Path,
    task_id: str,
    agent_session_id: str | None,
    agent_role: str,
    db_path: Path,
) -> None:
    """Store every pytest session in *record_dir* that ran in *worktree*. Never raises."""
    try:
        owner = _Owner(worktree.resolve(), task_id, agent_session_id, agent_role)
        _report_write_errors(record_dir / _WRITE_ERRORS, owner)
        session_files = sorted(path for path in record_dir.glob('*.jsonl') if path.name != _WRITE_ERRORS)
        stored = [_store_session_guarded(path, owner, db_path) for path in session_files]
        if all(stored):
            shutil.rmtree(record_dir)
    except Exception:
        logger.warning(
            'agent_pytest_runs: ingesting %s for task %s (%s) failed', record_dir, task_id, agent_role,
            exc_info=True,
        )


@dataclass(frozen=True)
class _Owner:
    worktree: Path
    task_id: str
    agent_session_id: str | None
    agent_role: str


@dataclass(frozen=True)
class _SessionFile:
    header: dict[str, Any]
    tests: list[dict[str, Any]]
    exit_status: int | None


def _report_write_errors(path: Path, owner: _Owner) -> None:
    if not path.exists():
        return
    *complete, _ = path.read_text(encoding='utf-8').split('\n')
    for line in _parsed_lines(path, complete):
        logger.warning(
            'agent_pytest_runs: task %s (%s) pytest session %s stopped recording: %s',
            owner.task_id, owner.agent_role, line.get('run_key'), line.get('error'),
        )


def _store_session_guarded(path: Path, owner: _Owner, db_path: Path) -> bool:
    """:func:`_store_session`, with a malformed session file costing only itself."""
    try:
        return _store_session(path, owner, db_path)
    except Exception:
        logger.warning(
            'agent_pytest_runs: storing session file %s for task %s (%s) failed',
            path, owner.task_id, owner.agent_role, exc_info=True,
        )
        return False


def _store_session(path: Path, owner: _Owner, db_path: Path) -> bool:
    """``False`` only when a session of this worktree could not be written."""
    session_file = _read_session_file(path)
    if session_file is None:
        return True
    header = session_file.header
    toplevel = header.get('toplevel')
    if toplevel is None or Path(toplevel).resolve() != owner.worktree:
        logger.debug('agent_pytest_runs: %s ran outside %s (toplevel %r); skipped', path, owner.worktree, toplevel)
        return True
    rootdir = _worktree_relative(header['rootdir'], owner.worktree)
    if rootdir.startswith('..'):
        logger.debug('agent_pytest_runs: %s is rooted outside %s; skipped', path, owner.worktree)
        return True
    run = RunIdentity(
        header['run_key'], Stage.WORKTREE, LOCAL_RUNNER, owner.task_id, 0, header.get('head'), None, None,
    )
    session = WorktreeSession(
        agent_session_id=owner.agent_session_id,
        agent_role=owner.agent_role,
        args=tuple(header['args']),
        invocation_dir=_worktree_relative(header['invocation_dir'], owner.worktree),
        rootdir=rootdir,
        dirty_files=None if header.get('dirty_files') is None else tuple(header['dirty_files']),
        exit_status=session_file.exit_status,
    )
    return record_worktree_session(
        db_path, run, session,
        leg=GLOBAL_MODULE if rootdir == '.' else rootdir,
        executions=list(_executions(session_file.tests, rootdir)),
        recorded_at=datetime.fromisoformat(header['started_at']),
    )


def _read_session_file(path: Path) -> _SessionFile | None:
    *complete, tail = path.read_text(encoding='utf-8').split('\n')
    if tail:
        logger.debug('agent_pytest_runs: %s ends in a truncated line; ignored', path)
    lines = list(_parsed_lines(path, complete))
    headers = [line for line in lines if line.get('kind') == 'session']
    if not headers:
        logger.warning('agent_pytest_runs: %s has no session line; skipped', path)
        return None
    finishes = [line for line in lines if line.get('kind') == 'finish']
    return _SessionFile(
        header=headers[0],
        tests=[line for line in lines if line.get('kind') == 'test'],
        exit_status=int(finishes[-1]['exitstatus']) if finishes else None,
    )


def _parsed_lines(path: Path, lines: list[str]) -> Iterator[dict[str, Any]]:
    for number, text in enumerate(lines, start=1):
        try:
            line = json.loads(text)
        except ValueError:
            logger.warning('agent_pytest_runs: %s line %d is not JSON; ignored', path, number)
            continue
        if isinstance(line, dict):
            yield line
        else:
            logger.warning('agent_pytest_runs: %s line %d is not an object; ignored', path, number)


def _executions(tests: list[dict[str, Any]], rootdir: str) -> Iterator[NodeExecution]:
    for test in tests:
        node_id = _repo_node_id(str(test['nodeid']), rootdir)
        if node_id is None:
            continue
        outcome = Outcome(test['outcome'])
        seconds = max(0.0, float(test.get('seconds') or 0.0))
        if outcome in NON_PASSING_OUTCOMES:
            yield NodeExecution(node_id, outcome, seconds, *failure_summary(test.get('detail') or ''))
        else:
            yield NodeExecution(node_id, outcome, seconds)


def _repo_node_id(nodeid: str, rootdir: str) -> str | None:
    file, separator, rest = nodeid.partition('::')
    if not file:
        return None
    path = posixpath.normpath(posixpath.join(rootdir, file))
    if path == '..' or path.startswith('../') or posixpath.isabs(path):
        return None
    return path + separator + rest


def _worktree_relative(directory: str, worktree: Path) -> str:
    return Path(os.path.relpath(Path(directory).resolve(), worktree)).as_posix()
