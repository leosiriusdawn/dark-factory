#!/usr/bin/env python3
"""Fill the landed-files index for merged done tasks whose landing is not recorded (PRD C5).

The landed-files index (``task_landed_files``, plans/fused-recall-relations-and-routes-prd.md
C5) is written when a task is closed done with a ``merged`` completion record.
This script is the one-off backfill for tasks closed before the index existed
and the repair for a done-time write that failed: it lists the merged done
tasks of the default tag whose merge has no recorded landing and reads each merge's files from git
through ``fused_memory/middleware/landed_files_writer.py``, the same code the
done-time write uses. ζ's timer wrapper runs it with ``--apply`` before each sweep.

Dry run by default: every landing is still read from git, so the preview and
its failures are real, but nothing is written. ``--apply`` records the rows.
A missing or empty task store is refused before any backend is built:
``main`` raises ``TargetStoreUnpopulated``
(``fused_memory/utils/target_store_preflight.py``).

A merge that changed no file against its first parent is listed under
``empty``, not ``indexed``: with ``--apply`` it is recorded as a landing with no
path rows, and it is never a failure.

Exit codes: 0 = every landing was readable, 1 = at least one was not (listed
under ``failures``; it stays unindexed). A refused store is a traceback, so the
interpreter also exits 1.

Usage:
  rebuild_task_landed_files.py --project-root /path/to/main/checkout [--apply]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from typing import Any

from shared.git_async import run_git

from fused_memory.backends.landed_files_index import Landing, MergedCompletion
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.done_provenance import GitProbeRunner
from fused_memory.middleware.landed_files_writer import LandingUnreadable, read_landing
from fused_memory.utils.target_store_preflight import assert_task_store_populated


async def _rebuild_one(
    backend: TaskBackendProtocol,
    project_root: str,
    completion: MergedCompletion,
    commit: str,
    *,
    apply: bool,
    git_runner: GitProbeRunner,
) -> tuple[Landing, int]:
    """One completion's landing and the path rows recording it wrote."""
    landing = await read_landing(project_root, completion.task_id, commit, git_runner=git_runner)
    written = await backend.record_landed_files(project_root, landing) if apply else 0
    return landing, written


async def rebuild_landed_files(
    backend: TaskBackendProtocol,
    project_root: str,
    *,
    apply: bool,
    git_runner: GitProbeRunner,
) -> dict[str, Any]:
    """Read (and with *apply*, record) the landing of every merged done task whose landing is not recorded."""
    completions = await backend.unindexed_merged_completions(project_root)
    indexed: list[dict[str, Any]] = []
    empty: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    rows_written = 0
    for completion in completions:
        if completion.commit is None:
            failures.append({
                'task_id': completion.task_id, 'commit': None,
                'reason': 'the merged completion record names no commit',
            })
            continue
        try:
            landing, written = await _rebuild_one(
                backend, project_root, completion, completion.commit,
                apply=apply, git_runner=git_runner,
            )
        except LandingUnreadable as exc:
            failures.append({'task_id': completion.task_id, 'commit': exc.commit, 'reason': str(exc)})
            continue
        entry = {'task_id': completion.task_id, 'commit': landing.commit_sha}
        if landing.paths:
            indexed.append({**entry, 'paths': list(landing.paths)})
        else:
            empty.append(entry)
        rows_written += written
    return {
        'project_root': project_root,
        'apply': apply,
        'unindexed_before': len(completions),
        'indexed': indexed,
        'empty': empty,
        'rows_written': rows_written,
        'failures': failures,
    }


async def _run(project_root: str, *, apply: bool) -> dict[str, Any]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=project_root))
    await backend.start()
    try:
        return await rebuild_landed_files(backend, project_root, apply=apply, git_runner=run_git)
    finally:
        await backend.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--project-root', required=True, help='Checkout whose task store is rebuilt.')
    parser.add_argument('--apply', action='store_true', help='Record the rows (default: dry run).')
    args = parser.parse_args(argv)
    assert_task_store_populated(args.project_root, operation='rebuild_task_landed_files')
    report = asyncio.run(_run(args.project_root, apply=args.apply))
    print(json.dumps(report, indent=2))
    return 1 if report['failures'] else 0


if __name__ == '__main__':
    sys.exit(main())
