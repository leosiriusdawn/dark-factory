"""Stamp a legacy cancel_reason on every cancelled task that has none.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment. The record is
``{kind: 'legacy', legacy_keys: [...]}``: it points at the reason-ish keys the row already
carries, which stay in place, and guesses no more specific kind. A pre-gate cancel_reason that
is not a record is moved in the same write to x_cancel_reason (or the first free
x_cancel_reason_<n>), so the record can take its key and the old text survives.

Each row is stamped through the fused-memory stamp_legacy_cancel_reason seam, never update_task,
whose write-authority floor refuses any change to cancel_reason (task 14074). The server computes
the record and re-checks the row in the write, so this needs a fused-memory server that serves
that tool. The dry-run report comes from the same planner the server writes with,
shared.legacy_cancel_reason::plan_legacy_stamp. An apply reports as stamped only the rows the
seam answered ``stamped: true``; a row that gained a record between the read and the write (a
reopen then a reasoned re-cancel) is answered ``stamped: false`` and reported on its own line.
Dry run by default; ``--apply`` writes.

    uv run --project shared python scripts/migrate_cancel_reasons.py [--project-root ROOT] [--apply]
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import IntEnum
from pathlib import Path
from typing import Any, Final, TypeVar

import _checkout as _checkout
import mcp_servers
import orchestrator_projects
import project_report
from mcp_servers import StoreUnreachable
from orchestrator_projects import ProjectTarget
from project_report import UnreadableProject
from shared.cancel_dispositions import PRESERVED_TEXT_KEY
from shared.legacy_cancel_reason import LegacyStamp, plan_legacy_stamp
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import TaskStatus

MIGRATION_AGENT_ID: Final = 'migrate-cancel-reasons'
_TOOL: Final = 'migrate_cancel_reasons'

_Parsed = TypeVar('_Parsed')


class MigrationExit(IntEnum):
    OK = 0
    FAILED = 1


@dataclass(frozen=True)
class CancelledRow:
    task_id: str
    metadata: Mapping[str, Any] | None


def _rows(reply: Mapping[str, Any]) -> tuple[CancelledRow, ...]:
    tasks = reply.get('tasks')
    if not isinstance(tasks, list) or not all(isinstance(task, Mapping) for task in tasks):
        raise ValueError(f'tasks is {type(tasks).__name__}')
    if any(task.get('status') != TaskStatus.CANCELLED for task in tasks):
        raise ValueError('a cancelled-only read answered rows that are not cancelled')
    return tuple(CancelledRow(str(task['id']), coerce_task_metadata(task.get('metadata'))) for task in tasks)


def _stamped(reply: Mapping[str, Any]) -> bool:
    stamped = reply.get('stamped')
    if not isinstance(stamped, bool):
        raise ValueError(f'stamped is {type(stamped).__name__}')
    return stamped


@dataclass(frozen=True)
class CancelReasonStore:
    """The two calls the migration makes, over post(url, tool, arguments, *, timeout)."""

    url: str
    post: mcp_servers.Post
    call_timeout_secs: float = 30.0

    def _call(self, tool: str, arguments: dict[str, Any], parse: Callable[[Mapping[str, Any]], _Parsed]) -> _Parsed:
        return mcp_servers.store_answer(self.post, self.url, tool, arguments, parse, timeout=self.call_timeout_secs)

    def cancelled_rows(self, root: Path) -> tuple[CancelledRow, ...]:
        arguments = {
            'project_root': str(root),
            'statuses': [TaskStatus.CANCELLED.value],
            'fields': ['status', 'metadata'],
        }
        return self._call('get_tasks', arguments, _rows)

    def stamp(self, root: Path, task_id: str) -> bool:
        """Whether the seam wrote a record; False when the row already held one at write time."""
        return self._call('stamp_legacy_cancel_reason', {
            'project_root': str(root),
            'id': task_id,
            'agent_id': MIGRATION_AGENT_ID,
        }, _stamped)


@dataclass(frozen=True)
class ProjectReport:
    target: ProjectTarget
    applied: bool
    to_stamp: Mapping[str, LegacyStamp]
    unreadable_metadata: tuple[str, ...] = ()
    failed: str | None = None
    stamped: tuple[str, ...] = field(default=())
    already_stamped: tuple[str, ...] = field(default=())


def _classify(rows: Iterable[CancelledRow]) -> tuple[dict[str, LegacyStamp], list[str]]:
    to_stamp: dict[str, LegacyStamp] = {}
    unreadable: list[str] = []
    for row in rows:
        if row.metadata is None:
            unreadable.append(row.task_id)
        elif (outcome := plan_legacy_stamp(row.metadata)) is not None:
            to_stamp[row.task_id] = outcome
    return to_stamp, unreadable


def migrate_project(
    store: CancelReasonStore, target: ProjectTarget, *, apply: bool
) -> ProjectReport | UnreadableProject:
    if (unknown := project_report.unknown_project(target)) is not None:
        return unknown
    try:
        rows = store.cancelled_rows(target.root)
    except StoreUnreachable as exc:
        return UnreadableProject(target, str(exc))
    to_stamp, unreadable = _classify(rows)
    stamped: list[str] = []
    already_stamped: list[str] = []
    failed: str | None = None
    if apply:
        for task_id in to_stamp:
            try:
                wrote = store.stamp(target.root, task_id)
            except StoreUnreachable as exc:
                failed = str(exc)
                break
            (stamped if wrote else already_stamped).append(task_id)
    return ProjectReport(
        target, apply, to_stamp, tuple(unreadable), failed, tuple(stamped), tuple(already_stamped),
    )


def _ids(task_ids: Iterable[str]) -> str:
    return project_report.ids(int(task_id) for task_id in task_ids)


def _report_lines(report: ProjectReport) -> list[str]:
    verb = 'stamped' if report.applied else 'would stamp'
    done = report.stamped if report.applied else tuple(report.to_stamp)
    lines = [f'{verb} legacy ({len(done)}): {_ids(done)}']
    planned = [report.to_stamp[task_id] for task_id in done]
    counts = Counter(key for legacy_stamp in planned for key in legacy_stamp.legacy_keys)
    lines += [f'  {key}: {count}' for key, count in sorted(counts.items())]
    moved = [task_id for task_id in done if report.to_stamp[task_id].moved]
    if moved:
        lines.append(f'  pre-gate cancel_reason moved aside to {PRESERVED_TEXT_KEY}[_<n>]: {_ids(moved)}')
    if report.already_stamped:
        lines.append(
            f'already stamped at write time, not written ({len(report.already_stamped)}): '
            f'{_ids(report.already_stamped)}'
        )
    if report.unreadable_metadata:
        lines.append(f'unreadable metadata, not written: {_ids(report.unreadable_metadata)}')
    if report.failed is not None:
        lines.append(f'FAILED after {len(report.stamped)} write(s): {report.failed}')
    return lines


def exit_code(results: Sequence[ProjectReport | UnreadableProject]) -> MigrationExit:
    failed = any(isinstance(result, UnreadableProject) or result.failed is not None for result in results)
    return MigrationExit.FAILED if failed else MigrationExit.OK


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Stamp a legacy cancel_reason on every cancelled task that has none.',
        epilog='Exit 0: every project was read and every write landed. Exit 1: a project could not be read or a write failed.',
    )
    orchestrator_projects.add_arguments(parser)
    mcp_servers.add_fused_memory_url_argument(parser)
    parser.add_argument('--apply', action='store_true', help='write the records (default: a dry run that writes nothing)')
    return parser


def _migrate(post: mcp_servers.Post, url: str, targets: Sequence[ProjectTarget], *, apply: bool) -> MigrationExit:
    store = CancelReasonStore(url=url, post=post)
    results = tuple(migrate_project(store, target, apply=apply) for target in targets)
    project_report.render(results, _report_lines, out=sys.stdout)
    return exit_code(results)


def main(argv: Sequence[str] | None = None, *, post: mcp_servers.Post | None = None) -> int:
    """Run the migration; without an injected *post*, every call of the run shares one MCP session."""
    args = _parser().parse_args(argv)
    targets = project_report.targets_with_problems_reported(args, tool=_TOOL, verb='migrate')
    if not targets:
        return MigrationExit.FAILED
    url = mcp_servers.fused_memory_url(override=args.fused_memory_url).rstrip('/')
    if post is not None:
        return _migrate(post, url, targets, apply=args.apply)
    with mcp_servers.session_post(client_name=_TOOL) as session:
        return _migrate(session, url, targets, apply=args.apply)


if __name__ == '__main__':
    raise SystemExit(main())
