"""Stamp a legacy cancel_reason on every cancelled task that has none.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment. The record is
``{kind: 'legacy', legacy_keys: [...]}``: it points at the reason-ish keys the row already
carries, which stay in place, and guesses no more specific kind. A pre-gate cancel_reason that
is not a record (free text, or a value that does not parse, kept as its JSON) is moved in the same
write to x_cancel_reason, or to the first free x_cancel_reason_<n> when that holds other text, so
the record can take its key and the old text survives. That rule is
shared.cancel_dispositions::preserved_text_fields, which a reasoned cancel of a reopened row
follows too. Dry run by default; ``--apply`` writes.

    uv run --project shared python scripts/migrate_cancel_reasons.py [--project-root ROOT] [--apply]
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import IntEnum
from pathlib import Path
from typing import Any, Final, TypeVar

import mcp_servers
import orchestrator_projects
import project_report
from mcp_servers import StoreUnreachable
from orchestrator_projects import ProjectTarget
from project_report import UnreadableProject
from shared.cancel_dispositions import (
    CANCEL_REASON_KEY,
    PRESERVED_TEXT_KEY,
    is_reason_record,
    legacy_reason,
    preserved_text_fields,
    reason_record_to_json,
)
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import TaskStatus

LEGACY_REASON_KEYS: Final = frozenset({
    PRESERVED_TEXT_KEY,
    'cancellation_reason',
    'cancelled_reason',
    'x_cancelled_reason',
    'cancellation_rationale',
    'superseded_reason',
    'x_superseded_reason',
    'x_acceptance_reason',
    'superseded_by',
    'x_superseded_by',
    'x_subsumed_by',
    'subsumed_by',
    'x_coalesced_into',
    'x_replacement',
    'duplicate_of',
    'x_cancelled_as_duplicate_of',
    'x_subsumed_reason',
    'x_superseded_note',
    'x_superseded_by_prd',
    'x_superseded_by_task',
    'x_superseded_by_label',
    'superseded_by_ruling',
    'x_superseded_by_ruling',
    'x_cancel_ruling',
    'duplicate_note',
})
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

    def stamp(self, root: Path, task_id: str, metadata: dict[str, Any]) -> None:
        self._call('update_task', {
            'project_root': str(root),
            'id': task_id,
            'metadata': metadata,
            'metadata_mode': 'merge',
            'agent_id': MIGRATION_AGENT_ID,
        }, lambda reply: None)


@dataclass(frozen=True)
class LegacyStamp:
    """One row's write: the keys its legacy record names, and any free text moved aside."""

    legacy_keys: tuple[str, ...]
    moved: Mapping[str, str] = field(default_factory=dict)

    def metadata(self, *, now: datetime) -> dict[str, Any]:
        record = legacy_reason(legacy_keys=self.legacy_keys, stamped_at=now, stamped_by=MIGRATION_AGENT_ID)
        return {**self.moved, CANCEL_REASON_KEY: reason_record_to_json(record)}


@dataclass(frozen=True)
class ProjectReport:
    target: ProjectTarget
    applied: bool
    to_stamp: Mapping[str, LegacyStamp]
    unreadable_metadata: tuple[str, ...] = ()
    failed: str | None = None
    stamped: tuple[str, ...] = field(default=())


def _legacy_keys(metadata: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(sorted(LEGACY_REASON_KEYS.intersection(metadata)))


def _row_outcome(metadata: Mapping[str, Any]) -> LegacyStamp | None:
    """The row's legacy stamp, or None for a row already stamped."""
    if is_reason_record(metadata.get(CANCEL_REASON_KEY)):
        return None
    moved = preserved_text_fields(metadata)
    return LegacyStamp(tuple(sorted({*_legacy_keys(metadata), *moved})), moved=moved)


def _classify(rows: Iterable[CancelledRow]) -> tuple[dict[str, LegacyStamp], list[str]]:
    to_stamp: dict[str, LegacyStamp] = {}
    unreadable: list[str] = []
    for row in rows:
        if row.metadata is None:
            unreadable.append(row.task_id)
        elif (outcome := _row_outcome(row.metadata)) is not None:
            to_stamp[row.task_id] = outcome
    return to_stamp, unreadable


def migrate_project(
    store: CancelReasonStore, target: ProjectTarget, *, apply: bool, now: datetime
) -> ProjectReport | UnreadableProject:
    if (unknown := project_report.unknown_project(target)) is not None:
        return unknown
    try:
        rows = store.cancelled_rows(target.root)
    except StoreUnreachable as exc:
        return UnreadableProject(target, str(exc))
    to_stamp, unreadable = _classify(rows)
    stamped: list[str] = []
    failed: str | None = None
    if apply:
        for task_id, legacy_stamp in to_stamp.items():
            try:
                store.stamp(target.root, task_id, legacy_stamp.metadata(now=now))
            except StoreUnreachable as exc:
                failed = str(exc)
                break
            stamped.append(task_id)
    return ProjectReport(target, apply, to_stamp, tuple(unreadable), failed, tuple(stamped))


def _ids(task_ids: Iterable[str]) -> str:
    return project_report.ids(int(task_id) for task_id in task_ids)


def _report_lines(report: ProjectReport) -> list[str]:
    verb = 'stamped' if report.applied else 'would stamp'
    done = report.stamped if report.applied else tuple(report.to_stamp)
    lines = [f'{verb} legacy ({len(done)}): {_ids(done)}']
    counts = Counter(key for legacy_stamp in report.to_stamp.values() for key in legacy_stamp.legacy_keys)
    lines += [f'  {key}: {count}' for key, count in sorted(counts.items())]
    moved = [task_id for task_id, legacy_stamp in report.to_stamp.items() if legacy_stamp.moved]
    if moved:
        lines.append(f'  pre-gate cancel_reason moved aside to {PRESERVED_TEXT_KEY}[_<n>]: {_ids(moved)}')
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
    now = datetime.now(UTC)
    results = tuple(migrate_project(store, target, apply=apply, now=now) for target in targets)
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
