"""Stamp a legacy cancel_reason on every cancelled task that has none.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment. The record is
``{kind: 'legacy', legacy_keys: [...]}``: it points at the reason-ish keys the row already
carries, which stay in place, and guesses no more specific kind. A pre-gate free-text
cancel_reason is moved to x_cancel_reason in the same write, so the record can take its key; a
row that already holds x_cancel_reason too, or whose cancel_reason mapping does not parse, is
reported, never rewritten. Dry run by default; ``--apply`` writes.

    uv run --project shared python scripts/migrate_cancel_reasons.py [--project-root ROOT] [--apply]
"""

from __future__ import annotations

import argparse
import os
import sys
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import IntEnum
from pathlib import Path
from typing import Any, Final

import deferral_store
import orchestrator_projects
import project_report
from dashboard.config import DEFAULT_FUSED_MEMORY_URLS
from deferral_store import StoreUnreachable
from orchestrator_projects import ProjectTarget
from project_report import UnreadableProject
from pydantic import ValidationError
from shared.cancel_dispositions import (
    CANCEL_REASON_KEY,
    legacy_reason,
    parse_reason_record,
    reason_record_to_json,
)
from shared.mcp_session import SyncMcpSession
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import TaskStatus

PRESERVED_TEXT_KEY: Final = 'x_cancel_reason'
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
        raise StoreUnreachable(f'get_tasks: malformed reply: tasks is {type(tasks).__name__}')
    if any(task.get('status') != TaskStatus.CANCELLED for task in tasks):
        raise StoreUnreachable('get_tasks: a cancelled-only read answered rows that are not cancelled')
    return tuple(CancelledRow(str(task['id']), coerce_task_metadata(task.get('metadata'))) for task in tasks)


@dataclass(frozen=True)
class CancelReasonStore:
    """The two calls the migration makes, over post(url, tool, arguments, *, timeout)."""

    url: str
    post: Callable[..., Any]
    call_timeout_secs: float = 30.0

    def _call(self, tool: str, arguments: dict[str, Any]) -> Mapping[str, Any]:
        where = f'{tool} for {arguments["project_root"]}'
        try:
            reply = self.post(self.url, tool, arguments, timeout=self.call_timeout_secs)
        except Exception as exc:
            raise StoreUnreachable(f'{where}: the call raised {type(exc).__name__}: {exc}') from exc
        if not isinstance(reply, Mapping):
            raise StoreUnreachable(f'{where}: malformed reply: {type(reply).__name__}')
        if 'error' in reply or reply.get('success') is False:
            raise StoreUnreachable(f'{where}: {reply.get("error_type", "error")}: {reply.get("error")}')
        return reply

    def cancelled_rows(self, root: Path) -> tuple[CancelledRow, ...]:
        arguments = {
            'project_root': str(root),
            'statuses': [TaskStatus.CANCELLED.value],
            'fields': ['status', 'metadata'],
        }
        return _rows(self._call('get_tasks', arguments))

    def stamp(self, root: Path, task_id: str, metadata: dict[str, Any]) -> None:
        self._call('update_task', {
            'project_root': str(root),
            'id': task_id,
            'metadata': metadata,
            'metadata_mode': 'merge',
            'agent_id': MIGRATION_AGENT_ID,
        })


@dataclass(frozen=True)
class LegacyStamp:
    """One row's write: the keys its legacy record names, and any free text moved aside."""

    legacy_keys: tuple[str, ...]
    moved_text: str | None = None

    def metadata(self, *, now: datetime) -> dict[str, Any]:
        record = legacy_reason(legacy_keys=self.legacy_keys, stamped_at=now, stamped_by=MIGRATION_AGENT_ID)
        moved = {} if self.moved_text is None else {PRESERVED_TEXT_KEY: self.moved_text}
        return {**moved, CANCEL_REASON_KEY: reason_record_to_json(record)}


@dataclass(frozen=True)
class ProjectReport:
    target: ProjectTarget
    applied: bool
    to_stamp: Mapping[str, LegacyStamp]
    invalid: Mapping[str, str]
    unreadable_metadata: tuple[str, ...] = ()
    failed: str | None = None
    stamped: tuple[str, ...] = field(default=())


def _legacy_keys(metadata: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(sorted(LEGACY_REASON_KEYS.intersection(metadata)))


def _free_text_stamp(metadata: Mapping[str, Any], text: str) -> LegacyStamp | str:
    if PRESERVED_TEXT_KEY in metadata:
        return f'free-text cancel_reason, and {PRESERVED_TEXT_KEY} already holds other text'
    return LegacyStamp(tuple(sorted({*_legacy_keys(metadata), PRESERVED_TEXT_KEY})), moved_text=text)


def _record_problem(raw: object) -> str | None:
    try:
        parse_reason_record(raw)
    except ValidationError as exc:
        return f'{exc.error_count()} error(s): {exc.errors()[0]["msg"]}'
    return None


def _classify(rows: Iterable[CancelledRow]) -> tuple[dict[str, LegacyStamp], dict[str, str], list[str]]:
    to_stamp: dict[str, LegacyStamp] = {}
    invalid: dict[str, str] = {}
    unreadable: list[str] = []
    for row in rows:
        if row.metadata is None:
            unreadable.append(row.task_id)
            continue
        raw = row.metadata.get(CANCEL_REASON_KEY)
        if CANCEL_REASON_KEY not in row.metadata:
            outcome: LegacyStamp | str | None = LegacyStamp(_legacy_keys(row.metadata))
        elif isinstance(raw, str):
            outcome = _free_text_stamp(row.metadata, raw)
        else:
            outcome = _record_problem(raw)
        if isinstance(outcome, LegacyStamp):
            to_stamp[row.task_id] = outcome
        elif outcome is not None:
            invalid[row.task_id] = outcome
    return to_stamp, invalid, unreadable


def migrate_project(
    store: CancelReasonStore, target: ProjectTarget, *, apply: bool, now: datetime
) -> ProjectReport | UnreadableProject:
    if (unknown := project_report.unknown_project(target)) is not None:
        return unknown
    try:
        rows = store.cancelled_rows(target.root)
    except StoreUnreachable as exc:
        return UnreadableProject(target, str(exc))
    to_stamp, invalid, unreadable = _classify(rows)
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
    return ProjectReport(target, apply, to_stamp, invalid, tuple(unreadable), failed, tuple(stamped))


def _ids(task_ids: Iterable[str]) -> str:
    return project_report.ids(int(task_id) for task_id in task_ids)


def _report_lines(report: ProjectReport) -> list[str]:
    verb = 'stamped' if report.applied else 'would stamp'
    done = report.stamped if report.applied else tuple(report.to_stamp)
    lines = [f'{verb} legacy ({len(done)}): {_ids(done)}']
    counts = Counter(key for legacy_stamp in report.to_stamp.values() for key in legacy_stamp.legacy_keys)
    lines += [f'  {key}: {count}' for key, count in sorted(counts.items())]
    moved = [task_id for task_id, legacy_stamp in report.to_stamp.items() if legacy_stamp.moved_text is not None]
    if moved:
        lines.append(f'  free-text cancel_reason moved to {PRESERVED_TEXT_KEY}: {_ids(moved)}')
    lines += [f'invalid cancel_reason, not written: {task_id}: {why}' for task_id, why in sorted(report.invalid.items())]
    if report.unreadable_metadata:
        lines.append(f'unreadable metadata, not written: {_ids(report.unreadable_metadata)}')
    if report.failed is not None:
        lines.append(f'FAILED after {len(report.stamped)} write(s): {report.failed}')
    return lines


def exit_code(results: Sequence[ProjectReport | UnreadableProject]) -> MigrationExit:
    failed = any(isinstance(result, UnreadableProject) or result.failed is not None for result in results)
    return MigrationExit.FAILED if failed else MigrationExit.OK


def _call_tool(base_url: str, tool: str, arguments: dict[str, Any], *, timeout: float) -> dict:
    with SyncMcpSession(base_url, client_name=_TOOL, timeout=timeout) as session:
        return session.call_tool(tool, arguments)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Stamp a legacy cancel_reason on every cancelled task that has none.',
        epilog='Exit 0: every project was read and every write landed. Exit 1: a project could not be read or a write failed.',
    )
    orchestrator_projects.add_arguments(parser)
    deferral_store.add_store_argument(parser)
    parser.add_argument('--apply', action='store_true', help='write the records (default: a dry run that writes nothing)')
    return parser


def main(argv: Sequence[str] | None = None, *, post: Callable[..., Any] = _call_tool) -> int:
    args = _parser().parse_args(argv)
    targets = project_report.targets_with_problems_reported(args, tool=_TOOL, verb='migrate')
    if not targets:
        return MigrationExit.FAILED
    base = args.fused_memory_url or os.environ.get(deferral_store.FUSED_MEMORY_URL_ENV, DEFAULT_FUSED_MEMORY_URLS[0])
    store = CancelReasonStore(url=base.rstrip('/'), post=post)
    now = datetime.now(UTC)
    results = tuple(migrate_project(store, target, apply=args.apply, now=now) for target in targets)
    project_report.render(results, _report_lines, out=sys.stdout)
    return exit_code(results)


if __name__ == '__main__':
    raise SystemExit(main())
