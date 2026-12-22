#!/usr/bin/env python3
"""Whether an offline-lane entry has run a path's tests green at a head whose tree holds the
path: the check piT of plans/verify-result-cache-prd-a7-per-test.md A7.20, which says the child
tracer's host tests (leaf O5) ran:

    .venv/bin/python scripts/check_lane_entry_green.py --command cost-class-off-gate-scripts \\
        --tree-holds tests/scripts/test_df_child_trace_host.py

It reads the command's lane run records (orchestrator/offline_lane_records.py) newest first,
passing over a pass still in flight and one whose head's tree lacks the path; the first other
pass decides. Its detect run's node ids are compared as the record lists them, relative to the
lane command's working directory, which is the repository root for piT's entry.

Exit status (scripts/_predicate_exit.py): 0 when that pass's session completed, a test under
the path passed, none was skipped and none failed; 1 when a test under the path failed, a
record met before the deciding one cannot be read, git cannot read a head's tree, or the
arguments are wrong; 75 otherwise. One human line per reason, then a compact JSON last line.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path, PurePosixPath

import _checkout as _checkout
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser
from orchestrator.offline_lane_names import command_key
from orchestrator.offline_lane_records import RunRecord, RunRecordStore, StoredPass
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify_cache.tree_objects import TreeReadError, object_ids, tree_of
from shared.project_layout import CheckoutRootError, main_checkout_of

CHECK = 'lane-entry-green'
_SHOWN_ITEM_MAX_CHARS = 160
_EVERY_PASS = datetime.min.replace(tzinfo=UTC)


class Verdict(StrEnum):
    PASS = 'pass'
    NOT_YET = 'not yet'
    FAIL = 'fail'
    ERROR = 'error'


_EXIT_STATUS = {Verdict.PASS: 0, Verdict.NOT_YET: EXIT_NOT_YET, Verdict.FAIL: EXIT_ERROR, Verdict.ERROR: EXIT_ERROR}


@dataclass(frozen=True)
class Finding:
    """The check's answer: its verdict and why, the deciding pass, and that pass's tests under the path."""

    verdict: Verdict
    reasons: tuple[str, ...]
    pass_id: str | None = None
    head: str | None = None
    passed: int = 0
    skipped: int = 0
    failed: int = 0
    shown: tuple[str, ...] = ()

    def json_line(self, command: str, tree_holds: str) -> str:
        """The compact JSON verdict, quoting as many shown nodes as fit the predicate runner's note."""
        shown = [_clipped(node) for node in self.shown]
        while True:
            line = json.dumps(
                {
                    'check': CHECK, 'command': command, 'tree_holds': tree_holds, 'verdict': self.verdict.value,
                    'pass_id': self.pass_id, 'head': self.head,
                    'passed': self.passed, 'skipped': self.skipped, 'failed': self.failed, 'shown': shown,
                },
                separators=(',', ':'),
            )
            if len(line) < PREDICATE_NOTE_MAX_PAYLOAD_CHARS or not shown:
                return line
            shown.pop()


def _clipped(text: str) -> str:
    return text if len(text) <= _SHOWN_ITEM_MAX_CHARS else f'{text[: _SHOWN_ITEM_MAX_CHARS - 3]}...'


def under(node: str, path: str) -> bool:
    """Whether test *node*'s file part, before '::', is *path* or lies beneath it."""
    file = node.partition('::')[0]
    return file == path or file.startswith(f'{path}/')


def judged(detect: RunRecord, path: str, pass_id: str, head: str) -> Finding:
    """The verdict of the deciding pass's *detect* run on the tests under *path*."""
    failed = tuple(failure.node for failure in detect.failures if under(failure.node, path))
    outcomes = {node: outcome for node, outcome in (detect.outcomes or {}).items() if under(node, path)}
    passed = sum(1 for outcome in outcomes.values() if outcome == 'passed')
    skipped = tuple(node for node, outcome in outcomes.items() if outcome == 'skipped')
    found = Finding(Verdict.PASS, (), pass_id, head, passed, len(skipped), len(failed))
    if failed:
        return replace(found, verdict=Verdict.FAIL, shown=failed + skipped,
                       reasons=(f'pass {pass_id}: {len(failed)} test(s) under {path} failed',))
    waiting = tuple(_not_yet_reasons(detect, path, pass_id, passed, skipped))
    if waiting:
        return replace(found, verdict=Verdict.NOT_YET, reasons=waiting, shown=skipped)
    return replace(found, reasons=(f'pass {pass_id} at {head} ran {passed} test(s) under {path} green',))


def _not_yet_reasons(
    detect: RunRecord, path: str, pass_id: str, passed: int, skipped: tuple[str, ...],
) -> Iterable[str]:
    if not detect.session_complete:
        yield f'pass {pass_id}: its session did not complete'
    if detect.outcomes is None:
        yield f'pass {pass_id}: no per-test outcome was recorded'
    elif not passed:
        yield f'pass {pass_id}: no test under {path} passed'
    if skipped:
        yield f'pass {pass_id}: {len(skipped)} test(s) under {path} were skipped'


def check(project_root: Path, command: str, path: str) -> Finding:
    """Walks *command*'s passes newest first to the one that decides, saying why each newer one did not."""
    passed_over: list[str] = []
    for stored in _newest_first(RunRecordStore(project_root), command):
        finding = _decision(project_root, stored, path)
        if isinstance(finding, Finding):
            return replace(finding, reasons=(*passed_over, *finding.reasons))
        passed_over.append(finding)
    return Finding(Verdict.NOT_YET, (*passed_over, f'no ended pass of {command} at a head whose tree holds {path}'))


def _newest_first(store: RunRecordStore, command: str) -> list[StoredPass]:
    key = command_key(command)
    stored = (stored for stored in store.stored_passes_since(_EVERY_PASS) if stored.command_key == key)
    return sorted(stored, key=lambda stored: stored.pass_id, reverse=True)


def _decision(project_root: Path, stored: StoredPass, path: str) -> Finding | str:
    """The finding *stored* decides, or why it is passed over."""
    record = stored.record
    if record is None:
        return Finding(Verdict.ERROR, (f'pass {stored.pass_id} cannot be read: {stored.problem}',), stored.pass_id)
    if record.detect is None:
        return f'pass {stored.pass_id} is still in flight: passed over'
    try:
        holds = asyncio.run(_tree_holds(project_root, record.head, path))
    except TreeReadError as exc:
        reason = f'pass {stored.pass_id}: the tree of its head {record.head} cannot be read: {exc}'
        return Finding(Verdict.ERROR, (reason,), stored.pass_id, record.head)
    if not holds:
        return f'pass {stored.pass_id}: the tree of its head {record.head} lacks {path}: passed over'
    return judged(record.detect, path, stored.pass_id, record.head)


async def _tree_holds(repo: Path, head: str, path: str) -> bool:
    tree = await tree_of(repo, head)
    return (await object_ids(repo, tree, [path]))[path] is not None


def _repo_relative(raw: str) -> str:
    path = PurePosixPath(raw)
    if path.is_absolute() or '..' in path.parts or not path.parts:
        raise argparse.ArgumentTypeError(f'{raw!r} is not a repository-relative POSIX path without ".."')
    return path.as_posix()


def _parser() -> PredicateParser:
    parser = PredicateParser(description=__doc__.split('\n\n')[0] if __doc__ else None)
    parser.add_argument('--command', required=True, help='the offline-lane entry, a LaneCommand name')
    parser.add_argument('--tree-holds', required=True, type=_repo_relative, metavar='PATH',
                        help='the repository-relative test file or directory whose tests must have run green')
    parser.add_argument('--project-root', type=Path, default=None,
                        help="the main checkout holding data/ (default: this script's main checkout)")
    return parser


def _finding(arguments: argparse.Namespace) -> Finding:
    project_root: Path | None = arguments.project_root
    if project_root is None:
        try:
            project_root = main_checkout_of(Path(__file__))
        except CheckoutRootError as exc:
            return Finding(Verdict.ERROR, (f'no main checkout to read lane records from: {exc}',))
    return check(project_root, arguments.command, arguments.tree_holds)


def main(argv: Sequence[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    finding = _finding(arguments)
    for reason in finding.reasons:
        print(reason)
    print(finding.json_line(arguments.command, arguments.tree_holds))
    return _EXIT_STATUS[finding.verdict]


if __name__ == '__main__':
    sys.exit(main())
