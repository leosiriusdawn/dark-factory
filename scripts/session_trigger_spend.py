#!/usr/bin/env python3
"""What caused a task's agent sessions, and what each cause cost, from its project's runs.db.

``task`` splits one task's session spend by trigger kind; ``caused-by`` lists
the sessions one recorded event, escalation, merge request or review cycle
caused. Every query and every trigger parse is
shared/src/shared/runs_read/session_triggers.py's; this tool only selects one
and renders its answer. What each kind and reference means is in
OPERATIONS.md §"What caused an agent session".
"""
from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import asdict
from pathlib import Path
from typing import TypeVar

import _checkout as _checkout
from _task_db_scan import runs_db_path
from shared.runs_read.query import Absent, Read, RunsQuery, read_runs_db
from shared.runs_read.session_triggers import (
    MalformedTriggerRow,
    SpendTotals,
    TriggeredSession,
    TriggerSpend,
    sessions_caused_by_escalation,
    sessions_caused_by_event,
    sessions_caused_by_merge_request,
    sessions_caused_by_review_cycle,
    task_spend_by_trigger,
)

T = TypeVar("T")

EXIT_OK = 0
EXIT_NO_SESSIONS = 1
# 3, as in task_event_timeline.py::EXIT_UNREADABLE: nothing was read. 2 is argparse's usage error.
EXIT_UNREADABLE = 3

_EPILOG = (
    "Strictly READ-ONLY: runs.db is opened read-only, never written, and a missing one "
    "is never created. Exit 0: sessions found. Exit 1: none match, so the id or the "
    "project is wrong, or the sessions predate trigger recording. Exit 2: usage error. "
    "Exit 3: the path is not a readable runs.db, or a row breaks the trigger invariants."
)


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {value}")
    return value


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    where = common.add_mutually_exclusive_group(required=True)
    where.add_argument("--db", help="the runs.db to read")
    where.add_argument(
        "--project-root",
        help="the MAIN checkout of the task's project, whose data/orchestrator/runs.db is read",
    )
    common.add_argument("--json", action="store_true", help="emit one JSON object")

    parser = argparse.ArgumentParser(
        description="Split agent-session spend by what triggered each session.", epilog=_EPILOG,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    task = commands.add_parser(
        "task", parents=[common], epilog=_EPILOG,
        help="one task's session spend per trigger kind",
    )
    task.add_argument("task_id", help="the task whose sessions to total")
    caused_by = commands.add_parser(
        "caused-by", parents=[common], epilog=_EPILOG,
        help="the sessions one recorded reference caused",
    )
    reference = caused_by.add_mutually_exclusive_group(required=True)
    reference.add_argument("--event-id", type=_positive_int, help="a runs.db events row id")
    reference.add_argument("--escalation-id", help="an escalation id")
    reference.add_argument("--merge-request-id", help="a merge request id")
    reference.add_argument("--review-cycle", type=_positive_int, help="a review cycle of --task")
    caused_by.add_argument("--task", help="the task whose --review-cycle to read")
    return parser


def _parse(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "caused-by" and (args.review_cycle is None) != (args.task is None):
        parser.error("--review-cycle and --task go together")
    return args


def _reference(args: argparse.Namespace) -> dict[str, object]:
    """The one reference *args* names, keyed as the trigger payload keys it."""
    if args.event_id is not None:
        return {"event_id": args.event_id}
    if args.escalation_id is not None:
        return {"escalation_id": args.escalation_id}
    if args.merge_request_id is not None:
        return {"merge_request_id": args.merge_request_id}
    return {"task_id": args.task, "review_cycle": args.review_cycle}


def _caused_by_query(reference: dict[str, object]) -> RunsQuery[tuple[TriggeredSession, ...]]:
    match reference:
        case {"event_id": int(event_id)}:
            return sessions_caused_by_event(event_id)
        case {"escalation_id": str(escalation_id)}:
            return sessions_caused_by_escalation(escalation_id)
        case {"merge_request_id": str(request_id)}:
            return sessions_caused_by_merge_request(request_id)
        case {"task_id": str(task_id), "review_cycle": int(cycle)}:
            return sessions_caused_by_review_cycle(task_id, cycle)
    raise AssertionError(f"unhandled reference {reference!r}")


def _totals_text(label: str, totals: SpendTotals) -> str:
    return (
        f"{label}: sessions={totals.sessions} cost_usd={totals.cost_usd:.4f} "
        f"duration_ms={totals.duration_ms} input_tokens={totals.input_tokens} "
        f"output_tokens={totals.output_tokens} cache_read_tokens={totals.cache_read_tokens} "
        f"cache_create_tokens={totals.cache_create_tokens} "
        f"sessions_without_tokens={totals.sessions_without_tokens}"
    )


def render_spend_text(db_path: Path, spend: TriggerSpend) -> str:
    lines = [f"task {spend.task_id} session spend by trigger kind, from {db_path}"]
    lines += [_totals_text(kind.value, totals) for kind, totals in spend.by_kind.items()]
    if spend.not_recorded.sessions:
        lines.append(_totals_text("not recorded", spend.not_recorded))
    return "\n".join(lines)


def render_spend_json(db_path: Path, spend: TriggerSpend) -> str:
    return json.dumps({
        "db": str(db_path),
        "task_id": spend.task_id,
        "by_kind": {kind.value: asdict(totals) for kind, totals in spend.by_kind.items()},
        "not_recorded": asdict(spend.not_recorded),
    }, indent=2)


def _session_text(session: TriggeredSession) -> str:
    tokens = session.tokens
    token_text = "tokens=unreported" if tokens is None else (
        f"input_tokens={tokens.input_tokens} output_tokens={tokens.output_tokens} "
        f"cache_read_tokens={tokens.cache_read_tokens} cache_create_tokens={tokens.cache_create_tokens}"
    )
    cost = "unreported" if session.cost_usd is None else f"{session.cost_usd:.4f}"
    return (
        f"{session.event_id} {session.timestamp.isoformat()} task={session.task_id} "
        f"role={session.role} site={session.trigger.site.value} kind={session.trigger.cause.kind.value} "
        f"cost_usd={cost} duration_ms={session.duration_ms} {token_text}"
    )


def render_sessions_text(
    db_path: Path, reference: dict[str, object], sessions: Sequence[TriggeredSession],
) -> str:
    named = " ".join(f"{key}={value}" for key, value in reference.items())
    return "\n".join([f"sessions caused by {named}, from {db_path}", *map(_session_text, sessions)])


def render_sessions_json(
    db_path: Path, reference: dict[str, object], sessions: Sequence[TriggeredSession],
) -> str:
    return json.dumps({
        "db": str(db_path),
        "reference": reference,
        "sessions": [
            {
                "event_id": session.event_id,
                "task_id": session.task_id,
                "role": session.role,
                "timestamp": session.timestamp.isoformat(),
                "trigger": session.trigger.to_event_data(),
                "cost_usd": session.cost_usd,
                "duration_ms": session.duration_ms,
                "tokens": None if session.tokens is None else asdict(session.tokens),
            }
            for session in sessions
        ],
    }, indent=2)


def _resolve_db_path(args: argparse.Namespace) -> Path:
    path = Path(args.db) if args.db is not None else runs_db_path(args.project_root)
    return path.resolve()


def _read(db_path: Path, query: RunsQuery[T]) -> T | None:
    """*query*'s answer from *db_path*, or None once the reason nothing was read is on stderr."""
    try:
        result = read_runs_db(db_path, query)
    except MalformedTriggerRow as exc:
        print(f"{db_path}: {exc}", file=sys.stderr)
        return None
    if isinstance(result, Read):
        return result.value
    if isinstance(result, Absent):
        print(f"{result.path}: absent; no runs.db has been written there", file=sys.stderr)
    else:
        print(f"{result.path}: unreadable as a runs.db ({result.error_type}: {result.reason})", file=sys.stderr)
    return None


def _report_task(args: argparse.Namespace, db_path: Path) -> int:
    spend = _read(db_path, task_spend_by_trigger(args.task_id))
    if spend is None:
        return EXIT_UNREADABLE
    if not spend.by_kind and not spend.not_recorded.sessions:
        print(f"{db_path}: no agent sessions for task {args.task_id}", file=sys.stderr)
        return EXIT_NO_SESSIONS
    render = render_spend_json if args.json else render_spend_text
    print(render(db_path, spend))
    return EXIT_OK


def _report_caused_by(args: argparse.Namespace, db_path: Path) -> int:
    reference = _reference(args)
    sessions = _read(db_path, _caused_by_query(reference))
    if sessions is None:
        return EXIT_UNREADABLE
    if not sessions:
        named = " ".join(f"{key}={value}" for key, value in reference.items())
        print(f"{db_path}: no agent session records {named} as its trigger", file=sys.stderr)
        return EXIT_NO_SESSIONS
    render = render_sessions_json if args.json else render_sessions_text
    print(render(db_path, reference, sessions))
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    """Report what caused the selected sessions; refuse loudly, with nothing on stdout, when none match."""
    args = _parse(argv)
    db_path = _resolve_db_path(args)
    report = _report_task if args.command == "task" else _report_caused_by
    return report(args, db_path)


if __name__ == "__main__":
    sys.exit(main())
