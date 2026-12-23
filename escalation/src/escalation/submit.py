"""Escalation submit CLI — file-backed born-at-L2 escalation writer.

Provides a script-callable entry point so a detached systemd OnFailure unit
can file a born-at-L2 escalation WITHOUT the MCP server.

Invocation forms:
    python -m escalation submit ...      (package form; requires __main__.py)
    escalation submit ...                (console-script form; requires pyproject.toml [project.scripts])

Both forms pass 'submit' as the leading token, consumed by the 'submit' subparser.

KEY SEMANTIC: the CLI files through the one filing entry point
(``escalation/filing.py::EscalationFiler``), like every other writer, with
``FilingPolicy.none()`` so each call files exactly one record.  Level 2 is
not stamped here: it comes from the filer's born-at-L2 rule, which keeps a
critical/urgent severity and stamps level 2 for a harness sentinel role (PRD
I3).  A non-sentinel role would be downgraded to a blocking L1, so the CLI
refuses one at the argument boundary instead.

Severity is restricted to BORN_AT_L2_SEVERITIES (critical, urgent) via argparse
choices so that a non-L2 severity is rejected at the argument boundary BEFORE
any disk write — consistent with the CLI's sole purpose of producing L2 records.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from escalation.filing import (
    Contained,
    EscalationDraft,
    EscalationFiler,
    FilingPolicy,
    expect_written,
    subject_for,
)
from escalation.models import (
    BORN_AT_L2_SEVERITIES,
    HARNESS_SENTINEL_ROLE_PREFIXES,
    is_harness_sentinel_role,
)

logger = logging.getLogger(__name__)

# Default sentinel agent_role — matches PRD invariant I3 (orchestrator-deterministic)
# and the server's sentinel namespace (orchestrator-*), keeping on-disk records
# consistent with server-filed L2s for dashboard/audit.
DEFAULT_AGENT_ROLE = 'orchestrator-deterministic'


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for filing a born-at-L2 escalation to the file-backed queue.

    Args:
        argv: Argument list (defaults to sys.argv[1:] when None).

    Returns:
        0 on success; argparse exits with 2 on invalid arguments.
    """
    # Configure logging so the success line is visible regardless of invocation form
    # (console-script `escalation submit`, `python -m escalation submit`, or direct
    # module).  basicConfig is a no-op when the root logger already has handlers so
    # it is safe to call here even when a caller has configured logging themselves.
    logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')

    parser = argparse.ArgumentParser(
        description='File a born-at-L2 escalation directly to the file-backed queue.',
    )
    subparsers = parser.add_subparsers(dest='command')

    sub = subparsers.add_parser(
        'submit',
        help='Submit a born-at-L2 escalation to the queue.',
    )
    sub.add_argument(
        '--queue-dir',
        required=True,
        type=Path,
        help='Path to the escalation queue directory (created if absent).',
    )
    sub.add_argument(
        '--task',
        required=True,
        dest='task',
        help='Task ID this escalation is filed against.',
    )
    sub.add_argument(
        '--severity',
        required=True,
        choices=sorted(severity.value for severity in BORN_AT_L2_SEVERITIES),
        help=(
            f'Severity — must be one of {sorted(s.value for s in BORN_AT_L2_SEVERITIES)}. '
            'Only BORN_AT_L2_SEVERITIES values are accepted; the CLI exists '
            'to produce L2 records, and a non-L2 severity would silently '
            'write an L0 record defeating the purpose.'
        ),
    )
    sub.add_argument(
        '--category',
        required=True,
        help='Escalation category (e.g. infra_issue, scope_violation).',
    )
    sub.add_argument(
        '--summary',
        required=True,
        help='One-line summary of the escalation.',
    )
    sub.add_argument(
        '--detail',
        default='',
        help='Full context / detail for the escalation (default: empty).',
    )
    sub.add_argument(
        '--agent-role',
        default=DEFAULT_AGENT_ROLE,
        dest='agent_role',
        help=(
            f'Sentinel agent role (default: {DEFAULT_AGENT_ROLE!r}). '
            f'Must start with one of {HARNESS_SENTINEL_ROLE_PREFIXES} '
            'to satisfy the sentinel namespace contract (enforced).'
        ),
    )

    args = parser.parse_args(argv)

    if args.command != 'submit':
        parser.print_help()
        return 2

    # Validate --agent-role against the sentinel namespace contract.  The
    # filer keeps a critical/urgent severity at level 2 only for a sentinel
    # role and downgrades any other to a blocking L1, which defeats the CLI's
    # one purpose, so a non-sentinel role is refused before any disk write,
    # consistent with the --severity restriction.
    if not is_harness_sentinel_role(args.agent_role):
        parser.error(
            f'--agent-role {args.agent_role!r} does not start with a sentinel prefix '
            f'{HARNESS_SENTINEL_ROLE_PREFIXES}; '
            'only sentinel roles (harness-*, orchestrator-*) may file L2 escalations'
        )

    # The draft is the single validation home (an unregistered category or
    # dunder --task, an empty summary): its refusal exits 2 before any write.
    try:
        draft = EscalationDraft(
            subject=subject_for(args.task),
            agent_role=args.agent_role,
            severity=args.severity,
            category=args.category,
            summary=args.summary,
            detail=args.detail,
        )
    except ValueError as exc:
        parser.error(str(exc))

    # for_queue_dir's EscalationQueue creates queue_dir (parents=True,
    # exist_ok=True), matching the detached OnFailure context where the dir
    # may not yet exist.
    outcome = EscalationFiler.for_queue_dir(args.queue_dir).file_blocking(draft, FilingPolicy.none())
    filed = expect_written(outcome, 'escalation submit under FilingPolicy.none()')
    if isinstance(outcome, Contained):
        logger.info(
            'Contained born-at-L2 escalation as an eval-lane artifact (%s): %s [%s] was '
            'written resolved close_only',
            outcome.reason, filed, draft.severity,
        )
    else:
        logger.info('Submitted born-at-L2 escalation: %s [%s]', filed, draft.severity)
    return 0


if __name__ == '__main__':
    sys.exit(main())
