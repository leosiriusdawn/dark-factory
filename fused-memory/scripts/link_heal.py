#!/usr/bin/env python3
"""Heal hand-linked mem0 records from a verdict corpus, the link adjudicator, or
the deterministic rows alone.

The contract is plans/write-triage-link-healing-prd.md H1 and H2.

Usage:
    python fused-memory/scripts/link_heal.py [--config PATH] [--server-url URL] COMMAND

    plan (--from-corpus PATH | --from-adjudicator [--project P ...]
          | --deterministic [--project P ...]) [--out PATH]
        Decide every live link, ledger the heals, and write the plan document.
        Writes nothing to the store. --from-adjudicator asks the link
        adjudicator about the links of each --project (default: the server's
        own project) that no deterministic row decides and that it has not
        judged at their current texts, and ledgers its verdicts.
        --deterministic plans only the heals the deterministic rows decide (a
        dangling parent, an orchestrator completion record linked as a child)
        across each --project, asks no verdict source, and reports every other
        link unexamined.
    apply [--from-adjudicator | --deterministic | --sweep] [--project P ...]
          [--approved-plan-sha SHA256]
        Heal the pending plan of the corpus (default), of the adjudicator, of
        the deterministic rows or of the scheduled sweep, oldest first, in each
        --project (default: link_heal.projects, else the home project); heals
        pending in other projects are left and counted. With the sha of the
        pending plan of that source and scope (`status --pending-plan`), every
        pending heal in it is applied and the per-run cap is lifted. Only an
        approved apply takes the heals a --dry-run sweep staged.
        When the adjudications behind the pending heals pass a share ceiling,
        nothing is written. --sweep is refused while link_heal.writes is off,
        and any sweep heal whose verdict came from an adjudicator with no
        passing calibration is withheld, not written.
    undo --run RUN_ID
        Take back every heal one apply run applied. RUN_ID may be its first 8 characters.
        A run with no heal still applied (a plan run, an undo run, an apply run
        already undone) is refused.
    status [--limit N] [--pending-plan [PATH]
           [--from-adjudicator | --deterministic | --sweep] [--project P ...]]
        List recent runs, each with the invocations-ledger run id its
        adjudicator calls were written under, and the latest plan of each
        source with its document, sha and whether it is still the pending
        plan of the projects it covered. --pending-plan also prints the plan
        pending now for that source and scope (default as for apply): its
        counts, its sha and the exact apply command that approves it, and
        writes its document to PATH when given. It opens the ledger
        read-only: it never creates, migrates or writes it, and refuses a
        ledger a run command has not yet migrated.
    sweep [--since ISO_DATETIME] [--project P ...] [--dry-run]
        The scheduled sweep: plan from the adjudicator over the links whose
        child was created since the last complete sweep (or since
        --since, which needs a UTC offset), staging only
        link_heal.sweep_actions, across each --project (default:
        link_heal.projects, else the home project). It then heals the pending
        heals of those projects only when link_heal.writes is on, --dry-run is
        absent and the adjudicator's exact model and prompt have a passing
        calibration. --dry-run records and reports and never writes; the heals
        it stages wait for an approved `apply --sweep` or a later sweep without
        --dry-run that re-examines their link. It
        writes a JSON and Markdown report under the reports dir, leaves its
        metric series and summary.json under METRICS_ROOT/link-heal, and files
        an info escalation naming them.
    calibrate --ratings PATH --items PATH
        Score the adjudicator against blind-rated pairs (the soak's
        adjudications.jsonl and items_all.json), record the result for its
        model and prompt, and write a report. A failed calibration is escalated.

The adjudicator's calls (plan --from-adjudicator, sweep, calibrate) run on the
fleet account pool that ``usage_cap`` names, never on the host login (task
10768); the pool's tokens come from the checkout's .env.

Exit codes: 0 when the run is complete, or partial only by the write or
adjudication cap or stale skips; 1 when a heal, read or adjudication failed, the
run stopped, a calibration failed, or a sweep could not write its report or
metrics; 2 when the command was refused before any run started, including when
an adjudicating command finds no resolvable pool account.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import logging
import os
import sqlite3
import sys
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from shared.cli_invoke import invoke_with_cap_retry
from shared.cost_store import CostStore
from shared.safe_io import atomic_write_text

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.schema import FusedMemoryConfig, TaskmasterConfig
from fused_memory.maintenance._utils import override_config_path
from fused_memory.maintenance.adjudicator_pool import (
    NoPoolAccount,
    load_checkout_env,
    maintenance_pool,
)
from fused_memory.maintenance.link_adjudicator import LinkAdjudicator, configured_adjudicator
from fused_memory.maintenance.link_heal import (
    CorpusFormatError,
    LinkBasis,
    RunCounts,
    load_corpus_bases,
)
from fused_memory.maintenance.link_heal_calibration import (
    CalibrationInputError,
    CalibrationItem,
    CalibrationReport,
    CalibrationSettings,
    load_soak_population,
    run_calibration,
)
from fused_memory.maintenance.link_heal_executor import (
    SOURCE_FLAGS,
    ApprovalMismatch,
    FoldedEscapeFiler,
    RunLimits,
    RunReport,
    approve_command,
    pending_plan_sha256,
    plan_sha256,
    render_plan_document,
    run_adjudicator_plan,
    run_apply,
    run_plan,
    run_undo,
)
from fused_memory.maintenance.link_heal_ledger import (
    LEDGER_FILENAME,
    LOCK_FILENAME,
    ActionRow,
    AmbiguousRun,
    LedgerOutdated,
    LinkHealLedger,
    NothingToUndo,
    RunLock,
    RunLockHeld,
    RunRow,
    RunSource,
    UnknownRun,
    plan_document_path,
)
from fused_memory.maintenance.link_heal_metrics import SweepMetricsTarget
from fused_memory.maintenance.link_heal_report import run_headline
from fused_memory.maintenance.link_heal_store import (
    CensusFailed,
    LinkCensus,
    LinkHealStore,
    QdrantLinkCensus,
    StoreUnreachable,
    ToolCaller,
    server_tool_caller,
)
from fused_memory.maintenance.link_heal_sweep import SweepReport, SweepSettings, run_sweep
from fused_memory.models.invocation_ledger import (
    InvocationLedger,
    LedgerRole,
    invocations_ledger_path,
)
from fused_memory.models.scope import resolve_project_id

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

    from fused_memory.maintenance.link_adjudicator import Invoke

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2

NO_WRITING_RUN = 'no link-heal run has written here'
STATUS_COUNTS = (
    'planned', 'applied', 'failed', 'skipped_stale', 'skipped_cap', 'adjudication_failed',
    'adjudication_capped', 'withheld_uncalibrated', 'superseded', 'left_out_of_scope',
    'left_dry_run_only',
)
#: ``status --pending-plan`` given no PATH: print the pending plan, write no document.
PRINT_ONLY = Path('<print only>')
PLAN_SOURCES = (
    RunSource.CORPUS, RunSource.ADJUDICATOR, RunSource.DETERMINISTIC, RunSource.SWEEP,
)
METRICS_ROOT = Path(__file__).resolve().parent.parent / 'data' / 'memory-evals'
"""``fused-memory/data/memory-evals`` (M1 §3), resolved off this file rather than the
cwd, so the timer's main-checkout run writes where gate θ reads. Precedent:
``memory_eval_staleness_sweep.py::_DEFAULT_METRICS_ROOT``."""


def load_config(config_path: str | None) -> FusedMemoryConfig:
    """The config as its file reads now; ``$CONFIG_PATH`` when *config_path* is None."""
    with override_config_path(config_path):
        return FusedMemoryConfig()


def config_ledger_dir(config: FusedMemoryConfig) -> Path:
    return Path(config.reconciliation.data_dir).resolve()


def config_reports_dir(config: FusedMemoryConfig) -> Path:
    return config_ledger_dir(config) / 'link-heal-reports'


def utc_now() -> datetime:
    return datetime.now(UTC)


def home_project_root(config: FusedMemoryConfig) -> str:
    """The fused-memory server's own project root, absolute."""
    taskmaster = config.taskmaster or TaskmasterConfig()
    return str(Path(taskmaster.project_root).expanduser().resolve())


@contextlib.asynccontextmanager
async def qdrant_census(config: FusedMemoryConfig) -> AsyncIterator[LinkCensus]:
    backend = Mem0Backend(config)
    try:
        yield QdrantLinkCensus(backend, config.mem0.collection_prefix)
    finally:
        await backend.close()


def config_adjudicator(
    config: FusedMemoryConfig,
    ledger: InvocationLedger,
    gate: UsageGate,
    *,
    invoke: Invoke = invoke_with_cap_retry,
) -> LinkAdjudicator:
    """The production adjudicator, its CLI calls on the pool *gate* through *invoke*.

    A test passes an *invoke* whose subprocess is replaced, so it drives this
    very seam and sees the account each call ran on.
    """
    return configured_adjudicator(
        config.link_heal, ledger=ledger, usage_gate=gate, invoke=invoke,
    )


@dataclass(frozen=True)
class LinkHealEnv:
    """What a command reaches beyond its arguments. The defaults are production's.

    ``home_root_for`` names the server's own project: escapes file into its queue,
    and a run with no project of its own probes it. ``reports_dir_for`` is where
    sweep and calibration reports go; ``metrics_root`` is where a sweep's metric
    series and summary go; ``now`` is the clock a sweep's window ends at and both
    kinds of report are dated by.
    """

    config_loader: Callable[[str | None], FusedMemoryConfig] = load_config
    tool_caller_for: Callable[[str], AbstractAsyncContextManager[ToolCaller]] = (
        server_tool_caller
    )
    census_for: Callable[[FusedMemoryConfig], AbstractAsyncContextManager[LinkCensus]] = (
        qdrant_census
    )
    ledger_dir_for: Callable[[FusedMemoryConfig], Path] = config_ledger_dir
    home_root_for: Callable[[FusedMemoryConfig], str] = home_project_root
    adjudicator_for: Callable[
        [FusedMemoryConfig, InvocationLedger, UsageGate], LinkAdjudicator
    ] = config_adjudicator
    reports_dir_for: Callable[[FusedMemoryConfig], Path] = config_reports_dir
    metrics_root: Path = METRICS_ROOT
    now: Callable[[], datetime] = utc_now


class Refused(Exception):
    """A command refused before any run started."""


REFUSALS = (
    Refused, RunLockHeld, ApprovalMismatch, UnknownRun, AmbiguousRun, NothingToUndo,
    CorpusFormatError, CensusFailed, CalibrationInputError, NoPoolAccount,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='link_heal.py', description='Heal hand-linked mem0 records (PRD H1, H2).',
    )
    parser.add_argument('--config', help='fused-memory config YAML (default: $CONFIG_PATH)')
    parser.add_argument(
        '--server-url', help='fused-memory server (default: http://127.0.0.1:<server.port>)',
    )
    commands = parser.add_subparsers(dest='command', required=True)
    plan = commands.add_parser(
        'plan',
        help='ledger the heals a corpus, the adjudicator or the deterministic rows support; no writes',
    )
    source = plan.add_mutually_exclusive_group(required=True)
    source.add_argument('--from-corpus', type=Path, metavar='PATH')
    source.add_argument('--from-adjudicator', action='store_true')
    source.add_argument(
        '--deterministic', action='store_true',
        help=(
            'plan only the heals the deterministic rows decide, a dangling parent or an '
            'orchestrator completion record linked as a child; asks no verdict source, so '
            'every other link is unexamined'
        ),
    )
    plan.add_argument(
        '--project', action='append', dest='projects', metavar='PROJECT',
        help=(
            'with --from-adjudicator or --deterministic: a project to plan '
            '(repeatable; default: the home project)'
        ),
    )
    plan.add_argument('--out', type=Path, metavar='PATH', help='where to write the plan')
    apply = commands.add_parser('apply', help='heal the pending plan')
    _add_scope_arguments(
        apply,
        source_help={
            RunSource.ADJUDICATOR: "heal the adjudicator's pending plan",
            RunSource.DETERMINISTIC: "heal the deterministic rows' pending plan",
            RunSource.SWEEP: (
                "heal the scheduled sweep's pending plan, e.g. a backlog with "
                '--approved-plan-sha'
            ),
        },
        project_help=(
            'a project whose pending heals to drain (repeatable; default: '
            'link_heal.projects, else the home project)'
        ),
    )
    apply.add_argument('--approved-plan-sha', metavar='SHA256')
    undo = commands.add_parser('undo', help="take back an apply run's heals")
    undo.add_argument('--run', required=True, metavar='RUN_ID')
    status = commands.add_parser(
        'status', help='list recent runs and the pending plans; reads the ledger only',
    )
    status.add_argument('--limit', type=int, default=10)
    status.add_argument(
        '--pending-plan', nargs='?', const=PRINT_ONLY, type=Path, metavar='PATH',
        help=(
            'print the plan pending now for the source and projects, its sha and the '
            'apply command that approves it; write its document to PATH when given'
        ),
    )
    _add_scope_arguments(
        status,
        source_help={
            RunSource.ADJUDICATOR: "with --pending-plan: the adjudicator's pending plan",
            RunSource.DETERMINISTIC: "with --pending-plan: the deterministic rows' pending plan",
            RunSource.SWEEP: "with --pending-plan: the scheduled sweep's pending plan",
        },
        project_help=(
            'with --pending-plan: a project of the pending plan (repeatable; default: '
            'link_heal.projects, else the home project)'
        ),
    )
    sweep = commands.add_parser(
        'sweep', help='the scheduled sweep: adjudicate new links, record, report; writes gated',
    )
    sweep.add_argument(
        '--since', metavar='ISO_DATETIME',
        help='examine children created since then, with a UTC offset (default: the last sweep)',
    )
    sweep.add_argument(
        '--project', action='append', dest='projects', metavar='PROJECT',
        help='a project to sweep (repeatable; default: link_heal.projects, else the home project)',
    )
    sweep.add_argument(
        '--dry-run', action='store_true',
        help=(
            'record and report; never write, and stage nothing an unattended run writes: '
            'its new heals wait for an approved `apply --sweep` or a later sweep without '
            '--dry-run that re-examines their link; its window moves no watermark, so the '
            'next such sweep does'
        ),
    )
    calibrate = commands.add_parser(
        'calibrate', help='score the adjudicator against blind-rated pairs; no writes',
    )
    calibrate.add_argument('--ratings', type=Path, required=True, metavar='PATH')
    calibrate.add_argument('--items', type=Path, required=True, metavar='PATH')
    return parser


def _add_scope_arguments(
    parser: argparse.ArgumentParser,
    *,
    source_help: Mapping[RunSource, str],
    project_help: str,
) -> None:
    """The pending plan's source flags (from ``SOURCE_FLAGS``; the corpus when none is
    given) and a repeatable --project."""
    group = parser.add_mutually_exclusive_group()
    for source, flags in SOURCE_FLAGS.items():
        for flag in flags:
            group.add_argument(
                flag, dest='source', action='store_const', const=source,
                help=source_help.get(source),
            )
    parser.set_defaults(source=RunSource.CORPUS)
    parser.add_argument(
        '--project', action='append', dest='projects', metavar='PROJECT', help=project_help,
    )


def exit_code(report: RunReport) -> int:
    """0 when complete or partial only by the cap or stale skips; 1 otherwise."""
    return _counts_exit_code(report.counts)


def _counts_exit_code(counts: RunCounts) -> int:
    failed = (
        counts.failed,
        counts.read_failed,
        counts.not_attempted,
        counts.adjudication_failed,
        counts.stopped_by,
    )
    return EXIT_FAILED if any(failed) else EXIT_OK


def report_document(report: RunReport) -> dict[str, Any]:
    return {
        'run_id': report.run_id,
        'outcome': 'complete' if report.counts.complete else 'partial',
        'plan_path': None if report.plan_path is None else str(report.plan_path),
        'plan_sha256': report.plan_sha256,
        'approve_command': report.approve_command,
        'counts': report.counts.as_json(),
    }


def sweep_document(report: SweepReport) -> dict[str, Any]:
    view = report.view
    return {
        **run_headline(view),
        'outcome': 'complete' if report.complete else 'partial',
        'report_path': str(report.report_path),
        'report_json': str(report.json_path),
        'escalation_id': report.escalation_id,
        'report_unwritten': report.report_unwritten,
        **report.metrics.as_detail(),
        'counts': {
            'plan': view.plan.counts.as_json(),
            'apply': None if view.apply is None else view.apply.counts.as_json(),
        },
    }


def calibration_document(report: CalibrationReport) -> dict[str, Any]:
    return {
        'run_id': report.run_id,
        'passed': report.passed,
        'failures': [failure.describe() for failure in report.result.failures],
        'report_path': str(report.markdown_path),
        'report_json': str(report.json_path),
        'escalation_id': report.escalation_id,
    }


@dataclass(frozen=True)
class CommandOutcome:
    """What a run command prints, and the code it exits with."""

    document: Mapping[str, Any]
    code: int

    @classmethod
    def of_run(cls, report: RunReport) -> CommandOutcome:
        return cls(report_document(report), exit_code(report))


def render_status(ledger_path: Path, limit: int) -> str:
    lines = [f'ledger: {ledger_path}']
    if not ledger_path.exists():
        return '\n'.join([*lines, NO_WRITING_RUN])
    ledger = LinkHealLedger(ledger_path, read_only=True)
    try:
        lines.extend(_status_line(run) for run in ledger.recent_runs(limit))
        lines.extend(_latest_plan_lines(ledger))
        if ledger.writing_run_count() == 0:
            lines.append(NO_WRITING_RUN)
    finally:
        ledger.close()
    return '\n'.join(lines)


def _status_line(run: RunRow) -> str:
    counts = run.counts or {}
    tallies = '  '.join(f'{name} {_total(counts.get(name, 0))}' for name in STATUS_COUNTS)
    would_escape = ', '.join(counts.get('would_escape') or ()) or 'none'
    return (
        f'{run.run_id[:8]}  {run.source.value}  writes {"yes" if run.writes else "no"}  '
        f'finished {run.finished_at or "never"}  {tallies}  would_escape {would_escape}  '
        f'invocations {run.invocation_run_id or "none"}'
    )


def _total(value: Any) -> Any:
    """A count as one number: a by-project mapping is summed."""
    return sum(value.values()) if isinstance(value, Mapping) else value


def _latest_plan_lines(ledger: LinkHealLedger) -> list[str]:
    """Each source's latest plan, judged against the heals pending now in the projects
    it covered (every project for a run that recorded none)."""
    lines = []
    for source in PLAN_SOURCES:
        run = ledger.latest_plan_run(source)
        if run is not None:
            lines.append(_plan_line(run, ledger.pending_actions(source, run.projects)))
    return lines


def _plan_line(run: RunRow, pending: Sequence[ActionRow]) -> str:
    """The latest plan of *run*'s source, and how it stands against the heals pending now.
    A plan that recorded its projects names them and the apply that accepts its sha, the
    same command the plan run's own report carries."""
    heading = f'latest {run.source.value} plan {run.run_id[:8]}'
    if run.plan_sha256 is None:
        return f'{heading}  no plan document'
    dry_run_only = sum(row.dry_run_only for row in pending)
    line = (
        f'{heading}  plan {run.plan_path or "unrecorded"}  '
        f'plan_sha256 {run.plan_sha256}  {_plan_standing(run.plan_sha256, pending)}  '
        f'dry_run_only {dry_run_only}'
    )
    if run.projects is None:
        return line
    return (
        f'{line}  projects {", ".join(run.projects)}  '
        f'approve: {approve_command(run.source, run.projects, run.plan_sha256)}'
    )


def _plan_standing(plan_sha256: str, pending: Sequence[ActionRow]) -> str:
    if not pending:
        return 'nothing pending'
    if plan_sha256 == pending_plan_sha256(pending):
        return 'pending now'
    return 'stale (pending heals changed since; re-plan)'


def render_pending_plan(
    ledger_path: Path, source: RunSource, projects: Sequence[str], out: Path | None,
) -> str:
    """The plan pending now for *source* in *projects*, read from the ledger read-only:
    its counts, its sha and the command that approves it; its document goes to *out*
    when given. With no ledger nothing has been planned, and nothing is written."""
    if not ledger_path.exists():
        return NO_WRITING_RUN
    ledger = LinkHealLedger(ledger_path, read_only=True)
    try:
        rows = ledger.pending_actions(source, projects)
    finally:
        ledger.close()
    document = render_plan_document(rows)
    sha = plan_sha256(document)
    if out is not None:
        atomic_write_text(out, document.decode('utf-8'))
    dry_run_only = [row for row in rows if row.dry_run_only]
    return '\n'.join([
        f'pending {source.value} plan for {", ".join(projects)}: {len(rows)} heal(s)',
        f'pending_plan_sha256 {sha}',
        f'by project: {_tally(row.planned.project_id for row in rows)}',
        f'by action: {_tally(row.planned.action.value for row in rows)}',
        f'by basis source: {_tally(row.planned.basis_source.value for row in rows)}',
        f'dry_run_only: {len(dry_run_only)} '
        f'({_tally(row.planned.project_id for row in dry_run_only)})',
        *([] if out is None else [f'document: {out}']),
        f'approve: {approve_command(source, projects, sha)}',
    ])


def _tally(names: Iterable[str]) -> str:
    """Sorted ``name count`` pairs; ``none`` when there are none."""
    counted = sorted(Counter(names).items())
    return ', '.join(f'{name} {count}' for name, count in counted) or 'none'


def _status(
    args: argparse.Namespace, config: FusedMemoryConfig, env: LinkHealEnv, ledger_dir: Path,
) -> int:
    """Print the status, and with --pending-plan the pending plan; refuse a scope
    given without --pending-plan, an unwritable PATH, an unmigrated ledger, or a file
    that cannot be read as one."""
    ledger_path = ledger_dir / LEDGER_FILENAME
    try:
        out = _pending_plan_out(args)
        printed = [render_status(ledger_path, args.limit)]
        if args.pending_plan is not None:
            projects = scope_projects(args.projects, config, env.home_root_for(config))
            printed.append(render_pending_plan(ledger_path, args.source, projects, out))
    except (Refused, LedgerOutdated, OSError, sqlite3.DatabaseError) as refusal:
        print(f'link-heal status refused: {refusal}', file=sys.stderr)
        return EXIT_REFUSED
    print('\n'.join(printed))
    return EXIT_OK


def _pending_plan_out(args: argparse.Namespace) -> Path | None:
    """Where --pending-plan writes its document; ``None`` to print only."""
    if args.pending_plan is None:
        if args.projects or args.source is not RunSource.CORPUS:
            raise Refused('a source flag or --project names a pending plan: add --pending-plan')
        return None
    if args.pending_plan is PRINT_ONLY:
        return None
    out = args.pending_plan.absolute()
    if not out.parent.is_dir():
        raise Refused(f'cannot write the pending plan to {out}: {out.parent} is not a directory')
    return out


@dataclass(frozen=True)
class _Session:
    """What a run command works with once it holds the lock."""

    config: FusedMemoryConfig
    env: LinkHealEnv
    store: LinkHealStore
    ledger: LinkHealLedger
    ledger_dir: Path
    server_url: str
    invocation_run_id: str

    @property
    def limits(self) -> RunLimits:
        return RunLimits.from_config(self.config.link_heal)

    @property
    def home_root(self) -> str:
        return self.env.home_root_for(self.config)

    @contextlib.asynccontextmanager
    async def adjudicator(self) -> AsyncIterator[LinkAdjudicator]:
        """The run's adjudicator on the account pool, each call it makes landing a row in
        the invocations ledger.

        Only the commands that adjudicate open that ledger and the pool. The pool's gate
        shuts down before the ledger's store closes.
        """
        async with CostStore(invocations_ledger_path(self.ledger_dir)) as cost_store:
            ledger = InvocationLedger(
                cost_store,
                LedgerRole.LINK_ADJUDICATOR,
                run_id=self.invocation_run_id,
                project_id=resolve_project_id(self.home_root),
            )
            async with maintenance_pool(self.config.usage_cap, ledger) as gate:
                yield self.env.adjudicator_for(self.config, ledger, gate)

    async def probe(self, first_project: str | None) -> None:
        """Refuse unless the server reads the run's first project, else its own."""
        project_id = first_project or resolve_project_id(self.home_root)
        try:
            await self.store.probe(project_id)
        except StoreUnreachable as failure:
            raise Refused(
                f'the fused-memory server at {self.server_url} did not answer a read of '
                f'{project_id} ({failure.error_type}: {failure.detail}); no run was started',
            ) from failure


def _first_project(rows: Sequence[ActionRow]) -> str | None:
    return rows[0].planned.project_id if rows else None


def _load_corpus(path: Path) -> tuple[LinkBasis, ...]:
    try:
        return load_corpus_bases(path)
    except OSError as exc:
        raise Refused(f'cannot read the corpus {path}: {exc}') from exc


def _plan_path_for(out: Path | None, ledger_dir: Path) -> Callable[[str], Path]:
    if out is None:
        return lambda run_id: plan_document_path(ledger_dir, run_id)
    plan_path = out.absolute()
    if not plan_path.parent.is_dir():
        raise Refused(
            f'cannot write the plan to {plan_path}: {plan_path.parent} is not a directory',
        )
    return lambda _run_id: plan_path


async def _plan(args: argparse.Namespace, session: _Session) -> RunReport:
    if args.from_adjudicator:
        return await _plan_from_adjudicator(args, session)
    if args.deterministic:
        return await _plan_deterministic(args, session)
    if args.projects:
        raise Refused('--project applies only to --from-adjudicator and --deterministic')
    return await _plan_from_corpus(args, session)


def _named_projects(args: argparse.Namespace, session: _Session) -> list[str]:
    """Each --project once, in the order named; the home project when none is."""
    return list(dict.fromkeys(args.projects or [resolve_project_id(session.home_root)]))


async def _plan_from_adjudicator(args: argparse.Namespace, session: _Session) -> RunReport:
    plan_path_for = _plan_path_for(args.out, session.ledger_dir)
    projects = _named_projects(args, session)
    await session.probe(projects[0])
    async with (
        session.env.census_for(session.config) as census,
        session.adjudicator() as adjudicate,
    ):
        return await run_adjudicator_plan(
            adjudicate=adjudicate,
            store=session.store,
            census=census,
            ledger=session.ledger,
            limits=session.limits,
            projects=projects,
            plan_path_for=plan_path_for,
        )


async def _plan_deterministic(args: argparse.Namespace, session: _Session) -> RunReport:
    plan_path_for = _plan_path_for(args.out, session.ledger_dir)
    projects = _named_projects(args, session)
    await session.probe(projects[0])
    async with session.env.census_for(session.config) as census:
        return await run_plan(
            (),
            store=session.store,
            census=census,
            ledger=session.ledger,
            limits=session.limits,
            projects=projects,
            source=RunSource.DETERMINISTIC,
            plan_path_for=plan_path_for,
        )


async def _plan_from_corpus(args: argparse.Namespace, session: _Session) -> RunReport:
    bases = _load_corpus(args.from_corpus)
    plan_path_for = _plan_path_for(args.out, session.ledger_dir)
    projects = list(dict.fromkeys(basis.project_id for basis in bases))
    await session.probe(projects[0] if projects else None)
    async with session.env.census_for(session.config) as census:
        report = await run_plan(
            bases,
            store=session.store,
            census=census,
            ledger=session.ledger,
            limits=session.limits,
            projects=projects,
            source=RunSource.CORPUS,
            plan_path_for=plan_path_for,
        )
    return report


async def _apply(args: argparse.Namespace, session: _Session) -> RunReport:
    if args.source is RunSource.SWEEP and not session.config.link_heal.writes:
        raise Refused(
            'apply --sweep: sweep heals are written only while link_heal.writes is on; '
            'no run was started',
        )
    projects = scope_projects(args.projects, session.config, session.home_root)
    await session.probe(
        _first_project(session.ledger.pending_actions(args.source, projects)),
    )
    return await run_apply(
        store=session.store,
        ledger=session.ledger,
        limits=session.limits,
        filer=FoldedEscapeFiler(session.home_root),
        source=args.source,
        projects=projects,
        approved_plan_sha256=args.approved_plan_sha,
    )


async def _undo(args: argparse.Namespace, session: _Session) -> RunReport:
    target = session.ledger.undo_target(session.ledger.resolve_run(args.run))
    await session.probe(_first_project(target.heals))
    return await run_undo(
        target, store=session.store, ledger=session.ledger, limits=session.limits,
    )


def _since(text: str | None, now: datetime) -> datetime | None:
    """--since as an aware datetime before *now*; refused otherwise."""
    if text is None:
        return None
    try:
        since = datetime.fromisoformat(text)
    except ValueError as exc:
        raise Refused(f'--since {text!r} is not an ISO datetime ({exc})') from exc
    if since.tzinfo is None:
        raise Refused(
            f'--since {text!r} has no UTC offset; give one, e.g. 2026-10-11T00:00:00+00:00',
        )
    if since >= now:
        raise Refused(f'--since {since.isoformat()} is not before now ({now.isoformat()})')
    return since


def scope_projects(
    named: Sequence[str] | None, config: FusedMemoryConfig, home_root: str,
) -> list[str]:
    """Each --project once, in order; else link_heal.projects; else the home project."""
    chosen = named or config.link_heal.projects
    return list(dict.fromkeys(chosen or [resolve_project_id(home_root)]))


def _sweep_settings(args: argparse.Namespace, session: _Session) -> SweepSettings:
    """The sweep's settings over the projects :func:`scope_projects` resolves."""
    projects = scope_projects(args.projects, session.config, session.home_root)
    try:
        return SweepSettings.from_config(
            session.config.link_heal, projects=projects, dry_run=args.dry_run,
        )
    except ValueError as exc:
        raise Refused(str(exc)) from exc


async def _sweep(args: argparse.Namespace, session: _Session) -> CommandOutcome:
    now = session.env.now()
    since = _since(args.since, now)
    settings = _sweep_settings(args, session)
    await session.probe(settings.projects[0])
    async with (
        session.env.census_for(session.config) as census,
        session.adjudicator() as adjudicate,
    ):
        report = await run_sweep(
            adjudicate=adjudicate,
            store=session.store,
            census=census,
            ledger=session.ledger,
            limits=session.limits,
            settings=settings,
            filer=FoldedEscapeFiler(session.home_root),
            reports_dir=session.env.reports_dir_for(session.config),
            metrics=SweepMetricsTarget(
                root=session.env.metrics_root, project_id=resolve_project_id(session.home_root),
            ),
            now=now,
            since=since,
        )
    code = max(_counts_exit_code(run.counts) for run in report.view.runs)
    if report.report_unwritten is not None or report.metrics.unwritten is not None:
        code = EXIT_FAILED
    return CommandOutcome(sweep_document(report), code)


def _calibration_input(ratings: Path, items: Path) -> tuple[tuple[CalibrationItem, ...], str]:
    """The rated population, and the sha256 naming the two files it was read from."""
    try:
        population = load_soak_population(ratings, items)
        digest = hashlib.sha256()
        for path in (ratings, items):
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    except OSError as exc:
        raise Refused(f'cannot read the calibration input: {exc}') from exc
    return population, digest.hexdigest()


async def _calibrate(args: argparse.Namespace, session: _Session) -> CommandOutcome:
    population, population_sha256 = _calibration_input(args.ratings, args.items)
    async with session.adjudicator() as adjudicate:
        report = await run_calibration(
            population,
            adjudicate=adjudicate,
            ledger=session.ledger,
            settings=CalibrationSettings.from_config(session.config.link_heal),
            filer=FoldedEscapeFiler(session.home_root),
            reports_dir=session.env.reports_dir_for(session.config),
            population_sha256=population_sha256,
            now=session.env.now(),
        )
    return CommandOutcome(calibration_document(report), EXIT_OK if report.passed else EXIT_FAILED)


_RunCommand = Callable[[argparse.Namespace, _Session], Awaitable[CommandOutcome]]


def _heal_run(command: Callable[[argparse.Namespace, _Session], Awaitable[RunReport]]) -> _RunCommand:
    """*command*, its one run reported the way every heal run is."""
    async def outcome(args: argparse.Namespace, session: _Session) -> CommandOutcome:
        return CommandOutcome.of_run(await command(args, session))
    return outcome


_RUN_COMMANDS: Mapping[str, _RunCommand] = {
    'plan': _heal_run(_plan),
    'apply': _heal_run(_apply),
    'undo': _heal_run(_undo),
    'sweep': _sweep,
    'calibrate': _calibrate,
}


def _invocation_run_id(args: argparse.Namespace, env: LinkHealEnv) -> str:
    """The run id this run's adjudicator calls are written under in the invocations ledger."""
    return f'link-heal-{args.command}-{env.now():%Y%m%dT%H%M%SZ}-{os.getpid()}'


async def _run_command(
    args: argparse.Namespace, config: FusedMemoryConfig, env: LinkHealEnv, ledger_dir: Path,
) -> CommandOutcome:
    server_url = args.server_url or f'http://127.0.0.1:{config.server.port}'
    ledger_dir.mkdir(parents=True, exist_ok=True)
    with RunLock(ledger_dir / LOCK_FILENAME):
        ledger = LinkHealLedger(ledger_dir / LEDGER_FILENAME)
        try:
            async with env.tool_caller_for(server_url) as tool_caller:
                session = _Session(
                    config=config,
                    env=env,
                    store=LinkHealStore(tool_caller),
                    ledger=ledger,
                    ledger_dir=ledger_dir,
                    server_url=server_url,
                    invocation_run_id=_invocation_run_id(args, env),
                )
                return await _RUN_COMMANDS[args.command](args, session)
        finally:
            ledger.close()


async def run(argv: Sequence[str], env: LinkHealEnv) -> int:
    args = build_parser().parse_args(argv)
    config = env.config_loader(args.config)
    ledger_dir = env.ledger_dir_for(config)
    if args.command == 'status':
        return _status(args, config, env, ledger_dir)
    try:
        outcome = await _run_command(args, config, env, ledger_dir)
    except REFUSALS as refusal:
        print(f'link-heal {args.command} refused: {refusal}', file=sys.stderr)
        return EXIT_REFUSED
    print(json.dumps(outcome.document, indent=2, sort_keys=True))
    return outcome.code


def main() -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    load_checkout_env()
    return asyncio.run(run(sys.argv[1:], LinkHealEnv()))


if __name__ == '__main__':
    sys.exit(main())
