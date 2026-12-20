#!/usr/bin/env python3
"""Judge declared claims that finished tasks or later commits may have overtaken.

The contract is plans/fused-recall-relations-and-routes-prd.md C7.

Usage:
    python fused-memory/scripts/overtaken_claims.py [--config PATH] [--server-url URL] COMMAND

    sweep [--project P ...] [--dry-run]
        One run over each --project (default: overtaken_claims.projects, else
        the home project). It judges each due claim (a blocker or fix on a
        finished task; a declared file a later commit on main touched), ledgers
        every judgment in <reconciliation.data_dir>/overtaken_claims.db, writes
        an amendment for an overtaken verdict only when its kind's
        overtaken_claims.writes switch is on and a calibration record matches the
        judge's model and prompt, files its alarms into the home project's
        escalation queue, and replaces <reconciliation.data_dir>/
        overtaken_claims_report.json. --dry-run writes no amendment, and its
        verdicts leave each claim due for the next run. It prints the run id,
        each kind's write standing, the counts and the report path.
    roots
        Print the absolute root of each project a sweep covers, one per line,
        and name on stderr any covered project with no known root. The timer's
        wrapper rebuilds each root's landed-files index before the sweep.

The judge's calls run on the fleet account pool that ``usage_cap`` names,
never on the host login (task 10768); the pool's tokens come from the
checkout's .env.

Exit codes: 0 when the run is complete; 1 when a judgment, read or write
failed, or the report could not be written; 2 when the run was refused before
it began (the sweep lock is held, the server or the census did not answer, the
calibration file is invalid, no pool account resolved).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from shared.cli_invoke import invoke_with_cap_retry
from shared.cost_store import CostStore

from fused_memory.backends.mem0_client import Mem0Backend
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance.adjudicator_pool import (
    NoPoolAccount,
    load_checkout_env,
    maintenance_pool,
)
from fused_memory.maintenance.link_heal_defaults import (
    config_ledger_dir,
    home_project_root,
    load_config,
    utc_now,
)
from fused_memory.maintenance.link_heal_store import (
    CensusFailed,
    LinkHealStore,
    StoreUnreachable,
    ToolCaller,
    server_tool_caller,
)
from fused_memory.maintenance.overtaken_claim_adjudicator import (
    ClaimAdjudicator,
    configured_claim_adjudicator,
)
from fused_memory.maintenance.overtaken_claim_alarms import AlarmFiler
from fused_memory.maintenance.overtaken_claim_calibration import (
    CALIBRATION_PATH,
    CalibrationFileInvalid,
    load_calibration,
)
from fused_memory.maintenance.overtaken_claim_candidates import (
    DeclaringNotesCensus,
    QdrantDeclaringNotesCensus,
)
from fused_memory.maintenance.overtaken_claim_file_history import FileHistory, GitFileHistory
from fused_memory.maintenance.overtaken_claim_ledger import (
    LEDGER_FILENAME,
    OvertakenClaimsLedger,
    SweepLock,
    SweepLockHeld,
)
from fused_memory.maintenance.overtaken_claim_server import ClaimsServer
from fused_memory.maintenance.overtaken_claim_sweep import (
    REPORT_FILENAME,
    SweepReport,
    SweepSettings,
    run_sweep,
)
from fused_memory.models.invocation_ledger import (
    InvocationLedger,
    LedgerRole,
    invocations_ledger_path,
)
from fused_memory.models.scope import build_known_projects_map, resolve_project_id

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

    from fused_memory.maintenance.overtaken_claim_adjudicator import Invoke

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_REFUSED = 2


@contextlib.asynccontextmanager
async def declaring_notes_census(config: FusedMemoryConfig) -> AsyncIterator[DeclaringNotesCensus]:
    """The declaring-notes census over the configured Qdrant, closed on exit."""
    backend = Mem0Backend(config)
    try:
        yield QdrantDeclaringNotesCensus(backend, config.mem0.collection_prefix)
    finally:
        await backend.close()


def config_adjudicator(
    config: FusedMemoryConfig,
    ledger: InvocationLedger,
    gate: UsageGate,
    *,
    invoke: Invoke = invoke_with_cap_retry,
) -> ClaimAdjudicator:
    """The production judge, its CLI calls on the pool *gate* through *invoke*.

    A test passes an *invoke* whose subprocess is replaced, so it drives this
    very seam and sees the account each call ran on.
    """
    return configured_claim_adjudicator(
        config.overtaken_claims, ledger=ledger, usage_gate=gate, invoke=invoke,
    )


def config_report_path(config: FusedMemoryConfig) -> Path:
    return config_ledger_dir(config) / REPORT_FILENAME


def known_project_roots(home_root: Path) -> Mapping[str, str]:
    return build_known_projects_map(str(home_root))


@dataclass(frozen=True)
class OvertakenClaimsEnv:
    """What a command reaches beyond its arguments. The defaults are production's.

    ``home_root_for`` names the server's own project: alarms file into its
    queue, and it is the project swept when none is configured or named.
    """

    config_loader: Callable[[str | None], FusedMemoryConfig] = load_config
    tool_caller_for: Callable[[str], AbstractAsyncContextManager[ToolCaller]] = (
        server_tool_caller
    )
    census_for: Callable[
        [FusedMemoryConfig], AbstractAsyncContextManager[DeclaringNotesCensus]
    ] = declaring_notes_census
    adjudicator_for: Callable[
        [FusedMemoryConfig, InvocationLedger, UsageGate], ClaimAdjudicator
    ] = config_adjudicator
    history: FileHistory = field(default_factory=GitFileHistory)
    ledger_dir_for: Callable[[FusedMemoryConfig], Path] = config_ledger_dir
    report_path_for: Callable[[FusedMemoryConfig], Path] = config_report_path
    home_root_for: Callable[[FusedMemoryConfig], Path] = home_project_root
    project_roots_for: Callable[[Path], Mapping[str, str]] = known_project_roots
    calibration_path: Path = CALIBRATION_PATH
    now: Callable[[], datetime] = utc_now


class Refused(Exception):
    """A command refused before any run started."""


REFUSALS = (Refused, SweepLockHeld, CensusFailed, CalibrationFileInvalid, NoPoolAccount)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='overtaken_claims.py',
        description='Judge declared claims that may have been overtaken (PRD C7).',
    )
    parser.add_argument('--config', help='fused-memory config YAML (default: $CONFIG_PATH)')
    parser.add_argument(
        '--server-url',
        help='fused-memory MCP server URL (default: http://127.0.0.1:<server.port>)',
    )
    commands = parser.add_subparsers(dest='command', required=True)
    sweep = commands.add_parser('sweep', help='judge the due claims and report the run')
    sweep.add_argument(
        '--project', action='append', dest='projects', default=[],
        help='a project to sweep; repeatable (default: overtaken_claims.projects)',
    )
    sweep.add_argument('--dry-run', action='store_true', help='judge and report, write nothing')
    commands.add_parser('roots', help='print the root of each project a sweep covers')
    return parser


def covered_projects(
    named: Sequence[str], config: FusedMemoryConfig, home_root: Path,
) -> list[str]:
    """Each named project, else overtaken_claims.projects, else the home project."""
    chosen = named or config.overtaken_claims.projects or [resolve_project_id(str(home_root))]
    return list(dict.fromkeys(chosen))


def sweep_document(report: SweepReport) -> dict[str, Any]:
    """What the sweep prints: the run's headline, and where its full report is."""
    headline = ('projects', 'dry_run', 'standing', 'counts', 'backlog', 'alarms')
    return {
        'run_id': report.run_id,
        **{name: report.document[name] for name in headline},
        'complete': report.complete,
        'report_path': str(report.report_path),
        'report_unwritten': report.report_unwritten,
    }


def _roots(config: FusedMemoryConfig, env: OvertakenClaimsEnv) -> int:
    home_root = env.home_root_for(config)
    roots = env.project_roots_for(home_root)
    for project in covered_projects([], config, home_root):
        if project in roots:
            print(Path(roots[project]).resolve())
        else:
            print(f'overtaken-claims roots: {project} has no known project root', file=sys.stderr)
    return EXIT_OK


@dataclass(frozen=True)
class _Sweep:
    """One sweep command's settings and what it reaches."""

    config: FusedMemoryConfig
    env: OvertakenClaimsEnv
    settings: SweepSettings
    home_root: Path
    server_url: str
    now: datetime

    @contextlib.asynccontextmanager
    async def adjudicator(self, ledger_dir: Path) -> AsyncIterator[ClaimAdjudicator]:
        """The run's judge on the account pool, each call it makes landing a row in the
        invocations ledger. The pool's gate shuts down before the ledger's store closes."""
        async with CostStore(invocations_ledger_path(ledger_dir)) as cost_store:
            ledger = InvocationLedger(
                cost_store,
                LedgerRole.OVERTAKEN_CLAIM_ADJUDICATOR,
                run_id=f'overtaken-claims-sweep-{self.now:%Y%m%dT%H%M%SZ}-{os.getpid()}',
                project_id=resolve_project_id(str(self.home_root)),
            )
            async with maintenance_pool(self.config.usage_cap, ledger) as gate:
                yield self.env.adjudicator_for(self.config, ledger, gate)

    async def probe(self, tool_caller: ToolCaller) -> None:
        """Refuse unless the server reads the sweep's first project."""
        project_id = self.settings.projects[0]
        try:
            await LinkHealStore(tool_caller).probe(project_id)
        except StoreUnreachable as failure:
            raise Refused(
                f'the fused-memory server at {self.server_url} did not answer a read of '
                f'{project_id} ({failure.error_type}: {failure.detail}); no run was started',
            ) from failure


def _sweep_command(args: argparse.Namespace, config: FusedMemoryConfig, env: OvertakenClaimsEnv) -> _Sweep:
    home_root = env.home_root_for(config)
    roots = env.project_roots_for(home_root)
    projects = covered_projects(args.projects, config, home_root)
    try:
        settings = SweepSettings.from_config(
            config.overtaken_claims,
            projects=projects,
            dry_run=args.dry_run,
            project_roots={project: Path(roots[project]) for project in projects if project in roots},
        )
    except ValueError as exc:
        raise Refused(str(exc)) from exc
    return _Sweep(
        config=config,
        env=env,
        settings=settings,
        home_root=home_root,
        server_url=args.server_url or f'http://127.0.0.1:{config.server.port}',
        now=env.now(),
    )


async def _sweep(args: argparse.Namespace, config: FusedMemoryConfig, env: OvertakenClaimsEnv) -> int:
    records = load_calibration(env.calibration_path)
    command = _sweep_command(args, config, env)
    ledger_dir = env.ledger_dir_for(config)
    ledger_dir.mkdir(parents=True, exist_ok=True)
    with SweepLock(ledger_dir):
        ledger = OvertakenClaimsLedger(ledger_dir / LEDGER_FILENAME)
        try:
            async with env.tool_caller_for(command.server_url) as tool_caller:
                await command.probe(tool_caller)
                async with (
                    env.census_for(config) as census,
                    command.adjudicator(ledger_dir) as adjudicate,
                ):
                    report = await run_sweep(
                        adjudicate=adjudicate,
                        server=ClaimsServer(tool_caller),
                        census=census,
                        history=env.history,
                        ledger=ledger,
                        calibration_records=records,
                        settings=command.settings,
                        filer=AlarmFiler(str(command.home_root)),
                        report_path=env.report_path_for(config),
                        clock=env.now,
                    )
        finally:
            ledger.close()
    print(json.dumps(sweep_document(report), indent=2, sort_keys=True))
    return EXIT_OK if report.complete and report.report_unwritten is None else EXIT_FAILED


async def run(argv: Sequence[str], env: OvertakenClaimsEnv) -> int:
    args = build_parser().parse_args(argv)
    config = env.config_loader(args.config)
    if args.command == 'roots':
        return _roots(config, env)
    try:
        return await _sweep(args, config, env)
    except REFUSALS as refusal:
        print(f'overtaken-claims {args.command} refused: {refusal}', file=sys.stderr)
        return EXIT_REFUSED


def main() -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    load_checkout_env()
    return asyncio.run(run(sys.argv[1:], OvertakenClaimsEnv()))


if __name__ == '__main__':
    sys.exit(main())
