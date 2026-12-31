#!/usr/bin/env python3
"""The write-triage blind preview audit command (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

A thin shell over ``fused_memory/maintenance/triage_audit.py``. Four commands,
each printing JSON and exiting 0 on success, non-zero on a refusal:

* ``preflight``: asks each configured reader each frozen question about one
  SYNTHETIC pair (never store content), renders one synthetic document through
  the deployed δ2 renderer and checks its witness, and opens ``link_heal.db``
  read-only. Each reader call is charged to the audit's daily call cap
  (PRD §4); a reader check the spent cap refuses is not asked and fails as
  ``budget_exhausted``. Exits 0 only when every check passes; a reader whose
  checks all pass has its latched route cleared. It records no reader proof:
  only a run does.
* ``run``: one bounded audit run under the audit run lock
  (``<data_dir>/write_triage_audit.lock``) and the configured wall deadline.
  In a BASELINE epoch, whose separations are not audited, it asks each reader
  the same three synthetic questions and records a proof of each reader that
  answers all of them (``maintenance/triage_reader_proof.py``).
  With the shipped config (``triage_audit.enabled`` false) it records a
  DISABLED heartbeat and calls nothing. The READS maintenance service
  (``maintenance_stores``) opens on the first separation a run renders, so a
  DISABLED or BASELINE run never opens it. When it will not open, the run's
  heartbeat is FAILED.
* ``status``: read-only. The last heartbeats (an unfinished one is reported
  as such), reader route health, calls used today, the live epoch's due and
  overdue receipts and shed gaps, and ``reader_proofs``: when each reader was
  last proven in that epoch, ``null`` for never. Opens no model route.
* ``snapshot``: the live epoch's text-free ``AuditSnapshot`` for ζ, taken
  through the same survey a run starts with, under the same wall deadline. It
  exits 0 whenever it prints a snapshot, a refused one included (read its
  ``decisive`` and ``refusals``); only a missing live epoch (a BASELINE one's
  separations are not audited, so it counts as missing), an unreadable
  epoch or a survey that outlives the deadline (``{"refusal": "deadline"}``)
  exits non-zero.

Read-only against ``link_heal.db``, the rollout store and Mem0: nothing here
runs a sweep, a heal or a calibration. Scheduling is η's.

Usage
-----
  uv run python fused-memory/scripts/triage_audit.py preflight [--config PATH]
  uv run python fused-memory/scripts/triage_audit.py run [--config PATH]
  uv run python fused-memory/scripts/triage_audit.py status [--config PATH]
  uv run python fused-memory/scripts/triage_audit.py snapshot [--config PATH]

``--config`` defaults to ``$CONFIG_PATH``, as the server reads it.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import sqlite3
import sys
from collections.abc import AsyncIterator, Callable, Mapping, Set
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from fused_memory.config.checkout_anchor import resolve_data_dir
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance._utils import ServiceOpen, maintenance_stores, override_config_path
from fused_memory.maintenance.link_heal_ledger import (
    LEDGER_FILENAME,
    LedgerOutdated,
    RunLock,
    RunLockHeld,
    open_read_only,
)
from fused_memory.maintenance.triage_audit import (
    AUDITED_PHASES,
    AuditDeps,
    AuditExpectations,
    SiblingSource,
    run_audit,
    survey_epoch,
)
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    QueueSummary,
    RunOutcome,
    ledger_path,
)
from fused_memory.maintenance.triage_audit_render import (
    RendererCommand,
    Rendering,
    RenderRefused,
)
from fused_memory.maintenance.triage_audit_setup import (
    GroupedSiblings,
    deployed_renderer,
    expectations,
)
from fused_memory.maintenance.triage_reader_proof import synthetic_item, synthetic_rendering
from fused_memory.maintenance.triage_readers import (
    Question,
    ReaderCall,
    ReaderId,
    ReaderRoute,
    RouteRefused,
    ask_reader,
    build_routes,
    reader_call,
)
from fused_memory.server.grouped_read import DEFAULT_AMENDMENT_TEXT_CHARS
from fused_memory.services.triage_evidence import TRIAL_PHASES, EpochState, Phase
from fused_memory.services.triage_store import TriageStore, TriageStoreUnavailable

LOCK_FILENAME = 'write_triage_audit.lock'
#: Heartbeats ``status`` shows.
STATUS_RUNS = 5

EXIT_OK = 0
EXIT_REFUSED = 1
EXIT_LOCKED = 3


def load_config(config_path: str | None) -> FusedMemoryConfig:
    """The config as its file reads now; ``$CONFIG_PATH`` when *config_path* is None."""
    with override_config_path(config_path):
        return FusedMemoryConfig()


@dataclass(frozen=True)
class CommandDeps:
    """What a command reads and asks through; see :func:`open_deps`."""

    config: FusedMemoryConfig
    data_dir: Path
    store: TriageStore
    audit_ledger: AuditLedger
    routes: Mapping[ReaderId, ReaderRoute]
    route_refusal: RouteRefused | None
    calls: Mapping[ReaderId, ReaderCall]
    renderer: RendererCommand
    expected: AuditExpectations
    clock: Callable[[], datetime]
    open_service: Callable[[], contextlib.AbstractAsyncContextManager[Any]]

    @property
    def link_heal_path(self) -> Path:
        return self.data_dir / LEDGER_FILENAME

    def audit_deps(self, siblings: SiblingSource) -> AuditDeps:
        return AuditDeps(
            store=self.store,
            link_heal_path=self.link_heal_path,
            audit_ledger=self.audit_ledger,
            routes=self.routes,
            calls=self.calls,
            siblings=siblings,
            renderer=self.renderer,
            config=self.config.triage_audit,
            expected=self.expected,
            clock=self.clock,
        )


def _now() -> datetime:
    return datetime.now(UTC)


@contextlib.asynccontextmanager
async def open_deps(
    config_path: str | None,
    *,
    stores_factory: Callable[..., contextlib.AbstractAsyncContextManager[Any]] = maintenance_stores,
    call_factory: Callable[[ReaderRoute], ReaderCall] = reader_call,
    environ: Mapping[str, str] | None = None,
    renderer: RendererCommand | None = None,
    clock: Callable[[], datetime] = _now,
) -> AsyncIterator[CommandDeps]:
    """Load the config and open the rollout store and the audit ledger; the READS service opens on demand.

    A route that may not be used is held as ``route_refusal`` with no route at
    all, so ``status`` still works; ``preflight`` reports it.
    """
    config = load_config(config_path)
    data_dir = resolve_data_dir(config)
    try:
        routes = build_routes(config.triage_audit, config.plan_route, os.environ if environ is None else environ)
        refusal = None
    except RouteRefused as refused:
        routes, refusal = {}, refused
    store = TriageStore.in_data_dir(
        data_dir, replay_window=timedelta(seconds=config.write_journal.add_memory_replay_window_seconds),
    )
    await store.open()
    try:
        ledger = AuditLedger(ledger_path(data_dir), config=config.triage_audit)
        try:
            @contextlib.asynccontextmanager
            async def open_service() -> AsyncIterator[Any]:
                async with stores_factory(config=config, open_as=ServiceOpen.READS) as stores:
                    yield stores.service

            yield CommandDeps(
                config=config,
                data_dir=data_dir,
                store=store,
                audit_ledger=ledger,
                routes=routes,
                route_refusal=refusal,
                calls={reader: call_factory(route) for reader, route in routes.items()},
                renderer=renderer or deployed_renderer(config),
                expected=expectations(config),
                clock=clock,
                open_service=open_service,
            )
        finally:
            ledger.close()
    finally:
        await store.close()


# ---------------------------------------------------------------------------
# Commands.
# ---------------------------------------------------------------------------


def _check(name: str, passed: bool, detail: str = '') -> dict[str, Any]:
    return {'check': name, 'passed': passed, 'detail': detail}


def _ledger_check(path: Path) -> dict[str, Any]:
    if not path.exists():
        return _check('link_heal_ledger', False, f'{path} does not exist')
    try:
        conn = open_read_only(path)
    except LedgerOutdated as outdated:
        return _check('link_heal_ledger', False, str(outdated))
    except sqlite3.Error as exc:
        return _check('link_heal_ledger', False, f'{type(exc).__name__}: {exc}')
    conn.close()
    return _check('link_heal_ledger', True)


async def preflight(deps: CommandDeps) -> tuple[int, dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    if deps.route_refusal is not None:
        checks.append(_check('routes', False, str(deps.route_refusal)))
    else:
        unrouted = [reader.value for reader in ReaderId if reader not in deps.routes]
        checks.append(_check('routes', not unrouted, f'unconfigured: {", ".join(unrouted)}' if unrouted else ''))

    rendering: Rendering | None = None
    try:
        rendering = await synthetic_rendering(deps.renderer, text_cap=DEFAULT_AMENDMENT_TEXT_CHARS)
        checks.append(_check('renderer', True))
    except RenderRefused as refused:
        checks.append(_check('renderer', False, refused.reason.value))

    passed_readers: list[ReaderId] = []
    for reader, route in deps.routes.items():
        reader_ok = True
        for question in Question:
            if question is Question.RENDERED and rendering is None:
                checks.append(_check(f'{reader.value}:{question.value}', False, 'no synthetic rendering'))
                reader_ok = False
                continue
            if not await asyncio.to_thread(deps.audit_ledger.charge_call, reader, at=deps.clock()):
                checks.append(_check(f'{reader.value}:{question.value}', False, RunOutcome.BUDGET_EXHAUSTED.value))
                reader_ok = False
                continue
            outcome = await ask_reader(
                route, question, synthetic_item(question, rendering), call=deps.calls[reader],
            )
            ok = outcome.fault is None
            reader_ok &= ok
            checks.append(_check(
                f'{reader.value}:{question.value}', ok,
                outcome.fault.value if outcome.fault is not None else f'model {outcome.resolved_model}',
            ))
        if reader_ok:
            passed_readers.append(reader)

    checks.append(await asyncio.to_thread(_ledger_check, deps.link_heal_path))
    for reader in passed_readers:
        await asyncio.to_thread(deps.audit_ledger.clear_latch, reader)
    passed = all(check['passed'] for check in checks)
    return (EXIT_OK if passed else EXIT_REFUSED), {'passed': passed, 'checks': checks}


@dataclass
class _SiblingsOnDemand:
    """The READS service's grouped reads; the first one opens the service onto *opened*, whose owner closes it."""

    open_service: Callable[[], contextlib.AbstractAsyncContextManager[Any]]
    opened: contextlib.AsyncExitStack
    _grouped: GroupedSiblings | None = field(default=None, init=False)

    async def grouped_block(self, project_id: str, earlier_id: str) -> Mapping[str, Any] | None:
        if self._grouped is None:
            self._grouped = GroupedSiblings(await self.opened.enter_async_context(self.open_service()))
        return await self._grouped.grouped_block(project_id, earlier_id)


@contextlib.asynccontextmanager
async def _siblings_on_demand(deps: CommandDeps) -> AsyncIterator[SiblingSource]:
    """The siblings one command reads. A command that reads none never opens the READS service or what it needs."""
    async with contextlib.AsyncExitStack() as opened:
        yield _SiblingsOnDemand(deps.open_service, opened)


async def run(deps: CommandDeps) -> tuple[int, dict[str, Any]]:
    lock_path = deps.data_dir / LOCK_FILENAME
    try:
        with RunLock(lock_path):
            async with _siblings_on_demand(deps) as siblings:
                now = deps.clock()
                deadline = now + timedelta(seconds=deps.config.triage_audit.run_deadline_seconds)
                report = await run_audit(deps.audit_deps(siblings), now=now, deadline=deadline)
    except RunLockHeld as held:
        return EXIT_LOCKED, {'outcome': 'locked', 'holder': str(held)}
    record = report.as_record()
    if deps.route_refusal is not None:
        record['route_refusal'] = str(deps.route_refusal)
    refused = report.outcome in (RunOutcome.REFUSED, RunOutcome.FAILED)
    return (EXIT_REFUSED if refused else EXIT_OK), record


async def _epoch_in(deps: CommandDeps, phases: Set[Phase]) -> EpochState | None:
    """The current epoch, when it stands in one of *phases*."""
    epoch = await deps.store.current_epoch()
    return epoch if epoch is not None and epoch.phase in phases else None


def _status_record(deps: CommandDeps, epoch: EpochState | None, now: datetime) -> dict[str, Any]:
    ledger = deps.audit_ledger
    runs = [
        {
            'run_id': record.run_id,
            'started_at': record.started_at.isoformat(),
            'finished_at': None if record.finished_at is None else record.finished_at.isoformat(),
            'outcome': None if record.outcome is None else record.outcome.value,
            'counts': dict(record.counts),
            'unfinished': record.finished_at is None,
        }
        for record in ledger.last_runs(limit=STATUS_RUNS)
    ]
    queue = QueueSummary.empty() if epoch is None else ledger.queue_summary(epoch.epoch_id, at=now)
    proofs = {} if epoch is None else ledger.reader_proofs(epoch.epoch_id)
    return {
        'epoch_id': None if epoch is None else epoch.epoch_id,
        'enabled': deps.config.triage_audit.enabled,
        'runs': runs,
        'routes': {reader.value: ledger.route_health(reader, at=now).state.value for reader in ReaderId},
        'reader_proofs': {
            reader.value: proofs[reader].isoformat() if reader in proofs else None for reader in ReaderId
        },
        'calls_used_today': deps.config.triage_audit.daily_call_cap - ledger.calls_left(now),
        'queue': queue.as_record(),
    }


async def status(deps: CommandDeps) -> tuple[int, dict[str, Any]]:
    try:
        epoch = await _epoch_in(deps, TRIAL_PHASES)
    except TriageStoreUnavailable as unavailable:
        return EXIT_REFUSED, {'refusal': 'store_unavailable', 'detail': str(unavailable)}
    return EXIT_OK, await asyncio.to_thread(_status_record, deps, epoch, deps.clock())


async def snapshot(deps: CommandDeps) -> tuple[int, dict[str, Any] | str]:
    try:
        epoch = await _epoch_in(deps, AUDITED_PHASES)
    except TriageStoreUnavailable as unavailable:
        return EXIT_REFUSED, {'refusal': 'store_unavailable', 'detail': str(unavailable)}
    if epoch is None:
        return EXIT_REFUSED, {'refusal': 'no_live_epoch'}
    # A run's wall bound covers its survey, so the same survey taken alone gets the same bound.
    deadline_seconds = deps.config.triage_audit.run_deadline_seconds
    bound = asyncio.timeout(deadline_seconds)
    try:
        async with bound, _siblings_on_demand(deps) as siblings:
            surveyed = await survey_epoch(deps.audit_deps(siblings), epoch, now=deps.clock())
    except TimeoutError:
        if not bound.expired():
            raise
        return EXIT_REFUSED, {'refusal': 'deadline', 'deadline_seconds': deadline_seconds}
    return EXIT_OK, surveyed.snapshot.to_json()


COMMANDS = {'preflight': preflight, 'run': run, 'status': status, 'snapshot': snapshot}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='The write-triage blind preview audit command.')
    sub = parser.add_subparsers(dest='command', required=True)
    for name in COMMANDS:
        command = sub.add_parser(name)
        command.add_argument('--config', default=None, help='fused-memory config path (default $CONFIG_PATH)')
    return parser


async def _main(args: argparse.Namespace, deps_factory: Callable[..., Any]) -> int:
    try:
        async with deps_factory(args.config) as deps:
            code, output = await COMMANDS[args.command](deps)
    except ValidationError as invalid:
        code, output = EXIT_REFUSED, {'passed': False, 'checks': [_check('config', False, str(invalid))]}
    print(output if isinstance(output, str) else json.dumps(output, indent=2, default=str))
    return code


def main(argv: list[str] | None = None, *, deps_factory: Callable[..., Any] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return asyncio.run(_main(args, deps_factory or open_deps))


if __name__ == '__main__':
    sys.exit(main())
