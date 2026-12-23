#!/usr/bin/env python3
"""The write-triage rollout operator command (PRD plans/write-triage-shadow-prd.md §§5–6, leaf η).

A thin shell over the durable stores, usable with the server and its worker
down. Each command prints JSON and exits 0 on success, 1 on a refusal that
wrote nothing, and 3 when a store could not be read:

* ``status``: ``maintenance/triage_rollout_status.py::read_status``, the
  reading the server and the watchdog share.
* ``report <report_id>``: a frozen report's metrics.
* ``stop --epoch E [--reason operator]``: latches the independent stop flag,
  stops the epoch by β's CAS and enqueues one alert. The flag latches even when
  the evidence store cannot be read.
* ``rearm --expected-epoch E --release R --policy-digest D``: arms a fresh
  BASELINE epoch from a release never consumed, only when E is the latest epoch
  and STOPPED, and writes its freeze. It never reopens E.
* ``remediation <report_id> [--limit N]``: the restricted op ids a stop kept.
* ``watch [--renderer UNIT=VERSION|absent|unrefreshed|malformed ...]``: the
  watchdog's pass. It judges each unit's raw renderer witness against
  ``triage_audit.renderer_version`` and records the verdicts, records a
  release's first sighting, raises one alert per
  incident of each alert-class finding and attempts delivery once. A control
  store it cannot read holds the outbox itself, so that loss is filed directly,
  with the store's reason
  (``server/triage_alerts.py::emit_triage_control_store_escalation``), and a
  watch that reads that store again resolves the record. It never
  transitions an epoch or touches an override.

No note text is printed. Operations: ``OPERATIONS.md`` §"Write-triage rollout
controller (PRD write-triage-shadow η)".

Usage
-----
  uv run python fused-memory/scripts/triage_rollout.py status [--config PATH]
  uv run python fused-memory/scripts/triage_rollout.py stop --epoch E [--config PATH]

``--config`` defaults to ``$CONFIG_PATH``, as the server reads it.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import functools
import hashlib
import json
import re
import sys
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from fused_memory.config.checkout_anchor import resolve_data_dir
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance._utils import override_config_path
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    AuditLedgerUnavailable,
    ledger_path,
)
from fused_memory.maintenance.triage_rollout_status import (
    RENDERER_REQUIRED,
    RENDERER_UNITS,
    STATUS_VERSION,
    STORE_AUDIT,
    STORE_CONTROL,
    STORE_EVIDENCE,
    UNVERSIONED_WITNESSES,
    RendererVerdict,
    RolloutStatus,
    Severity,
    StoreFault,
    WatchFinding,
    audit_due,
    read_status,
    renderer_verdict_of,
    watch_findings,
)
from fused_memory.server.triage_alerts import (
    FILING_TIMEOUT_SECONDS,
    AlertFacts,
    Emit,
    deliver_due_alerts,
    emit_triage_control_store_escalation,
    escalation_emitter,
    fault_alert_key,
    incident_standing,
    resolve_triage_control_store_escalation,
    stop_alert_key,
    watch_alert_key,
    watch_alert_prefix,
    watch_incident_prefix,
)
from fused_memory.server.triage_candidate import CANDIDATE_POLICY_DIGEST
from fused_memory.server.triage_freeze import current_freeze, epoch_scope
from fused_memory.services.triage_control_store import (
    MAX_PAGE,
    TriageControlStore,
    TriageControlUnavailable,
)
from fused_memory.services.triage_controls import (
    AlertKind,
    AlertRecord,
    ControlFault,
    Pulse,
    StopFlag,
    StopReason,
    require_text_free,
)
from fused_memory.services.triage_evidence import (
    ArmRequest,
    EpochState,
    FrozenReport,
    TransitionCause,
    TransitionRefusal,
)
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

EXIT_OK = 0
EXIT_REFUSED = 1
EXIT_UNREADABLE = 3

#: The reasons an operator may give: the gates and a latched fault stop through the controller.
OPERATOR_REASONS = (StopReason.OPERATOR,)
REMEDIATION_PAGE = 64

_UNAVAILABLE = (TriageStoreUnavailable, TriageControlUnavailable, AuditLedgerUnavailable)
_STORE_OF = {
    TriageStoreUnavailable: STORE_EVIDENCE,
    TriageControlUnavailable: STORE_CONTROL,
    AuditLedgerUnavailable: STORE_AUDIT,
}


def load_config(config_path: str | None) -> FusedMemoryConfig:
    """The config as its file reads now; ``$CONFIG_PATH`` when *config_path* is None."""
    with override_config_path(config_path):
        return FusedMemoryConfig()


@dataclass(frozen=True)
class _ConfigView:
    """What the triage settings resolvers read of a memory service: its ``config``, nothing else.

    So the freeze a rearm writes is the one the server computes from its own
    ``MemoryService`` over the same config file.
    """

    config: FusedMemoryConfig


@dataclass(frozen=True)
class CommandDeps:
    """What a command reads and writes; see :func:`open_deps`. A store in *unopened* answers unavailable, for its reason."""

    config: FusedMemoryConfig
    data_dir: Path
    store: TriageStore
    control: TriageControlStore
    audit_ledger: AuditLedger | None
    unopened: Mapping[str, StoreFault]
    emit: Emit
    #: Files the loss of the control store, off the outbox that store holds; the escalation id or None.
    emit_control_store_lost: Callable[[UnavailableReason], str | None]
    #: Resolves that filing once the control store answers again; the resolved escalation ids.
    resolve_control_store_lost: Callable[[], list[str]]
    clock: Callable[[], datetime]

    async def status(self, now: datetime) -> RolloutStatus:
        status = await read_status(
            self.store, self.control, self.audit_ledger, self.config.triage_rollout,
            self.config.triage_audit, now,
        )
        if not self.unopened:
            return status
        # A store that never opened makes every read raise CLOSED; the open's own reason is the real cause.
        return dataclasses.replace(status, unavailable={**status.unavailable, **self.unopened})


def _now() -> datetime:
    return datetime.now(UTC)


@contextlib.asynccontextmanager
async def open_deps(
    config_path: str | None,
    *,
    clock: Callable[[], datetime] = _now,
    emit: Emit | None = None,
) -> AsyncIterator[CommandDeps]:
    """Load the config and open the evidence store, the control store and the audit ledger.

    A store that will not open stays closed and is named in ``unopened`` with its reason, so
    ``status`` and ``watch`` still report it and ``stop`` still latches what it can.
    """
    config = load_config(config_path)
    data_dir = resolve_data_dir(config)
    rollout = config.triage_rollout
    store = TriageStore.in_data_dir(
        data_dir, replay_window=timedelta(seconds=config.write_journal.add_memory_replay_window_seconds),
        op_deadline_s=rollout.store_deadline_seconds,
    )
    control = TriageControlStore.in_data_dir(data_dir, op_deadline_s=rollout.store_deadline_seconds)
    unopened: dict[str, StoreFault] = {}
    ledger: AuditLedger | None = None
    try:
        for name, opened in ((STORE_EVIDENCE, store), (STORE_CONTROL, control)):
            try:
                await opened.open()
            except (TriageStoreUnavailable, TriageControlUnavailable) as exc:
                unopened[name] = exc.reason
        try:
            ledger = await asyncio.to_thread(AuditLedger, ledger_path(data_dir), config=config.triage_audit)
        except AuditLedgerUnavailable as exc:
            unopened[STORE_AUDIT] = exc.reason
        yield CommandDeps(
            config=config, data_dir=data_dir, store=store, control=control, audit_ledger=ledger,
            unopened=unopened, emit=emit or escalation_emitter(rollout.operator_project_root),
            emit_control_store_lost=functools.partial(
                emit_triage_control_store_escalation, rollout.operator_project_root, data_dir=data_dir,
            ),
            resolve_control_store_lost=functools.partial(
                resolve_triage_control_store_escalation, rollout.operator_project_root,
            ),
            clock=clock,
        )
    finally:
        if ledger is not None:
            await asyncio.to_thread(ledger.close)
        await control.close()
        await store.close()


def _unreadable(exc: Exception) -> dict[str, Any]:
    reason = getattr(exc, 'reason', None)
    return {
        'refusal': 'store_unavailable',
        'store': _STORE_OF[type(exc)],
        'reason': getattr(reason, 'value', None),
    }


# ---------------------------------------------------------------------------
# Commands.
# ---------------------------------------------------------------------------


async def status(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    reading = await deps.status(deps.clock())
    return (EXIT_UNREADABLE if reading.unavailable else EXIT_OK), reading.as_record()


async def report(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    frozen = await deps.store.report(args.report_id)
    if frozen is None:
        return EXIT_REFUSED, {'refusal': 'unknown_report', 'report_id': args.report_id}
    return EXIT_OK, {
        'report_id': frozen.report_id,
        'metrics': dict(frozen.metrics),
        'remediation_count': await deps.control.remediation_count(args.report_id),
    }


def operator_report_id(epoch_id: str, at: datetime) -> str:
    """The id an operator stop of *epoch_id* at *at* freezes its report under."""
    digest = hashlib.sha256(f'{epoch_id}\x00{at.isoformat()}'.encode()).hexdigest()[:24]
    return f'{TransitionCause.OPERATOR_STOP.value}-{digest}'


async def _latest_epoch(store: TriageStore) -> tuple[EpochState | None, bool]:
    """The latest epoch and whether the evidence store answered."""
    try:
        return await store.current_epoch(), True
    except TriageStoreUnavailable:
        return None, False


async def stop(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    """Latch the flag, stop the epoch, enqueue one alert; each store that answers does its part.

    The control store is written first, so the stop stands even when the
    evidence store then fails, as the controller's own stops do.
    """
    now = deps.clock()
    epoch_id = args.epoch
    epoch, evidence = await _latest_epoch(deps.store)
    if evidence and (epoch is None or epoch.epoch_id != epoch_id):
        return EXIT_REFUSED, {
            'refusal': TransitionRefusal.STALE_EPOCH.value, 'epoch_id': epoch_id,
            'latest_epoch_id': None if epoch is None else epoch.epoch_id,
        }
    report_id = operator_report_id(epoch_id, now)
    observed = {} if epoch is None else {'from_version': epoch.version}
    record: dict[str, Any] = {'epoch_id': epoch_id, 'latched': False, 'already_latched': False, 'epoch_stopped': False}
    unavailable: list[str] = [] if evidence else [STORE_EVIDENCE]
    standing: StopFlag | None = None
    try:
        latch = await deps.control.latch_stop(StopFlag(
            epoch_id=epoch_id, cause=TransitionCause.OPERATOR_STOP, reason=args.reason, at=now,
            report_id=report_id,
        ))
        record['latched'], record['already_latched'], standing = latch.latched, not latch.latched, latch.flag
    except TriageControlUnavailable:
        unavailable.append(STORE_CONTROL)
    refusal: TransitionRefusal | None = None
    if evidence:
        change = await deps.store.stop(
            epoch_id, cause=TransitionCause.OPERATOR_STOP, at=now,
            report=FrozenReport(report_id, observed),
        )
        record['epoch_stopped'], refusal = change.applied, change.refusal
    acted = record['latched'] or record['epoch_stopped']
    record['report_id'] = report_id if acted else None if standing is None else standing.report_id
    if acted and STORE_CONTROL not in unavailable:
        await deps.control.enqueue_alert(
            stop_alert_key(epoch_id, report_id), AlertKind.STOP, epoch_id, report_id, at=now,
            facts=AlertFacts(reason=TransitionCause.OPERATOR_STOP.value, observed=observed).as_record(),
        )
    if unavailable:
        return EXIT_UNREADABLE, {**record, 'refusal': 'store_unavailable', 'unavailable': unavailable}
    if not acted:
        return EXIT_REFUSED, {**record, 'refusal': None if refusal is None else refusal.value}
    return EXIT_OK, record


async def rearm(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    """Arm a fresh BASELINE by β's CAS on *expected_epoch*, then freeze it and clear the stop it supersedes.

    A crash after the arm and before the freeze leaves a live epoch with no
    freeze, which the controller stops as UNTRUSTED_EPOCH: the gap fails safe.
    """
    if args.policy_digest != CANDIDATE_POLICY_DIGEST:
        return EXIT_REFUSED, {'refusal': 'policy_digest_mismatch', 'expected': CANDIDATE_POLICY_DIGEST}
    scope = epoch_scope(deps.config)
    if not scope:
        return EXIT_REFUSED, {'refusal': 'empty_scope'}
    now = deps.clock()
    standing = await deps.control.stop_flag()
    change = await deps.store.arm_epoch(ArmRequest(
        release_id=args.release, policy_digest=args.policy_digest,
        expected_prior_epoch=args.expected_epoch, at=now,
    ))
    if change.refusal is not None or change.state is None:
        return EXIT_REFUSED, {
            'refusal': None if change.refusal is None else change.refusal.value,
            'latest_epoch_id': None if change.state is None else change.state.epoch_id,
        }
    fresh = change.state
    freeze = current_freeze(deps.config, _ConfigView(deps.config), project_scope=scope)
    conflict = await deps.control.write_freeze(fresh.epoch_id, freeze, at=now)
    # CAS on the flag as read: a stop latched since (for the fresh epoch) is never cleared here.
    cleared = standing is not None and await deps.control.clear_stop(standing.epoch_id, at=now) is None
    record = {
        'epoch_id': fresh.epoch_id, 'phase': fresh.phase.value, 'version': fresh.version,
        'release_id': fresh.release_id, 'policy_digest': fresh.policy_digest,
        'expected_prior_epoch': args.expected_epoch, 'project_scope': sorted(scope), 'stop_cleared': cleared,
    }
    if conflict is not None:
        return EXIT_REFUSED, {**record, 'refusal': conflict.value}
    return EXIT_OK, record


async def remediation(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    count = await deps.control.remediation_count(args.report_id)
    if count == 0 and await deps.store.report(args.report_id) is None:
        return EXIT_REFUSED, {'refusal': 'unknown_report', 'report_id': args.report_id}
    ids = await deps.control.remediation(args.report_id, limit=args.limit) if count else ()
    return EXIT_OK, {'report_id': args.report_id, 'count': count, 'op_ids': list(ids), 'truncated': count > len(ids)}


# -- watch ---------------------------------------------------------------------


def _incident_key(prefix: str, existing: tuple[AlertRecord, ...]) -> str:
    """The open incident's key under *prefix*, or the next generation's: a recurrence is a new incident."""
    mine = [alert for alert in existing if watch_incident_prefix(alert.dedup_key) == prefix]
    standing = next((alert for alert in mine if alert.resolved_at is None), None)
    return standing.dedup_key if standing is not None else watch_alert_key(prefix, len(mine))


@dataclass
class _Raised:
    enqueued: int = 0
    resolved: int = 0
    prefixes: frozenset[str] = frozenset()


async def _raise_alerts(control: TriageControlStore, reading: RolloutStatus, now: datetime) -> _Raised:
    """Enqueue one alert per incident of each alert-class finding, and resolve the incidents that ended.

    A latched fault shares the controller's key (``fault_alert_key``), so it is
    alerted once whoever saw it first. Nothing is resolved while a store cannot
    answer: an unreadable store cannot show an incident has ended.
    """
    epoch = reading.epoch
    epoch_id = None if epoch is None else epoch.epoch_id
    anchor = epoch_id or reading.config.release_id or 'none'
    existing = await control.alerts(limit=MAX_PAGE)
    raised = _Raised()
    prefixes: set[str] = set()
    for finding in watch_findings(reading):
        if finding.severity is not Severity.ALERT:
            continue
        if finding.finding is WatchFinding.FAULTED and epoch_id is not None and finding.subject:
            fault = ControlFault(finding.subject)
            key, kind, facts = fault_alert_key(epoch_id, fault), AlertKind.FAULT, AlertFacts(reason=fault.value)
        else:
            prefix = watch_alert_prefix(anchor, finding.finding.value, finding.subject)
            prefixes.add(prefix)
            key, kind, facts = _incident_key(prefix, existing), AlertKind.WATCH, AlertFacts(reason=finding.finding.value)
        if await control.enqueue_alert(key, kind, epoch_id, None, at=now, facts=facts.as_record()):
            raised.enqueued += 1
    raised.prefixes = frozenset(prefixes)
    if reading.unavailable:
        return raised
    for alert in existing:
        if alert.kind is AlertKind.WATCH and alert.resolved_at is None and watch_incident_prefix(alert.dedup_key) not in prefixes:
            await control.resolve_alert(alert.dedup_key, at=now)
            raised.resolved += 1
    return raised


async def _note_release(deps: CommandDeps, now: datetime) -> None:
    """Record the first sighting of a configured release no epoch carries: the commissioning clock's start."""
    release = deps.config.triage_rollout.release_id
    if release is None:
        return
    epoch, evidence = await _latest_epoch(deps.store)
    if evidence and (epoch is None or epoch.release_id != release):
        await deps.control.note_release(release, at=now)


async def _escalate_control_store_lost(deps: CommandDeps, reason: UnavailableReason) -> str | None:
    """File the control store's loss directly: the outbox that would carry its alert is in that store.

    Its fixed anchor folds every later watch over the same damage into the open
    record, as a failed controller open does.
    """
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(deps.emit_control_store_lost, reason), FILING_TIMEOUT_SECONDS,
        )
    except Exception as exc:  # the next watch files again
        print(f'triage_rollout: control store escalation not filed ({type(exc).__name__})', file=sys.stderr)
        return None


async def _resolve_control_store_lost(deps: CommandDeps) -> list[str]:
    """Resolve the control store's open loss record: this watch read that store."""
    try:
        return await asyncio.wait_for(asyncio.to_thread(deps.resolve_control_store_lost), FILING_TIMEOUT_SECONDS)
    except Exception as exc:  # the next watch resolves it
        print(f'triage_rollout: control store escalation not resolved ({type(exc).__name__})', file=sys.stderr)
        return []


async def watch(deps: CommandDeps, args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    now = deps.clock()
    # A control store that cannot answer is reported by the status below, never raised.
    with contextlib.suppress(TriageControlUnavailable):
        await _note_release(deps, now)
    required = deps.config.triage_audit.renderer_version
    if args.renderer:
        units = {unit: renderer_verdict_of(witness, required) for unit, witness in args.renderer}
        with contextlib.suppress(TriageControlUnavailable):
            await deps.control.beat(
                Pulse.RENDERERS, at=now, detail={RENDERER_UNITS: units, RENDERER_REQUIRED: required},
            )
    reading = await deps.status(now)
    raised = _Raised()
    with contextlib.suppress(TriageControlUnavailable):
        raised = await _raise_alerts(deps.control, reading, now)
    stop_flag = reading.stop
    # A reading a store could not answer cannot show a watch incident ended, as _raise_alerts holds.
    prefixes = None if reading.unavailable else raised.prefixes

    def standing(alert: AlertRecord) -> bool:
        return incident_standing(alert, stop=stop_flag, watch_prefixes=prefixes)

    delivery = await deliver_due_alerts(deps.control, deps.emit, now, deps.config.triage_rollout, standing=standing)
    control_reason = reading.unavailable.get(STORE_CONTROL)
    lost: str | None = None
    settled: list[str] = []
    if control_reason is None:
        settled = await _resolve_control_store_lost(deps)
    elif isinstance(control_reason, UnavailableReason):
        lost = await _escalate_control_store_lost(deps, control_reason)
    else:
        raise TypeError(f'the control store answered a reason that is not an UnavailableReason: {control_reason!r}')
    epoch = reading.epoch
    return (EXIT_UNREADABLE if reading.unavailable else EXIT_OK), {
        'status_version': STATUS_VERSION,
        'now': now.isoformat(),
        'epoch_id': None if epoch is None else epoch.epoch_id,
        'phase': None if epoch is None else epoch.phase.value,
        'findings': [finding.as_record() for finding in watch_findings(reading)],
        'audit_due': audit_due(reading),
        'audit_deadline_seconds': reading.audit_deadline_seconds,
        'required_renderer_version': required,
        'unavailable': list(reading.unavailable),
        'unavailable_reasons': reading.unavailable_reasons(),
        'alerts': {
            'enqueued': raised.enqueued, 'resolved': raised.resolved,
            'control_store_escalation': lost, 'control_store_escalations_resolved': settled,
        },
        'delivery': dataclasses.asdict(delivery),
    }


COMMANDS = {
    'status': status,
    'report': report,
    'stop': stop,
    'rearm': rearm,
    'remediation': remediation,
    'watch': watch,
}


# ---------------------------------------------------------------------------
# Parsing: every enum is parsed here, at the boundary.
# ---------------------------------------------------------------------------


def _page_limit(text: str) -> int:
    try:
        limit = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f'not an integer: {text!r}') from None
    if not 1 <= limit <= MAX_PAGE:
        raise argparse.ArgumentTypeError(f'must be within 1..{MAX_PAGE}')
    return limit


_VERSION = re.compile(r'[0-9]+')


def _witness(value: str) -> int | RendererVerdict:
    """A renderer version (an integer >= 0) or an unversioned witness; a judged verdict is refused with ValueError."""
    if _VERSION.fullmatch(value):
        return int(value)
    witness = RendererVerdict(value)
    if witness not in UNVERSIONED_WITNESSES:
        raise ValueError(f'{value!r} is a verdict; watch judges the version itself')
    return witness


def _renderer(text: str) -> tuple[str, int | RendererVerdict]:
    """``UNIT=VERSION|absent|unrefreshed|malformed`` as a unit name and its raw witness; the unit must be an id, never text."""
    unit, sep, value = text.partition('=')
    if not sep or not unit:
        raise argparse.ArgumentTypeError(f'expected UNIT=VERSION|absent|unrefreshed|malformed, got {text!r}')
    try:
        witness = _witness(value)
        require_text_free({unit: witness})
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None
    return unit, witness


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description='The write-triage rollout operator command.')
    sub = parser.add_subparsers(dest='command', required=True)

    def command(name: str, help_text: str) -> argparse.ArgumentParser:
        parsed = sub.add_parser(name, help=help_text)
        parsed.add_argument('--config', default=None, help='fused-memory config path (default $CONFIG_PATH)')
        return parsed

    command('status', 'the durable rollout status')
    command('report', "a frozen report's metrics").add_argument('report_id')
    stopping = command('stop', 'latch the stop flag and stop the epoch')
    stopping.add_argument('--epoch', required=True, help='the epoch id status shows; a stale id is refused')
    stopping.add_argument('--reason', type=StopReason, choices=OPERATOR_REASONS, default=StopReason.OPERATOR)
    arming = command('rearm', 'arm a fresh baseline epoch after a stop')
    arming.add_argument('--expected-epoch', required=True, help='the latest, STOPPED epoch id')
    arming.add_argument('--release', required=True, help='a release id never consumed')
    arming.add_argument('--policy-digest', required=True, help='the deployed candidate policy digest')
    remediating = command('remediation', "a stop report's restricted op ids")
    remediating.add_argument('report_id')
    remediating.add_argument('--limit', type=_page_limit, default=REMEDIATION_PAGE)
    command('watch', "the watchdog's pass").add_argument(
        '--renderer', type=_renderer, action='append', default=[],
        metavar='UNIT=VERSION|absent|unrefreshed|malformed',
    )
    return parser


async def _main(args: argparse.Namespace, deps_factory: Callable[..., Any]) -> int:
    try:
        async with deps_factory(args.config) as deps:
            code, output = await COMMANDS[args.command](deps, args)
    except ValidationError as invalid:
        code, output = EXIT_REFUSED, {'refusal': 'invalid_config', 'detail': str(invalid)}
    except _UNAVAILABLE as unavailable:
        code, output = EXIT_UNREADABLE, _unreadable(unavailable)
    print(json.dumps(output, indent=2, default=str))
    return code


def main(argv: list[str] | None = None, *, deps_factory: Callable[..., Any] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return asyncio.run(_main(args, deps_factory or open_deps))


if __name__ == '__main__':
    sys.exit(main())
