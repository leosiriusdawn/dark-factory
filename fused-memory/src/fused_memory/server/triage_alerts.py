"""The write-triage rollout's operator alerts: escalation route, delivery, back-off and reminder (PRD write-triage-shadow §5, leaf η).

One escalation per incident, filed through
``middleware/_folded_escalation.py::file_folded_escalation``, the route
``server/write_triage.py::emit_triage_fail_open_storm_escalation`` takes, under
an anchor derived from the alert's outbox key (:func:`alert_anchor`). The durable
dedup key is the control store's outbox key
(``services/triage_control_store.py``); the record
carries the report handle, observed vs required values and the affected-op
count, never an op id or note text. The ids stay in the owner-only control
store, behind ``triage_rollout.py remediation <report_id>``.

:func:`deliver_due_alerts` is the one home of the delivery policy: filing off
the loop under a timeout, exponential back-off from :data:`RETRY_FLOOR_SECONDS`
capped at ``triage_rollout.alert_retry_max_seconds``, and one reminder per
``alert_reminder_hours`` while the incident stands. :func:`incident_standing` is
the one home of "the incident still stands", which every delivery pass (the
controller's and ``watch``'s) passes to it.

:func:`emit_triage_startup_fault_escalation` is the controller's failed open:
no store may be readable then, so it files directly, under one fixed anchor
(:data:`STARTUP_FAULT_ANCHOR`) that every restart over the same damage folds
into. :func:`emit_triage_control_store_escalation` is ``watch``'s answer to a
control store it cannot read: the outbox lives in that store, so it files
directly too, under :data:`CONTROL_STORE_ANCHOR`. That record names the store's
reason and advises by it, so a record whose reason no longer holds is resolved
as superseded before the current one is filed, and
:func:`resolve_triage_control_store_escalation` closes it once a watch reads the
store again. Operations: ``OPERATIONS.md`` §"Write-triage rollout controller (PRD
write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_audit_ledger import AUDIT_LEDGER_FILENAME
from fused_memory.middleware._folded_escalation import (
    file_folded_escalation,
    pending_folded_escalations,
    resolve_folded_escalations,
)
from fused_memory.services.triage_control_store import (
    CONTROL_FILENAME,
    TriageControlStore,
    TriageControlUnavailable,
)
from fused_memory.services.triage_controls import AlertKind, AlertRecord, ControlFault, StopFlag
from fused_memory.services.triage_store import STORE_FILENAME, UnavailableReason

logger = logging.getLogger(__name__)

ANCHOR_PREFIX: Final = 'write-triage-rollout'
#: The one anchor of a failed controller open: a restart over the same damage folds into its open record.
STARTUP_FAULT_ANCHOR: Final = f'{ANCHOR_PREFIX}-startup-fault'
#: The one anchor of a control store ``watch`` cannot read: every later watch over the same damage folds into its open record.
CONTROL_STORE_ANCHOR: Final = f'{ANCHOR_PREFIX}-control-store-unavailable'
_UNSAFE: Final = re.compile(r'[^A-Za-z0-9_.]+')
_SLUG_MAX: Final = 80
_DIGEST_LEN: Final = 12
AGENT_ROLE: Final = 'fused-memory/write-triage-rollout'
CATEGORY: Final = 'write_triage_rollout_stop'
#: The first retry of an undelivered alert waits this long; each further one doubles.
RETRY_FLOOR_SECONDS: Final = 60.0
#: Alerts one delivery pass files, and reminders it sends.
DELIVERY_PAGE: Final = 16
#: Wall-clock bound of one filing, which runs on a worker thread.
FILING_TIMEOUT_SECONDS: Final = 30.0
#: The error class recorded when the filer answered no escalation id.
NO_ESCALATION_ID: Final = 'NoEscalationId'
_RUNBOOK: Final = 'OPERATIONS.md §"Write-triage rollout controller (PRD write-triage-shadow η)"'

Emit = Callable[..., str | None]


@dataclass(frozen=True, slots=True)
class AlertFacts:
    """What an alert reports: a reason value, observed vs required values, and how many ops are affected."""

    reason: str
    observed: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    required: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    affected_ops: int = 0

    def as_record(self) -> dict[str, Any]:
        return {
            'reason': self.reason, 'observed': dict(self.observed),
            'required': dict(self.required), 'affected_ops': self.affected_ops,
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> AlertFacts:
        return cls(
            reason=str(record.get('reason', 'unknown')),
            observed=MappingProxyType(dict(record.get('observed') or {})),
            required=MappingProxyType(dict(record.get('required') or {})),
            affected_ops=int(record.get('affected_ops') or 0),
        )


@dataclass(frozen=True, slots=True)
class DeliveryReport:
    delivered: int = 0
    failed: int = 0
    reminded: int = 0
    resolved: int = 0
    store_unavailable: bool = False


def alert_anchor(dedup_key: str) -> str:
    """The escalation anchor of the alert whose outbox key is *dedup_key*: one open record per incident.

    The outbox key already names one incident (a stop's report, a fault, a
    watch finding's generation), so the anchor is derived from it, never from
    the alert kind alone: a kind-and-epoch anchor folded every later incident
    of that kind into the first open record and silenced it. A reminder reuses
    its alert's key, so it folds into that incident's own record. The readable
    slug keeps only filename-safe characters; the digest of the whole key keeps
    two keys that slug alike apart.
    """
    slug = _UNSAFE.sub('-', dedup_key).strip('-')[:_SLUG_MAX] or 'alert'
    digest = hashlib.sha256(dedup_key.encode()).hexdigest()[:_DIGEST_LEN]
    return f'{ANCHOR_PREFIX}-{slug}-{digest}'


def stop_alert_key(epoch_id: str, report_id: str) -> str:
    """The outbox dedup key of the stop of *epoch_id* frozen as *report_id*, whoever applied it."""
    return f'stop:{epoch_id}:{report_id}'


def fault_alert_key(epoch_id: str, fault: ControlFault) -> str:
    """The outbox dedup key of *fault* latched for *epoch_id*: the controller and ``watch`` share it."""
    return f'fault:{epoch_id}:{fault.value}'


def watch_alert_prefix(anchor: str, finding: str, subject: str | None) -> str:
    """The incident prefix of watch finding *finding* (its value) on *subject*, under *anchor* (the epoch, else the release).

    Every generation of one finding's incidents shares it; :func:`watch_alert_key`
    adds the generation and :func:`watch_incident_prefix` takes it back off.
    """
    return f'watch:{anchor}:{finding}:{subject or "-"}'


def watch_alert_key(prefix: str, generation: int) -> str:
    """The outbox dedup key of the *generation*-th incident under *prefix*: a recurrence is a new generation."""
    return f'{prefix}#{generation}'


def watch_incident_prefix(dedup_key: str) -> str:
    """The incident prefix of a watch alert's outbox key, as :func:`watch_alert_key` built it."""
    return dedup_key.rpartition('#')[0]


def incident_standing(
    alert: AlertRecord, *, stop: StopFlag | None, watch_prefixes: frozenset[str] | None,
) -> bool:
    """Whether *alert*'s incident still stands: the one rule every delivery pass reminds or resolves by.

    A stop or fault alert stands while the stop flag names its epoch. A watch
    alert's incident is owned by ``watch``, the only reader of the findings that
    raise and end it. *watch_prefixes* is the set of incident prefixes the
    current findings raised, which only ``watch`` has: a watch alert stands
    while its prefix is among them. A caller without findings (the controller)
    passes ``None``, and every watch alert then stands, so a delivered watch
    incident is reminded until ``watch`` sees its finding end. The controller
    ticks more often than ``watch`` runs, so resolving there would end a
    persisting finding's incident at its first reminder and make ``watch`` open
    a new generation (and a new escalation record) for it every day.
    """
    if alert.kind is AlertKind.WATCH:
        return watch_prefixes is None or watch_incident_prefix(alert.dedup_key) in watch_prefixes
    return stop is not None and stop.epoch_id == alert.epoch_id


def _values(values: Mapping[str, Any]) -> str:
    return ', '.join(f'{name}={value!r}' for name, value in sorted(values.items())) or '(none)'


def emit_triage_rollout_escalation(
    project_root: str | None, alert: AlertRecord, status_facts: AlertFacts, *, reminder: bool = False,
) -> str | None:
    """File (or fold into the open) escalation for *alert*; its id, or None when filing failed. Never raises."""
    report = alert.report_id or '(none)'
    detail = '\n'.join([
        f'kind={alert.kind.value}',
        f'epoch_id={alert.epoch_id}',
        f'report_id={report}',
        f'reason={status_facts.reason}',
        f'observed: {_values(status_facts.observed)}',
        f'required: {_values(status_facts.required)}',
        f'affected_ops={status_facts.affected_ops} (ids held in the owner-only control store)',
        f'reminder={reminder}',
        f'dedup_key={alert.dedup_key}',
        '',
        'Future writes use baseline while the epoch is stopped or faulted; no prior decision is reopened '
        'or repaired. Recovery, on the fused-memory host:',
        '  triage_rollout.py status',
        f'  triage_rollout.py report {report}',
        f'  triage_rollout.py remediation {report}',
        f'  triage_rollout.py rearm --expected-epoch {alert.epoch_id} --release <fresh release id>'
        ' --policy-digest <deployed digest>  (a fresh epoch starts from baseline)',
        f'Runbook: {_RUNBOOK}.',
    ])
    return file_folded_escalation(
        project_root,
        anchor_task_id=alert_anchor(alert.dedup_key),
        agent_role=AGENT_ROLE,
        category=CATEGORY,
        severity='blocking',
        summary=(
            f'write-triage rollout {alert.kind.value}: epoch {alert.epoch_id} '
            f'({status_facts.reason}, report {report})'
        ),
        detail=detail,
        suggested_action=f'read triage_rollout.py report {report}; decide reattachment from its remediation list',
        logger=logger,
        log_label='triage_alerts',
        context=f'rollout alert {alert.dedup_key}',
        level=1,
    )


def emit_triage_startup_fault_escalation(
    project_root: str | Path | None, *, fault_class: str, reason: str | None, data_dir: Path | str,
) -> str | None:
    """File (or fold into the open) escalation for a controller that failed to open; its id, or None. Never raises.

    The detail is text-free: the failure's class, its reason value, the data
    dir and the store filenames there. The server keeps serving baseline.
    """
    detail = '\n'.join([
        f'fault_class={fault_class}',
        f'reason={reason or "(none)"}',
        f'data_dir={data_dir}',
        f'stores: {STORE_FILENAME}, {CONTROL_FILENAME}, {AUDIT_LEDGER_FILENAME}',
        '',
        'The write-triage rollout controller did not open, so this server serves baseline: no trial is '
        'observed and no write is overridden. Recovery, on the fused-memory host:',
        '  triage_rollout.py status  (names the store that cannot be read)',
        '  repair or move that store aside, then restart the server',
        f'Runbook: {_RUNBOOK}.',
    ])
    return file_folded_escalation(
        None if project_root is None else str(project_root),
        anchor_task_id=STARTUP_FAULT_ANCHOR,
        agent_role=AGENT_ROLE,
        category=CATEGORY,
        severity='blocking',
        summary=f'write-triage rollout controller failed to open ({fault_class}: {reason or "(none)"})',
        detail=detail,
        suggested_action='run triage_rollout.py status; repair or move aside the store it names, then restart',
        logger=logger,
        log_label='triage_alerts',
        context=f'controller startup fault {fault_class}',
        level=1,
    )


def _control_store_recovery(reason: UnavailableReason) -> tuple[list[str], str]:
    """The recovery lines and the one-line suggested action for a control store that answered *reason*."""
    if reason.transient:
        return [
            '  re-run triage_rollout.py watch: a busy or slow store usually answers on the next pass',
            '  if it persists across watches, find what holds the store\'s write lock or slows its disk',
            '  do NOT move the store aside: it holds the stop flag, the sticky faults and each epoch\'s freeze',
        ], 're-run triage_rollout.py watch; if it persists, find what holds the lock; never move the store aside'
    return [
        '  triage_rollout.py status  (names the store that cannot be read)',
        '  repair or move that store aside, then restart the server',
    ], 'run triage_rollout.py status; repair or move aside the store it names, then restart'


def emit_triage_control_store_escalation(
    project_root: str | Path | None, reason: UnavailableReason, *, data_dir: Path | str,
) -> str | None:
    """File (or fold into the open) escalation for a control store ``watch`` cannot read; its id, or None. Never raises.

    The alert outbox lives in that store, so this alert cannot be queued there.
    Override authority is refused while the store cannot answer, so every write
    keeps its baseline decision; the escalation is what makes the loss seen.
    The detail is text-free: the data dir, the store's filename and the reason
    value. A transient *reason* is advised a retry, never moving the store aside.
    An open record whose detail differs (another reason, another data dir) would
    keep advising for a condition that no longer holds, so it is resolved as
    superseded and the current one is filed in its place; an identical one is
    folded into.
    """
    recovery, suggested_action = _control_store_recovery(reason)
    detail = '\n'.join([
        f'store={CONTROL_FILENAME}',
        f'reason={reason.value}',
        f'data_dir={data_dir}',
        '',
        'triage_rollout.py watch could not read the rollout control store, which holds the stop flag, the '
        'sticky faults, the beats, the alert outbox and each epoch\'s freeze. No override is authorized '
        'while it cannot answer, so writes keep baseline. Recovery, on the fused-memory host:',
        *recovery,
        f'Runbook: {_RUNBOOK}.',
    ])
    root = None if project_root is None else str(project_root)
    pending = pending_folded_escalations(
        root, anchor_task_id=CONTROL_STORE_ANCHOR, agent_role=AGENT_ROLE, logger=logger, log_label='triage_alerts',
    )
    if any(record.detail != detail for record in pending):
        resolve_folded_escalations(
            root, anchor_task_id=CONTROL_STORE_ANCHOR, agent_role=AGENT_ROLE,
            resolution=f'superseded: the control store now answers reason={reason.value}',
            logger=logger, log_label='triage_alerts',
        )
    return file_folded_escalation(
        root,
        anchor_task_id=CONTROL_STORE_ANCHOR,
        agent_role=AGENT_ROLE,
        category=CATEGORY,
        severity='blocking',
        summary=f'write-triage rollout control store unreadable ({CONTROL_FILENAME}: {reason.value})',
        detail=detail,
        suggested_action=suggested_action,
        logger=logger,
        log_label='triage_alerts',
        context='rollout control store unavailable',
        level=1,
    )


def resolve_triage_control_store_escalation(project_root: str | Path | None) -> list[str]:
    """Resolve the open control-store record once ``watch`` reads that store again; the resolved ids. Never raises."""
    return resolve_folded_escalations(
        None if project_root is None else str(project_root),
        anchor_task_id=CONTROL_STORE_ANCHOR, agent_role=AGENT_ROLE,
        resolution='the control store answers again', logger=logger, log_label='triage_alerts',
    )


def escalation_emitter(project_root: str | None) -> Emit:
    """The :data:`Emit` that files into *project_root*'s queue, rendering each alert's stored facts."""

    def emit(alert: AlertRecord, *, reminder: bool) -> str | None:
        return emit_triage_rollout_escalation(
            project_root, alert, AlertFacts.from_record(alert.facts), reminder=reminder,
        )

    return emit


def retry_delay(attempts: int, config: TriageRolloutConfig) -> timedelta:
    """How long after its *attempts*-th failure (0-based) an alert is retried."""
    seconds = min(RETRY_FLOOR_SECONDS * 2 ** min(attempts, 32), config.alert_retry_max_seconds)
    return timedelta(seconds=seconds)


async def _file(
    emit: Emit, alert: AlertRecord, *, reminder: bool, timeout_s: float,
) -> tuple[str | None, str | None]:
    """(escalation id, None) or (None, the failure's class name); filed on a worker thread."""
    try:
        escalation_id = await asyncio.wait_for(asyncio.to_thread(emit, alert, reminder=reminder), timeout_s)
    except Exception as exc:
        return None, type(exc).__name__
    if not escalation_id:
        return None, NO_ESCALATION_ID
    return escalation_id, None


async def deliver_due_alerts(
    control: TriageControlStore,
    emit: Emit,
    now: datetime,
    config: TriageRolloutConfig,
    *,
    standing: Callable[[AlertRecord], bool] = lambda alert: True,
    limit: int = DELIVERY_PAGE,
    filing_timeout_s: float = FILING_TIMEOUT_SECONDS,
) -> DeliveryReport:
    """File each due alert once, back off each failure, and remind each standing incident; never raises.

    *emit* is ``emit(alert, *, reminder) -> escalation id | None``. *standing*
    says whether a delivered alert's incident still stands; one that does not is
    resolved and never reminded again.
    """
    counts = {'delivered': 0, 'failed': 0, 'reminded': 0, 'resolved': 0}
    store_unavailable = False
    try:
        for alert in await control.due_alerts(now, limit=limit):
            escalation_id, error = await _file(emit, alert, reminder=False, timeout_s=filing_timeout_s)
            if escalation_id is not None:
                await control.record_attempt(alert.dedup_key, at=now, escalation_id=escalation_id)
                counts['delivered'] += 1
                continue
            await control.record_attempt(
                alert.dedup_key, at=now, error_class=error,
                next_attempt_at=now + retry_delay(alert.attempts, config),
            )
            counts['failed'] += 1
            logger.warning('triage_alerts: alert %s undelivered (%s)', alert.dedup_key, error)
        cutoff = now - timedelta(hours=config.alert_reminder_hours)
        for alert in await control.reminders_due(cutoff, limit=limit):
            if not standing(alert):
                await control.resolve_alert(alert.dedup_key, at=now)
                counts['resolved'] += 1
                continue
            escalation_id, error = await _file(emit, alert, reminder=True, timeout_s=filing_timeout_s)
            await control.record_reminder(alert.dedup_key, at=now, escalation_id=escalation_id, error_class=error)
            counts['reminded' if escalation_id is not None else 'failed'] += 1
    except TriageControlUnavailable as exc:
        logger.warning('triage_alerts: control store unavailable (%s)', exc.reason.value)
        store_unavailable = True
    return DeliveryReport(
        delivered=counts['delivered'], failed=counts['failed'], reminded=counts['reminded'],
        resolved=counts['resolved'], store_unavailable=store_unavailable,
    )
