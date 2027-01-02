"""What `orchestrator verify-cache status` prints: each role's mode, the
registry's recorded greens by tier, its per-test recordings by module, and the
kill switch. And what `orchestrator verify-cache units status` prints: each
test-unit class's state, counts, conditions of turning on, cost and saving
over its last week, and pins, and each host's canary."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from orchestrator.config import VerifyCacheConfig
from orchestrator.verify_cache.instants import iso_or_none
from orchestrator.verify_cache.registry import PolicyState, RegistryError, RegistrySummary
from orchestrator.verify_cache.units.economics import Week
from orchestrator.verify_cache.units.pins import Pin
from orchestrator.verify_cache.units.state import ClassRecord, ConditionStatus, HostRecord
from orchestrator.verify_cache.units.store import ClassSummary, TestUnitStore, TestUnitSummary
from orchestrator.verify_evidence import UnitTier

#: What a class, or the whole store, reads as before any verify has written for it (INV-13).
NOTHING_RECORDED_YET = 'nothing recorded yet'


def render_status(modes: VerifyCacheConfig, summary: RegistrySummary | RegistryError, now: datetime) -> list[str]:
    """The report's lines; an unreadable registry claims no counts and no policy."""
    mode = f'mode: task={modes.task_mode} merge={modes.merge_mode}'
    if isinstance(summary, RegistryError):
        return [mode, f'registry: {summary.path} UNREADABLE — {summary.cause}']
    presence = 'present' if summary.exists else 'absent — cold start'
    counts = ' '.join(f'{tier}={summary.entries_by_tier.get(tier, 0)}' for tier in UnitTier)
    return [
        mode, f'registry: {summary.path} ({presence})', f'entries: {counts}',
        _recordings_line(summary.recordings_by_module), _policy_line(summary.policy, now),
    ]


def _recordings_line(by_module: Mapping[str, int]) -> str:
    total = sum(by_module.values())
    if not total:
        return 'recordings: 0'
    counts = ' '.join(f'{module}={count}' for module, count in sorted(by_module.items()))
    return f'recordings: {total} ({counts})'


def _policy_line(policy: PolicyState, now: datetime) -> str:
    if policy.disabled_until is None or not policy.is_disabled(now):
        return f'policy: enabled (streak {policy.streak})'
    return (
        f'policy: DISABLED until {policy.disabled_until.isoformat()} — {policy.reason} '
        f'(streak {policy.streak}, leaks: {", ".join(policy.leaks)})'
    )


async def read_units_summary(project_root: Path) -> TestUnitSummary | RegistryError:
    """The summary of *project_root*'s test-unit store, or why it cannot be read. Creates nothing."""
    try:
        return await TestUnitStore.of(project_root).summary()
    except RegistryError as exc:
        return exc


def render_units_status(summary: TestUnitSummary | RegistryError, now: datetime) -> list[str]:
    """The test-unit report's lines; an unreadable registry claims no states and no counts."""
    if isinstance(summary, RegistryError):
        return [f'test units: {summary.path} UNREADABLE — {summary.cause}']
    header = f'test units: {summary.path} ({"present" if summary.exists else "absent"})'
    lines = [header if summary.written else f'{header} — {NOTHING_RECORDED_YET}']
    for class_summary in summary.classes.values():
        lines.extend(_class_lines(class_summary, now))
    lines.extend(_host_line(host) for host in summary.hosts)
    return lines


def _class_lines(summary: ClassSummary, now: datetime) -> list[str]:
    name = summary.unit_class.value
    if not summary.written:
        return [f'{name}: {summary.state} — {NOTHING_RECORDED_YET}']
    record = summary.record
    parts = [
        f'{summary.state}' if record is None else f'{record.state} since {record.state_since.isoformat()}',
        f'recordings {summary.recordings} of {summary.units} units, builds {summary.builds}, pins {len(summary.pins)}',
    ]
    if record is not None:
        parts.append(f'clean period since {record.period_start.isoformat()}: '
                     f'{record.merge_verifies} merge verifies, {record.checks} checks')
        parts.extend(
            f'inhibited ({inhibition.reason}) since {inhibition.since.isoformat()}' for inhibition in record.inhibitions)
    return [
        f'{name}: ' + '; '.join(parts), *(_condition_line(status) for status in summary.conditions(now)),
        _economics_line(summary.week(now)), *(_pin_line(pin, now) for pin in summary.pins),
    ]


def _condition_line(status: ConditionStatus) -> str:
    return f'  {status.condition}: {"met" if status.met else "not met"}, {status.detail}'


def _economics_line(week: Week) -> str:
    return f'  economics: {week.verdict.replace("_", " ")}, {week.detail}'


def _pin_line(pin: Pin, now: datetime) -> str:
    task = 'not filed' if pin.task is None else f'task {pin.task.project}#{pin.task.task_id}'
    return f'  pin {pin.subject_kind} {pin.subject}: {pin.divergence}, {task}, {_age(pin.age(now))} old'


def _host_line(host: HostRecord) -> str:
    if host.canary_failing_since is not None:
        canary = f'FAILING since {host.canary_failing_since.isoformat()}'
        if host.canary_passed_at is not None:
            canary += f', last passed {host.canary_passed_at.isoformat()}'
    elif host.canary_passed_at is not None:
        canary = f'passed {host.canary_passed_at.isoformat()}'
    else:
        canary = 'never run'
    verified = 'never verified' if host.verified_at is None else f'last verified {host.verified_at.isoformat()}'
    return f'host {host.host}: canary {canary}; {host.unusable_streak} verifies in a row without the cache; {verified}'


def _age(age: timedelta) -> str:
    if age.days:
        return f'{age.days}d'
    if age.seconds >= 3600:
        return f'{age.seconds // 3600}h'
    return f'{max(age.seconds, 0) // 60}m'


def units_status_json(summary: TestUnitSummary | RegistryError, now: datetime) -> dict[str, Any]:
    """The test-unit report as one JSON object; an unreadable registry gives its cause and no classes."""
    if isinstance(summary, RegistryError):
        return {'registry': str(summary.path), 'unreadable': summary.cause}
    return {
        'registry': str(summary.path),
        'exists': summary.exists,
        'nothing_recorded_yet': not summary.written,
        'classes': {unit_class.value: _class_json(entry, now) for unit_class, entry in summary.classes.items()},
        'hosts': [_host_json(host) for host in summary.hosts],
    }


def _class_json(summary: ClassSummary, now: datetime) -> dict[str, Any]:
    return {
        'state': summary.state.value,
        'nothing_recorded_yet': not summary.written,
        'recordings': summary.recordings,
        'units': summary.units,
        'builds': summary.builds,
        'record': None if summary.record is None else _record_json(summary.record),
        'conditions': [
            {'condition': status.condition.value, 'met': status.met, 'detail': status.detail}
            for status in (summary.conditions(now) if summary.written else ())
        ],
        'economics': _week_json(summary.week(now)) if summary.written else None,
        'sightings': [
            {'host': seen.host, 'kind': seen.kind.value, 'evidence_event_id': seen.evidence_event_id,
             'at': seen.at.isoformat()}
            for seen in summary.sightings
        ],
        'pins': [
            {
                'subject_kind': pin.subject_kind.value, 'subject': pin.subject, 'divergence': pin.divergence.value,
                'task': None if pin.task is None else {'project': pin.task.project, 'task_id': pin.task.task_id},
                'pinned_at': pin.pinned_at.isoformat(), 'age_seconds': pin.age(now).total_seconds(),
            }
            for pin in summary.pins
        ],
    }


def _week_json(week: Week) -> dict[str, Any]:
    """The sums are over the days not left out; *days* has every day of the week a unit was reported on."""
    return {
        'verdict': week.verdict.value,
        'cost_cpu_seconds': week.cost_cpu_seconds,
        'saved_cpu_seconds': week.saved_cpu_seconds,
        'tracer_cpu_unknown': week.tracer_cpu_unknown,
        'days': [
            {
                'day': day.day.isoformat(), 'cost_cpu_seconds': day.cost_cpu_seconds,
                'saved_cpu_seconds': day.saved_cpu_seconds, 'tracer_cpu_unknown': day.tracer_cpu_unknown,
                'changed_units': day.changed_units, 'recorded_units': day.recorded_units, 'left_out': day.left_out,
            }
            for day in week.days
        ],
    }


def _record_json(record: ClassRecord) -> dict[str, Any]:
    return {
        'state_since': record.state_since.isoformat(),
        'period_start': record.period_start.isoformat(),
        'merge_verifies': record.merge_verifies,
        'checks': record.checks,
        'unit_checks': dict(record.unit_checks),
        'missed_inputs': [instant.isoformat() for instant in record.missed_inputs],
        'returns_to_log': [instant.isoformat() for instant in record.returns_to_log],
        'filings': [{'day': filing.day.isoformat(), 'filed': filing.filed} for filing in record.filings],
        'inhibitions': [
            {'reason': inhibition.reason.value, 'since': inhibition.since.isoformat()} for inhibition in record.inhibitions
        ],
    }


def _host_json(host: HostRecord) -> dict[str, Any]:
    return {
        'host': host.host,
        'canary_passed_at': iso_or_none(host.canary_passed_at),
        'canary_failing_since': iso_or_none(host.canary_failing_since),
        'canary_failed_at': iso_or_none(host.canary_failed_at),
        'canary_recovered_at': iso_or_none(host.canary_recovered_at),
        'verified_at': iso_or_none(host.verified_at),
        'merge_verified_at': iso_or_none(host.merge_verified_at),
        'unusable_streak': host.unusable_streak,
    }
