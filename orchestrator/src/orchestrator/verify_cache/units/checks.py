"""`orchestrator verify-cache units check`: whether the test-unit cache does what a waiting task waits for
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 Checks for a waiting task).

Both answer from the store's summary alone, and say in their lines what they saw or what is missing. A
store no verify has written to is not yet, not unreadable.
"""
from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

from orchestrator.verify_cache.check_answer import CheckAnswer
from orchestrator.verify_cache.registry import RegistryError
from orchestrator.verify_cache.status import NOTHING_RECORDED_YET
from orchestrator.verify_cache.units.documents import ClassState, TestUnitClass
from orchestrator.verify_cache.units.state import Sighting, SightingKind
from orchestrator.verify_cache.units.store import TestUnitSummary

#: The hosts `live` asks about ran a merge verify this recently.
MERGED_WITHIN: Final = timedelta(hours=24)


@dataclass(frozen=True)
class Checked:
    """A check's answer, and its lines for whoever reads it."""

    answer: CheckAnswer
    lines: tuple[str, ...]


@dataclass(frozen=True)
class _Finding:
    """One thing a check asked, in a line, and whether it was so."""

    met: bool
    line: str


def check_live(
    allowed: Collection[TestUnitClass], summary: TestUnitSummary | RegistryError, now: datetime,
) -> Checked:
    """Whether each of the *allowed* classes was seen held on every host that ran a merge verify of late."""
    if isinstance(summary, RegistryError):
        return _unreadable(summary)
    if not summary.exists:
        return _not_yet(NOTHING_RECORDED_YET)
    if not allowed:
        return _not_yet('the configuration allows no class')
    hosts = [
        host.host for host in summary.hosts
        if host.merge_verified_at is not None and now - host.merge_verified_at <= MERGED_WITHIN
    ]
    if not hosts:
        return _not_yet(f'no host ran a merge verify in the last {MERGED_WITHIN // timedelta(hours=1)} h')
    return _answered(
        _held_on(unit_class, host, summary.classes[unit_class].sightings) for unit_class in sorted(allowed) for host in hosts
    )


def _held_on(unit_class: TestUnitClass, host: str, sightings: Iterable[Sighting]) -> _Finding:
    held = next((seen for seen in sightings if seen.host == host and seen.kind is SightingKind.HELD), None)
    if held is None:
        return _Finding(False, f'{unit_class} on {host}: not yet, no merge verify had units that replayed or would have')
    return _Finding(True, f'{unit_class} on {host}: units replayed or would have in {_event(held)}')


def check_on(
    unit_class: TestUnitClass, allowed: Collection[TestUnitClass], summary: TestUnitSummary | RegistryError, now: datetime,
) -> Checked:
    """Whether *unit_class* is on and has replayed since, and for rust left a program out."""
    if isinstance(summary, RegistryError):
        return _unreadable(summary)
    if unit_class not in allowed:
        return _not_yet(f'the configuration does not allow {unit_class}: verify_cache.units_{unit_class} is off')
    found = summary.classes[unit_class]
    if not found.written:
        return _not_yet(f'{unit_class}: {NOTHING_RECORDED_YET}')
    record = found.record
    if record is None or record.state is not ClassState.ON:
        return _not_yet(f'{unit_class} is in log', *(
            f'{status.condition}: {status.detail}' for status in found.conditions(now) if not status.met))
    wanted = [(SightingKind.REPLAYED, 'unit replayed')]
    if unit_class is TestUnitClass.RUST:
        wanted.append((SightingKind.LEFT_OUT, 'program was left out'))
    return _answered(_seen_since(record.state_since, kind, says, found.sightings) for kind, says in wanted)


def _seen_since(since: datetime, kind: SightingKind, says: str, sightings: Iterable[Sighting]) -> _Finding:
    seen = max((seen for seen in sightings if seen.kind is kind and seen.at >= since), key=lambda seen: seen.at, default=None)
    if seen is None:
        return _Finding(False, f'no {says} since it turned on at {since.isoformat()}')
    return _Finding(True, f'a {says} on {seen.host} in {_event(seen)}')


def _event(seen: Sighting) -> str:
    return f'verify event {seen.evidence_event_id}, admitted {seen.at.isoformat()}'


def _answered(findings: Iterable[_Finding]) -> Checked:
    findings = tuple(findings)
    answer = CheckAnswer.PASS if all(finding.met for finding in findings) else CheckAnswer.NOT_YET
    return Checked(answer, tuple(finding.line for finding in findings))


def _not_yet(*lines: str) -> Checked:
    return Checked(CheckAnswer.NOT_YET, lines)


def _unreadable(error: RegistryError) -> Checked:
    return Checked(CheckAnswer.UNREADABLE, (f'{error.path} UNREADABLE — {error.cause}',))
