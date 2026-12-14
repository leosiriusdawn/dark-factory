"""The report's two check modes (plans/verify-result-cache-prd-a7-per-test.md A7.10, A7.20).

πR: (1) the newest report run measured every section, the sections awaiting their producer aside; (2) the most
recent filing attempt's lookup was answered by the task server; and (3) that attempt stayed within its cap and got a
ticket for every row it submitted. πC: fourteen days have passed since the capstone's anchor and ten usable observed
passes started since it. Each reads its records and runs nothing: its reasons are lane-inert comments and its last
line is compact JSON; it exits 0 on pass, os.EX_TEMPFAIL on not yet, 1 when a record cannot be read.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType

from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify_cache.defect_filing import (
    AttemptRecord,
    Instrument,
    RunRecordUnreadable,
    read_run_record,
)
from orchestrator.verify_cache.observation_store import (
    MalformedPassRecord,
    StoredPass,
    StoreMissing,
    store_of,
)
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.stage1.capstone_anchor import (
    CAPSTONE_PASSES,
    AnchorUnreadable,
    CapstoneAnchor,
    NoAnchor,
    anchor_line,
    capstone_progress,
    find_capstone_anchor,
)
from orchestrator.verify_cache.stage1_report import (
    AWAITING_PRODUCER_SECTIONS,
    FilingKind,
    NewestReport,
    ReportRecordAbsent,
    ReportRecordUnreadable,
    read_report_record,
)
from orchestrator.verify_cache.stage1_states import SectionState


class CheckAnswer(StrEnum):
    PASS = 'pass'
    NOT_YET = 'not yet'
    UNREADABLE = 'unreadable'


CHECK_EXITS: Mapping[CheckAnswer, int] = MappingProxyType({
    CheckAnswer.PASS: 0,
    CheckAnswer.NOT_YET: os.EX_TEMPFAIL,
    CheckAnswer.UNREADABLE: 1,
})


class ReportCondition(StrEnum):
    """πR's three conditions, in the task's numbering: (1) every section measured, (2) the most recent filing
    attempt's lookup was answered, (3) that attempt stayed within its cap with every submission ticketed."""

    SECTIONS_MEASURED = 'sections measured'
    LOOKUP_ANSWERED = 'lookup answered'
    ROWS_TICKETED = 'rows ticketed'


@dataclass(frozen=True)
class CheckFinding:
    """A check's answer and why; *facts* are the note's fixed fields, and *unmeasured* the sections the note lists
    for as long as they fit."""

    answer: CheckAnswer
    reasons: tuple[str, ...]
    facts: Mapping[str, object] = field(default_factory=dict)
    unmeasured: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'facts', MappingProxyType(dict(self.facts)))

    def note(self, max_chars: int) -> str:
        """This finding as compact JSON of at most *max_chars*: unmeasured sections are dropped from the end and
        counted, then the first reason is halved until it fits."""
        shown = list(self.unmeasured)
        reason = self.reasons[0] if self.reasons else None
        while True:
            note = json.dumps(self._payload(shown, reason), separators=(',', ':'))
            if len(note) <= max_chars:
                return note
            if shown:
                shown.pop()
            elif reason:
                reason = reason[: len(reason) // 2]
            else:
                return json.dumps({'answer': self.answer.value}, separators=(',', ':'))

    def _payload(self, shown: Sequence[str], reason: str | None) -> dict[str, object]:
        return {
            'answer': self.answer.value,
            **self.facts,
            'unmeasured': list(shown),
            'more': len(self.unmeasured) - len(shown),
            'reason': reason,
        }


def _print(finding: CheckFinding) -> int:
    for reason in finding.reasons:
        say(reason)
    print(finding.note(PREDICATE_NOTE_MAX_PAYLOAD_CHARS), flush=True)
    return CHECK_EXITS[finding.answer]


def run_unreadable(reason: str) -> int:
    """Either check's answer when its records cannot even be found: *reason*, then the unreadable note."""
    return _print(CheckFinding(CheckAnswer.UNREADABLE, (reason,)))


# --- πR -----------------------------------------------------------------------------------------


def report_check(main_checkout: Path) -> CheckFinding:
    """πR over the newest report run record and F1's run record for the report."""
    newest = read_report_record(main_checkout)
    if isinstance(newest, ReportRecordUnreadable):
        return CheckFinding(CheckAnswer.UNREADABLE, (newest.describe(),))
    try:
        attempt = read_run_record(main_checkout, Instrument.REPORT).last_attempt
    except RunRecordUnreadable as exc:
        return CheckFinding(CheckAnswer.UNREADABLE, (str(exc),))
    unmeasured = () if isinstance(newest, ReportRecordAbsent) else _unmeasured(newest.sections)
    missing = {
        ReportCondition.SECTIONS_MEASURED: _sections_reasons(newest, unmeasured),
        ReportCondition.LOOKUP_ANSWERED: _lookup_reasons(newest, attempt),
        ReportCondition.ROWS_TICKETED: _ticketed_reasons(attempt),
    }
    reasons = tuple(reason for found in missing.values() for reason in found)
    unmet = [condition.value for condition, found in missing.items() if found]
    if not unmet:
        done = 'the newest report run measured every section and its filing is done'
        return CheckFinding(CheckAnswer.PASS, (done,), {'missing': []})
    return CheckFinding(CheckAnswer.NOT_YET, reasons, {'missing': unmet}, unmeasured)


def run_report_check(main_checkout: Path) -> int:
    return _print(report_check(main_checkout))


def _unmeasured(sections: Mapping[str, SectionState]) -> tuple[str, ...]:
    """Each section not measured, in the record's order; a section awaiting its producer may read no producer."""
    return tuple(
        name for name, state in sections.items()
        if state is not SectionState.MEASURED
        and not (name in AWAITING_PRODUCER_SECTIONS and state is SectionState.NO_PRODUCER)
    )


def _sections_reasons(newest: NewestReport | ReportRecordAbsent, unmeasured: Sequence[str]) -> tuple[str, ...]:
    if isinstance(newest, ReportRecordAbsent):
        return (f'no report run recorded yet at {newest.path}',)
    return tuple(f'section {name} is {newest.sections[name].value}' for name in unmeasured)


def _lookup_reasons(newest: NewestReport | ReportRecordAbsent, attempt: AttemptRecord | None) -> tuple[str, ...]:
    if isinstance(newest, NewestReport) and newest.filing.kind is FilingKind.INTERRUPTED:
        return (f'the newest report run {newest.run_id} was interrupted while filing',)
    if attempt is None:
        return ('F1 has no filing attempt by the report on record',)
    if not attempt.server_answered:
        return (f'the task server did not answer the last attempt {attempt.run_id}: {attempt.failure}',)
    return ()


def _ticketed_reasons(attempt: AttemptRecord | None) -> tuple[str, ...]:
    if attempt is None:
        return ()
    reasons = []
    if attempt.submitted > attempt.cap:
        reasons.append(f'the last attempt submitted {attempt.submitted}, over its cap of {attempt.cap}')
    if attempt.unticketed is None:
        reasons.append('the last attempt was recorded before F1 counted unticketed submissions')
    elif attempt.unticketed:
        reasons.append(f'{attempt.unticketed} of the last attempt\'s {attempt.submitted} submissions have no ticket')
    return tuple(reasons)


# --- πC -----------------------------------------------------------------------------------------


async def capstone_check(main_checkout: Path, main_ref: str, now: datetime) -> CheckFinding:
    """πC over main's first-parent history and the observation store; *now* decides whether the wait is over."""
    passes = await asyncio.to_thread(_read_passes, main_checkout)
    if isinstance(passes, str):
        return CheckFinding(CheckAnswer.UNREADABLE, (passes,))
    anchor = await find_capstone_anchor(main_checkout, main_ref)
    match anchor:
        case AnchorUnreadable():
            return CheckFinding(CheckAnswer.UNREADABLE, (anchor_line(anchor),))
        case NoAnchor():
            facts = {'anchor': None, 'due': None, 'passes': None, 'needed': CAPSTONE_PASSES}
            return CheckFinding(CheckAnswer.NOT_YET, (anchor_line(anchor),), facts)
    return _progress_finding(anchor, passes, now)


async def run_capstone_check(main_checkout: Path, main_ref: str, now: datetime) -> int:
    return _print(await capstone_check(main_checkout, main_ref, now))


def _read_passes(main_checkout: Path) -> tuple[StoredPass, ...] | str:
    """Every pass in the main checkout's store, or why it could not be read."""
    store = store_of(main_checkout)
    if isinstance(store, StoreMissing):
        return f'no observation store: {store.reason}'
    try:
        return store.passes()
    except MalformedPassRecord as exc:
        return f'the observation store {store.root} cannot be read: {exc}'
    except OSError as exc:
        return f'the observation store {store.root} cannot be read: {type(exc).__name__}: {exc}'


def _progress_finding(anchor: CapstoneAnchor, passes: Sequence[StoredPass], now: datetime) -> CheckFinding:
    progress = capstone_progress(anchor, passes, now)
    count = (
        f'{progress.passes_since} of {CAPSTONE_PASSES} usable observed passes since {anchor.start.isoformat()}; '
        f'due {progress.due.isoformat()}, now {now.astimezone(UTC).isoformat()}'
    )
    facts = {
        'anchor': anchor.day.isoformat(), 'due': progress.due.isoformat(), 'passes': progress.passes_since,
        'needed': CAPSTONE_PASSES,
    }
    answer = CheckAnswer.PASS if progress.ready else CheckAnswer.NOT_YET
    return CheckFinding(answer, (anchor_line(anchor), count), facts)
