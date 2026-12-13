"""The landed-test report: production's landed tests, per arm against the control (PRD step 8).

The report's shares, its weakened ceiling and its tags are pre-registered in
plans/live-shadow-eval-prd.md §"Production's landed tests (task 11772)".
Every share is of the production tests the harness ran on the tasks an arm
and the control both measured: a harness gap is counted apart, and not
portable sits in the denominator and is never a failure.
:func:`line_shares` is the one summary of a record set, used by every line
here and by the C5 report's landed-tests column.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from orchestrator.evals.landed_test_records import (
    AdapterVerdict,
    ArmRecord,
    ArmRecordLoadError,
    Disposition,
    TestRecord,
    load_arm_record,
)
from orchestrator.evals.table_render import render_fixed_table

if TYPE_CHECKING:
    from orchestrator.evals.landed_test_check import LandedTestRun, SkippedCell
    from orchestrator.run_store import ShadowCell

#: Pre-registered: above this share of weakened measured audits, the adapted columns are unreliable.
WEAKENED_CEILING = 0.10
PREREGISTRATION = 'plans/live-shadow-eval-prd.md §"Production\'s landed tests (task 11772)"'
_NO_FIGURE = '-'
_COLUMNS = (
    'arm', 'tasks', 'tests', 'unmod', 'adapt', 'adapt only', 'np', 'fail',
    'ctl unmod', 'ctl adapt', 'ctl np', 'ctl fail',
    'cannot run', 'hollowed', 'weakened', 'adapter unmeasured', 'harness gap', 'base pass',
    'ran unmod', 'adapted', 'unmeasured arms', 'tag',
)


class AuditTag(StrEnum):
    UNRELIABLE = 'UNRELIABLE'
    UNAUDITED = 'UNAUDITED'


@dataclass(frozen=True)
class LandedTestShares:
    """Production's tests over a set of arm records: counts by disposition, pilot figures, and shares of all tests."""

    counts: Mapping[Disposition, int]
    base_pass: int
    ran_unmodified: int
    adapted: int
    tasks: int

    def count(self, disposition: Disposition) -> int:
        return self.counts.get(disposition, 0)

    @property
    def tests(self) -> int:
        """The tests the harness ran, every share's denominator: each disposition but a harness gap."""
        return sum(count for disposition, count in self.counts.items() if disposition is not Disposition.HARNESS_GAP)

    @property
    def harness_gaps(self) -> int:
        return self.count(Disposition.HARNESS_GAP)

    @property
    def pass_unmodified(self) -> float | None:
        return self._share(Disposition.PASSED_UNMODIFIED)

    @property
    def pass_after_adaptation(self) -> float | None:
        return self._share(Disposition.PASSED_UNMODIFIED, Disposition.PASSED_ADAPTED)

    @property
    def pass_adapted_only(self) -> float | None:
        return self._share(Disposition.PASSED_ADAPTED)

    @property
    def not_portable(self) -> float | None:
        return self._share(Disposition.NOT_PORTABLE)

    @property
    def behavioural_failure(self) -> float | None:
        return self._share(Disposition.BEHAVIOURAL_FAILURE)

    def _share(self, *dispositions: Disposition) -> float | None:
        if not self.tests:
            return None
        return sum(self.count(disposition) for disposition in dispositions) / self.tests

    def to_dict(self) -> dict[str, Any]:
        return {
            'tests': self.tests,
            'harness_gaps': self.harness_gaps,
            'tasks': self.tasks,
            'counts': {disposition.value: count for disposition, count in self.counts.items()},
            'base_pass': self.base_pass,
            'ran_unmodified': self.ran_unmodified,
            'adapted': self.adapted,
            'pass_unmodified': self.pass_unmodified,
            'pass_after_adaptation': self.pass_after_adaptation,
            'pass_adapted_only': self.pass_adapted_only,
            'not_portable': self.not_portable,
            'behavioural_failure': self.behavioural_failure,
        }


def line_shares(records: Iterable[ArmRecord]) -> LandedTestShares:
    """The shares of the measured *records*' tests: the one summary every line and the C5 column use."""
    measured = [record for record in records if record.unmeasured is None]
    tests = [test for record in measured for test in record.tests]
    dispositions = Counter(test.disposition for test in tests)
    return LandedTestShares(
        counts=MappingProxyType({disposition: dispositions[disposition] for disposition in Disposition}),
        base_pass=sum(1 for test in tests if test.on_base_original is not None and test.on_base_original.passed),
        ran_unmodified=sum(1 for test in tests if test.unmodified.ran),
        adapted=sum(1 for test in tests if _ruled_adapted(test)),
        tasks=len({record.task_id for record in measured}),
    )


def headline_shares(shares: LandedTestShares) -> str:
    """Pass unmodified, pass after adaptation, not portable and behavioural failure, as one ``/``-joined cell."""
    return '/'.join(_percent(share) for share in (
        shares.pass_unmodified, shares.pass_after_adaptation, shares.not_portable, shares.behavioural_failure,
    ))


def _ruled_adapted(test: TestRecord) -> bool:
    return test.ruling is not None and test.ruling.verdict is AdapterVerdict.ADAPTED


@dataclass(frozen=True)
class AuditSummary:
    """The audit over a set of records: measured marks, weakened marks, and the adapted tests in scope."""

    audited: int
    weakened: int
    adapted: int
    ceiling: float

    @property
    def weakened_share(self) -> float | None:
        return self.weakened / self.audited if self.audited else None

    @property
    def tag(self) -> AuditTag | None:
        share = self.weakened_share
        if share is not None and share > self.ceiling:
            return AuditTag.UNRELIABLE
        if self.adapted and not self.audited:
            return AuditTag.UNAUDITED
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            'audited': self.audited,
            'weakened': self.weakened,
            'weakened_share': self.weakened_share,
            'tag': _tag_value(self.tag),
        }


def audit_summary(records: Iterable[ArmRecord], ceiling: float) -> AuditSummary:
    tests = [test for record in records if record.unmeasured is None for test in record.tests]
    marks = [test.audit for test in tests if test.audit is not None and test.audit.measured]
    return AuditSummary(
        audited=len(marks),
        weakened=sum(1 for mark in marks if mark.weakened),
        adapted=sum(1 for test in tests if _ruled_adapted(test)),
        ceiling=ceiling,
    )


@dataclass(frozen=True)
class LandedTestLine:
    """One arm against the control on the tasks both measured."""

    candidate: str
    tasks: tuple[str, ...]
    arm: LandedTestShares
    control: LandedTestShares
    unmeasured_records: int
    tag: AuditTag | None

    def to_dict(self) -> dict[str, Any]:
        return {
            'candidate': self.candidate,
            'tasks': list(self.tasks),
            'arm': self.arm.to_dict(),
            'control': self.control.to_dict(),
            'unmeasured_records': self.unmeasured_records,
            'tag': _tag_value(self.tag),
        }


@dataclass(frozen=True)
class UnreadableRecord:
    """A cell whose stored landed-test record could not be read, so none of its tests is counted."""

    cell_id: str
    task_id: str
    candidate: str
    path: Path
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            'cell_id': self.cell_id,
            'task_id': self.task_id,
            'candidate': self.candidate,
            'path': str(self.path),
            'detail': self.detail,
        }


@dataclass(frozen=True)
class StoredRecords:
    """The records stored beside a set of cells' results, and the cells whose record could not be read."""

    records: tuple[ArmRecord, ...]
    unreadable: tuple[UnreadableRecord, ...]


@dataclass(frozen=True)
class LandedTestReport:
    """Every arm against the control; ``tasks`` counts the distinct tasks any measured record covers."""

    control: str
    weakened_ceiling: float
    tasks: int
    control_line: LandedTestShares
    control_tag: AuditTag | None
    lines: tuple[LandedTestLine, ...]
    audit: AuditSummary
    unmeasured: Mapping[str, int]
    skipped: tuple[SkippedCell, ...] = ()
    without_landed_tests: tuple[str, ...] = ()
    base_unprovisioned: tuple[str, ...] = ()
    unreadable: tuple[UnreadableRecord, ...] = ()

    @property
    def complete(self) -> bool:
        """No arm record is unmeasured or unreadable, and no task's base commit failed to provision."""
        return not self.unmeasured and not self.base_unprovisioned and not self.unreadable

    def to_dict(self) -> dict[str, Any]:
        return {
            'control': self.control,
            'weakened_ceiling': self.weakened_ceiling,
            'complete': self.complete,
            'tasks': self.tasks,
            'control_line': self.control_line.to_dict(),
            'control_tag': _tag_value(self.control_tag),
            'lines': [line.to_dict() for line in self.lines],
            'audit': self.audit.to_dict(),
            'unmeasured': dict(self.unmeasured),
            'skipped': [
                {'cell_id': skip.cell_id, 'task_id': skip.task_id, 'candidate': skip.candidate,
                 'reason': skip.reason.value}
                for skip in self.skipped
            ],
            'without_landed_tests': list(self.without_landed_tests),
            'base_unprovisioned': list(self.base_unprovisioned),
            'unreadable': [gap.to_dict() for gap in self.unreadable],
        }


def build_landed_test_report(
    records: Sequence[ArmRecord], *, control: str, weakened_ceiling: float = WEAKENED_CEILING,
    run: LandedTestRun | None = None, unreadable: Sequence[UnreadableRecord] = (),
) -> LandedTestReport:
    """Each non-control arm against *control* on their common tasks, with the audit block and every gap."""
    by_arm = _measured_by_arm(records)
    unmeasured = Counter(record.candidate for record in records if record.unmeasured is not None)
    audit = audit_summary(records, weakened_ceiling)
    control_records = by_arm.get(control, {})
    candidates = sorted((by_arm.keys() | unmeasured.keys()) - {control})
    return LandedTestReport(
        control=control,
        weakened_ceiling=weakened_ceiling,
        tasks=len({task_id for tasks in by_arm.values() for task_id in tasks}),
        control_line=line_shares(control_records.values()),
        control_tag=_line_tag(audit, control_records.values()),
        lines=tuple(
            _line(candidate, by_arm.get(candidate, {}), control_records, unmeasured[candidate], audit)
            for candidate in candidates
        ),
        audit=audit,
        unmeasured=MappingProxyType(dict(unmeasured)),
        skipped=() if run is None else run.skipped,
        without_landed_tests=() if run is None else run.without_landed_tests,
        base_unprovisioned=() if run is None else run.base_unprovisioned,
        unreadable=tuple(unreadable),
    )


def _measured_by_arm(records: Iterable[ArmRecord]) -> dict[str, dict[str, ArmRecord]]:
    by_arm: dict[str, dict[str, ArmRecord]] = {}
    for record in records:
        if record.unmeasured is not None:
            continue
        tasks = by_arm.setdefault(record.candidate, {})
        if record.task_id in tasks:
            raise ValueError(
                f'two measured records for {record.candidate!r} on task {record.task_id!r}: '
                f'cells {tasks[record.task_id].cell_id!r} and {record.cell_id!r}'
            )
        tasks[record.task_id] = record
    return by_arm


def _line(
    candidate: str, arm: Mapping[str, ArmRecord], control: Mapping[str, ArmRecord], unmeasured: int,
    audit: AuditSummary,
) -> LandedTestLine:
    common = tuple(sorted(arm.keys() & control.keys()))
    arm_records = [arm[task_id] for task_id in common]
    return LandedTestLine(
        candidate=candidate,
        tasks=common,
        arm=line_shares(arm_records),
        control=line_shares(control[task_id] for task_id in common),
        unmeasured_records=unmeasured,
        tag=_line_tag(audit, arm_records),
    )


def _line_tag(report_audit: AuditSummary, records: Iterable[ArmRecord]) -> AuditTag | None:
    """UNRELIABLE on every line when the report's audit is; otherwise UNAUDITED when this line's is."""
    if report_audit.tag is AuditTag.UNRELIABLE:
        return AuditTag.UNRELIABLE
    own = audit_summary(records, report_audit.ceiling).tag
    return AuditTag.UNAUDITED if own is AuditTag.UNAUDITED else None


def _tag_value(tag: AuditTag | None) -> str | None:
    return None if tag is None else tag.value


def read_arm_records(cells: Iterable[ShadowCell]) -> StoredRecords:
    """The landed-test record beside each cell's result, for the cells that have one, and each that cannot be read."""
    records: list[ArmRecord] = []
    unreadable: list[UnreadableRecord] = []
    for cell in cells:
        if cell.result_path is None:
            continue
        try:
            record = load_arm_record(cell.result_path)
        except ArmRecordLoadError as e:
            unreadable.append(UnreadableRecord(cell.cell_id, cell.task_id, cell.candidate, e.path, e.detail))
            continue
        if record is not None:
            records.append(record)
    return StoredRecords(tuple(records), tuple(unreadable))


def render_text(report: LandedTestReport) -> str:
    """The report as a preamble, then a column-aligned table: the control's row first, then each arm's."""
    rows = [_row(report.control, report.control_line, None, report.unmeasured.get(report.control, 0),
                 report.control_tag)]
    rows.extend(
        _row(line.candidate, line.arm, line.control, line.unmeasured_records, line.tag) for line in report.lines
    )
    return '\n\n'.join(('\n'.join(_preamble(report)), '\n'.join(render_fixed_table(_COLUMNS, rows)))) + '\n'


def _preamble(report: LandedTestReport) -> list[str]:
    audit = report.audit
    lines = [
        f"Production's landed tests, per arm against the control {report.control}",
        f'Pre-registered: {PREREGISTRATION}',
        'Shares are of the production tests the harness ran on the tasks an arm and the control both measured; '
        'harness gaps are counted apart, and not portable is never a failure.',
        f'Landed tasks with records: {report.tasks}',
        f'Audit: {audit.audited} measured, {audit.weakened} weakened ({_percent(audit.weakened_share)}), '
        f'ceiling {report.weakened_ceiling:.0%}' + (f': {audit.tag.value}' if audit.tag else ''),
    ]
    if report.unmeasured:
        detail = ', '.join(f'{candidate} {count}' for candidate, count in sorted(report.unmeasured.items()))
        lines.append(f'Incomplete: unmeasured arm records: {detail}')
    if report.base_unprovisioned:
        lines.append(f'Incomplete: tasks whose base commit failed to provision: {", ".join(report.base_unprovisioned)}')
    lines.extend(
        f'Incomplete: unreadable record of cell {gap.cell_id} ({gap.candidate}, task {gap.task_id}) {gap.path}: '
        f'{gap.detail}'
        for gap in report.unreadable
    )
    if report.skipped:
        detail = ', '.join(f'{skip.cell_id} ({skip.candidate}, task {skip.task_id}): {skip.reason.value}'
                           for skip in report.skipped)
        lines.append(f'Skipped cells: {detail}')
    if report.without_landed_tests:
        lines.append(f'Tasks without landed tests: {", ".join(report.without_landed_tests)}')
    return lines


def _row(
    name: str, shares: LandedTestShares, control: LandedTestShares | None, unmeasured: int, tag: AuditTag | None,
) -> dict[str, str]:
    return {
        'arm': name,
        'tasks': str(shares.tasks),
        'tests': str(shares.tests),
        'unmod': _percent(shares.pass_unmodified),
        'adapt': _percent(shares.pass_after_adaptation),
        'adapt only': _percent(shares.pass_adapted_only),
        'np': _percent(shares.not_portable),
        'fail': _percent(shares.behavioural_failure),
        'ctl unmod': _percent(None if control is None else control.pass_unmodified),
        'ctl adapt': _percent(None if control is None else control.pass_after_adaptation),
        'ctl np': _percent(None if control is None else control.not_portable),
        'ctl fail': _percent(None if control is None else control.behavioural_failure),
        'cannot run': str(shares.count(Disposition.STILL_CANNOT_RUN)),
        'hollowed': str(shares.count(Disposition.HOLLOWED)),
        'weakened': str(shares.count(Disposition.AUDIT_WEAKENED)),
        'adapter unmeasured': str(shares.count(Disposition.ADAPTER_UNMEASURED)),
        'harness gap': str(shares.harness_gaps),
        'base pass': str(shares.base_pass),
        'ran unmod': str(shares.ran_unmodified),
        'adapted': str(shares.adapted),
        'unmeasured arms': str(unmeasured),
        'tag': _NO_FIGURE if tag is None else tag.value,
    }


def _percent(share: float | None) -> str:
    return _NO_FIGURE if share is None else f'{share:.1%}'
