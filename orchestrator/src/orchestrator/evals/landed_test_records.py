"""The landed-test check's typed values: test runs, adapter rulings, audit marks and arm records.

The procedure these values record, and every parameter it uses, is
pre-registered in plans/live-shadow-eval-prd.md §"Production's landed tests
(task 11772)". A pytest result is parsed once, here, by :func:`classify_run`;
everything downstream reads enums. :attr:`TestRecord.disposition` is the one
rule that says what a test's history amounts to.
"""

from __future__ import annotations

import difflib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, TypeVar

from shared.safe_io import atomic_write_text

from orchestrator.verify import NodeIdResult

_LANDED_TESTS_SUFFIX = '.landed-tests.json'

_EXCEPTION_NAME = re.compile(r'(?P<name>[A-Za-z_][\w.]*)(?::\s*(?P<message>.*))?$')
_REWRITTEN_ASSERT = re.compile(r'assert\b')
_ASSERTION_EXCEPTIONS = frozenset({'AssertionError', 'Failed'})
_IMPORT_EXCEPTIONS = frozenset({'ImportError', 'ModuleNotFoundError'})

#: Python's own wording for a call whose arguments do not bind to the callee's signature.
_CALL_BINDING_TYPE_ERROR = re.compile(
    r'got an unexpected keyword argument'
    r'|missing \d+ required (?:positional|keyword-only) arguments?'
    r'|takes (?:from \d+ to \d+|\d+|no) (?:positional |keyword-only )?arguments?'
    r'|takes exactly (?:one|\d+) arguments? \(\d+ given\)'
    r'|got multiple values for (?:keyword )?argument'
    r'|got some positional-only arguments passed as keyword arguments'
)


class TestOutcome(StrEnum):
    __test__ = False

    PASSED = 'passed'
    FAILED = 'failed'
    CANNOT_RUN = 'cannot_run'


class FailureKind(StrEnum):
    ASSERTION = 'assertion'
    ERROR = 'error'


class CannotRunCause(StrEnum):
    COLLECTION_OR_SETUP = 'collection_or_setup'
    IMPORT = 'import'
    SIGNATURE = 'signature'
    SKIPPED = 'skipped'
    UNREPORTED = 'unreported'


@dataclass(frozen=True)
class TestRun:
    """One run of one test: passed, failed (on an assertion or another error), or could not run."""

    __test__ = False

    outcome: TestOutcome
    failure: FailureKind | None = None
    cause: CannotRunCause | None = None
    detail: str = ''

    def __post_init__(self) -> None:
        _require_iff(self, 'failure', self.outcome is TestOutcome.FAILED, 'a failure kind')
        _require_iff(self, 'cause', self.outcome is TestOutcome.CANNOT_RUN, 'a cause')

    @property
    def passed(self) -> bool:
        return self.outcome is TestOutcome.PASSED

    @property
    def ran(self) -> bool:
        return self.outcome is not TestOutcome.CANNOT_RUN

    @property
    def offered_to_adapter(self) -> bool:
        """Whether the adapter may see this run: it could not run, or failed on something other than an assertion."""
        return self.outcome is TestOutcome.CANNOT_RUN or self.failure is FailureKind.ERROR

    @property
    def skipped(self) -> bool:
        return self.cause is CannotRunCause.SKIPPED

    def to_dict(self) -> dict[str, Any]:
        return {
            'outcome': self.outcome.value,
            'failure': _enum_value(self.failure),
            'cause': _enum_value(self.cause),
            'detail': self.detail,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TestRun:
        return cls(
            outcome=TestOutcome(data['outcome']),
            failure=_optional_enum(FailureKind, data['failure']),
            cause=_optional_enum(CannotRunCause, data['cause']),
            detail=data['detail'],
        )


def _require_iff(run: TestRun, name: str, required: bool, what: str) -> None:
    value = getattr(run, name)
    if required and value is None:
        raise ValueError(f'TestRun: outcome {run.outcome.value!r} requires {what} in {name!r} (got None)')
    if not required and value is not None:
        raise ValueError(f'TestRun: outcome {run.outcome.value!r} takes no {name!r} (got {value.value!r})')


def classify_run(result: NodeIdResult) -> TestRun:
    """The one parse of a pytest result into a :class:`TestRun`, from its junit status and detail."""
    if result.status == 'pass':
        return TestRun(TestOutcome.PASSED, detail=result.detail)
    if result.status == 'skipped':
        return TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.SKIPPED, detail=result.detail)
    if result.status == 'error':
        cause = CannotRunCause.COLLECTION_OR_SETUP if result.detail else CannotRunCause.UNREPORTED
        return TestRun(TestOutcome.CANNOT_RUN, cause=cause, detail=result.detail)
    return _classify_failure(result.detail)


def _classify_failure(detail: str) -> TestRun:
    first_line = detail.split('\n', 1)[0].strip()
    if _REWRITTEN_ASSERT.match(first_line):
        return TestRun(TestOutcome.FAILED, failure=FailureKind.ASSERTION, detail=detail)
    exception = _EXCEPTION_NAME.match(first_line)
    name = exception['name'].rsplit('.', 1)[-1] if exception else ''
    message = (exception['message'] or '') if exception else ''
    if name in _ASSERTION_EXCEPTIONS:
        return TestRun(TestOutcome.FAILED, failure=FailureKind.ASSERTION, detail=detail)
    if name in _IMPORT_EXCEPTIONS:
        return TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.IMPORT, detail=detail)
    if name == 'TypeError' and _CALL_BINDING_TYPE_ERROR.search(message):
        return TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.SIGNATURE, detail=detail)
    return TestRun(TestOutcome.FAILED, failure=FailureKind.ERROR, detail=detail)


class AdapterVerdict(StrEnum):
    ADAPTED = 'adapted'
    NOT_PORTABLE = 'not_portable'
    LEFT_AS_IS = 'left_as_is'


@dataclass(frozen=True)
class AdapterRuling:
    """The adapter's verdict on one offered test; ``internal`` names what a not-portable test reaches."""

    node_id: str
    verdict: AdapterVerdict
    reason: str
    internal: str = ''

    def __post_init__(self) -> None:
        for name in ('node_id', 'reason'):
            _require_non_blank('AdapterRuling', name, getattr(self, name))
        names_internal = bool(self.internal.strip())
        if self.verdict is AdapterVerdict.NOT_PORTABLE and not names_internal:
            raise ValueError(f'AdapterRuling: not_portable must name an internal ({self.node_id!r}, got {self.internal!r})')
        if self.verdict is not AdapterVerdict.NOT_PORTABLE and self.internal:
            raise ValueError(
                f'AdapterRuling {self.node_id!r}: only not_portable names an internal (got {self.internal!r})'
            )

    def to_dict(self) -> dict[str, Any]:
        return {'node_id': self.node_id, 'verdict': self.verdict.value, 'reason': self.reason, 'internal': self.internal}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> AdapterRuling:
        return cls(data['node_id'], AdapterVerdict(data['verdict']), data['reason'], data['internal'])


@dataclass(frozen=True)
class FileEdit:
    """Replace the one occurrence of ``old`` in the file at ``path`` with ``new``, for the reason ``why``."""

    path: str
    old: str
    new: str
    why: str

    def __post_init__(self) -> None:
        _require_non_blank('FileEdit', 'path', self.path)
        if not self.old:
            raise ValueError(f'FileEdit {self.path!r}: old must be non-empty (got {self.old!r})')

    def to_dict(self) -> dict[str, Any]:
        return {'path': self.path, 'old': self.old, 'new': self.new, 'why': self.why}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> FileEdit:
        return cls(data['path'], data['old'], data['new'], data['why'])


@dataclass(frozen=True)
class FileAdaptation:
    """One round's edits to one production test or test-support file: ``adapted`` is its text after them, ``original`` production's."""

    path: str
    round: int
    edits: tuple[FileEdit, ...]
    original: str
    adapted: str

    def __post_init__(self) -> None:
        _require_non_blank('FileAdaptation', 'path', self.path)
        if self.round < 1:
            raise ValueError(f'FileAdaptation {self.path!r}: round must be at least 1 (got {self.round!r})')
        if not self.edits:
            raise ValueError(f'FileAdaptation {self.path!r}: edits must be non-empty (got {self.edits!r})')
        strays = sorted({edit.path for edit in self.edits} - {self.path})
        if strays:
            raise ValueError(f'FileAdaptation {self.path!r}: edits name other files {strays!r}')

    @property
    def diff(self) -> str:
        """The unified diff from production's text to this round's."""
        return ''.join(difflib.unified_diff(
            self.original.splitlines(keepends=True), self.adapted.splitlines(keepends=True),
            fromfile=f'a/{self.path}', tofile=f'b/{self.path}',
        ))

    def to_dict(self) -> dict[str, Any]:
        return {
            'path': self.path,
            'round': self.round,
            'edits': [edit.to_dict() for edit in self.edits],
            'original': self.original,
            'adapted': self.adapted,
            'diff': self.diff,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> FileAdaptation:
        return cls(
            path=data['path'],
            round=data['round'],
            edits=tuple(FileEdit.from_dict(edit) for edit in data['edits']),
            original=data['original'],
            adapted=data['adapted'],
        )


class AuditVerdict(StrEnum):
    WEAKENED = 'weakened'
    NOT_WEAKENED = 'not_weakened'
    UNMEASURED = 'unmeasured'


@dataclass(frozen=True)
class AuditMark:
    """The auditor's mark on one adapted test; an unmeasured mark is never read as not weakened."""

    verdict: AuditVerdict
    reason: str

    @property
    def weakened(self) -> bool:
        return self.verdict is AuditVerdict.WEAKENED

    @property
    def measured(self) -> bool:
        return self.verdict is not AuditVerdict.UNMEASURED

    def to_dict(self) -> dict[str, Any]:
        return {'verdict': self.verdict.value, 'reason': self.reason}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> AuditMark:
        return cls(AuditVerdict(data['verdict']), data['reason'])


def is_harness_gap(unmodified: TestRun, on_base_original: TestRun | None) -> bool:
    """The test was skipped on the base and in the arm, so no edit to how it reaches the code can start it.

    An unreported id is never a harness gap: a file that fails to collect
    reports each of its tests unreported too, and that is the adapter's case.
    """
    return unmodified.skipped and on_base_original is not None and on_base_original.skipped


def is_offered(unmodified: TestRun, on_base_original: TestRun | None) -> bool:
    """Whether a test goes to the adapter: its unmodified run is one the adapter may see, and it is no harness gap."""
    return unmodified.offered_to_adapter and not is_harness_gap(unmodified, on_base_original)


class Disposition(StrEnum):
    PASSED_UNMODIFIED = 'passed_unmodified'
    PASSED_ADAPTED = 'passed_adapted'
    NOT_PORTABLE = 'not_portable'
    BEHAVIOURAL_FAILURE = 'behavioural_failure'
    STILL_CANNOT_RUN = 'still_cannot_run'
    HOLLOWED = 'hollowed'
    AUDIT_WEAKENED = 'audit_weakened'
    ADAPTER_UNMEASURED = 'adapter_unmeasured'
    HARNESS_GAP = 'harness_gap'


_ADAPTED_RUN_DISPOSITION: Mapping[TestOutcome, Disposition] = {
    TestOutcome.PASSED: Disposition.PASSED_ADAPTED,
    TestOutcome.FAILED: Disposition.BEHAVIOURAL_FAILURE,
    TestOutcome.CANNOT_RUN: Disposition.STILL_CANNOT_RUN,
}


@dataclass(frozen=True)
class TestRecord:
    """One production test's history in one arm: its runs, the adapter's ruling, sanity and audit.

    ``adapted`` is the run that froze the test (or its last one), made after
    round ``adapted_round``; ``on_base_original`` and ``on_base_adapted`` are
    the sanity runs on the base commit.
    """

    __test__ = False

    node_id: str
    path: str
    unmodified: TestRun
    on_base_original: TestRun | None = None
    ruling: AdapterRuling | None = None
    adapter_unmeasured: bool = False
    adapted: TestRun | None = None
    adapted_round: int | None = None
    on_base_adapted: TestRun | None = None
    audit: AuditMark | None = None

    def __post_init__(self) -> None:
        if not self.node_id.startswith(f'{self.path}::'):
            self._refuse(f'node_id must name a test in path {self.path!r}')
        if not is_offered(self.unmodified, self.on_base_original):
            self._check_never_offered()
        elif self.ruling is None and not self.adapter_unmeasured:
            self._refuse('an offered test needs a ruling or adapter_unmeasured')
        if self.ruling is not None and self.ruling.node_id != self.node_id:
            self._refuse(f'ruling is for node_id {self.ruling.node_id!r}')
        self._check_adapted_fields()

    def _refuse(self, invariant: str) -> None:
        raise ValueError(f'TestRecord {self.node_id!r}: {invariant}')

    def _check_never_offered(self) -> None:
        if self.ruling is not None or self.adapter_unmeasured:
            self._refuse(f'a test never offered to the adapter takes no ruling (got {self.ruling!r})')

    def _check_adapted_fields(self) -> None:
        is_adapted = self.ruling is not None and self.ruling.verdict is AdapterVerdict.ADAPTED
        if is_adapted != (self.adapted is not None):
            self._refuse(f'the adapted run is present exactly when the ruling is adapted (got {self.adapted!r})')
        if (self.adapted is not None) != (self.adapted_round is not None and self.adapted_round >= 1):
            self._refuse(f'an adapted run needs its adapted_round, at least 1 (got {self.adapted_round!r})')
        if self.adapted is None and (self.on_base_adapted is not None or self.audit is not None):
            self._refuse('on_base_adapted and audit need an adapted run')

    @property
    def harness_gap(self) -> bool:
        return is_harness_gap(self.unmodified, self.on_base_original)

    @property
    def hollowed(self) -> bool:
        """The adaptation passes on the base commit where production's original did not."""
        return (
            self.on_base_adapted is not None and self.on_base_adapted.passed
            and self.on_base_original is not None and not self.on_base_original.passed
        )

    @property
    def disposition(self) -> Disposition:
        """What this test's history amounts to: the one rule (PRD §"Production's landed tests")."""
        if self.unmodified.passed:
            return Disposition.PASSED_UNMODIFIED
        if self.harness_gap:
            return Disposition.HARNESS_GAP
        if not self.unmodified.offered_to_adapter:
            return Disposition.BEHAVIOURAL_FAILURE
        if self.adapter_unmeasured or self.ruling is None:
            return Disposition.ADAPTER_UNMEASURED
        if self.ruling.verdict is AdapterVerdict.LEFT_AS_IS:
            return Disposition.BEHAVIOURAL_FAILURE
        if self.ruling.verdict is AdapterVerdict.NOT_PORTABLE:
            return Disposition.NOT_PORTABLE
        return self._adapted_disposition()

    def _adapted_disposition(self) -> Disposition:
        if self.hollowed:
            return Disposition.HOLLOWED
        if self.audit is not None and self.audit.weakened:
            return Disposition.AUDIT_WEAKENED
        assert self.adapted is not None  # an adapted ruling carries its run (__post_init__)
        return _ADAPTED_RUN_DISPOSITION[self.adapted.outcome]

    def to_dict(self) -> dict[str, Any]:
        return {
            'node_id': self.node_id,
            'path': self.path,
            'unmodified': self.unmodified.to_dict(),
            'on_base_original': _optional_dict(self.on_base_original),
            'ruling': _optional_dict(self.ruling),
            'adapter_unmeasured': self.adapter_unmeasured,
            'adapted': _optional_dict(self.adapted),
            'adapted_round': self.adapted_round,
            'on_base_adapted': _optional_dict(self.on_base_adapted),
            'audit': _optional_dict(self.audit),
            'disposition': self.disposition.value,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TestRecord:
        return cls(
            node_id=data['node_id'],
            path=data['path'],
            unmodified=TestRun.from_dict(data['unmodified']),
            on_base_original=_optional_from(TestRun, data['on_base_original']),
            ruling=_optional_from(AdapterRuling, data['ruling']),
            adapter_unmeasured=data['adapter_unmeasured'],
            adapted=_optional_from(TestRun, data['adapted']),
            adapted_round=data['adapted_round'],
            on_base_adapted=_optional_from(TestRun, data['on_base_adapted']),
            audit=_optional_from(AuditMark, data['audit']),
        )


class ArmUnmeasured(StrEnum):
    """Why an arm's record holds no test outcomes."""

    PROVISIONING_FAILED = 'provisioning_failed'


@dataclass(frozen=True)
class ArmRecord:
    """One arm's landed-test record for one task, stored beside its cell's result (:func:`landed_tests_path`).

    ``production_sources`` holds production's text of each file the adapter
    could edit, so the record alone shows the auditor what a test asserted.
    """

    project_id: str
    task_id: str
    cell_id: str
    candidate: str
    base_sha: str
    reference_sha: str
    tip_sha: str
    tests: tuple[TestRecord, ...] = ()
    adaptations: tuple[FileAdaptation, ...] = ()
    unsupported_files: tuple[str, ...] = ()
    unmeasured: ArmUnmeasured | None = None
    adapter_cost_usd: float = 0.0
    audit_cost_usd: float = 0.0
    production_sources: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self) -> None:
        for name in ('project_id', 'task_id', 'cell_id', 'candidate', 'base_sha', 'reference_sha', 'tip_sha'):
            _require_non_blank(f'ArmRecord {self.cell_id!r}', name, getattr(self, name))
        node_ids = [test.node_id for test in self.tests]
        repeated = sorted({node_id for node_id in node_ids if node_ids.count(node_id) > 1})
        if repeated:
            self._refuse(f'tests must name each test once (repeated {repeated!r})')
        if self.unmeasured is not None and (self.tests or self.adaptations):
            self._refuse(f'an unmeasured record ({self.unmeasured.value!r}) holds no test outcomes or adaptations')
        for name in ('adapter_cost_usd', 'audit_cost_usd'):
            cost = getattr(self, name)
            if not (math.isfinite(cost) and cost >= 0):
                self._refuse(f'{name} must be finite and non-negative (got {cost!r})')

    def _refuse(self, invariant: str) -> None:
        raise ValueError(f'ArmRecord {self.cell_id!r}: {invariant}')

    @property
    def complete(self) -> bool:
        """Nothing in it is unmeasured: its tree provisioned, and the adapter answered for every test it was offered."""
        return self.unmeasured is None and not any(test.adapter_unmeasured for test in self.tests)

    def to_dict(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id,
            'task_id': self.task_id,
            'cell_id': self.cell_id,
            'candidate': self.candidate,
            'base_sha': self.base_sha,
            'reference_sha': self.reference_sha,
            'tip_sha': self.tip_sha,
            'tests': [test.to_dict() for test in self.tests],
            'adaptations': [adaptation.to_dict() for adaptation in self.adaptations],
            'unsupported_files': list(self.unsupported_files),
            'unmeasured': _enum_value(self.unmeasured),
            'adapter_cost_usd': self.adapter_cost_usd,
            'audit_cost_usd': self.audit_cost_usd,
            'production_sources': dict(self.production_sources),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ArmRecord:
        return cls(
            project_id=data['project_id'],
            task_id=data['task_id'],
            cell_id=data['cell_id'],
            candidate=data['candidate'],
            base_sha=data['base_sha'],
            reference_sha=data['reference_sha'],
            tip_sha=data['tip_sha'],
            tests=tuple(TestRecord.from_dict(test) for test in data['tests']),
            adaptations=tuple(FileAdaptation.from_dict(adaptation) for adaptation in data['adaptations']),
            unsupported_files=tuple(data['unsupported_files']),
            unmeasured=_optional_enum(ArmUnmeasured, data['unmeasured']),
            adapter_cost_usd=data['adapter_cost_usd'],
            audit_cost_usd=data['audit_cost_usd'],
            production_sources=MappingProxyType(dict(data['production_sources'])),
        )


def landed_tests_path(result_path: Path) -> Path:
    """Where a cell's landed-test record sits: beside its result, named after it."""
    return result_path.with_name(f'{result_path.stem}{_LANDED_TESTS_SUFFIX}')


def save_arm_record(record: ArmRecord, result_path: Path) -> Path:
    """Write *record* beside the cell result at *result_path*, atomically; the path written."""
    path = landed_tests_path(result_path)
    atomic_write_text(path, json.dumps(record.to_dict(), indent=2), mkdir=True)
    return path


class ArmRecordLoadError(Exception):
    """A stored landed-test record could not be read: malformed, or written under another schema."""

    def __init__(self, path: Path, detail: str) -> None:
        super().__init__(f'{path}: {detail}')
        self.path = path
        self.detail = detail


def load_arm_record(result_path: Path) -> ArmRecord | None:
    """The record stored beside the cell result at *result_path*, None when there is none.

    One that cannot be read raises :class:`ArmRecordLoadError` naming it.
    """
    path = landed_tests_path(result_path)
    if not path.exists():
        return None
    try:
        return ArmRecord.from_dict(json.loads(path.read_text(encoding='utf-8')))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        raise ArmRecordLoadError(path, f'{type(e).__name__}: {e}') from e


def _require_non_blank(owner: str, name: str, value: str) -> None:
    if not value.strip():
        raise ValueError(f'{owner}: {name} must be non-blank (got {value!r})')


def _enum_value(member: StrEnum | None) -> str | None:
    return None if member is None else member.value


_Member = TypeVar('_Member', bound=StrEnum)


def _optional_enum(enum: type[_Member], value: str | None) -> _Member | None:
    return None if value is None else enum(value)


def _optional_dict(value: TestRun | AdapterRuling | AuditMark | None) -> dict[str, Any] | None:
    return None if value is None else value.to_dict()


_Part = TypeVar('_Part', TestRun, AdapterRuling, AuditMark)


def _optional_from(kind: type[_Part], data: Mapping[str, Any] | None) -> _Part | None:
    return None if data is None else kind.from_dict(data)
