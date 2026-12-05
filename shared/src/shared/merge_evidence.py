"""The facts of one merge verify's verdict, as the lane records them.

The wire types of plans/merge-pool-batches-prd.md §6.2: what a verify
showed (``Evidence``), why it showed nothing (``NoEvidence``), and for a red
the checks that failed and whether they can be scanned (``FailingChecks``).
The "set exactly when" invariants are held at construction, so a decoded
value obeys them too. ``to_event_data`` gives the JSON-native form a
``merge_observation`` row stores; ``from_event_data`` decodes it and raises
``MergeEvidenceDecodeError`` naming the field path and value for an unknown
enum value or a missing or ill-typed field. A reader counts and skips a row
that raises rather than guessing at it.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, TypeVar

__all__ = [
    'Check',
    'CheckKind',
    'Evidence',
    'FailingChecks',
    'MergeEvidenceDecodeError',
    'MergeEvidenceViolation',
    'NoEvidence',
    'ScanBlocker',
    'VerdictFacts',
]


class Evidence(StrEnum):
    PASS = 'pass'
    RED = 'red'
    NONE = 'none'


class NoEvidence(StrEnum):
    TIMED_OUT = 'timed_out'
    INFRA = 'infra'
    TRIVIAL = 'trivial'
    SKIPPED = 'skipped'


class CheckKind(StrEnum):
    TEST = 'test'
    LINT = 'lint'
    TYPE = 'type'


class ScanBlocker(StrEnum):
    UNSCOPED_GATE = 'unscoped_gate'
    NO_CHECKS = 'no_checks'
    NO_IDS = 'no_ids'
    LEG_RED = 'leg_red'


class MergeEvidenceViolation(ValueError):
    """A value breaks a "set exactly when" invariant; the message names it and the values."""

    def __init__(self, invariant: str, what: str, values: str) -> None:
        super().__init__(f'{invariant}: {what} ({values})')
        self.invariant = invariant


class MergeEvidenceDecodeError(ValueError):
    """Event data that cannot be decoded; ``field`` is the dotted path of the bad value."""

    def __init__(self, field: str, value: object, problem: str) -> None:
        super().__init__(f'{field}: {problem} (value={value!r})')
        self.field = field
        self.value = value


def _require_set_exactly_when(
    invariant: str, *, is_set: bool, when: bool, condition: str, values: str
) -> None:
    if is_set != when:
        raise MergeEvidenceViolation(invariant, f'{invariant} is set exactly when {condition}', values)


@dataclass(frozen=True)
class Check:
    """One failing check: a test id (``TEST``) or a module's leg (``LINT``, ``TYPE``).

    ``module`` is None for a test id, which the scan maps to its module.
    """

    kind: CheckKind
    module: str | None
    test_id: str | None

    def __post_init__(self) -> None:
        is_test = self.kind is CheckKind.TEST
        values = f'kind={self.kind.value}, module={self.module!r}, test_id={self.test_id!r}'
        _require_set_exactly_when(
            'test_id', is_set=bool(self.test_id), when=is_test, condition='the kind is test', values=values
        )
        _require_set_exactly_when(
            'module', is_set=bool(self.module), when=not is_test, condition='the kind is a leg', values=values
        )

    def to_event_data(self) -> dict[str, Any]:
        return {'kind': self.kind.value, 'module': self.module, 'test_id': self.test_id}

    @classmethod
    def from_event_data(cls, data: Mapping[str, Any]) -> Check:
        return _decode_check(data, '')


@dataclass(frozen=True)
class FailingChecks:
    """The checks a red verify failed.

    ``complete`` is True when every module's test leg ran to a verdict;
    ``blocker`` is why this red cannot be scanned, None when it can.
    """

    checks: tuple[Check, ...]
    complete: bool
    blocker: ScanBlocker | None

    def to_event_data(self) -> dict[str, Any]:
        return {
            'checks': [check.to_event_data() for check in self.checks],
            'complete': self.complete,
            'blocker': None if self.blocker is None else self.blocker.value,
        }

    @classmethod
    def from_event_data(cls, data: Mapping[str, Any]) -> FailingChecks:
        return _decode_failing(data, '')


@dataclass(frozen=True)
class VerdictFacts:
    """What one verify's final result showed, how long it held the lane, and where it ran."""

    evidence: Evidence
    no_evidence: NoEvidence | None
    failing: FailingChecks | None
    duration_secs: float
    host: str

    def __post_init__(self) -> None:
        values = (
            f'evidence={self.evidence.value}, '
            f'no_evidence={None if self.no_evidence is None else self.no_evidence.value}, '
            f'failing={"set" if self.failing is not None else None}'
        )
        _require_set_exactly_when(
            'no_evidence',
            is_set=self.no_evidence is not None,
            when=self.evidence is Evidence.NONE,
            condition='the evidence is none',
            values=values,
        )
        _require_set_exactly_when(
            'failing',
            is_set=self.failing is not None,
            when=self.evidence is Evidence.RED,
            condition='the evidence is red',
            values=values,
        )

    def to_event_data(self) -> dict[str, Any]:
        return {
            'evidence': self.evidence.value,
            'no_evidence': None if self.no_evidence is None else self.no_evidence.value,
            'failing': None if self.failing is None else self.failing.to_event_data(),
            'duration_secs': self.duration_secs,
            'host': self.host,
        }

    @classmethod
    def from_event_data(cls, data: Mapping[str, Any]) -> VerdictFacts:
        _require_mapping(data, '')
        failing = _field(data, '', 'failing', (Mapping, type(None)))
        return cls(
            evidence=_member(Evidence, _field(data, '', 'evidence', (str,)), 'evidence'),
            no_evidence=_optional_member(NoEvidence, data, '', 'no_evidence'),
            failing=None if failing is None else _decode_failing(failing, 'failing'),
            duration_secs=float(_field(data, '', 'duration_secs', (int, float))),
            host=_field(data, '', 'host', (str,)),
        )


_E = TypeVar('_E', bound=StrEnum)


def _path(at: str, key: str) -> str:
    return f'{at}.{key}' if at else key


def _require_mapping(data: object, at: str) -> None:
    if not isinstance(data, Mapping):
        raise MergeEvidenceDecodeError(at or '<row>', data, 'expected a mapping')


def _field(data: Mapping[str, Any], at: str, key: str, types: tuple[type, ...]) -> Any:
    where = _path(at, key)
    if key not in data:
        raise MergeEvidenceDecodeError(where, None, 'missing')
    value = data[key]
    is_stray_bool = isinstance(value, bool) and bool not in types
    if is_stray_bool or not isinstance(value, types):
        raise MergeEvidenceDecodeError(where, value, f'expected {_type_names(types)}')
    return value


def _type_names(types: tuple[type, ...]) -> str:
    return ' or '.join('null' if t is type(None) else t.__name__ for t in types)


def _member(enum: type[_E], raw: str, where: str) -> _E:
    try:
        return enum(raw)
    except ValueError:
        raise MergeEvidenceDecodeError(
            where, raw, f'not a {enum.__name__} value ({", ".join(m.value for m in enum)})'
        ) from None


def _optional_member(enum: type[_E], data: Mapping[str, Any], at: str, key: str) -> _E | None:
    raw = _field(data, at, key, (str, type(None)))
    return None if raw is None else _member(enum, raw, _path(at, key))


def _decode_check(data: Mapping[str, Any], at: str) -> Check:
    _require_mapping(data, at)
    return Check(
        kind=_member(CheckKind, _field(data, at, 'kind', (str,)), _path(at, 'kind')),
        module=_field(data, at, 'module', (str, type(None))),
        test_id=_field(data, at, 'test_id', (str, type(None))),
    )


def _decode_failing(data: Mapping[str, Any], at: str) -> FailingChecks:
    _require_mapping(data, at)
    checks_at = _path(at, 'checks')
    raw_checks = _field(data, at, 'checks', (list, tuple))
    return FailingChecks(
        checks=tuple(_decode_check(raw, f'{checks_at}[{i}]') for i, raw in enumerate(raw_checks)),
        complete=_field(data, at, 'complete', (bool,)),
        blocker=_optional_member(ScanBlocker, data, at, 'blocker'),
    )
