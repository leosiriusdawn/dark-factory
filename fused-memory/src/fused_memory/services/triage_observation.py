"""The typed, text-free evidence the write-triage shadow measures for one write.

Contract: ``plans/write-triage-shadow-prd.md`` §1 (what a trial captures) and
§6 (the baseline judge's timing and spend). The judge meter
(``server/write_triage_judge.py::JudgeMeter``), the observer
(``server/triage_observer.py``) and the store
(``services/triage_store.py::TriageStore``) all use these one definitions.
This module holds ids, digests, enum values and numbers only, and imports
no server module.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, TypeVar

_E = TypeVar('_E', bound=StrEnum)
_SHA256_HEX = re.compile(r'[0-9a-f]{64}')


def _require_count(name: str, value: object) -> None:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value < 0
    ):
        raise ValueError(f'{name} must be a non-negative int or None; got {value!r}')


def _require_seconds(name: str, value: object, *, optional: bool = False) -> None:
    if value is None and optional:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or math.isnan(value)
        or value < 0
    ):
        raise ValueError(f'{name} must be a non-negative number of seconds; got {value!r}')


@dataclass(frozen=True, slots=True)
class JudgeAttempt:
    """One judge call: its latency, the provider's usage, and why it failed if it did.

    The three token fields are all ``None`` exactly when no usage was read
    (a failed attempt, or an answer whose usage was unreadable);
    ``reasoning_tokens`` alone may also be ``None`` on a read usage.
    """

    latency_seconds: float
    input_tokens: int | None
    output_tokens: int | None
    reasoning_tokens: int | None
    failure: str | None

    def __post_init__(self) -> None:
        _require_seconds('latency_seconds', self.latency_seconds)
        for name in ('input_tokens', 'output_tokens', 'reasoning_tokens'):
            _require_count(name, getattr(self, name))
        if (self.input_tokens is None) != (self.output_tokens is None):
            raise ValueError(
                'input_tokens and output_tokens are read together; got '
                f'{self.input_tokens!r} and {self.output_tokens!r}',
            )
        if self.input_tokens is None and self.reasoning_tokens is not None:
            raise ValueError(
                f'reasoning_tokens={self.reasoning_tokens!r} without a read usage',
            )
        if self.failure is not None and (not isinstance(self.failure, str) or not self.failure):
            raise ValueError(f'failure must be an exception class name or None; got {self.failure!r}')

    @property
    def has_usage(self) -> bool:
        return self.input_tokens is not None


@dataclass(frozen=True, slots=True)
class JudgeMeasurement:
    """The baseline judge's cost for one write: every attempt, in order, and its budget."""

    judge_called: bool
    budget_seconds: float | None
    elapsed_seconds: float
    attempts: tuple[JudgeAttempt, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.judge_called, bool):
            raise ValueError(f'judge_called must be a bool; got {self.judge_called!r}')
        if self.budget_seconds is not None and (
            isinstance(self.budget_seconds, bool)
            or not isinstance(self.budget_seconds, int | float)
            or math.isnan(self.budget_seconds)
            or self.budget_seconds <= 0
        ):
            raise ValueError(f'budget_seconds must be positive or None; got {self.budget_seconds!r}')
        _require_seconds('elapsed_seconds', self.elapsed_seconds)
        object.__setattr__(self, 'attempts', tuple(self.attempts))
        for attempt in self.attempts:
            if not isinstance(attempt, JudgeAttempt):
                raise ValueError(f'attempts holds JudgeAttempt only; got {attempt!r}')
        if not self.judge_called and self.attempts:
            raise ValueError(
                f'a measurement without a judge call has no attempts; got {len(self.attempts)}',
            )


#: A write whose judge was never reached (outside the judged band, or triage off).
NO_JUDGE_CALL = JudgeMeasurement(
    judge_called=False, budget_seconds=None, elapsed_seconds=0.0, attempts=(),
)


# ---------------------------------------------------------------------------
# Mirrored vocabularies. Each mirrors a server enum value for value, so the
# store can persist and validate them without importing a server module;
# tests/test_triage_observer.py pins every mirror to its source.
# ---------------------------------------------------------------------------


class ObservedCallerControl(StrEnum):
    """Mirrors ``server/triage_candidate.py::CallerControl``."""

    ALLOW_NEAR_DUPLICATE = 'allow_near_duplicate'
    OWNS_ATTACH_KEYS = 'owns_attach_keys'
    DECLARES_SUPERSESSION = 'declares_supersession'
    COMPLETION_RECORD = 'completion_record'


class ObservedOutcome(StrEnum):
    """Mirrors the ``OUTCOME_*`` acks of ``server/write_triage.py`` a guarded decision can carry."""

    STORED = 'stored'
    RESTATED = 'restated'
    AMENDED = 'amended'
    CONTESTED = 'contested'


class ObservedFailOpenStage(StrEnum):
    """Mirrors ``server/write_triage.py::FailOpenStage``."""

    RETRIEVE = 'retrieve'
    JUDGE = 'judge'
    ATTACH_GUARD = 'attach_guard'
    ATTACH_WRITE = 'attach_write'
    ATTACH_NOT_DURABLE = 'attach_not_durable'
    UNWIRED_VERDICT = 'unwired_verdict'


class ObservedAttachRefusal(StrEnum):
    """Mirrors ``server/write_triage.py::AttachRefusal``."""

    BELOW_MIN_PARENT_COSINE = 'below_min_parent_cosine'
    HOIST_COSINE_GAP = 'hoist_cosine_gap'
    TARGET_COSINE_UNAVAILABLE = 'target_cosine_unavailable'


class ObservedAction(StrEnum):
    """Mirrors ``server/triage_candidate.py::CandidateAction``."""

    KEEP = 'keep'
    STANDALONE = 'standalone'
    STANDALONE_WITH_PREVIEW = 'standalone_with_preview'


class ObservedKeepReason(StrEnum):
    """Mirrors ``server/triage_candidate.py::KeepReason``."""

    CALLER_CONTROL = 'caller_control'
    NOT_ATTACHED = 'not_attached'
    RESTATEMENT = 'restatement'
    DISPUTE = 'dispute'
    STALE_TARGET = 'stale_target'
    AMBIGUOUS_TARGET = 'ambiguous_target'
    ABSENT_TEXT = 'absent_text'
    LONG_INPUT = 'long_input'
    CHECK_KEPT = 'check_kept'
    MALFORMED = 'malformed'
    INCOMPLETE = 'incomplete'
    MODEL_DRIFT = 'model_drift'
    MISSING_USAGE = 'missing_usage'
    THROTTLED = 'throttled'
    QUOTA_EXHAUSTED = 'quota_exhausted'
    AUTHENTICATION = 'authentication'
    LATE = 'late'
    TRANSPORT = 'transport'


class ObservedCheck(StrEnum):
    """Mirrors ``server/triage_candidate.py::Check``."""

    SHARED_CLAIM = 'A'
    INDEPENDENT_SUMMARIES = 'B'
    PROTECT_READER = 'P'


class ObservedFault(StrEnum):
    """Mirrors ``server/triage_candidate.py::CallFault``."""

    MALFORMED = 'malformed'
    INCOMPLETE = 'incomplete'
    MODEL_DRIFT = 'model_drift'
    MISSING_USAGE = 'missing_usage'
    THROTTLED = 'throttled'
    QUOTA_EXHAUSTED = 'quota_exhausted'
    AUTHENTICATION = 'authentication'
    LATE = 'late'
    TRANSPORT = 'transport'
    CANCELLED = 'cancelled'


class TargetState(StrEnum):
    """What the observer found when it re-read a write's final parent (PRD §1)."""

    #: The parent exists in the project and is itself top-level: the pair is kept.
    READ = 'read'
    #: The write attached to nothing, so there was no parent to read.
    NOT_ATTACHED = 'not_attached'
    MISSING = 'missing'
    #: The parent has since been filed under another record.
    REPARENTED = 'reparented'
    READ_FAILED = 'read_failed'


def _member(enum: type[_E], name: str, value: object) -> _E:
    try:
        return enum(value)
    except ValueError:
        raise ValueError(f'{name}={value!r} is not a {enum.__name__} value') from None


def _optional_member(enum: type[_E], name: str, value: object) -> _E | None:
    return None if value is None else _member(enum, name, value)


def _members(enum: type[_E], name: str, values: object) -> frozenset[_E]:
    if isinstance(values, str) or not isinstance(values, frozenset | set | list | tuple):
        raise ValueError(f'{name} must be a collection of {enum.__name__} values; got {values!r}')
    return frozenset(_member(enum, name, value) for value in values)


def _require_sha256(name: str, value: object) -> None:
    if not isinstance(value, str) or _SHA256_HEX.fullmatch(value) is None:
        raise ValueError(f'{name} must be 64 lowercase hex characters; got {value!r}')


def _require_optional_str(name: str, value: object) -> None:
    if value is not None and not isinstance(value, str):
        raise ValueError(f'{name} must be a str or None; got {value!r}')


def _require_finite(name: str, value: object) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        raise ValueError(f'{name} must be a finite number or None; got {value!r}')


def _require_bool(name: str, value: object) -> None:
    if not isinstance(value, bool):
        raise ValueError(f'{name} must be a bool; got {value!r}')


#: The codec's format version; a record written under another is refused.
CODEC_VERSION = 1
_VERSION_KEY = 'v'
#: How an unexpiring judge budget is spelled, since JSON has no infinity.
_UNBOUNDED = 'unbounded'


def _dumps(body: dict[str, Any]) -> str:
    return json.dumps({_VERSION_KEY: CODEC_VERSION, **body}, sort_keys=True, allow_nan=False)


def _loads(raw: str, record: str) -> dict[str, Any]:
    body = json.loads(raw)
    if not isinstance(body, dict) or body.pop(_VERSION_KEY, None) != CODEC_VERSION:
        raise ValueError(f'{record} JSON is not codec version {CODEC_VERSION}')
    return body


def _attempt_json(attempt: JudgeAttempt) -> dict[str, Any]:
    return {
        'latency_seconds': attempt.latency_seconds,
        'input_tokens': attempt.input_tokens,
        'output_tokens': attempt.output_tokens,
        'reasoning_tokens': attempt.reasoning_tokens,
        'failure': attempt.failure,
    }


def _judge_json(judge: JudgeMeasurement) -> dict[str, Any]:
    budget = judge.budget_seconds
    return {
        'judge_called': judge.judge_called,
        'budget_seconds': _UNBOUNDED if budget is not None and math.isinf(budget) else budget,
        'elapsed_seconds': judge.elapsed_seconds,
        'attempts': [_attempt_json(attempt) for attempt in judge.attempts],
    }


def _judge_of(body: Mapping[str, Any]) -> JudgeMeasurement:
    budget = body['budget_seconds']
    return JudgeMeasurement(
        judge_called=body['judge_called'],
        budget_seconds=math.inf if budget == _UNBOUNDED else budget,
        elapsed_seconds=body['elapsed_seconds'],
        attempts=tuple(JudgeAttempt(**attempt) for attempt in body['attempts']),
    )


def _sorted_values(values: frozenset[StrEnum]) -> list[str]:
    return sorted(value.value for value in values)


@dataclass(frozen=True, slots=True)
class TrialMeasures:
    """What the shadow measured for one write at offer time: ids, digests, enums and numbers.

    ``caller_controls`` non-empty means the caller steered the write, so the
    trial is an exclusion: counted, never evaluated or routed (PRD §1).

    ``fail_open_stage`` is the stage the band decision carried when triage
    returned it, captured before the write. It is not the stage the ack
    reports: the handler's own fail-opens (an unwired verdict before the
    offer, an attach write that fell back or did not land durably after it)
    are not here. Read a write-time fail-open from the settled receipt
    instead: ``canonical_id`` set with the trial's ``linked_parent_id`` None.
    """

    category: str
    caller_controls: frozenset[ObservedCallerControl]
    outcome: ObservedOutcome
    canonical_id: str | None
    source_id: str | None
    hoisted: bool
    similarity: float | None
    t_high: float | None
    t_low: float | None
    #: The band decision's stage at triage time, never a write-time fail-open; see the class docstring.
    fail_open_stage: ObservedFailOpenStage | None
    attach_refusals: frozenset[ObservedAttachRefusal]
    judge: JudgeMeasurement
    target_state: TargetState
    child_sha256: str
    settings_digest: str
    judge_model: str
    agent_id: str | None

    def __post_init__(self) -> None:
        coerce: dict[str, Callable[[object], object]] = {
            'caller_controls': lambda v: _members(ObservedCallerControl, 'caller_controls', v),
            'outcome': lambda v: _member(ObservedOutcome, 'outcome', v),
            'fail_open_stage': lambda v: _optional_member(
                ObservedFailOpenStage, 'fail_open_stage', v,
            ),
            'attach_refusals': lambda v: _members(ObservedAttachRefusal, 'attach_refusals', v),
            'target_state': lambda v: _member(TargetState, 'target_state', v),
        }
        for name, convert in coerce.items():
            object.__setattr__(self, name, convert(getattr(self, name)))
        if not isinstance(self.category, str) or not self.category:
            raise ValueError(f'category must be a non-empty str; got {self.category!r}')
        for name in ('canonical_id', 'source_id', 'agent_id'):
            _require_optional_str(name, getattr(self, name))
        _require_bool('hoisted', self.hoisted)
        for name in ('similarity', 't_high', 't_low'):
            _require_finite(name, getattr(self, name))
        if not isinstance(self.judge, JudgeMeasurement):
            raise ValueError(f'judge must be a JudgeMeasurement; got {self.judge!r}')
        _require_sha256('child_sha256', self.child_sha256)
        _require_sha256('settings_digest', self.settings_digest)
        if not isinstance(self.judge_model, str) or not self.judge_model:
            raise ValueError(f'judge_model must be a non-empty str; got {self.judge_model!r}')

    @property
    def excluded(self) -> bool:
        return bool(self.caller_controls)

    def to_json(self) -> str:
        return _dumps({
            'category': self.category,
            'caller_controls': _sorted_values(self.caller_controls),
            'outcome': self.outcome.value,
            'canonical_id': self.canonical_id,
            'source_id': self.source_id,
            'hoisted': self.hoisted,
            'similarity': self.similarity,
            't_high': self.t_high,
            't_low': self.t_low,
            'fail_open_stage': None if self.fail_open_stage is None else self.fail_open_stage.value,
            'attach_refusals': _sorted_values(self.attach_refusals),
            'judge': _judge_json(self.judge),
            'target_state': self.target_state.value,
            'child_sha256': self.child_sha256,
            'settings_digest': self.settings_digest,
            'judge_model': self.judge_model,
            'agent_id': self.agent_id,
        })

    @classmethod
    def from_json(cls, raw: str) -> TrialMeasures:
        body = _loads(raw, 'TrialMeasures')
        body['judge'] = _judge_of(body['judge'])
        return cls(**body)


@dataclass(frozen=True, slots=True)
class VerdictCall:
    """One candidate call as a verdict keeps it: no reply text."""

    check: ObservedCheck
    fault: ObservedFault | None
    passed: bool
    latency_seconds: float
    input_tokens: int | None
    output_tokens: int | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'check', _member(ObservedCheck, 'check', self.check))
        object.__setattr__(self, 'fault', _optional_member(ObservedFault, 'fault', self.fault))
        _require_bool('passed', self.passed)
        _require_seconds('latency_seconds', self.latency_seconds)
        for name in ('input_tokens', 'output_tokens'):
            _require_count(name, getattr(self, name))
        if self.passed and self.fault is not None:
            raise ValueError(f'a faulted call cannot pass; got fault={self.fault.value!r}')

    def as_json(self) -> dict[str, Any]:
        return {
            'check': self.check.value,
            'fault': None if self.fault is None else self.fault.value,
            'passed': self.passed,
            'latency_seconds': self.latency_seconds,
            'input_tokens': self.input_tokens,
            'output_tokens': self.output_tokens,
        }


@dataclass(frozen=True, slots=True)
class ShadowVerdict:
    """The candidate's decision on one settled trial, as the store keeps it."""

    action: ObservedAction
    keep_reason: ObservedKeepReason | None
    keep_check: ObservedCheck | None
    critical_path_seconds: float
    spend_usd: float
    spend_is_bound: bool
    policy_digest: str
    calls: tuple[VerdictCall, ...] = field(default=())

    def __post_init__(self) -> None:
        object.__setattr__(self, 'action', _member(ObservedAction, 'action', self.action))
        object.__setattr__(
            self, 'keep_reason', _optional_member(ObservedKeepReason, 'keep_reason', self.keep_reason),
        )
        object.__setattr__(
            self, 'keep_check', _optional_member(ObservedCheck, 'keep_check', self.keep_check),
        )
        if (self.action is ObservedAction.KEEP) != (self.keep_reason is not None):
            raise ValueError(
                f'a keep, and only a keep, names its reason; got action={self.action.value!r} '
                f'keep_reason={self.keep_reason!r}',
            )
        _require_seconds('critical_path_seconds', self.critical_path_seconds)
        _require_seconds('spend_usd', self.spend_usd)
        _require_bool('spend_is_bound', self.spend_is_bound)
        _require_sha256('policy_digest', self.policy_digest)
        object.__setattr__(self, 'calls', tuple(self.calls))
        for call in self.calls:
            if not isinstance(call, VerdictCall):
                raise ValueError(f'calls holds VerdictCall only; got {call!r}')

    def to_json(self) -> str:
        return _dumps({
            'action': self.action.value,
            'keep_reason': None if self.keep_reason is None else self.keep_reason.value,
            'keep_check': None if self.keep_check is None else self.keep_check.value,
            'critical_path_seconds': self.critical_path_seconds,
            'spend_usd': self.spend_usd,
            'spend_is_bound': self.spend_is_bound,
            'policy_digest': self.policy_digest,
            'calls': [call.as_json() for call in self.calls],
        })

    @classmethod
    def from_json(cls, raw: str) -> ShadowVerdict:
        body = _loads(raw, 'ShadowVerdict')
        body['calls'] = tuple(VerdictCall(**call) for call in body['calls'])
        return cls(**body)
