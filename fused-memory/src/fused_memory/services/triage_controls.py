"""The rollout controller's I/O-free control vocabulary (PRD plans/write-triage-shadow-prd.md §§5–6, leaf η).

The records ``services/triage_control_store.py`` keeps, as
``services/triage_evidence.py`` is to ``services/triage_store.py``. Nothing
here holds note text: a beat's detail is numbers, booleans, enum values and
ids only, checked by :func:`require_text_free`. Operations:
``OPERATIONS.md`` §"Write-triage rollout controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import Any, Final

from fused_memory.services.triage_evidence import TransitionCause

#: An id, an enum value or an ISO instant: no whitespace, bounded. Anything else is text.
_ID: Final = re.compile(r'[A-Za-z0-9_.:+/@#\-]{1,128}')
#: How deep a beat's detail may nest.
_MAX_DEPTH: Final = 4


class Pulse(StrEnum):
    """Whose liveness a beat witnesses."""

    WORKER = 'worker'
    PRODUCER = 'producer'
    RENDERERS = 'renderers'
    #: The latest rollout evaluation: its outcome, what it applied, any hold and the timeouts counted.
    EVALUATION = 'evaluation'


class ControlFault(StrEnum):
    """A sticky fault: once latched for an epoch, overrides stay off and the epoch stops."""

    STORE_LOST = 'store_lost'
    AUTH_LOST = 'auth_lost'
    PROBE_FAILURES = 'probe_failures'
    SATURATION = 'saturation'
    DRIFT = 'drift'
    UNTRUSTED_EPOCH = 'untrusted_epoch'
    INLINE_OVERRUN = 'inline_overrun'
    EVIDENCE_EXPIRED = 'evidence_expired'


class StopReason(StrEnum):
    """Who latched a stop: an operator, the gates' decision, or a latched fault."""

    OPERATOR = 'operator'
    GATES = 'gates'
    FAULT = 'fault'


class AlertKind(StrEnum):
    STOP = 'stop'
    FAULT = 'fault'
    WATCH = 'watch'


class ControlRefusal(StrEnum):
    """Why a control write changed nothing."""

    NOT_LATCHED = 'not_latched'
    STALE_EPOCH = 'stale_epoch'
    FREEZE_CONFLICT = 'freeze_conflict'


def _detail_value(value: Any, path: str, depth: int) -> Any:
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, Enum):
        return _detail_value(value.value, path, depth)
    if isinstance(value, str):
        if not _ID.fullmatch(value):
            raise ValueError(f'beat detail {path} holds text, not an id or an enum value')
        return value
    if depth >= _MAX_DEPTH:
        raise ValueError(f'beat detail {path} nests deeper than {_MAX_DEPTH}')
    if isinstance(value, Mapping):
        return {
            _detail_key(key, path): _detail_value(item, f'{path}.{key}', depth + 1)
            for key, item in value.items()
        }
    if isinstance(value, list | tuple):
        return [_detail_value(item, f'{path}[{index}]', depth + 1) for index, item in enumerate(value)]
    raise ValueError(f'beat detail {path} holds a {type(value).__name__}')


def _detail_key(key: Any, path: str) -> str:
    key = key.value if isinstance(key, Enum) else key
    if not isinstance(key, str) or not _ID.fullmatch(key):
        raise ValueError(f'beat detail {path} has a key that is not an id')
    return key


def require_text_free(detail: Mapping[str, Any]) -> dict[str, Any]:
    """*detail* as plain JSON values, or ValueError naming the first path that holds text."""
    return {_detail_key(key, ''): _detail_value(value, str(key), 1) for key, value in detail.items()}


@dataclass(frozen=True, slots=True)
class StopFlag:
    """The independent stop: latched once, cleared only by a rearm naming its epoch."""

    epoch_id: str
    cause: TransitionCause
    reason: StopReason
    at: datetime
    report_id: str | None = None


@dataclass(frozen=True, slots=True)
class StopLatch:
    """What :meth:`TriageControlStore.latch_stop` did: *flag* is the one standing."""

    latched: bool
    flag: StopFlag


@dataclass(frozen=True, slots=True)
class FaultRecord:
    fault: ControlFault
    epoch_id: str
    first_at: datetime
    last_at: datetime
    count: int


@dataclass(frozen=True, slots=True)
class Beat:
    pulse: Pulse
    at: datetime
    detail: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class AlertRecord:
    """One outbox row; *last_error* is an exception class name, never a message."""

    dedup_key: str
    kind: AlertKind
    epoch_id: str | None
    report_id: str | None
    enqueued_at: datetime
    next_attempt_at: datetime
    attempts: int = 0
    last_error: str | None = None
    escalation_id: str | None = None
    delivered_at: datetime | None = None
    reminded_at: datetime | None = None
    resolved_at: datetime | None = None
    #: Text-free facts the escalation renders (observed vs required, counts), stored at enqueue.
    facts: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class EpochFreeze:
    """What an epoch was armed under; any later difference is drift, which stops it."""

    settings_digest: str
    embedder_provider: str
    embedder_model: str
    embedder_dimensions: int
    candidate_policy_digest: str
    gate_policy_digest: str
    renderer_version: int
    adjudicator_fingerprint: str
    project_scope: frozenset[str]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'project_scope', frozenset(self.project_scope))

    def as_record(self) -> dict[str, Any]:
        return {
            'settings_digest': self.settings_digest,
            'embedder_provider': self.embedder_provider,
            'embedder_model': self.embedder_model,
            'embedder_dimensions': self.embedder_dimensions,
            'candidate_policy_digest': self.candidate_policy_digest,
            'gate_policy_digest': self.gate_policy_digest,
            'renderer_version': self.renderer_version,
            'adjudicator_fingerprint': self.adjudicator_fingerprint,
            'project_scope': sorted(self.project_scope),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> EpochFreeze:
        return cls(**{**record, 'project_scope': frozenset(record['project_scope'])})


@dataclass(frozen=True, slots=True)
class EvaluationCarry:
    """What one evaluation hands the next: the phase's cut, refusal first-seen and the prior ops.

    *refusals* maps an ``AuditRefusal`` value to when it was first seen; *ops*
    are ``CohortOp.as_record`` dicts, read back with ``CohortOp.from_record``
    by the server-side evaluation, so this layer never imports maintenance.
    """

    epoch_id: str
    phase_version: int
    cut: datetime | None = None
    refusals: Mapping[str, datetime] = field(default_factory=lambda: MappingProxyType({}))
    ops: tuple[Mapping[str, Any], ...] = ()
