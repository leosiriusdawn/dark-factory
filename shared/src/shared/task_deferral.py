"""The one definition of a deferral hold: what ends it, who ends it, and what bounds it.

Contract: plans/deferral-flip-condition-prd.md §5.1 and decisions 1, 2, 5, 9 and 10.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Any, Final, Literal, TypedDict, get_type_hints

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    RootModel,
    StringConstraints,
    TypeAdapter,
    ValidationError,
)
from pydantic_core import ErrorDetails, PydanticCustomError

from shared.escalation_layout import TERMINAL_STATUS_NAMES
from shared.process_identity import Liveness, ProcessIdentity
from shared.task_statuses import TaskStatus

__all__ = [
    'CALLER_KINDS',
    'CONDITION_MAX_CHARS',
    'ESCALATION_ID_MAX_CHARS',
    'DEFAULT_GRACE_SECS',
    'DEFAULT_SWEEP_INTERVAL_SECS',
    'GRACE_BOUNDS',
    'LAPSE_OVERDUE_AFTER_SECS',
    'MIGRATION_ONLY_KINDS',
    'REASON_MAX_CHARS',
    'STALE_CONDITION_AFTER_SECS',
    'STALE_PLANNING_AFTER_SECS',
    'CarriedByDeferral',
    'CarriedByRequest',
    'Deferral',
    'DeferralInvalid',
    'DeferralInvalidReason',
    'DeferralKind',
    'DeferralRecord',
    'DeferralRefusalCode',
    'DeferralRequest',
    'EscalationState',
    'HeldBySessionDeferral',
    'HeldBySessionRequest',
    'InvalidRecord',
    'LapseCause',
    'LegacyUnknownDeferral',
    'LegacyUnknownRequest',
    'NeedsHumanReason',
    'PlanningDeferral',
    'UntilConditionDeferral',
    'UntilConditionRequest',
    'UntilEscalationDeferral',
    'UntilEscalationRequest',
    'escalation_state_of',
    'lapse_cause',
    'needs_human',
    'parse_record',
    'parse_request',
    'parse_utc_timestamp',
    'planning_commit_releases',
    'record_to_json',
    'stamp',
]


class DeferralKind(StrEnum):
    CARRIED_BY = 'carried_by'
    UNTIL_CONDITION = 'until_condition'
    HELD_BY_SESSION = 'held_by_session'
    PLANNING = 'planning'
    LEGACY_UNKNOWN = 'legacy_unknown'
    UNTIL_ESCALATION = 'until_escalation'


CALLER_KINDS: Final = frozenset(
    {
        DeferralKind.CARRIED_BY,
        DeferralKind.UNTIL_CONDITION,
        DeferralKind.HELD_BY_SESSION,
        DeferralKind.UNTIL_ESCALATION,
    }
)
MIGRATION_ONLY_KINDS: Final = frozenset({DeferralKind.LEGACY_UNKNOWN})
_SERVER_ONLY_KINDS: Final = frozenset(DeferralKind) - CALLER_KINDS - MIGRATION_ONLY_KINDS


class DeferralInvalidReason(StrEnum):
    """PRD §5.3's deferral_invalid codes, plus INVALID_VALUE for a wrong-typed or unparseable value."""

    UNKNOWN_KIND = 'unknown_kind'
    MISSING_FIELD = 'missing_field'
    FIELD_NOT_ALLOWED = 'field_not_allowed'
    SERVER_ONLY_KIND = 'server_only_kind'
    HOLDER_NOT_LIVE = 'holder_not_live'
    HOLDER_NOT_SESSION = 'holder_not_session'
    HOLDER_UNVERIFIABLE = 'holder_unverifiable'
    CARRIER_NOT_FOUND = 'carrier_not_found'
    CARRIER_IS_SELF = 'carrier_is_self'
    ESCALATION_NOT_FOUND = 'escalation_not_found'
    ESCALATION_NOT_PENDING = 'escalation_not_pending'
    EXPIRES_AT_NOT_FUTURE = 'expires_at_not_future'
    GRACE_OUT_OF_RANGE = 'grace_out_of_range'
    TEXT_TOO_LONG = 'text_too_long'
    STATUS_NOT_DEFERRED = 'status_not_deferred'
    NOT_PLANNING_HOLD = 'not_planning_hold'
    CAS_NEEDS_SINGLE_ID = 'cas_needs_single_id'
    INVALID_VALUE = 'invalid_value'


class DeferralRefusalCode(StrEnum):
    """PRD §5.3's `error` codes: the wire vocabulary of every deferral refusal."""

    REQUIRED = 'deferral_required'
    INVALID = 'deferral_invalid'
    CHANGED = 'deferral_changed'
    WRITE_AUTHORITY = 'deferral_write_authority'


class LapseCause(StrEnum):
    EXPIRED = 'expired'
    HOLDER_LOST = 'holder_lost'


class NeedsHumanReason(StrEnum):
    MISSING_RECORD = 'missing_record'
    INVALID_RECORD = 'invalid_record'
    LEGACY_UNKNOWN = 'legacy_unknown'
    CLOSABLE = 'closable'
    ORPHANED = 'orphaned'
    CARRIER_MISSING = 'carrier_missing'
    STALE_PLANNING = 'stale_planning'
    STALE_CONDITION = 'stale_condition'
    EXPIRY_OVERDUE = 'expiry_overdue'
    HOLDER_DEAD = 'holder_dead'
    HOLDER_OTHER_HOST = 'holder_other_host'
    LIVENESS_UNKNOWN = 'liveness_unknown'
    ESCALATION_RULED = 'escalation_ruled'
    ESCALATION_MISSING = 'escalation_missing'
    ESCALATION_UNKNOWN = 'escalation_unknown'


class EscalationState(StrEnum):
    """What an until_escalation hold's escalation reads as: still a live question, or not."""

    PENDING = 'pending'
    RULED = 'ruled'
    NOT_FOUND = 'not_found'


def escalation_state_of(status: str) -> EscalationState:
    """An escalation record's status as a hold reads it: ruled iff the status is terminal."""
    return EscalationState.RULED if status in TERMINAL_STATUS_NAMES else EscalationState.PENDING


DEFAULT_GRACE_SECS: Final = 7200
GRACE_BOUNDS: Final = (600, 86400)
STALE_PLANNING_AFTER_SECS: Final = 86400
STALE_CONDITION_AFTER_SECS: Final = 30 * 86400
DEFAULT_SWEEP_INTERVAL_SECS: Final = 60
LAPSE_OVERDUE_AFTER_SECS: Final = 2 * DEFAULT_SWEEP_INTERVAL_SECS
CONDITION_MAX_CHARS: Final = 500
REASON_MAX_CHARS: Final = 2000
ESCALATION_ID_MAX_CHARS: Final = 200
_ESCALATION_ID_SHAPE: Final = re.compile(r'esc-[A-Za-z0-9._:-]+')
"""The characters escalation ids are minted from: no path separator, and no glob metacharacter
for ``EscalationQueue``'s archive ``rglob`` to expand into another record."""


def parse_utc_timestamp(value: str | datetime) -> datetime:
    """ISO-8601 text or a datetime, as an aware UTC datetime; a naive value is read as UTC."""
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime):
        raise ValueError(f'expected an ISO-8601 string or a datetime, got {value!r}')
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _utc_timestamp_field(value: Any) -> datetime:
    try:
        return parse_utc_timestamp(value)
    except ValueError as exc:
        raise PydanticCustomError('invalid_value', '{error}', {'error': str(exc)}) from exc


def _non_blank(text: str) -> str:
    if not text.strip():
        raise PydanticCustomError('missing_field', 'must not be blank')
    return text


def _escalation_id_shaped(text: str) -> str:
    if _ESCALATION_ID_SHAPE.fullmatch(text) is None:
        raise PydanticCustomError(
            'invalid_value', 'must be esc- followed by letters, digits, ".", "_", ":" or "-"'
        )
    return text


def _within_grace_bounds(secs: int) -> int:
    low, high = GRACE_BOUNDS
    if not low <= secs <= high:
        raise PydanticCustomError(
            'grace_out_of_range',
            'must be within {low}..{high} seconds',
            {'low': low, 'high': high},
        )
    return secs


def _decimal_text_as_int(value: Any) -> Any:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    return value


_HOLDER_FIELDS: Final = {
    name: TypeAdapter(field_type) for name, field_type in get_type_hints(ProcessIdentity).items()
}


def _exactly_typed_holder(value: Any) -> Any:
    if isinstance(value, Mapping):
        for name, field in _HOLDER_FIELDS.items():
            if name in value:
                field.validate_python(value[name], strict=True)
    return value


UtcTimestamp = Annotated[datetime, BeforeValidator(_utc_timestamp_field)]
ConditionText = Annotated[
    str, StringConstraints(max_length=CONDITION_MAX_CHARS), AfterValidator(_non_blank)
]
ReasonText = Annotated[str, StringConstraints(max_length=REASON_MAX_CHARS)]
EscalationId = Annotated[
    str,
    StringConstraints(max_length=ESCALATION_ID_MAX_CHARS),
    AfterValidator(_non_blank),
    AfterValidator(_escalation_id_shaped),
]
GraceSecs = Annotated[int, Field(strict=True), AfterValidator(_within_grace_bounds)]
PositiveId = Annotated[int, Field(strict=True, gt=0)]
TaskId = Annotated[PositiveId, BeforeValidator(_decimal_text_as_int)]
StoredHolder = Annotated[ProcessIdentity, BeforeValidator(_exactly_typed_holder)]


class _DeferralRequestBase(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')

    reason: ReasonText | None = None


class CarriedByRequest(_DeferralRequestBase):
    kind: Literal[DeferralKind.CARRIED_BY] = DeferralKind.CARRIED_BY
    carrier_task_id: TaskId


class UntilConditionRequest(_DeferralRequestBase):
    kind: Literal[DeferralKind.UNTIL_CONDITION] = DeferralKind.UNTIL_CONDITION
    condition: ConditionText
    expires_at: UtcTimestamp | None = None


class HeldBySessionRequest(_DeferralRequestBase):
    kind: Literal[DeferralKind.HELD_BY_SESSION] = DeferralKind.HELD_BY_SESSION
    holder_pid: PositiveId
    grace_secs: GraceSecs = DEFAULT_GRACE_SECS


class UntilEscalationRequest(_DeferralRequestBase):
    kind: Literal[DeferralKind.UNTIL_ESCALATION] = DeferralKind.UNTIL_ESCALATION
    escalation_id: EscalationId


class LegacyUnknownRequest(_DeferralRequestBase):
    kind: Literal[DeferralKind.LEGACY_UNKNOWN] = DeferralKind.LEGACY_UNKNOWN


DeferralRequest = Annotated[
    CarriedByRequest
    | UntilConditionRequest
    | HeldBySessionRequest
    | UntilEscalationRequest
    | LegacyUnknownRequest,
    Field(discriminator='kind'),
]
_REQUEST_ADAPTER: Final = TypeAdapter(DeferralRequest)


class DeferralInvalid(Exception):
    """A deferral the caller may not set, with the reason code, field and value that say why."""

    def __init__(self, reason: DeferralInvalidReason, field: str, value: object) -> None:
        super().__init__(f'deferral_invalid {reason.value}: {field}={value!r}')
        self.reason = reason
        self.field = field
        self.value = value


_ERROR_TYPE_REASONS: Final[Mapping[str, DeferralInvalidReason]] = {
    'union_tag_invalid': DeferralInvalidReason.UNKNOWN_KIND,
    'union_tag_not_found': DeferralInvalidReason.MISSING_FIELD,
    'missing': DeferralInvalidReason.MISSING_FIELD,
    'extra_forbidden': DeferralInvalidReason.FIELD_NOT_ALLOWED,
    'string_too_long': DeferralInvalidReason.TEXT_TOO_LONG,
    **{reason.value: reason for reason in DeferralInvalidReason},
}


def _refusal(error: ErrorDetails, raw: Mapping[Any, Any]) -> DeferralInvalid:
    reason = _ERROR_TYPE_REASONS.get(error['type'], DeferralInvalidReason.INVALID_VALUE)
    path_below_tag = error['loc'][1:]
    if not path_below_tag:
        return DeferralInvalid(reason, 'kind', raw.get('kind'))
    value = None if error['type'] == 'missing' else error['input']
    return DeferralInvalid(reason, '.'.join(map(str, path_below_tag)), value)


def _not_after(moment: datetime | None, now: datetime) -> bool:
    return moment is not None and moment <= now


def parse_request(raw: object, *, now: datetime) -> DeferralRequest:
    """Validate a caller's `deferral` argument of a CALLER_KINDS or MIGRATION_ONLY_KINDS kind.

    A MIGRATION_ONLY_KINDS request passes here; the gate admits it only in decision 9's row
    shape. Every pure refusal raises DeferralInvalid.
    """
    if not isinstance(raw, Mapping):
        raise DeferralInvalid(DeferralInvalidReason.INVALID_VALUE, 'deferral', raw)
    kind = raw.get('kind')
    if isinstance(kind, str) and kind in _SERVER_ONLY_KINDS:
        raise DeferralInvalid(DeferralInvalidReason.SERVER_ONLY_KIND, 'kind', kind)
    try:
        request = _REQUEST_ADAPTER.validate_python(raw)
    except ValidationError as exc:
        raise _refusal(exc.errors()[0], raw) from exc
    if isinstance(request, UntilConditionRequest) and _not_after(request.expires_at, now):
        raise DeferralInvalid(
            DeferralInvalidReason.EXPIRES_AT_NOT_FUTURE, 'expires_at', raw['expires_at']
        )
    return request


class _DeferralRecordBase(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')

    reason: ReasonText | None = None
    deferred_at: UtcTimestamp | None
    stamped_at: UtcTimestamp
    stamped_by: str | None = None


class CarriedByDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.CARRIED_BY] = DeferralKind.CARRIED_BY
    carrier_task_id: PositiveId


class UntilConditionDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.UNTIL_CONDITION] = DeferralKind.UNTIL_CONDITION
    condition: ConditionText
    expires_at: UtcTimestamp | None = None


class HeldBySessionDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.HELD_BY_SESSION] = DeferralKind.HELD_BY_SESSION
    holder: StoredHolder
    grace_secs: GraceSecs = DEFAULT_GRACE_SECS


class UntilEscalationDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.UNTIL_ESCALATION] = DeferralKind.UNTIL_ESCALATION
    escalation_id: EscalationId


class PlanningDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.PLANNING] = DeferralKind.PLANNING


class LegacyUnknownDeferral(_DeferralRecordBase):
    kind: Literal[DeferralKind.LEGACY_UNKNOWN] = DeferralKind.LEGACY_UNKNOWN


_DeferralVariant = (
    CarriedByDeferral
    | UntilConditionDeferral
    | HeldBySessionDeferral
    | UntilEscalationDeferral
    | PlanningDeferral
    | LegacyUnknownDeferral
)
Deferral = Annotated[_DeferralVariant, Field(discriminator='kind')]


class DeferralRecord(RootModel[Deferral]):
    model_config = ConfigDict(frozen=True)


def _required_holder(
    request: HeldBySessionRequest, holder: ProcessIdentity | None
) -> ProcessIdentity:
    if holder is None:
        raise ValueError(
            f'a held_by_session deferral needs the holder identity of pid '
            f'{request.holder_pid}, got holder=None'
        )
    if holder.pid != request.holder_pid:
        raise ValueError(
            f'holder pid {holder.pid} does not match the requested holder_pid '
            f'{request.holder_pid}'
        )
    return holder


class _Stamp(TypedDict):
    reason: str | None
    deferred_at: datetime | None
    stamped_at: datetime
    stamped_by: str | None


def stamp(
    request: DeferralRequest,
    *,
    stamped_at: datetime,
    stamped_by: str | None,
    deferred_at: datetime | None,
    holder: ProcessIdentity | None = None,
) -> Deferral:
    """The one request-to-record translation; only held_by_session takes, and needs, a holder."""
    if holder is not None and not isinstance(request, HeldBySessionRequest):
        raise ValueError(f'a {request.kind.value} deferral has no holder, got {holder!r}')
    stamped: _Stamp = {
        'reason': request.reason,
        'deferred_at': deferred_at,
        'stamped_at': stamped_at,
        'stamped_by': stamped_by,
    }
    match request:
        case CarriedByRequest():
            return CarriedByDeferral(carrier_task_id=request.carrier_task_id, **stamped)
        case UntilConditionRequest():
            return UntilConditionDeferral(
                condition=request.condition, expires_at=request.expires_at, **stamped
            )
        case HeldBySessionRequest():
            return HeldBySessionDeferral(
                holder=_required_holder(request, holder), grace_secs=request.grace_secs, **stamped
            )
        case UntilEscalationRequest():
            return UntilEscalationDeferral(escalation_id=request.escalation_id, **stamped)
        case LegacyUnknownRequest():
            return LegacyUnknownDeferral(**stamped)


@dataclass(frozen=True)
class InvalidRecord:
    """A metadata.deferral slice that does not parse; detail says why."""

    detail: str


def parse_record(raw: object) -> Deferral | InvalidRecord | None:
    """Any metadata.deferral slice as its variant: None when absent, InvalidRecord when malformed."""
    if raw is None:
        return None
    if isinstance(raw, DeferralRecord):
        return raw.root
    if isinstance(raw, _DeferralVariant):
        return raw
    try:
        return DeferralRecord.model_validate(raw).root
    except ValidationError as exc:
        return InvalidRecord(str(exc))


def record_to_json(record: Deferral) -> dict[str, Any]:
    """The one serialization of a record into metadata.deferral."""
    return DeferralRecord(record).model_dump(mode='json')


def planning_commit_releases(record: Deferral | InvalidRecord | None) -> bool:
    """Whether commit_planning may release a task holding *record*: no record, or a planning one."""
    return record is None or isinstance(record, PlanningDeferral)


def _grace_spent(record: HeldBySessionDeferral, now: datetime, dead_since: datetime | None) -> bool:
    return dead_since is not None and now - dead_since >= timedelta(seconds=record.grace_secs)


def lapse_cause(record: Deferral, now: datetime, dead_since: datetime | None) -> LapseCause | None:
    """Why the hold has run out, if it has: expiry reached, or the holder dead for its grace."""
    if isinstance(record, UntilConditionDeferral) and _not_after(record.expires_at, now):
        return LapseCause.EXPIRED
    if isinstance(record, HeldBySessionDeferral) and _grace_spent(record, now, dead_since):
        return LapseCause.HOLDER_LOST
    return None


_CARRIER_STATUS_REASONS: Final[Mapping[TaskStatus | None, NeedsHumanReason]] = {
    None: NeedsHumanReason.CARRIER_MISSING,
    TaskStatus.DONE: NeedsHumanReason.CLOSABLE,
    TaskStatus.CANCELLED: NeedsHumanReason.ORPHANED,
}
_HOLDER_LIVENESS_REASONS: Final[Mapping[Liveness | None, NeedsHumanReason | None]] = {
    None: NeedsHumanReason.LIVENESS_UNKNOWN,
    Liveness.DEAD: NeedsHumanReason.HOLDER_DEAD,
    Liveness.OTHER_HOST: NeedsHumanReason.HOLDER_OTHER_HOST,
    Liveness.ALIVE: None,
}
_ESCALATION_STATE_REASONS: Final[Mapping[EscalationState | None, NeedsHumanReason | None]] = {
    None: NeedsHumanReason.ESCALATION_UNKNOWN,
    EscalationState.PENDING: None,
    EscalationState.RULED: NeedsHumanReason.ESCALATION_RULED,
    EscalationState.NOT_FOUND: NeedsHumanReason.ESCALATION_MISSING,
}


def _older_than(moment: datetime, now: datetime, secs: int) -> bool:
    return now - moment > timedelta(seconds=secs)


def _until_condition_reason(
    record: UntilConditionDeferral, now: datetime
) -> NeedsHumanReason | None:
    if record.expires_at is not None:
        overdue = _older_than(record.expires_at, now, LAPSE_OVERDUE_AFTER_SECS)
        return NeedsHumanReason.EXPIRY_OVERDUE if overdue else None
    stale = _older_than(record.stamped_at, now, STALE_CONDITION_AFTER_SECS)
    return NeedsHumanReason.STALE_CONDITION if stale else None


def needs_human(
    record: Deferral | InvalidRecord | None,
    now: datetime,
    carrier_status: TaskStatus | None,
    liveness: Liveness | None,
    *,
    escalation: EscalationState | None,
) -> NeedsHumanReason | None:
    """Why this hold needs a human (decision 10), or None.

    carrier_status None means no carrier row was found; liveness None means not read;
    escalation None means the hold's escalation was not read.
    Each kind ignores the arguments that are not about it.
    """
    match record:
        case None:
            return NeedsHumanReason.MISSING_RECORD
        case InvalidRecord():
            return NeedsHumanReason.INVALID_RECORD
        case LegacyUnknownDeferral():
            return NeedsHumanReason.LEGACY_UNKNOWN
        case CarriedByDeferral():
            return _CARRIER_STATUS_REASONS.get(carrier_status)
        case PlanningDeferral():
            stale = _older_than(record.stamped_at, now, STALE_PLANNING_AFTER_SECS)
            return NeedsHumanReason.STALE_PLANNING if stale else None
        case UntilConditionDeferral():
            return _until_condition_reason(record, now)
        case HeldBySessionDeferral():
            return _HOLDER_LIVENESS_REASONS[liveness]
        case UntilEscalationDeferral():
            return _ESCALATION_STATE_REASONS[escalation]
