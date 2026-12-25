"""``metadata.merge_rejoin``: a restart rejoin's stamp and the bounded count of rejoins since the task last landed.

Contract: plans/one-merge-request-per-task-prd.md D18 and D19.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    field_serializer,
    field_validator,
    model_serializer,
    model_validator,
)

__all__ = [
    'MAX_REJOINS_BETWEEN_LANDINGS',
    'MERGE_REJOIN_METADATA_KEY',
    'MergeRejoinRecord',
    'RecordedVerifyFailure',
    'RejoinKind',
    'RejoinStamp',
]

MERGE_REJOIN_METADATA_KEY = 'merge_rejoin'
MAX_REJOINS_BETWEEN_LANDINGS = 2


class RejoinKind(StrEnum):
    CONTENT_CONFLICT = 'content_conflict'
    RED_VERIFY = 'red_verify'


class RecordedVerifyFailure(BaseModel):
    """A red merge verify's typed identity: the merge lane's failure_category, failure_cause_hint and disposition value."""

    model_config = ConfigDict(frozen=True, extra='allow')

    category: str = ''
    cause_hint: str = ''
    disposition: str = ''


class RejoinStamp(BaseModel):
    """Why a recovered merge request sent its task back to its workflow, and which files it held."""

    model_config = ConfigDict(frozen=True, extra='allow')

    request_id: str = Field(min_length=1)
    outcome_kind: RejoinKind
    reason: str
    tip: str | None
    stamped_at: str
    files: tuple[str, ...]
    verify_failure: RecordedVerifyFailure | None = None

    @model_validator(mode='after')
    def _verify_failure_belongs_to_a_red_verify(self) -> Self:
        if self.verify_failure is not None and self.outcome_kind is not RejoinKind.RED_VERIFY:
            raise ValueError(
                f'verify_failure is recorded only on a {RejoinKind.RED_VERIFY.value!r} stamp, '
                f'not on outcome_kind {self.outcome_kind.value!r}'
            )
        return self

    @model_serializer(mode='wrap')
    def _omit_an_unrecorded_failure(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        rendered = handler(self)
        if 'verify_failure' in rendered and rendered['verify_failure'] is None:
            del rendered['verify_failure']
        return rendered

    @field_validator('stamped_at')
    @classmethod
    def _is_utc_iso_8601(cls, value: str) -> str:
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError(f'stamped_at {value!r} is not ISO-8601') from None
        if parsed.utcoffset() != timedelta(0):
            raise ValueError(f'stamped_at {value!r} is not UTC')
        return value

    @field_serializer('outcome_kind')
    def _plain_kind(self, kind: RejoinKind) -> str:
        return kind.value

    @field_serializer('files')
    def _plain_files(self, files: tuple[str, ...]) -> list[str]:
        return list(files)


class MergeRejoinRecord(BaseModel):
    """The pending stamp, if any, and the rejoin count that only a landing clears."""

    model_config = ConfigDict(frozen=True, extra='allow')

    count: int = Field(default=0, ge=0, le=MAX_REJOINS_BETWEEN_LANDINGS)
    stamp: RejoinStamp | None = None

    @classmethod
    def from_metadata(cls, metadata: Mapping[str, Any]) -> Self:
        if MERGE_REJOIN_METADATA_KEY not in metadata:
            return cls()
        return cls.model_validate(metadata[MERGE_REJOIN_METADATA_KEY])

    def to_metadata(self) -> dict[str, Any]:
        return self.model_dump(mode='json')

    def rejoined(self, stamp: RejoinStamp) -> Self | None:
        if self.count >= MAX_REJOINS_BETWEEN_LANDINGS:
            return None
        return self.model_copy(update={'count': self.count + 1, 'stamp': stamp})

    def consumed(self) -> Self:
        return self.model_copy(update={'stamp': None})

    def cleared(self) -> Self:
        return type(self)()
