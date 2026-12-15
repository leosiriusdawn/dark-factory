"""Decides whether a cancel's own reason is acceptable, and what record the status write stamps.

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment; prose in
docs/task-authoring.md §9. The vocabulary and record shapes live in
shared/src/shared/cancel_dispositions.py.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final

from shared.cancel_dispositions import (
    CANCEL_REASON_KEY,
    CancelDispositionEntryVariant,
    CancelReason,
    CancelReasonInvalid,
    CancelReasonInvalidReason,
    cancel_reason_required_error,
    is_reason_record,
    parse_cancel_reason,
    preserved_text_fields,
    reason_for_disposition,
    reason_record_to_json,
    stamp_reason,
)
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import TaskStatus

from fused_memory.backends.task_backend_errors import TaskNotFoundError

if TYPE_CHECKING:
    from fused_memory.config.schema import FusedMemoryConfig

REASON_KEY: Final = CANCEL_REASON_KEY


@dataclass(frozen=True)
class ReasonRefusal:
    """A refused cancel reason: the wire payload, and the text its journal row carries."""

    payload: Mapping[str, Any]

    def journal_text(self) -> str:
        return ' '.join(
            str(self.payload[key]) for key in ('error', 'reason_code') if key in self.payload
        )

    def to_error_dict(self) -> dict[str, Any]:
        return dict(self.payload)


def enforce_reader(config: FusedMemoryConfig | None) -> Callable[[], bool]:
    """Reads cancel_reason.enforce per call, so a hot reload binds the next cancel."""
    if config is None:
        return lambda: False
    return lambda: config.cancel_reason.enforce


def required_refusal(task_id: str) -> ReasonRefusal:
    return ReasonRefusal(cancel_reason_required_error(task_id))


def _call_task_ids(task_id: str) -> frozenset[int]:
    return frozenset(int(tid) for tid in map(str.strip, task_id.split(',')) if tid.isdecimal())


async def _check_target(reason: CancelReason, read_task: Callable[[str], Awaitable[object]]) -> None:
    if reason.target is None:
        return
    field = f'{REASON_KEY}.target'
    try:
        row = await read_task(str(reason.target))
    except TaskNotFoundError:
        raise CancelReasonInvalid(
            CancelReasonInvalidReason.TARGET_NOT_FOUND, field, reason.target
        ) from None
    if isinstance(row, Mapping) and row.get('status') == TaskStatus.CANCELLED:
        raise CancelReasonInvalid(CancelReasonInvalidReason.TARGET_CANCELLED, field, reason.target)


async def corroborate(
    raw: object,
    *,
    task_id: str,
    status: str,
    superseded_by: Sequence[int] | None,
    read_task: Callable[[str], Awaitable[object]],
    cause: CancelDispositionEntryVariant | None = None,
) -> CancelReason | None | ReasonRefusal:
    """The row-independent checks, run once per call before the write lock.

    *task_id* is the caller's raw id argument (a CSV for a batch, whose every id the target
    may not be); *read_task* reads the target row and raises TaskNotFoundError when it does
    not exist. *cause* is the fold or moot entry the cancel-with-children executor stamps on
    a child it cancels; with no reason supplied, the child's reason is derived from it.
    None means the call carries no reason.
    """
    if raw is None:
        return None if cause is None else reason_for_disposition(cause)
    try:
        if status != TaskStatus.CANCELLED:
            raise CancelReasonInvalid(CancelReasonInvalidReason.STATUS_NOT_CANCELLED, 'status', status)
        reason = parse_cancel_reason(
            raw, task_ids=_call_task_ids(task_id), superseded_by=superseded_by
        )
        await _check_target(reason, read_task)
    except CancelReasonInvalid as exc:
        return ReasonRefusal(exc.to_error_dict(task_id=task_id))
    return reason


@dataclass(frozen=True)
class ReasonStamp:
    """What a transition into cancelled writes: the record, and the old free text moved aside."""

    record: Mapping[str, Any]
    preserved: Mapping[str, str]

    def audit_fields(self) -> dict[str, Any]:
        return {**self.preserved, REASON_KEY: dict(self.record)}


def plan_stamp(
    reason: CancelReason | None,
    *,
    task_id: str,
    agent_id: str | None,
    now: datetime,
    enforce: bool,
    stored_metadata: object,
) -> ReasonRefusal | ReasonStamp | None:
    """For a transition INTO cancelled: what to stamp, a refusal, or None (no reason,
    enforcement off). *enforce* is the call's one reading of cancel_reason.enforce.

    A pre-gate free-text cancel_reason the row still holds moves to x_cancel_reason in the
    same write (shared.cancel_dispositions::preserved_text_fields); a row where it cannot move
    is refused rather than overwritten.
    """
    if reason is None:
        return required_refusal(task_id) if enforce else None
    try:
        preserved = preserved_text_fields(coerce_task_metadata(stored_metadata) or {})
    except CancelReasonInvalid as exc:
        return ReasonRefusal(exc.to_error_dict(task_id=task_id))
    record = stamp_reason(reason, stamped_at=now, stamped_by=agent_id)
    return ReasonStamp(record=reason_record_to_json(record), preserved=preserved)


def exit_clear_keys(*, old_status: str, new_status: str, stored_metadata: object) -> frozenset[str]:
    """The reason record a row leaving cancelled carries, cleared in the same status write.

    Only a value that parses as a record is cleared. A pre-gate free-text cancel_reason stays
    through the reopen; the next reasoned cancel moves it to x_cancel_reason (plan_stamp).
    """
    leaves_cancelled = old_status == TaskStatus.CANCELLED and new_status != TaskStatus.CANCELLED
    stored = coerce_task_metadata(stored_metadata) or {}
    if leaves_cancelled and REASON_KEY in stored and is_reason_record(stored[REASON_KEY]):
        return frozenset({REASON_KEY})
    return frozenset()
