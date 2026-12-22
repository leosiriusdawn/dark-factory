"""The one fused-memory writer of every rider effect on the task store.

Contract: plans/followup-riders-prd.md §3 decision 5 and §4.4. The orchestrator offers held
follow-ups to a host at its plan boundary and sends the offers here; this module records them on
each rider's ``metadata.rider_ledger`` (shared/src/shared/rider_ledger.py::RiderLedger).

Task 8438 delivers the observe arm only: each offer counts on its rider's ledger, and nothing
else about the rider changes. Its ``metadata.files`` is never written. The shadow and offer arms
(verdicts, carries and declines) are task 8439's, and are refused here with
:class:`RiderModeNotDelivered`.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, ClassVar

from pydantic import ValidationError
from shared.mcp_envelope import McpErrorType
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    OfferedRider,
    RiderMode,
    read_rider_ledger,
)

from fused_memory.backends.task_backend_errors import (
    TASKMASTER_TOOL_ERROR,
    TaskmasterError,
    TaskNotFoundError,
)
from fused_memory.middleware.metadata_dict import raw_metadata_dict

if TYPE_CHECKING:
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol

logger = logging.getLogger(__name__)

__all__ = [
    'RiderApplied',
    'RiderApplyResult',
    'RiderModeNotDelivered',
    'RiderOutcome',
    'RiderSkip',
    'apply_rider_verdicts',
]


class RiderApplied(StrEnum):
    """What one offer did to its rider. Task 8439 adds carried, declined, stale_offer and shadow."""

    OFFERED = 'offered'
    SKIPPED = 'skipped'


class RiderSkip(StrEnum):
    """Why an offer was not recorded."""

    NOT_FOUND = 'not_found'
    LEDGER_MALFORMED = 'ledger_malformed'


@dataclass(frozen=True)
class RiderOutcome:
    """One offer's outcome. ``reason`` is set exactly when ``applied`` is SKIPPED."""

    rider_id: int
    applied: RiderApplied
    reason: RiderSkip | None

    def to_dict(self) -> dict[str, Any]:
        return {
            'rider_id': self.rider_id,
            'applied': self.applied.value,
            'reason': None if self.reason is None else self.reason.value,
        }


@dataclass(frozen=True)
class RiderApplyResult:
    """The outcomes of one host's offers, in the order they were sent."""

    host_id: int
    outcomes: tuple[RiderOutcome, ...]

    def to_dict(self) -> dict[str, Any]:
        return {'host_id': self.host_id, 'outcomes': [outcome.to_dict() for outcome in self.outcomes]}


class RiderModeNotDelivered(TaskmasterError):
    """A rider mode this build does not deliver: only observe is, until task 8439's rider pass."""

    error_type: ClassVar[McpErrorType] = McpErrorType.RIDER_MODE_NOT_DELIVERED
    ERROR: ClassVar[str] = 'rider_mode_not_delivered'

    def __init__(self, mode: RiderMode) -> None:
        self.mode = mode
        super().__init__(
            TASKMASTER_TOOL_ERROR,
            f'{self.ERROR}: riders mode {mode.value!r} needs the rider pass of task 8439; '
            'only observe is delivered',
        )


async def apply_rider_verdicts(
    tm: TaskBackendProtocol,
    *,
    write_lock: asyncio.Lock,
    project_root: str,
    host_id: int,
    offers: Sequence[OfferedRider],
    mode: RiderMode,
    now: datetime,
) -> RiderApplyResult:
    """Record each of *host_id*'s *offers* on its rider's ``rider_ledger``, under the project's *write_lock*.

    Raises :class:`RiderModeNotDelivered`, before any read, for a *mode* other than observe. An
    unknown rider, or one whose stored ledger does not parse, is SKIPPED and left unwritten; the
    remaining offers are still recorded. Each recorded offer is one merge write of the
    ``rider_ledger`` key alone.
    """
    if mode is not RiderMode.OBSERVE:
        raise RiderModeNotDelivered(mode)
    at = now.isoformat()
    outcomes: list[RiderOutcome] = []
    async with write_lock:
        for offer in offers:
            outcomes.append(await _record_offer(tm, project_root, offer.rider_id, host_id=host_id, at=at))
    return RiderApplyResult(host_id=host_id, outcomes=tuple(outcomes))


async def _record_offer(
    tm: TaskBackendProtocol, project_root: str, rider_id: int, *, host_id: int, at: str,
) -> RiderOutcome:
    try:
        row = await tm.get_task(str(rider_id), project_root)
    except TaskNotFoundError:
        return RiderOutcome(rider_id=rider_id, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND)
    metadata = raw_metadata_dict(row.get('metadata'), source='rider_carry.apply_rider_verdicts')
    try:
        ledger = read_rider_ledger(metadata)
    except ValidationError:
        logger.warning(
            'rider_carry: task %s has a malformed %s; offer from host %s not recorded',
            rider_id, RIDER_LEDGER_METADATA_KEY, host_id, exc_info=True,
        )
        return RiderOutcome(rider_id=rider_id, applied=RiderApplied.SKIPPED, reason=RiderSkip.LEDGER_MALFORMED)
    stamped = ledger.offered(host_id=host_id, at=at)
    await tm.update_task(
        str(rider_id), project_root,
        metadata=json.dumps({RIDER_LEDGER_METADATA_KEY: stamped.model_dump(mode='json', exclude_none=True)}),
        metadata_mode='merge',
    )
    return RiderOutcome(rider_id=rider_id, applied=RiderApplied.OFFERED, reason=None)
