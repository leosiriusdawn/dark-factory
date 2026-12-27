"""The one fused-memory writer of every rider effect on the task store.

Contract: plans/followup-riders-prd.md §3 decision 5 and §4.4. The orchestrator offers held
follow-ups to a host at its plan boundary and sends the offers here; this module records them on
each rider's ``metadata.rider_ledger`` (shared/src/shared/rider_ledger.py::RiderLedger). Its
request and reply records (``OfferedRider``, ``RiderApplyResult``) live in that shared module too,
so the orchestrator reads the reply through the same models this module builds it with.

Observe and shadow mode write the ledger only: each offer counts on its rider's ledger, and
nothing else about the rider changes. Its ``metadata.files`` is never written. The offer arm
(carries and declines) is refused here with :class:`RiderModeNotDelivered`.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, ClassVar, Final

from pydantic import ValidationError
from shared.mcp_envelope import McpErrorType
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderMode,
    RiderOutcome,
    RiderSkip,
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
    'RiderModeNotDelivered',
    'apply_rider_verdicts',
]

#: The outcome a ledger-only mode reports for an offer it recorded.
_LEDGER_ONLY: Final[Mapping[RiderMode, RiderApplied]] = {
    RiderMode.OBSERVE: RiderApplied.OFFERED,
    RiderMode.SHADOW: RiderApplied.SHADOW,
}


class RiderModeNotDelivered(TaskmasterError):
    """A rider mode this build does not deliver: observe and shadow are, offer is not yet."""

    error_type: ClassVar[McpErrorType] = McpErrorType.RIDER_MODE_NOT_DELIVERED
    ERROR: ClassVar[str] = 'rider_mode_not_delivered'

    def __init__(self, mode: RiderMode) -> None:
        self.mode = mode
        super().__init__(
            TASKMASTER_TOOL_ERROR,
            f'{self.ERROR}: riders mode {mode.value!r} needs the rider pass of task 8439; '
            'only observe and shadow are delivered',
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

    Raises :class:`RiderModeNotDelivered`, before any read, for offer mode. An
    unknown rider, or one whose stored ledger does not parse, is SKIPPED and left unwritten; the
    remaining offers are still recorded. Each recorded offer is one merge write of the
    ``rider_ledger`` key alone.
    """
    recorded = _LEDGER_ONLY.get(mode)
    if recorded is None:
        raise RiderModeNotDelivered(mode)
    at = now.isoformat()
    outcomes: list[RiderOutcome] = []
    async with write_lock:
        for offer in offers:
            outcomes.append(await _record_offer(
                tm, project_root, offer.rider_id, host_id=host_id, at=at, recorded=recorded,
            ))
    return RiderApplyResult(host_id=host_id, outcomes=tuple(outcomes))


async def _record_offer(
    tm: TaskBackendProtocol, project_root: str, rider_id: int, *, host_id: int, at: str, recorded: RiderApplied,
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
    return RiderOutcome(rider_id=rider_id, applied=recorded)
