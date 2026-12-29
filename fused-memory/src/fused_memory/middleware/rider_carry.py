"""The one fused-memory writer of every rider effect on the task store.

Contract: plans/followup-riders-prd.md §3 decision 5 and §4.4. The orchestrator offers held
follow-ups to a host at its plan boundary and sends the offers here; this module records them on
each rider's ``metadata.rider_ledger`` (shared/src/shared/rider_ledger.py::RiderLedger). Its
request and reply records (``OfferedRider``, ``RiderApplyResult``) live in that shared module too,
so the orchestrator reads the reply through the same models this module builds it with.

Observe and shadow mode write the ledger only: each offer counts, and nothing else changes. Offer
mode applies the answer each offer carries. A decline adds one decline. An accept that the store
still allows is carried: the rider gains ``rider_of`` and the host's edge, and the host gains the
rider's items and a ``Riders:`` block in its details (:mod:`.riders_block`). An accept the store no
longer allows is a decline with reason ``stale_offer``. No task's ``metadata.files`` is ever written.

An offer-mode call may arrive twice, because the client's transport sends it again when the reply is
lost. The second call answers every carry as the first did and alters none, so the host's plan and the
store still agree. It does count its offers and declines again.

A carried rider is still held: its holder edge stays until the carry ends.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final

from pydantic import ValidationError
from shared.declared_files import declared_files
from shared.followup_items import (
    FOLLOWUP_ITEMS_METADATA_KEY,
    MAX_FOLLOWUP_ITEMS,
    FollowupBundleInvalid,
    FollowupItem,
    merge_items,
    task_items,
)
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    CarriedHost,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderDecline,
    RiderLedger,
    RiderMode,
    RiderOutcome,
    RiderSkip,
    RiderStamp,
    RiderVerdictKind,
    read_rider_ledger,
)
from shared.task_fields import dependency_ids
from shared.task_statuses import TERMINAL, TaskStatus
from shared.task_text_fingerprint import task_text_fingerprint

from fused_memory.backends.task_backend_errors import DependencyCycle, TaskNotFoundError
from fused_memory.middleware.followup_hold import held_by
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.middleware.riders_block import CarriedRider, with_riders_block

if TYPE_CHECKING:
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol

logger = logging.getLogger(__name__)

__all__ = ['apply_rider_verdicts', 'stamp_rider_deliverability']

_METADATA_SOURCE: Final = 'rider_carry'


@dataclass(frozen=True)
class _OfferedRow:
    """A rider's row as read under the lock, and its ledger with this offer already counted."""

    rider_id: int
    row: Mapping[str, Any]
    metadata: Mapping[str, Any]
    ledger: RiderLedger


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
    """Record *host_id*'s *offers*, and in offer mode apply their answers, under the project's *write_lock*.

    An unknown rider, or one whose stored ledger does not parse, is SKIPPED and left unwritten;
    the remaining offers are still applied. In offer mode an offer with no verdict raises
    ``ValueError`` and an unknown host raises ``TaskNotFoundError``, both before any write. Each
    rider is one write, and the host, when anything was carried, is one write after them: if that
    last write fails, the riders name a host that lacks their items, which the carry's release
    can undo, whereas items on a host no rider names could never be taken back.
    """
    at = now.isoformat()
    async with write_lock:
        if mode is RiderMode.OFFER:
            return await _apply_answers(tm, project_root, host_id, offers, at=at)
        recorded = RiderApplied.SHADOW if mode is RiderMode.SHADOW else RiderApplied.OFFERED
        outcomes = [
            await _record_offer(tm, project_root, host_id, offer.rider_id, at=at, recorded=recorded)
            for offer in offers
        ]
    return RiderApplyResult(host_id=host_id, outcomes=tuple(outcomes))


async def stamp_rider_deliverability(
    tm: TaskBackendProtocol,
    *,
    write_lock: asyncio.Lock,
    project_root: str,
    host_id: int,
    rider_id: int,
    deliverable: bool,
    now: datetime,
) -> RiderStamp:
    """Record whether *host_id* has done all of the rider's steps, which its close asks for.

    ``stamped`` is False, with nothing written, when the store does not say that host carries the
    rider or the rider's ledger does not parse. Stamping a rider as it already stands writes nothing.
    """
    async with write_lock:
        ledger = await _carried_ledger(tm, project_root, host_id, rider_id)
        if ledger is None:
            return RiderStamp(host_id=host_id, rider_id=rider_id, stamped=False)
        stamped = ledger.deliverable(now.isoformat()) if deliverable else ledger.undeliverable()
        if stamped != ledger:
            await _write_ledger(tm, project_root, rider_id, stamped)
    return RiderStamp(host_id=host_id, rider_id=rider_id, stamped=True)


async def _carried_ledger(
    tm: TaskBackendProtocol, project_root: str, host_id: int, rider_id: int,
) -> RiderLedger | None:
    """The ledger of a rider *host_id* carries, or None when it carries no such rider or the ledger does not parse."""
    try:
        row = await tm.get_task(str(rider_id), project_root)
    except TaskNotFoundError:
        return None
    metadata = raw_metadata_dict(row.get('metadata'), source=_METADATA_SOURCE)
    if metadata.get(RIDER_OF_METADATA_KEY) != host_id:
        return None
    try:
        return read_rider_ledger(metadata)
    except ValidationError:
        logger.warning('rider_carry: task %s has a malformed %s', rider_id, RIDER_LEDGER_METADATA_KEY, exc_info=True)
        return None


async def _record_offer(
    tm: TaskBackendProtocol, project_root: str, host_id: int, rider_id: int, *, at: str, recorded: RiderApplied,
) -> RiderOutcome:
    rider = await _read_offered(tm, project_root, host_id, rider_id, at=at)
    if isinstance(rider, RiderSkip):
        return RiderOutcome(rider_id=rider_id, applied=RiderApplied.SKIPPED, reason=rider)
    await _write_ledger(tm, project_root, rider_id, rider.ledger)
    return RiderOutcome(rider_id=rider_id, applied=recorded)


async def _apply_answers(
    tm: TaskBackendProtocol, project_root: str, host_id: int, offers: Sequence[OfferedRider], *, at: str,
) -> RiderApplyResult:
    unanswered = [offer.rider_id for offer in offers if offer.verdict is None]
    if unanswered:
        raise ValueError(f'offer mode applies a verdict on every offer; none was sent for riders {unanswered}')
    host = await tm.get_task(str(host_id), project_root)
    items = _items_open_to_riders(host)
    outcomes: list[RiderOutcome] = []
    for offer in offers:
        outcome, items = await _apply_answer(tm, project_root, host_id, offer, items, at=at)
        outcomes.append(outcome)
    carried = frozenset(outcome.rider_id for outcome in outcomes if outcome.applied is RiderApplied.CARRIED)
    return RiderApplyResult(
        host_id=host_id,
        outcomes=tuple(outcomes),
        host=await _write_host(tm, project_root, host_id, host, items or (), carried=carried) if carried else None,
    )


async def _apply_answer(
    tm: TaskBackendProtocol,
    project_root: str,
    host_id: int,
    offer: OfferedRider,
    host_items: tuple[FollowupItem, ...] | None,
    *,
    at: str,
) -> tuple[RiderOutcome, tuple[FollowupItem, ...] | None]:
    """Apply one answered offer; its outcome, and the items the host holds after it."""
    rider = await _read_offered(tm, project_root, host_id, offer.rider_id, at=at)
    if isinstance(rider, RiderSkip):
        return RiderOutcome(rider_id=offer.rider_id, applied=RiderApplied.SKIPPED, reason=rider), host_items
    if offer.reason is not None:
        await _write_ledger(tm, project_root, offer.rider_id, rider.ledger.declined(offer.reason))
        return RiderOutcome(rider_id=offer.rider_id, applied=RiderApplied.DECLINED), host_items
    assert offer.verdict is RiderVerdictKind.ACCEPT
    if rider.metadata.get(RIDER_OF_METADATA_KEY) == host_id:
        return _carried_already(host_items, rider)
    merged = None if host_items is None else _merged_if_carriable(host_items, rider)
    if host_items is not None and merged is not None:
        merged_keys = tuple(item.key for item in merged[len(host_items):])
        if await _write_carry(tm, project_root, host_id, rider, at=at, merged_keys=merged_keys):
            carried = RiderOutcome(rider_id=offer.rider_id, applied=RiderApplied.CARRIED, merged_keys=merged_keys)
            return carried, merged
    await _write_ledger(tm, project_root, offer.rider_id, rider.ledger.declined(RiderDecline.STALE_OFFER))
    return RiderOutcome(rider_id=offer.rider_id, applied=RiderApplied.STALE_OFFER), host_items


def _carried_already(
    host_items: tuple[FollowupItem, ...] | None, rider: _OfferedRow,
) -> tuple[RiderOutcome, tuple[FollowupItem, ...] | None]:
    """The stored carry of *rider*, as the call that made it answered.

    Its items are merged again, which adds them only if that call ended before it wrote the host.
    """
    outcome = RiderOutcome(
        rider_id=rider.rider_id, applied=RiderApplied.CARRIED, merged_keys=rider.ledger.merged_keys,
    )
    merged = None if host_items is None else _merged(host_items, rider)
    return outcome, host_items if merged is None else merged


async def _read_offered(
    tm: TaskBackendProtocol, project_root: str, host_id: int, rider_id: int, *, at: str,
) -> _OfferedRow | RiderSkip:
    try:
        row = await tm.get_task(str(rider_id), project_root)
    except TaskNotFoundError:
        return RiderSkip.NOT_FOUND
    metadata = raw_metadata_dict(row.get('metadata'), source=_METADATA_SOURCE)
    try:
        ledger = read_rider_ledger(metadata)
    except ValidationError:
        logger.warning(
            'rider_carry: task %s has a malformed %s; offer from host %s not recorded',
            rider_id, RIDER_LEDGER_METADATA_KEY, host_id, exc_info=True,
        )
        return RiderSkip.LEDGER_MALFORMED
    return _OfferedRow(rider_id=rider_id, row=row, metadata=metadata, ledger=ledger.offered(host_id=host_id, at=at))


def _items_open_to_riders(host: Mapping[str, Any]) -> tuple[FollowupItem, ...] | None:
    """The host's items, or None when it can carry nothing: it is finished, or its bundle does not parse."""
    if host.get('status') in TERMINAL:
        return None
    try:
        return _items_of(host.get('title'), raw_metadata_dict(host.get('metadata'), source=_METADATA_SOURCE))
    except FollowupBundleInvalid as exc:
        logger.warning('rider_carry: host %s can carry no rider: %s', host.get('id'), exc)
        return None


def _merged_if_carriable(
    host_items: tuple[FollowupItem, ...], rider: _OfferedRow,
) -> tuple[FollowupItem, ...] | None:
    """The host's items with *rider*'s added, or None when the rider may not be carried now.

    It must be pending, still held, carried by no host, and fit under ``MAX_FOLLOWUP_ITEMS``.
    """
    if (
        rider.row.get('status') != TaskStatus.PENDING
        or rider.metadata.get(RIDER_OF_METADATA_KEY) is not None
        or held_by(rider.row) is None
    ):
        return None
    merged = _merged(host_items, rider)
    return merged if merged is not None and len(merged) <= MAX_FOLLOWUP_ITEMS else None


def _merged(host_items: tuple[FollowupItem, ...], rider: _OfferedRow) -> tuple[FollowupItem, ...] | None:
    """The host's items with *rider*'s added, or None when the rider's bundle does not parse."""
    try:
        return merge_items(host_items, _items_of(rider.row.get('title'), rider.metadata))
    except FollowupBundleInvalid as exc:
        logger.warning('rider_carry: rider %s can be carried by no host: %s', rider.rider_id, exc)
        return None


async def _write_carry(
    tm: TaskBackendProtocol,
    project_root: str,
    host_id: int,
    rider: _OfferedRow,
    *,
    at: str,
    merged_keys: tuple[str, ...],
) -> bool:
    """Write *rider* as carried, its edge, ``rider_of`` and ledger in one write; False when the edge closes a cycle."""
    dependencies = dependency_ids(rider.row)
    host_edge = str(host_id)
    waited_on_host = host_edge in dependencies
    try:
        await tm.update_task(
            str(rider.rider_id), project_root,
            metadata=json.dumps({
                RIDER_OF_METADATA_KEY: host_id,
                **_ledger_metadata(rider.ledger.carried(
                    at=at, merged_keys=merged_keys, waited_on_host=waited_on_host,
                )),
            }),
            metadata_mode='merge',
            dependencies=None if waited_on_host else [*dependencies, host_edge],
        )
    except DependencyCycle as exc:
        logger.warning('rider_carry: host %s cannot carry rider %s: %s', host_id, rider.rider_id, exc)
        return False
    return True


async def _write_host(
    tm: TaskBackendProtocol,
    project_root: str,
    host_id: int,
    host: Mapping[str, Any],
    items: tuple[FollowupItem, ...],
    *,
    carried: frozenset[int],
) -> CarriedHost:
    """Write the host's *items*, if any, and its ``Riders:`` block in one write, and describe the row before and after.

    *carried* are the riders this call answers as carried. When the stored block already names them
    this is a repeated call, and the text before the carry is the stored text without them.
    """
    stored = host.get('details')
    riders = await _carried_riders(tm, project_root, host_id)
    details = with_riders_block(stored, riders)
    before = stored if details != stored else with_riders_block(
        stored, [rider for rider in riders if rider.rider_id not in carried],
    )
    bundle = {FOLLOWUP_ITEMS_METADATA_KEY: [item.model_dump(mode='json') for item in items]} if items else {}
    await tm.update_task(
        str(host_id), project_root, metadata=json.dumps(bundle), metadata_mode='merge', details=details,
    )
    description = host.get('description')
    return CarriedHost(
        text_fp_before=task_text_fingerprint(description, before),
        text_fp_after=task_text_fingerprint(description, details),
        details=details,
        followup_items=items,
    )


async def _carried_riders(tm: TaskBackendProtocol, project_root: str, host_id: int) -> list[CarriedRider]:
    """Every rider the store says *host_id* carries, whichever call carried it."""
    found = await tm.find_tasks_by_metadata(project_root, RIDER_OF_METADATA_KEY, host_id, include_rows=True)
    return [
        CarriedRider(rider_id=row['task_id'], title=row['title'], item_keys=_readable_item_keys(row))
        for row in found['results']
    ]


def _readable_item_keys(row: Mapping[str, Any]) -> tuple[str, ...]:
    try:
        items = _items_of(row.get('title'), raw_metadata_dict(row.get('metadata'), source=_METADATA_SOURCE))
    except FollowupBundleInvalid:
        return ()
    return tuple(item.key for item in items)


def _items_of(title: object, metadata: Mapping[str, Any]) -> tuple[FollowupItem, ...]:
    return task_items(
        title=title if isinstance(title, str) else '', files=declared_files(metadata), metadata=metadata,
    )


async def _write_ledger(tm: TaskBackendProtocol, project_root: str, rider_id: int, ledger: RiderLedger) -> None:
    await tm.update_task(
        str(rider_id), project_root, metadata=json.dumps(_ledger_metadata(ledger)), metadata_mode='merge',
    )


def _ledger_metadata(ledger: RiderLedger) -> dict[str, Any]:
    return {RIDER_LEDGER_METADATA_KEY: ledger.model_dump(mode='json', exclude_none=True)}
