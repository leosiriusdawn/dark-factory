"""The one fused-memory writer of every rider effect on the task store: how a carry begins and how it ends.

Contract: plans/followup-riders-prd.md §3 decisions 5, 9-12 and 18, §4.4 and §4.5. The orchestrator
offers held follow-ups to a host at its plan boundary and sends the offers here; this module records
them on each rider's ``metadata.rider_ledger`` (shared/src/shared/rider_ledger.py::RiderLedger). Its
request and reply records (``OfferedRider``, ``RiderApplyResult``, ``RiderRelease``, ``RiderStamp``)
live in that shared module too, so the orchestrator reads each reply through the model it was built with.

Observe and shadow mode write the ledger only: each offer counts, and nothing else changes. Offer
mode applies the answer each offer carries. A decline adds one decline. An accept that the store
still allows is carried: the rider gains ``rider_of`` and the host's edge, and the host gains the
rider's items and a ``Riders:`` block in its details (:mod:`.riders_block`). An accept the store no
longer allows is a decline with reason ``stale_offer``. No task's ``metadata.files`` is ever written.

An offer-mode call may arrive twice, because the client's transport sends it again when the reply is
lost. The second call answers every carry as the first did and alters none, so the host's plan and the
store still agree. It does count its offers and declines again.

A carried rider is still held: its holder edge stays until the carry ends, and
:func:`rider_promotion_guard` keeps any promotion but a human's from ending the hold early. A carry
ends in one of three ways, each one write unit over the rider and its host:

- The host lands. :func:`close_or_release_riders_for` runs inside the host's own status write and
  closes each rider the host delivered, or releases it back to the held pool with a reason.
- Someone releases the rider before that: :func:`release_rider`.
- The host is gone, finished without settling its riders, or has not moved for too long:
  :func:`reconcile_carries`, the periodic sweep.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from pydantic import ValidationError
from shared.declared_files import declared_files
from shared.followup_hold_records import PromotionCause
from shared.followup_items import (
    FOLLOWUP_ITEMS_METADATA_KEY,
    MAX_FOLLOWUP_ITEMS,
    FollowupBundleInvalid,
    FollowupItem,
    merge_items,
    task_items,
)
from shared.mcp_envelope import write_failure_reason
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    CarriedHost,
    DeferredPromotion,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderDecline,
    RiderLedger,
    RiderMode,
    RiderOutcome,
    RiderRelease,
    RiderReleaseReason,
    RiderSkip,
    RiderStamp,
    RiderVerdictKind,
    promotion_is_deferrable,
    read_rider_ledger,
)
from shared.task_fields import dependency_ids
from shared.task_metadata import DoneProvenance
from shared.task_statuses import TERMINAL, TaskStatus
from shared.task_text_fingerprint import task_text_fingerprint
from shared.task_transitions import ActorClass

from fused_memory.backends.metadata_lookup_pages import metadata_lookup_pages
from fused_memory.backends.row_patch import RowPatch, RowPatchError
from fused_memory.backends.task_backend_errors import DependencyCycle, TaskNotFoundError
from fused_memory.middleware.followup_hold import (
    HoldEmit,
    PromotionDeferral,
    emit_promoted,
    held_by,
    promote,
    promotion_drop,
)
from fused_memory.middleware.followup_packing import RIDER_RESERVE_DAYS
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.middleware.riders_block import CarriedRider, with_riders_block
from fused_memory.models.reconciliation import EventType
from fused_memory.models.scope import resolve_project_id

if TYPE_CHECKING:
    from fused_memory.backends.edge_drop import EdgeDrop
    from fused_memory.backends.task_backend_protocol import TaskBackendProtocol, TaskStore

logger = logging.getLogger(__name__)

__all__ = [
    'ClosedRider',
    'FlipHost',
    'HostSettlement',
    'HostTransition',
    'JournalClosed',
    'ReconcileReport',
    'apply_rider_verdicts',
    'close_or_release_riders_for',
    'journal_closed_riders',
    'reconcile_carries',
    'release_rider',
    'rider_promotion_guard',
    'stamp_rider_deliverability',
]

_METADATA_SOURCE: Final = 'rider_carry'
_GUARD: Final = 'rider'
_PARENT_CANCELLED: Final = 'parent_cancelled'
#: What reconciliation/cancel_backstop.py::CancelBackstop stamps on a child it blocks.
_BLOCK_STAMPS: Final = frozenset({_PARENT_CANCELLED, 'needs_recheck_against_main', 'parent_cancelled_relation'})
#: A host at work, or waiting to merge, keeps its riders at any age (plans/followup-riders-prd.md §1).
_HOST_AT_WORK: Final = frozenset({TaskStatus.IN_PROGRESS, TaskStatus.MERGE_DEFERRED})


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
    row = await _row_or_none(tm, project_root, rider_id)
    if row is None or _metadata_of(row).get(RIDER_OF_METADATA_KEY) != host_id:
        return None
    return _ledger_or_none(rider_id, _metadata_of(row))


async def _row_or_none(tm: TaskBackendProtocol, project_root: str, task_id: int) -> Mapping[str, Any] | None:
    try:
        return await tm.get_task(str(task_id), project_root)
    except TaskNotFoundError:
        return None


def _ledger_or_none(rider_id: object, metadata: Mapping[str, Any]) -> RiderLedger | None:
    try:
        return read_rider_ledger(metadata)
    except ValidationError:
        logger.warning('rider_carry: task %s has a malformed %s', rider_id, RIDER_LEDGER_METADATA_KEY, exc_info=True)
        return None


async def release_rider(
    tm: TaskStore,
    *,
    write_lock: asyncio.Lock,
    project_root: str,
    host_id: int,
    rider_id: int,
    reason: RiderReleaseReason,
    emit: HoldEmit,
) -> RiderRelease:
    """End the carry of *rider_id* by *host_id* without landing it: the rider goes back to the held pool.

    The rider loses ``rider_of``, the edge its carry added and the carry's ledger stamps; the host
    loses the items the carry added and the rider's line in its ``Riders:`` block. Both rows change
    in one write, or neither does, and then one ``rider_released`` event is emitted. The rider's
    status is neither read nor written, and a promotion the carry deferred is applied. A rider
    *host_id* does not carry is left alone, and the reply describes the host as it stands.
    """
    async with write_lock:
        host = await _row_or_none(tm, project_root, host_id)
        riders = await _carried_rows(tm, project_root, host_id)
        ending = [rider for rider in riders if rider.rider_id == rider_id]
        staying = [rider for rider in riders if rider.rider_id != rider_id]
        if ending:
            text = None if host is None else _host_without(host_id, host, ending, staying)
            await tm.apply_row_patches(
                project_root,
                [*(_released_patch(rider, host_id, reason) for rider in ending), *([text] if text else [])],
                actor=ActorClass.ORCHESTRATOR,
            )
            for rider in ending:
                await _after_release(tm, project_root, host_id, rider, reason, emit)
        after = await _row_or_none(tm, project_root, host_id)
    return RiderRelease(
        host_id=host_id,
        rider_id=rider_id,
        released=bool(ending),
        host=None if host is None or after is None else _host_record(
            after, details_before=host.get('details'), items=_items_or_none(after) or (),
        ),
    )


@dataclass(frozen=True)
class _CarriedRow:
    """A rider's row as its host's lookup read it; ``ledger`` is None when the stored one does not parse."""

    rider_id: int
    row: Mapping[str, Any]
    ledger: RiderLedger | None

    @property
    def line(self) -> CarriedRider:
        """The rider as its line in the host's ``Riders:`` block names it."""
        return CarriedRider(rider_id=self.rider_id, title=self.row['title'], item_keys=_readable_item_keys(self.row))

    @property
    def merged_keys(self) -> frozenset[str]:
        return frozenset(self.ledger.merged_keys) if self.ledger is not None else frozenset()

    @property
    def carried_edge(self) -> bool:
        """Whether the edge onto the host is the carry's own, not one the rider had before it."""
        return self.ledger is None or not self.ledger.waited_on_host


def _released_patch(rider: _CarriedRow, host_id: int, reason: RiderReleaseReason) -> RowPatch:
    return _carry_ended(rider, host_id, None if rider.ledger is None else rider.ledger.released(reason))


def _carry_ended(rider: _CarriedRow, host_id: int, ended: RiderLedger | None) -> RowPatch:
    """What every end of a carry writes on its rider, whose ledger becomes *ended*.

    A ledger that does not parse is left as stored: the carry still ends.
    """
    return RowPatch(
        rider.rider_id,
        metadata={} if ended is None else _ledger_metadata(ended),
        clear_keys=frozenset({RIDER_OF_METADATA_KEY}),
        drop_edges=frozenset({host_id}) if rider.carried_edge else frozenset(),
    )


def _host_without(
    host_id: int, host: Mapping[str, Any], ending: Sequence[_CarriedRow], staying: Sequence[_CarriedRow],
) -> RowPatch:
    """The host's patch once *ending* are gone: its ``Riders:`` block names *staying*, and the ending riders' items go.

    An item a staying rider also carries stays. A bundle that does not parse is left as stored.
    """
    details = with_riders_block(host.get('details'), [rider.line for rider in staying])
    items = _items_or_none(host)
    gone = frozenset[str]().union(*(rider.merged_keys for rider in ending)) - {
        key for rider in staying for key in rider.line.item_keys
    }
    kept = [item for item in items or () if item.key not in gone]
    if items is None or len(kept) == len(items):
        return RowPatch(host_id, details=details)
    if not kept:
        return RowPatch(host_id, details=details, clear_keys=frozenset({FOLLOWUP_ITEMS_METADATA_KEY}))
    return RowPatch(host_id, details=details, metadata=_bundle_metadata(kept))


@dataclass(frozen=True)
class HostTransition:
    """The status a host is about to land on, and the done provenance resolved for it, if any."""

    host_id: int
    status: str
    provenance: Mapping[str, Any] | None = None

    @property
    def ends_carries(self) -> bool:
        return self.status in TERMINAL

    @property
    def landed_commit(self) -> str | None:
        """The commit on main that carries the host's work, or None when it did not land by one.

        It was checked against main when the provenance was resolved, so no reader checks it again.
        """
        provenance = self.provenance or {}
        if self.status != TaskStatus.DONE or provenance.get('kind') not in DoneProvenance.COMMIT_REQUIRED_KINDS:
            return None
        return provenance.get('commit')


@dataclass(frozen=True)
class ClosedRider:
    """A rider its host's landing closed: the row before it, and the provenance it was closed with."""

    rider_id: int
    before: Mapping[str, Any]
    provenance: Mapping[str, Any]


@dataclass(frozen=True)
class HostSettlement:
    """What :func:`close_or_release_riders_for` did: the host write's own answer, and the riders it settled."""

    result: Mapping[str, Any]
    closed: tuple[ClosedRider, ...] = ()
    released: tuple[int, ...] = ()
    unblocked: tuple[int, ...] = ()


FlipHost = Callable[[Sequence[RowPatch]], Awaitable[Mapping[str, Any]]]
"""Performs the host's own write with the given patches in its write unit, and answers as that write does."""

JournalClosed = Callable[[int, ClosedRider], Awaitable[None]]
"""Records the closing of a rider of the given host, as a status write of its own would have been recorded."""


@dataclass(frozen=True)
class _Ending:
    """How one rider's carry is to end: closed with *commit*, or released for *reason*; exactly one is set."""

    rider: _CarriedRow
    commit: str | None = None
    reason: RiderReleaseReason | None = None

    def patch(self, host_id: int) -> RowPatch:
        if self.reason is None:
            return _closed_patch(self.rider, host_id, self.provenance)
        released = _released_patch(self.rider, host_id, self.reason)
        if not self.unblocks(host_id):
            return released
        return replace(released, clear_keys=released.clear_keys | _BLOCK_STAMPS, status=TaskStatus.PENDING.value)

    def unblocks(self, host_id: int) -> bool:
        """Whether this releases a rider that the cancel of its own host blocked, so nothing blocks it now."""
        row = self.rider.row
        return (
            self.reason is not None
            and row['status'] == TaskStatus.BLOCKED
            and _metadata_of(row).get(_PARENT_CANCELLED) == str(host_id)
        )

    @property
    def provenance(self) -> dict[str, Any]:
        """A rider lands by its host's commit, whatever kind recorded that landing for the host."""
        return {'kind': 'merged', 'commit': self.commit}


async def close_or_release_riders_for(
    tm: TaskBackendProtocol,
    project_root: str,
    transition: HostTransition,
    *,
    flip_host: FlipHost,
    emit: HoldEmit,
) -> HostSettlement:
    """End every carry of a host that lands on ``done`` or ``cancelled``, in the write that lands it.

    A rider is closed ``done`` with the host's commit when the host landed by one, the rider is
    stamped deliverable and it is still pending; otherwise it is released with the reason that
    failed. The riders' patches go to *flip_host*, which puts them in the host's write unit, so
    either the host and its riders all land or none does. The caller holds the project's write lock.

    A rider never decides its host's outcome. One whose patch the store refuses is demoted, from a
    close to a release and then to being left carried for :func:`reconcile_carries`, and the write
    is tried again; a refused host text is given up. Any other failure is the host's own and
    propagates, or is answered in band, with every rider still carried.

    Any other status, and a host that carries nothing, is one plain ``flip_host(())``.
    """
    riders = await _riders_to_settle(tm, project_root, transition)
    if not riders:
        return HostSettlement(result=await flip_host(()))
    judged = [_judged(rider, transition) for rider in riders]
    return await _settle(tm, project_root, transition.host_id, riders, judged, flip_host=flip_host, emit=emit)


async def _settle(
    tm: TaskBackendProtocol,
    project_root: str,
    host_id: int,
    riders: Sequence[_CarriedRow],
    judged: Sequence[_Ending],
    *,
    flip_host: FlipHost,
    emit: HoldEmit,
) -> HostSettlement:
    """End the *judged* carries among the host's *riders* through *flip_host*, then journal what landed.

    What landed is the answer whether or not it could be journaled.
    """
    failures = {
        ending.rider.rider_id: f'the rider is {ending.rider.row["status"]}, not pending'
        for ending in judged if ending.reason is RiderReleaseReason.CLOSE_FAILED
    }
    host = await _row_or_none(tm, project_root, host_id)
    result, landed = await _flip_with_endings(host_id, host, riders, judged, flip_host=flip_host, failures=failures)
    if write_failure_reason(result) is not None:
        return HostSettlement(result=result)
    emit = _logging_failures(emit)
    for rider_id, error in failures.items():
        await emit(EventType.rider_close_failed, {'host': host_id, 'rider': rider_id, 'error': error})
    for ending in landed:
        await _after_ending(tm, project_root, host_id, ending, emit)
    return HostSettlement(
        result=result,
        closed=tuple(
            ClosedRider(ending.rider.rider_id, before=ending.rider.row, provenance=ending.provenance)
            for ending in landed if ending.reason is None
        ),
        released=tuple(ending.rider.rider_id for ending in landed if ending.reason is not None),
        unblocked=tuple(ending.rider.rider_id for ending in landed if ending.unblocks(host_id)),
    )


def _logging_failures(emit: HoldEmit) -> HoldEmit:
    """*emit* for an event whose write has landed: a failure is logged, since raising it would deny the write."""

    async def journal(event_type: EventType, payload: Mapping[str, object]) -> None:
        try:
            await emit(event_type, payload)
        except Exception:
            logger.exception('rider_carry: %s landed but was not journaled: %s', event_type.value, dict(payload))

    return journal


async def journal_closed_riders(host_id: int, settlement: HostSettlement, journal: JournalClosed) -> None:
    """Have *journal* record every rider *settlement* closed; one it fails on is logged, and the next still recorded."""
    for rider in settlement.closed:
        try:
            await journal(host_id, rider)
        except Exception:
            logger.exception('rider_carry: rider %s closed with host %s but was not journaled', rider.rider_id, host_id)


async def _flip_with_endings(
    host_id: int,
    host: Mapping[str, Any] | None,
    riders: Sequence[_CarriedRow],
    judged: Sequence[_Ending],
    *,
    flip_host: FlipHost,
    failures: dict[int, str],
) -> tuple[Mapping[str, Any], list[_Ending]]:
    """The host write's answer and the endings that landed with it, each refused one demoted and noted in *failures*.

    Every retry drops the host's text or demotes one rider, and a rider is demoted at most twice.
    """
    endings = {ending.rider.rider_id: ending for ending in judged}
    writes_text = host is not None
    while True:
        released = [ending.rider for ending in endings.values() if ending.reason is not None]
        patches = [ending.patch(host_id) for ending in endings.values()]
        if released and host is not None and writes_text:
            staying = [rider for rider in riders if rider not in released]
            patches.append(_host_without(host_id, host, released, staying))
        try:
            return await flip_host(patches), list(endings.values())
        except RowPatchError as refused:
            logger.warning('rider_carry: host %s lands without one of its patches: %s', host_id, refused)
            if refused.task_id == host_id and writes_text:
                writes_text = False
            elif (demoted := endings.pop(refused.task_id, None)) is None:
                raise
            else:
                failures[refused.task_id] = str(refused)
                if demoted.reason is None:
                    endings[refused.task_id] = _Ending(demoted.rider, reason=RiderReleaseReason.CLOSE_FAILED)


@dataclass(frozen=True)
class ReconcileReport:
    """One sweep of a project's carries: the riders it closed, released, and put back from blocked to pending."""

    project_id: str
    closed: tuple[int, ...]
    released: tuple[int, ...]
    unblocked: tuple[int, ...]


async def reconcile_carries(
    tm: TaskStore,
    *,
    write_lock: asyncio.Lock,
    project_root: str,
    emit: HoldEmit,
    journal_closed: JournalClosed,
    now: datetime,
) -> ReconcileReport:
    """End every carry its host can no longer deliver, one host at a time (decision 18).

    A rider whose host is finished, or gone, is settled as that host's own landing would have
    settled it. A pending rider carried longer than ``followup_packing.RIDER_RESERVE_DAYS`` by a host
    that is not at work is released. Each host is one acquisition of *write_lock*, under which its
    row and its riders are read again, so nothing found before is acted on. A host that could not be
    settled is logged and the next pass tries it again. *journal_closed* is told of each closed rider
    and its host once that lock is free; one ``rider_reconciled`` event reports the pass.
    """
    settled: list[HostSettlement] = []
    for host_id in await _carrying_hosts(tm, project_root):
        try:
            async with write_lock:
                settlement = await _settle_standing_host(tm, project_root, host_id, emit=emit, now=now)
        except Exception:
            logger.exception('rider_carry: the sweep could not settle the riders of host %s in %s', host_id, project_root)
            continue
        settled.append(settlement)
        await journal_closed_riders(host_id, settlement, journal_closed)
    report = ReconcileReport(
        project_id=resolve_project_id(project_root),
        closed=tuple(rider.rider_id for settlement in settled for rider in settlement.closed),
        released=tuple(rider_id for settlement in settled for rider_id in settlement.released),
        unblocked=tuple(rider_id for settlement in settled for rider_id in settlement.unblocked),
    )
    await emit(EventType.rider_reconciled, {
        'project': report.project_id, 'closed': list(report.closed),
        'released': list(report.released), 'unblocked': list(report.unblocked),
    })
    return report


async def _carrying_hosts(tm: TaskBackendProtocol, project_root: str) -> list[int]:
    """Every host some task names in ``rider_of``, read to the end first: ending a carry shrinks the set paged."""
    hosts = {
        row.get('matched_value')
        async for page in metadata_lookup_pages(tm, project_root, RIDER_OF_METADATA_KEY, include_value=True)
        for row in page['results']
    }
    return sorted(host for host in hosts if isinstance(host, int))


async def _settle_standing_host(
    tm: TaskStore, project_root: str, host_id: int, *, emit: HoldEmit, now: datetime,
) -> HostSettlement:
    """Settle the riders of a host as it stands now; the host's own row changes only in its rider text and items."""

    async def write_riders(patches: Sequence[RowPatch]) -> Mapping[str, Any]:
        await tm.apply_row_patches(project_root, patches, actor=ActorClass.RECONCILIATION)
        return {'success': True}

    host = await _row_or_none(tm, project_root, host_id)
    status = TaskStatus.CANCELLED.value if host is None else host['status']
    if status in _HOST_AT_WORK:
        return HostSettlement(result={})
    if status in TERMINAL:
        provenance = None if host is None else _metadata_of(host).get('done_provenance')
        transition = HostTransition(host_id, status, provenance if isinstance(provenance, Mapping) else None)
        return await close_or_release_riders_for(tm, project_root, transition, flip_host=write_riders, emit=emit)
    riders = await _carried_rows(tm, project_root, host_id)
    stalled = [
        _Ending(rider, reason=RiderReleaseReason.HOST_STALLED) for rider in riders if _reserve_is_over(rider, now)
    ]
    if not stalled:
        return HostSettlement(result={})
    return await _settle(tm, project_root, host_id, riders, stalled, flip_host=write_riders, emit=emit)


def _reserve_is_over(rider: _CarriedRow, now: datetime) -> bool:
    """Whether a pending rider's carry is older than the reserve; one a human re-statused is left to its host's end."""
    carried_at = None if rider.ledger is None else rider.ledger.carried_at
    if carried_at is None or rider.row['status'] != TaskStatus.PENDING:
        return False
    return now - datetime.fromisoformat(carried_at) > timedelta(days=RIDER_RESERVE_DAYS)


async def _riders_to_settle(
    tm: TaskBackendProtocol, project_root: str, transition: HostTransition,
) -> list[_CarriedRow]:
    """The riders the transition ends the carry of; none when they cannot be read, which the sweep repairs."""
    if not transition.ends_carries:
        return []
    try:
        return await _carried_rows(tm, project_root, transition.host_id)
    except Exception:
        logger.warning(
            'rider_carry: the riders of host %s are unreadable, so it lands without settling them',
            transition.host_id, exc_info=True,
        )
        return []


def _judged(rider: _CarriedRow, transition: HostTransition) -> _Ending:
    """How *rider*'s carry ends with this transition, from what was read alone."""
    if transition.status == TaskStatus.CANCELLED:
        return _Ending(rider, reason=RiderReleaseReason.HOST_CANCELLED)
    if transition.landed_commit is None:
        return _Ending(rider, reason=RiderReleaseReason.HOST_NOT_MERGED)
    if rider.ledger is None or rider.ledger.deliverable_at is None:
        return _Ending(rider, reason=RiderReleaseReason.NOT_DELIVERABLE)
    if rider.row['status'] != TaskStatus.PENDING:
        return _Ending(rider, reason=RiderReleaseReason.CLOSE_FAILED)
    return _Ending(rider, commit=transition.landed_commit)


def _closed_patch(rider: _CarriedRow, host_id: int, provenance: Mapping[str, Any]) -> RowPatch:
    """The rider done with *provenance*, and promoted by its host when it is still held."""
    ended = _carry_ended(rider, host_id, None if rider.ledger is None else rider.ledger.closed())
    promotion = _rider_promotion(rider, host_id)
    if promotion is not None:
        ended = replace(
            ended,
            metadata={**ended.metadata, **promotion.metadata},
            drop_edges=ended.drop_edges | {promotion.depends_on},
        )
    return replace(ended, status=TaskStatus.DONE.value, audit_fields={'done_provenance': provenance})


def _rider_promotion(rider: _CarriedRow, host_id: int) -> EdgeDrop | None:
    return promotion_drop(rider.row, PromotionCause.RIDER, str(host_id))


async def _after_ending(
    tm: TaskBackendProtocol, project_root: str, host_id: int, ending: _Ending, emit: HoldEmit,
) -> None:
    """Journal an ending that landed; a release then has its deferred promotion applied."""
    rider = ending.rider
    if ending.reason is not None:
        await _after_release(tm, project_root, host_id, rider, ending.reason, emit)
        return
    await emit(EventType.rider_closed, {'host': host_id, 'rider': rider.rider_id, 'commit': ending.commit})
    if _rider_promotion(rider, host_id) is not None:
        await emit_promoted(emit, rider.rider_id, PromotionCause.RIDER, str(host_id))


async def _after_release(
    tm: TaskBackendProtocol,
    project_root: str,
    host_id: int,
    rider: _CarriedRow,
    reason: RiderReleaseReason,
    emit: HoldEmit,
) -> None:
    """Journal a release that landed, then apply the promotion the carry deferred, if any.

    A promotion that fails is only logged: the repromote sweep finds dependents and citations again.
    """
    await emit(EventType.rider_released, {'host': host_id, 'rider': rider.rider_id, 'reason': reason.value})
    deferred = None if rider.ledger is None else rider.ledger.deferred_promotion
    if deferred is None:
        return
    try:
        await promote(tm, project_root, rider.rider_id, by=deferred.by, ref=deferred.ref, emit=emit)
    except Exception:
        logger.warning(
            'rider_carry: the %s promotion of released rider %s failed', deferred.by, rider.rider_id, exc_info=True,
        )


def rider_promotion_guard(task: Mapping[str, object], by: str, ref: str | None) -> PromotionDeferral | None:
    """The promotion guard that keeps a carried rider held until its carry ends (decision 11).

    The first cause it defers is recorded on the rider's ledger, and :func:`release_rider` applies
    it; a rider that lands with its host needs no promotion. The server registers it at start.
    """
    metadata = _metadata_of(task)
    host_id = metadata.get(RIDER_OF_METADATA_KEY)
    cause = PromotionCause(by)
    if host_id is None or not promotion_is_deferrable(cause):
        return None
    ledger = _ledger_or_none(task.get('id'), metadata)
    stamp = None
    if ledger is not None and ledger.deferred_promotion is None:
        stamp = _ledger_metadata(ledger.deferring(
            DeferredPromotion(by=cause, ref=ref, at=datetime.now(UTC).isoformat(), guard=_GUARD),
        ))
    return PromotionDeferral(guard=_GUARD, reason=f'host {host_id} carries this rider', stamp=stamp)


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
    row = await _row_or_none(tm, project_root, rider_id)
    if row is None:
        return RiderSkip.NOT_FOUND
    metadata = _metadata_of(row)
    ledger = _ledger_or_none(rider_id, metadata)
    if ledger is None:
        return RiderSkip.LEDGER_MALFORMED
    return _OfferedRow(rider_id=rider_id, row=row, metadata=metadata, ledger=ledger.offered(host_id=host_id, at=at))


def _items_open_to_riders(host: Mapping[str, Any]) -> tuple[FollowupItem, ...] | None:
    """The host's items, or None when it can carry nothing: it is finished, or its bundle does not parse."""
    return None if host.get('status') in TERMINAL else _items_or_none(host)


def _items_or_none(row: Mapping[str, Any]) -> tuple[FollowupItem, ...] | None:
    """The items a task row stands for, or None when its bundle does not parse."""
    try:
        return _items_of(row.get('title'), _metadata_of(row))
    except FollowupBundleInvalid as exc:
        logger.warning('rider_carry: the follow-up items of task %s do not parse: %s', row.get('id'), exc)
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
    riders = [rider.line for rider in await _carried_rows(tm, project_root, host_id)]
    details = with_riders_block(stored, riders)
    before = stored if details != stored else with_riders_block(
        stored, [rider for rider in riders if rider.rider_id not in carried],
    )
    await tm.update_task(
        str(host_id), project_root,
        metadata=json.dumps(_bundle_metadata(items) if items else {}), metadata_mode='merge', details=details,
    )
    return _host_record({**host, 'details': details}, details_before=before, items=items)


def _host_record(
    host: Mapping[str, Any], *, details_before: str | None, items: tuple[FollowupItem, ...],
) -> CarriedHost:
    """*host* as written, holding *items*, and its text fingerprint while its details were *details_before*."""
    description, details = host.get('description'), host.get('details') or ''
    return CarriedHost(
        text_fp_before=task_text_fingerprint(description, details_before),
        text_fp_after=task_text_fingerprint(description, details),
        details=details,
        followup_items=items,
    )


async def _carried_rows(tm: TaskBackendProtocol, project_root: str, host_id: int) -> list[_CarriedRow]:
    """Every rider the store says *host_id* carries, whichever call carried it."""
    found = await tm.find_tasks_by_metadata(project_root, RIDER_OF_METADATA_KEY, host_id, include_rows=True)
    return [
        _CarriedRow(
            rider_id=row['task_id'], row={**row, 'id': row['task_id']},
            ledger=_ledger_or_none(row['task_id'], _metadata_of(row)),
        )
        for row in found['results']
    ]


def _readable_item_keys(row: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(item.key for item in _items_or_none(row) or ())


def _metadata_of(row: Mapping[str, Any]) -> Mapping[str, Any]:
    return raw_metadata_dict(row.get('metadata'), source=_METADATA_SOURCE)


def _bundle_metadata(items: Sequence[FollowupItem]) -> dict[str, Any]:
    return {FOLLOWUP_ITEMS_METADATA_KEY: [item.model_dump(mode='json') for item in items]}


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
