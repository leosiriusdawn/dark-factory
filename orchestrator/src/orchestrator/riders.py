"""Which held follow-ups a planning host is offered to carry: the pure rider selector.

Contract: plans/followup-riders-prd.md §4.1 and §3 decisions 6 and 8. Every rule lives here: the
held test, the key-subset limit, the PRD-host coverage rule, ranking, the cap and which tasks may
host. The module does no I/O. The workflow's plan-boundary glue
(``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._offer_riders``) reads the pending
pool, calls :func:`select_rider_offers` and records the offers; :class:`SkipReason` names each way
it can fail to.

Rows are task dicts as the scheduler reads them, and are read only through the shared one-home
readers, so the selector agrees with the scheduler and the packer on every wire shape. Task ids
are compared as the strings ``shared.task_fields.dependency_ids`` yields. The replies of the three
rider verbs are read through their shared models in ``shared/src/shared/rider_ledger.py``.

A held row whose ``followup_hold``, ``followup_items`` or ``rider_ledger`` record does not parse is
never offered, and is logged once per task and record per process, not on every host's dispatch.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Literal, TypeVar

from pydantic import BaseModel, ValidationError
from shared.declared_files import declared_files
from shared.followup_hold_records import (
    FOLLOWUP_HOLD_METADATA_KEY,
    FOLLOWUP_HOLDER_METADATA_KEY,
    FollowupHold,
)
from shared.followup_items import (
    FOLLOWUP_ITEMS_METADATA_KEY,
    MAX_FOLLOWUP_ITEMS,
    FollowupBundleInvalid,
    FollowupItem,
    task_items,
)
from shared.mcp_envelope import parse_tool_result, tool_write_failure
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderDecline,
    RiderOutcome,
    RiderRelease,
    RiderStamp,
    read_rider_ledger,
)
from shared.spawned_from import spawned_from_id
from shared.task_fields import dependency_ids, is_deterministic
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_priorities import PriorityTier
from shared.task_statuses import TaskStatus

from orchestrator.config import coerce_tier
from orchestrator.module_charter import derive_modules
from orchestrator.plan_riders import RiderVerdict

__all__ = [
    'CarriedRidersUnreadable',
    'RiderCarriesUnsettled',
    'HostView',
    'RiderLedgerWriteFailed',
    'RiderOffer',
    'RiderRelation',
    'SkipReason',
    'applied_outcomes',
    'apply_result',
    'carried_riders',
    'host_item_count',
    'host_view',
    'may_take_riders',
    'offerable',
    'pending_host_views',
    'release_result',
    'select_rider_offers',
    'stamp_result',
    'wire_offers',
]

logger = logging.getLogger(__name__)

RiderRelation = Literal['sibling', 'child', 'none']
_R = TypeVar('_R', bound=BaseModel)

#: The tiers that may host riders: a host is a medium-or-higher task (PRD §1).
_HOST_TIERS: Final = frozenset({PriorityTier.CRITICAL.value, PriorityTier.HIGH.value, PriorityTier.MEDIUM.value})
_RELATION_RANK: Final[Mapping[RiderRelation, int]] = {'sibling': 0, 'child': 1, 'none': 2}
#: An absent, naive or unparseable ``pending_since`` sorts as oldest, as fused-memory's packer reads it.
_OLDEST: Final = datetime.min.replace(tzinfo=UTC)
_PRD_PATH_KEY: Final = 'prd_path'
_PENDING_SINCE_KEY: Final = 'pending_since'
_SPAWNED_FROM_KEY: Final = 'spawned_from'
#: The malformed-record warning memo: one WARNING per (task id, record key) per process, as
#: ``orchestrator/src/orchestrator/config.py::coerce_tier`` memoizes its unknown priorities.
_warned_malformed: set[tuple[str, str]] = set()
_MAX_WARNED_MALFORMED: Final = 1000
_MAX_WARNED_ID_LEN: Final = 200


class SkipReason(StrEnum):
    """The offer step that failed for a host, which then recorded no offers: ``rider_offers_skipped.reason``.

    One member per failed step: the pool read, the selection, the ledger write. A host that simply
    had no fitting rider, or that may not host at all, emits no ``rider_offers_skipped`` row, so
    these rows are failures and never the count of hosts offered nothing.
    """

    POOL_UNREADABLE = 'pool_unreadable'
    SELECTION_FAILED = 'selection_failed'
    LEDGER_WRITE_FAILED = 'ledger_write_failed'


class RiderLedgerWriteFailed(ValueError):
    """The reply of a rider verb is not a successful one: nothing it was asked for may be reported as recorded."""


class CarriedRidersUnreadable(ValueError):
    """The store's answer to which riders a host carries is not a whole one."""


class RiderCarriesUnsettled(Exception):
    """The store has not confirmed what the plan says of a host's carries, so the host may not merge yet.

    Its landing would close as done every rider the store holds stamped deliverable, one it will not
    deliver included. Raised in the merge phase only, whose tail turns it into a requeue.
    """


@dataclass(frozen=True)
class HostView:
    """A task that may host riders: its lock keys, whether it is a PRD task, and its parent."""

    task_id: str
    keys: frozenset[str]
    is_prd: bool
    spawned_from: str | None


@dataclass(frozen=True)
class RiderOffer:
    """One held task offered to a host; ``keys`` is a subset of the host's by construction, ``rank`` is 1-based."""

    rider_id: int
    rank: int
    keys: frozenset[str]
    files: tuple[str, ...]
    relation: RiderRelation
    declines: int
    title: str
    description: str
    items: tuple[FollowupItem, ...]

    @property
    def item_count(self) -> int:
        """How many observations the rider stands for; one when it names none."""
        return max(1, len(self.items))


@dataclass(frozen=True)
class _HeldRider:
    """A row :func:`offerable` accepted, with the records it parsed to accept it, so no rule parses them twice."""

    rider_id: int
    title: str
    description: str
    files: tuple[str, ...]
    items: tuple[FollowupItem, ...]
    declines: int
    spawned_from: str | None
    pending_since: datetime


@dataclass(frozen=True)
class _Candidate:
    offer: RiderOffer
    pending_since: datetime

    def rank_key(self) -> tuple[int, int, datetime, int]:
        offer = self.offer
        return (_RELATION_RANK[offer.relation], offer.declines, self.pending_since, offer.rider_id)


def host_view(task: Mapping[str, Any], keys: Iterable[str]) -> HostView | None:
    """*task* as a host holding *keys*, or None when it may not host: below medium, deterministic, or no integer id.

    An absent priority reads as medium. The id must be an integer because a rider's ledger records
    its host by id (``shared/src/shared/rider_ledger.py::RiderLedger.last_host``).
    """
    if not _can_host(task) or _int_id(task) is None:
        return None
    metadata = coerce_task_metadata(task.get('metadata')) or {}
    prd_path = metadata.get(_PRD_PATH_KEY)
    return HostView(
        task_id=str(task.get('id')),
        keys=frozenset(keys),
        is_prd=isinstance(prd_path, str) and bool(prd_path.strip()),
        spawned_from=spawned_from_id(metadata.get(_SPAWNED_FROM_KEY)),
    )


def pending_host_views(
    rows: Iterable[Mapping[str, Any]], lock_keys_for: Callable[[Mapping[str, Any]], Sequence[str]],
) -> tuple[HostView, ...]:
    """The pending rows that may host, as views; *lock_keys_for* is asked only for those rows."""
    views: list[HostView] = []
    for row in rows:
        if row.get('status') != TaskStatus.PENDING or not _can_host(row):
            continue
        view = host_view(row, lock_keys_for(row))
        if view is not None:
            views.append(view)
    return tuple(views)


def may_take_riders(host: HostView, *, exclude_prd_hosts: bool) -> bool:
    """False when *host* is offered nothing whatever the pool holds: a PRD host under ``exclude_prd_hosts``."""
    return not (exclude_prd_hosts and host.is_prd)


def offerable(task: Mapping[str, Any], *, depended_on: Set[str]) -> bool:
    """True when *task* is a held follow-up that may be offered to a host.

    Held means its ``followup_hold`` record parses, is not promoted, and its holder edge is among
    the task's dependencies. It must also be pending, declare at least one file, not already ride
    a host, not be a dependency of a task in *depended_on*, and carry a readable
    ``followup_items`` bundle and ``rider_ledger``.
    """
    return _held_rider(task, depended_on=depended_on) is not None


def select_rider_offers(
    host: HostView,
    pending_pool: Sequence[Mapping[str, Any]],
    lock_keys_for: Callable[[Mapping[str, Any]], Sequence[str]],
    *,
    lock_depth: int,
    max_offers: int,
    exclude_prd_hosts: bool,
) -> tuple[RiderOffer, ...]:
    """The riders *host* is offered from the *pending_pool*, best first, at most *max_offers*.

    A rider is offered when it is :func:`offerable`, its derived lock keys are non-empty and a
    subset of the host's, and, for a PRD host, no other non-PRD pending host in *pending_pool*
    covers it. *lock_keys_for* answers a pool row's lock keys. It is asked only for a PRD host
    with at least one subset survivor, and then only for the rows :func:`pending_host_views`
    views, so any other host costs no key derivation. Ranking: sibling, then child, then
    unrelated; then fewer declines; then older ``pending_since``; then lower id.
    """
    if not may_take_riders(host, exclude_prd_hosts=exclude_prd_hosts):
        return ()
    depended_on = frozenset(dependency for row in pending_pool for dependency in dependency_ids(row))
    candidates: list[_Candidate] = []
    for row in pending_pool:
        held = _held_rider(row, depended_on=depended_on)
        candidate = None if held is None else _candidate(held, host, lock_depth=lock_depth)
        if candidate is not None:
            candidates.append(candidate)
    if host.is_prd and candidates:
        cover_keys = [
            view.keys for view in pending_host_views(pending_pool, lock_keys_for)
            if not view.is_prd and view.task_id != host.task_id
        ]
        candidates = [
            candidate for candidate in candidates
            if not any(candidate.offer.keys <= keys for keys in cover_keys)
        ]
    ranked = sorted(candidates, key=_Candidate.rank_key)[:max_offers]
    return tuple(replace(candidate.offer, rank=rank) for rank, candidate in enumerate(ranked, start=1))


def host_item_count(task: Mapping[str, Any]) -> int:
    """How many follow-up items *task* stands for itself; a bundle that does not parse reads as full, so nothing joins it."""
    metadata = coerce_task_metadata(task.get('metadata')) or {}
    try:
        return len(task_items(title=_text_field(task, 'title'), files=declared_files(metadata), metadata=metadata))
    except FollowupBundleInvalid as exc:
        _warn_malformed_once(task, FOLLOWUP_ITEMS_METADATA_KEY, exc)
        return MAX_FOLLOWUP_ITEMS


def wire_offers(offers: Iterable[RiderOffer], verdicts: Iterable[RiderVerdict] = ()) -> list[dict[str, Any]]:
    """The ``offers`` argument of ``apply_rider_verdicts``: each of *offers* with its one of *verdicts*, if any."""
    answers = {verdict.rider_id: verdict for verdict in verdicts}
    return [_wire_offer(offer, answers.get(offer.rider_id)) for offer in offers]


def _wire_offer(offer: RiderOffer, answer: RiderVerdict | None) -> dict[str, Any]:
    offered = OfferedRider(
        rider_id=offer.rider_id,
        rank=offer.rank,
        verdict=None if answer is None else answer.verdict,
        reason=None if answer is None or answer.accepted else RiderDecline(answer.reason),
    )
    return offered.model_dump(mode='json', exclude_none=True)


def apply_result(body: object) -> RiderApplyResult:
    """The ``apply_rider_verdicts`` reply in the JSON-RPC *body*, validated through its one shared model.

    Raises :class:`RiderLedgerWriteFailed` when *body* is not a successful reply or the reply does
    not validate, so an outcome this build does not know is a recorded write failure.
    """
    return _validated_reply(body, 'apply_rider_verdicts', RiderApplyResult)


def release_result(body: object) -> RiderRelease:
    """The ``release_rider`` reply in *body*; raises as :func:`apply_result` does."""
    return _validated_reply(body, 'release_rider', RiderRelease)


def stamp_result(body: object) -> RiderStamp:
    """The ``stamp_rider_deliverability`` reply in *body*; raises as :func:`apply_result` does."""
    return _validated_reply(body, 'stamp_rider_deliverability', RiderStamp)


def carried_riders(body: object) -> dict[int, tuple[str, ...]]:
    """The riders a ``find_tasks_by_metadata`` page of one host's ``rider_of`` holds, each with its declared files.

    The lookup must ask for rows. Raises :class:`CarriedRidersUnreadable` for a reply that is not a
    whole answer, so a host whose riders cannot be read is never taken for one without any. A whole
    answer is one page, and none of its rows elided: a host carries far fewer riders than a page holds.
    """
    try:
        reply = _successful_reply(body, 'find_tasks_by_metadata')
        rows, pagination = reply['results'], reply['pagination']
        if pagination['has_more'] is not False:
            raise CarriedRidersUnreadable(f'the lookup returned {len(rows)} of {pagination["total"]} riders')
        elided = [row['task_id'] for row in rows if row.get('truncated_row')]
        if elided:
            raise CarriedRidersUnreadable(f'the lookup elided the metadata of riders {elided}')
        return {int(row['task_id']): tuple(declared_files(row.get('metadata'))) for row in rows}
    except CarriedRidersUnreadable:
        raise
    except (RiderLedgerWriteFailed, AttributeError, KeyError, TypeError, ValueError) as exc:
        raise CarriedRidersUnreadable(f'the riders of a host could not be read: {exc!r}') from exc


def _validated_reply(body: object, tool: str, model: type[_R]) -> _R:
    try:
        return model.model_validate(_successful_reply(body, tool))
    except ValidationError as exc:
        raise RiderLedgerWriteFailed(f'{tool} replied off its model: {exc}') from exc


def _successful_reply(body: object, tool: str) -> dict[str, Any]:
    failure = tool_write_failure(body)
    if failure is not None:
        raise RiderLedgerWriteFailed(failure)
    reply, envelope_error = parse_tool_result(body, None, dict)
    if envelope_error is not None or reply is None:
        raise RiderLedgerWriteFailed(f'{tool} replied with no result: {envelope_error!r}')
    return reply


def applied_outcomes(result: RiderApplyResult) -> dict[int, RiderOutcome]:
    """The outcomes the store wrote, by rider id: every one but the SKIPPED."""
    return {
        outcome.rider_id: outcome for outcome in result.outcomes if outcome.applied is not RiderApplied.SKIPPED
    }


def _held_rider(task: Mapping[str, Any], *, depended_on: Set[str]) -> _HeldRider | None:
    """*task* with the records :func:`offerable` reads, parsed once; None when it is not offerable."""
    rider_id = _int_id(task)
    if task.get('status') != TaskStatus.PENDING or rider_id is None:
        return None
    metadata = coerce_task_metadata(task.get('metadata'))
    if not metadata:
        return None
    if metadata.get(FOLLOWUP_HOLDER_METADATA_KEY) is not None or metadata.get(RIDER_OF_METADATA_KEY) is not None:
        return None
    if str(task.get('id')) in depended_on or not _held_now(task, metadata):
        return None
    files = declared_files(metadata)
    if not files:
        return None
    try:
        items = task_items(title=_text_field(task, 'title'), files=files, metadata=metadata)
    except (FollowupBundleInvalid, ValidationError) as exc:
        _warn_malformed_once(task, FOLLOWUP_ITEMS_METADATA_KEY, exc)
        return None
    try:
        ledger = read_rider_ledger(metadata)
    except ValidationError as exc:
        _warn_malformed_once(task, RIDER_LEDGER_METADATA_KEY, exc)
        return None
    return _HeldRider(
        rider_id=rider_id,
        title=_text_field(task, 'title'),
        description=_text_field(task, 'description'),
        files=files,
        items=items,
        declines=ledger.declines,
        spawned_from=spawned_from_id(metadata.get(_SPAWNED_FROM_KEY)),
        pending_since=_pending_since(metadata),
    )


def _candidate(held: _HeldRider, host: HostView, *, lock_depth: int) -> _Candidate | None:
    """*held* as an unranked offer when its keys fit inside the host's; None otherwise."""
    keys = frozenset(derive_modules(list(held.files), lock_depth, task_id=str(held.rider_id)))
    if not keys or not keys <= host.keys:
        return None
    offer = RiderOffer(
        rider_id=held.rider_id,
        rank=0,
        keys=keys,
        files=held.files,
        relation=_relation(held.spawned_from, host),
        declines=held.declines,
        title=held.title,
        description=held.description,
        items=held.items,
    )
    return _Candidate(offer=offer, pending_since=held.pending_since)


def _can_host(task: Mapping[str, Any]) -> bool:
    return coerce_tier(task.get('priority')) in _HOST_TIERS and not is_deterministic(task)


def _held_now(task: Mapping[str, Any], metadata: Mapping[str, Any]) -> bool:
    """fused-memory's ``followup_hold.held_by`` rule: the record parses, is unpromoted, and its edge is present."""
    raw = metadata.get(FOLLOWUP_HOLD_METADATA_KEY)
    if raw is None:
        return False
    try:
        record = FollowupHold.model_validate(raw)
    except ValidationError as exc:
        _warn_malformed_once(task, FOLLOWUP_HOLD_METADATA_KEY, exc)
        return False
    return record.promoted is None and str(record.holder) in dependency_ids(task)


def _warn_malformed_once(task: Mapping[str, Any], record_key: str, error: Exception) -> None:
    """One WARNING that *task* is not offered because its *record_key* record does not parse, per process.

    The memo is capped, and logs once when it fills, so a store full of bad records cannot grow
    it without bound.
    """
    key = (str(task.get('id'))[:_MAX_WARNED_ID_LEN], record_key)
    if key in _warned_malformed or len(_warned_malformed) >= _MAX_WARNED_MALFORMED:
        return
    _warned_malformed.add(key)
    logger.warning(
        'riders: task %s carries a malformed %s record and is not offered as a rider: %s', key[0], record_key, error,
    )
    if len(_warned_malformed) >= _MAX_WARNED_MALFORMED:
        logger.warning(
            'riders: the malformed-record warning memo reached its cap of %d; '
            'further malformed rider records are not logged until process restart',
            _MAX_WARNED_MALFORMED,
        )


def _relation(rider_parent: str | None, host: HostView) -> RiderRelation:
    if rider_parent is not None and rider_parent == host.spawned_from:
        return 'sibling'
    if rider_parent == host.task_id:
        return 'child'
    return 'none'


def _pending_since(metadata: Mapping[str, Any]) -> datetime:
    raw = metadata.get(_PENDING_SINCE_KEY)
    if not isinstance(raw, str):
        return _OLDEST
    try:
        moment = datetime.fromisoformat(raw)
    except ValueError:
        return _OLDEST
    return moment if moment.utcoffset() is not None else _OLDEST


def _int_id(task: Mapping[str, Any]) -> int | None:
    raw = task.get('id')
    if isinstance(raw, bool):
        return None
    try:
        return int(str(raw))
    except ValueError:
        return None


def _text_field(task: Mapping[str, Any], field: str) -> str:
    text = task.get(field)
    return text if isinstance(text, str) else ''
