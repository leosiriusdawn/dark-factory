"""Which held follow-ups a planning host is offered to carry: the pure rider selector.

Contract: plans/followup-riders-prd.md §4.1 and §3 decisions 6 and 8. Every rule lives here: the
held test, the key-subset limit, the PRD-host coverage rule, ranking, the cap and which tasks may
host. The module does no I/O. The workflow's plan-boundary glue
(``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._offer_riders``) reads the pending
pool, calls :func:`select_rider_offers` and records the offers; :class:`SkipReason` names each way
it can fail to.

Rows are task dicts as the scheduler reads them, and are read only through the shared one-home
readers, so the selector agrees with the scheduler and the packer on every wire shape. Task ids
are compared as the strings ``shared.task_fields.dependency_ids`` yields.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Literal

from pydantic import ValidationError
from shared.declared_files import declared_files
from shared.followup_hold_records import (
    FOLLOWUP_HOLD_METADATA_KEY,
    FOLLOWUP_HOLDER_METADATA_KEY,
    FollowupHold,
)
from shared.followup_items import FollowupBundleInvalid, task_items
from shared.mcp_envelope import parse_tool_result, tool_write_failure
from shared.rider_ledger import read_rider_ledger
from shared.spawned_from import spawned_from_id
from shared.task_fields import dependency_ids, is_deterministic
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_priorities import PriorityTier
from shared.task_statuses import TaskStatus

from orchestrator.config import coerce_tier
from orchestrator.module_charter import derive_modules

__all__ = [
    'HostView',
    'RiderLedgerWriteFailed',
    'RiderOffer',
    'RiderRelation',
    'SkipReason',
    'host_view',
    'offerable',
    'pending_host_views',
    'recorded_rider_ids',
    'select_rider_offers',
]

logger = logging.getLogger(__name__)

RiderRelation = Literal['sibling', 'child', 'none']

#: The tiers that may host riders: a host is a medium-or-higher task (PRD §1).
_HOST_TIERS: Final = frozenset({PriorityTier.CRITICAL.value, PriorityTier.HIGH.value, PriorityTier.MEDIUM.value})
_RELATION_RANK: Final[Mapping[RiderRelation, int]] = {'sibling': 0, 'child': 1, 'none': 2}
#: An absent, naive or unparseable ``pending_since`` sorts as oldest, as fused-memory's packer reads it.
_OLDEST: Final = datetime.min.replace(tzinfo=UTC)
_RIDER_OF_KEY: Final = 'rider_of'
_PRD_PATH_KEY: Final = 'prd_path'
_PENDING_SINCE_KEY: Final = 'pending_since'
_SPAWNED_FROM_KEY: Final = 'spawned_from'
#: ``apply_rider_verdicts``' outcome for an offer it recorded on the rider's ledger.
_RECORDED: Final = 'offered'


class SkipReason(StrEnum):
    """Why a host recorded no offers although riders are enabled: ``rider_offers_skipped.reason``."""

    POOL_UNREADABLE = 'pool_unreadable'
    SELECTION_FAILED = 'selection_failed'
    LEDGER_WRITE_FAILED = 'ledger_write_failed'


class RiderLedgerWriteFailed(ValueError):
    """The ``apply_rider_verdicts`` reply is not a successful one: no offer may be reported as recorded."""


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
    item_count: int
    relation: RiderRelation
    declines: int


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


def offerable(task: Mapping[str, Any], *, depended_on: Set[str]) -> bool:
    """True when *task* is a held follow-up that may be offered to a host.

    Held means its ``followup_hold`` record parses, is not promoted, and its holder edge is among
    the task's dependencies. It must also be pending, declare at least one file, not already ride
    a host, not be a dependency of a task in *depended_on*, and carry a readable
    ``followup_items`` bundle and ``rider_ledger``.
    """
    if task.get('status') != TaskStatus.PENDING or _int_id(task) is None:
        return False
    metadata = coerce_task_metadata(task.get('metadata'))
    if not metadata:
        return False
    if metadata.get(FOLLOWUP_HOLDER_METADATA_KEY) is not None or metadata.get(_RIDER_OF_KEY) is not None:
        return False
    if str(task.get('id')) in depended_on or not _held_now(task, metadata):
        return False
    files = declared_files(metadata)
    if not files:
        return False
    try:
        task_items(title=_title(task), files=files, metadata=metadata)
        read_rider_ledger(metadata)
    except (FollowupBundleInvalid, ValidationError):
        return False
    return True


def select_rider_offers(
    host: HostView,
    held_pool: Sequence[Mapping[str, Any]],
    pending_hosts: Sequence[HostView],
    *,
    lock_depth: int,
    max_offers: int,
    exclude_prd_hosts: bool,
) -> tuple[RiderOffer, ...]:
    """The riders *host* is offered, best first, at most *max_offers*.

    A rider is offered when it is :func:`offerable`, its derived lock keys are non-empty and a
    subset of the host's, and, for a PRD host, no other non-PRD pending host covers it. Ranking:
    sibling, then child, then unrelated; then fewer declines; then older ``pending_since``; then
    lower id.
    """
    if exclude_prd_hosts and host.is_prd:
        return ()
    depended_on = frozenset(dependency for row in held_pool for dependency in dependency_ids(row))
    candidates = [
        candidate
        for row in held_pool
        if offerable(row, depended_on=depended_on)
        and (candidate := _candidate(row, host, lock_depth=lock_depth)) is not None
    ]
    if host.is_prd:
        cover_keys = [view.keys for view in pending_hosts if not view.is_prd and view.task_id != host.task_id]
        candidates = [
            candidate for candidate in candidates
            if not any(candidate.offer.keys <= keys for keys in cover_keys)
        ]
    ranked = sorted(candidates, key=_Candidate.rank_key)[:max_offers]
    return tuple(replace(candidate.offer, rank=rank) for rank, candidate in enumerate(ranked, start=1))


def recorded_rider_ids(body: object) -> frozenset[int]:
    """The riders whose offer the ``apply_rider_verdicts`` JSON-RPC *body* says it recorded.

    Raises :class:`RiderLedgerWriteFailed` when *body* is not a successful reply or carries no
    ``outcomes`` list, and ``KeyError`` or ``ValueError`` for an outcome with no integer
    ``rider_id``.
    """
    failure = tool_write_failure(body)
    if failure is not None:
        raise RiderLedgerWriteFailed(failure)
    reply, envelope_error = parse_tool_result(body, None, dict)
    outcomes = reply.get('outcomes') if envelope_error is None and reply is not None else None
    if not isinstance(outcomes, list):
        raise RiderLedgerWriteFailed(f'apply_rider_verdicts replied with no outcomes list: {reply!r}')
    return frozenset(
        int(outcome['rider_id'])
        for outcome in outcomes
        if isinstance(outcome, Mapping) and outcome.get('applied') == _RECORDED
    )


def _candidate(row: Mapping[str, Any], host: HostView, *, lock_depth: int) -> _Candidate | None:
    """*row* as an unranked offer when its keys fit inside the host's; None otherwise."""
    rider_id = _int_id(row)
    metadata = coerce_task_metadata(row.get('metadata')) or {}
    files = declared_files(metadata)
    keys = frozenset(derive_modules(list(files), lock_depth, task_id=str(row.get('id'))))
    if rider_id is None or not keys or not keys <= host.keys:
        return None
    items = task_items(title=_title(row), files=files, metadata=metadata)
    offer = RiderOffer(
        rider_id=rider_id,
        rank=0,
        keys=keys,
        files=files,
        item_count=max(1, len(items)),
        relation=_relation(spawned_from_id(metadata.get(_SPAWNED_FROM_KEY)), host),
        declines=read_rider_ledger(metadata).declines,
    )
    return _Candidate(offer=offer, pending_since=_pending_since(metadata))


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
        logger.warning('riders: task %s carries a malformed followup_hold record: %s', task.get('id'), exc)
        return False
    return record.promoted is None and str(record.holder) in dependency_ids(task)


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


def _title(task: Mapping[str, Any]) -> str:
    title = task.get('title')
    return title if isinstance(title, str) else ''
