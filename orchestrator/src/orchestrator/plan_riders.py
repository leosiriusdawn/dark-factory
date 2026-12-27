"""The plan side of a rider pass: which offers the architect may accept, and what an answer does to the plan.

Contract: plans/followup-riders-prd.md §4.2 and §4.3. A plan offers riders while it carries
``_rider_offers``, written by :func:`opened_pass`; each answer is one :class:`RiderVerdict` under
``_riders``; a step done for a rider carries its id under ``rider_id``. Every function takes a plan
document and returns a new one, and does no I/O: ``mcp/plan_tools.py`` and ``workflow.py`` read and
write plan.json around these calls. The store's half of the rules is
fused-memory/src/fused_memory/middleware/rider_carry.py.

A plan file a rider added is in the ``added_files`` of exactly one accepted verdict, so ending that
rider's carry can take back exactly the files it brought.
"""

from __future__ import annotations

import copy
import dataclasses
import logging
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final, Protocol, TypeVar

from shared.followup_items import MAX_FOLLOWUP_ITEMS
from shared.rider_ledger import RiderDecline, RiderVerdictKind

from orchestrator.plan_step_vocabulary import StepStatus

__all__ = [
    'ARCHITECT_DECLINE_REASONS',
    'DECLINE_REASONS',
    'RIDERS_KEY',
    'RIDER_OFFERS_KEY',
    'RIDER_PLAN_KEYS',
    'STEP_RIDER_KEY',
    'AcceptRefusal',
    'InvalidRiderRecord',
    'OfferFacts',
    'RiderAuthority',
    'RiderVerdict',
    'RiderVerdictRefused',
    'accept_offer',
    'decline_offer',
    'may_tag_step',
    'opened_pass',
    'rider_record_of',
    'rider_verdicts',
    'with_step_placed',
]

logger = logging.getLogger(__name__)

RIDER_OFFERS_KEY: Final = '_rider_offers'
RIDERS_KEY: Final = '_riders'
RIDER_PLAN_KEYS: Final = (RIDER_OFFERS_KEY, RIDERS_KEY)
STEP_RIDER_KEY: Final = 'rider_id'

#: The declines only the harness records, each for something the architect did not decide.
_HARNESS_REASONS: Final = frozenset({RiderDecline.NO_VERDICT, RiderDecline.STALE_OFFER, RiderDecline.PASS_INVALID})
DECLINE_REASONS: Final = frozenset(reason.value for reason in RiderDecline)
ARCHITECT_DECLINE_REASONS: Final = tuple(reason.value for reason in RiderDecline if reason not in _HARNESS_REASONS)

PlanDocument = dict[str, Any]
_E = TypeVar('_E', bound=StrEnum)


class RiderAuthority(StrEnum):
    """Who answered an offer."""

    ARCHITECT = 'architect'
    HARNESS = 'harness'


class AcceptRefusal(StrEnum):
    """Why a rider's verdict is refused: the ``code`` its plan tool answers."""

    NOT_OFFERED = 'not_offered'
    UNKNOWN_STEP = 'unknown_step'
    STEP_CLAIMED = 'step_claimed'
    OUTSIDE_PLAN_KEYS = 'outside_plan_keys'
    ITEMS_CAP = 'items_cap'


class RiderVerdictRefused(ValueError):
    """The plan cannot take this verdict; ``code`` names the rule, and the message the offending values."""

    def __init__(self, code: AcceptRefusal, message: str) -> None:
        self.code = code
        super().__init__(message)


class InvalidRiderRecord(ValueError):
    """A rider record's ``field`` holds a value its rule refuses."""

    def __init__(self, field: str, value: object, requirement: str) -> None:
        self.field = field
        self.value = value
        super().__init__(f'rider record field {field!r} {requirement}; got {value!r}')


def _refuse_unless(holds: bool, field: str, value: object, requirement: str) -> None:
    if not holds:
        raise InvalidRiderRecord(field, value, requirement)


@dataclass(frozen=True, kw_only=True)
class RiderVerdict:
    """The one answer to one offer, as ``_riders`` stores it; construction refuses a contradictory one.

    An accept names at least one step and has no ``reason``. A decline has a reason and no steps,
    files or keys. ``added_files`` are the plan files this rider brought, and ``merged_keys`` the
    host item keys the store added for it. The harness authors only the declines nobody decided:
    ``no_verdict``, ``stale_offer`` and ``pass_invalid``.
    """

    rider_id: int
    verdict: RiderVerdictKind
    step_ids: tuple[str, ...] = ()
    reason: str = ''
    note: str = ''
    added_files: tuple[str, ...] = ()
    merged_keys: tuple[str, ...] = ()
    authority: RiderAuthority

    def __post_init__(self) -> None:
        _task_id('rider_id', self.rider_id)
        for field in ('step_ids', 'added_files', 'merged_keys'):
            value = getattr(self, field)
            _refuse_unless(all(_is_non_blank(entry) for entry in value), field, value, 'must hold non-blank strings')
        if self.verdict is RiderVerdictKind.ACCEPT:
            _refuse_unless(bool(self.step_ids), 'step_ids', self.step_ids, 'must name a step on an accept')
            _refuse_unless(self.reason == '', 'reason', self.reason, 'must be empty on an accept')
            _refuse_unless(
                self.authority is RiderAuthority.ARCHITECT, 'authority', self.authority.value,
                "must be 'architect' on an accept",
            )
            return
        for field in ('step_ids', 'added_files', 'merged_keys'):
            _refuse_unless(not getattr(self, field), field, getattr(self, field), 'must be empty on a decline')
        _refuse_unless(
            self.reason in DECLINE_REASONS, 'reason', self.reason, f'must be one of: {", ".join(sorted(DECLINE_REASONS))}',
        )
        harness_reason = self.reason in _HARNESS_REASONS
        _refuse_unless(
            harness_reason is (self.authority is RiderAuthority.HARNESS), 'authority', self.authority.value,
            f'does not author a {self.reason!r} decline',
        )
        _refuse_unless(harness_reason or _is_non_blank(self.note), 'note', self.note, 'must say why on a decline')

    @classmethod
    def from_mapping(cls, obj: object) -> RiderVerdict:
        if not isinstance(obj, Mapping):
            raise InvalidRiderRecord('record', obj, 'must be a mapping')
        return cls(
            rider_id=_task_id('rider_id', obj.get('rider_id')),
            verdict=_member(RiderVerdictKind, 'verdict', obj.get('verdict')),
            step_ids=_entries('step_ids', obj.get('step_ids')),
            reason=_text('reason', obj.get('reason')),
            note=_text('note', obj.get('note')),
            added_files=_entries('added_files', obj.get('added_files')),
            merged_keys=_entries('merged_keys', obj.get('merged_keys')),
            authority=_member(RiderAuthority, 'authority', obj.get('authority')),
        )

    @property
    def accepted(self) -> bool:
        return self.verdict is RiderVerdictKind.ACCEPT

    def to_dict(self) -> dict[str, Any]:
        return {
            'rider_id': self.rider_id,
            'verdict': self.verdict.value,
            'step_ids': list(self.step_ids),
            'reason': str(self.reason),
            'note': self.note,
            'added_files': list(self.added_files),
            'merged_keys': list(self.merged_keys),
            'authority': self.authority.value,
        }


class OfferFacts(Protocol):
    """What a plan records of an offer; ``orchestrator/riders.py::RiderOffer`` is one."""

    @property
    def rider_id(self) -> int: ...
    @property
    def keys(self) -> frozenset[str]: ...
    @property
    def files(self) -> tuple[str, ...]: ...
    @property
    def item_count(self) -> int: ...


@dataclass(frozen=True)
class _Offer:
    rider_id: int
    keys: frozenset[str]
    files: tuple[str, ...]
    item_count: int


@dataclass(frozen=True)
class _Offers:
    """The ``_rider_offers`` record: the host's keys and item count when the pass opened, and each offer."""

    host_keys: frozenset[str] = frozenset()
    host_item_count: int = 0
    by_rider: Mapping[int, _Offer] = dataclasses.field(default_factory=dict)

    @classmethod
    def of(cls, plan: Mapping[str, Any]) -> _Offers:
        record = plan.get(RIDER_OFFERS_KEY)
        if not isinstance(record, Mapping):
            return cls()
        offers = [
            _Offer(entry['rider_id'], frozenset(entry['keys']), tuple(entry['files']), entry['item_count'])
            for entry in record['offers']
        ]
        return cls(
            host_keys=frozenset(record['host_keys']),
            host_item_count=record['host_item_count'],
            by_rider={offer.rider_id: offer for offer in offers},
        )

    def offered(self, rider_id: int) -> _Offer:
        offer = self.by_rider.get(rider_id)
        if offer is None:
            raise RiderVerdictRefused(
                AcceptRefusal.NOT_OFFERED,
                f'task {rider_id} was not offered to this plan; offered: {sorted(self.by_rider) or "none"}',
            )
        return offer


def opened_pass(
    plan: Mapping[str, Any], offers: Iterable[OfferFacts], *, host_keys: Collection[str], host_item_count: int,
) -> PlanDocument:
    """*plan* offering *offers*, with no verdict yet on any of them; verdicts on other riders stay."""
    recorded = [
        {
            'rider_id': offer.rider_id,
            'keys': sorted(offer.keys),
            'files': list(offer.files),
            'item_count': offer.item_count,
        }
        for offer in offers
    ]
    document = _copied(plan)
    document[RIDER_OFFERS_KEY] = {
        'host_keys': sorted(host_keys), 'host_item_count': host_item_count, 'offers': recorded,
    }
    offered = {entry['rider_id'] for entry in recorded}
    return _with_verdicts(document, [v for v in rider_verdicts(plan) if v.rider_id not in offered])


def accept_offer(plan: Mapping[str, Any], rider_id: int, step_ids: Sequence[str]) -> PlanDocument:
    """*plan* with *rider_id*'s offer accepted for *step_ids*, its missing files declared.

    Raises :class:`RiderVerdictRefused` for a rider that was not offered, a step that does not
    exist or is not tagged for this rider, keys outside the host's, or more items than a host holds.
    """
    offers = _Offers.of(plan)
    offer = offers.offered(rider_id)
    _require_own_steps(plan, rider_id, step_ids)
    outside = offer.keys - offers.host_keys
    if outside:
        raise RiderVerdictRefused(
            AcceptRefusal.OUTSIDE_PLAN_KEYS, f"rider {rider_id} needs lock keys this plan's host does not hold: {sorted(outside)}",
        )
    _require_item_room(plan, offers, offer)
    document = _without_verdict(plan, rider_id)
    declared = document.get('files') or []
    added = tuple(path for path in dict.fromkeys(offer.files) if path not in declared)
    document['files'] = [*declared, *added]
    verdict = RiderVerdict(
        rider_id=rider_id, verdict=RiderVerdictKind.ACCEPT, step_ids=tuple(dict.fromkeys(step_ids)),
        added_files=added, authority=RiderAuthority.ARCHITECT,
    )
    return _with_verdicts(document, [*rider_verdicts(document), verdict])


def decline_offer(plan: Mapping[str, Any], rider_id: int, reason: str, note: str) -> PlanDocument:
    """*plan* with *rider_id*'s offer declined by the architect.

    Raises :class:`RiderVerdictRefused` for a rider that was not offered, and
    :class:`InvalidRiderRecord` for a blank note or a reason outside ``ARCHITECT_DECLINE_REASONS``.
    """
    _Offers.of(plan).offered(rider_id)
    verdict = RiderVerdict(
        rider_id=rider_id, verdict=RiderVerdictKind.DECLINE, reason=reason, note=note,
        authority=RiderAuthority.ARCHITECT,
    )
    document = _without_verdict(plan, rider_id)
    return _with_verdicts(document, [*rider_verdicts(document), verdict])


def may_tag_step(plan: Mapping[str, Any], rider_id: int) -> bool:
    """Whether a step may be added for *rider_id*: it is offered now, or already accepted."""
    accepted = {verdict.rider_id for verdict in rider_verdicts(plan) if verdict.accepted}
    return rider_id in _Offers.of(plan).by_rider or rider_id in accepted


def with_step_placed(steps: Sequence[Mapping[str, Any]], step: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """*steps* with *step* added where it runs: a host step before every pending rider step, a rider step last."""
    if _rider_of(step) is not None:
        return [*steps, step]
    first_rider_step = next(
        (index for index, item in enumerate(steps) if _rider_of(item) is not None and _is_pending(item)), len(steps),
    )
    return [*steps[:first_rider_step], step, *steps[first_rider_step:]]


def rider_verdicts(plan: Mapping[str, Any]) -> tuple[RiderVerdict, ...]:
    """The verdicts *plan* stores, in order; one that does not parse is logged and left out."""
    verdicts: list[RiderVerdict] = []
    for entry in plan.get(RIDERS_KEY) or ():
        try:
            verdicts.append(RiderVerdict.from_mapping(entry))
        except InvalidRiderRecord as exc:
            logger.warning('plan_riders: plan %s holds a malformed rider verdict: %s', plan.get('task_id'), exc)
    return tuple(verdicts)


def rider_record_of(plan: Mapping[str, Any]) -> PlanDocument:
    """The rider keys *plan* carries, for a rewrite of the whole plan to carry forward."""
    return {key: copy.deepcopy(plan[key]) for key in RIDER_PLAN_KEYS if key in plan}


def _require_own_steps(plan: Mapping[str, Any], rider_id: int, step_ids: Sequence[str]) -> None:
    riders_by_step = {step.get('id'): _rider_of(step) for step in _steps(plan)}
    claimed = [step_id for step_id in step_ids if riders_by_step.get(step_id) not in (None, rider_id)]
    if claimed:
        raise RiderVerdictRefused(AcceptRefusal.STEP_CLAIMED, f'steps {claimed} belong to another rider')
    unknown = [step_id for step_id in step_ids if riders_by_step.get(step_id) is None]
    if unknown or not step_ids:
        raise RiderVerdictRefused(
            AcceptRefusal.UNKNOWN_STEP,
            f'an accept names the steps added for its rider; no step tagged for rider {rider_id} is named by {unknown or "it"}',
        )


def _require_item_room(plan: Mapping[str, Any], offers: _Offers, offer: _Offer) -> None:
    accepted_now = sum(
        offers.by_rider[verdict.rider_id].item_count for verdict in rider_verdicts(plan)
        if verdict.accepted and verdict.rider_id in offers.by_rider and verdict.rider_id != offer.rider_id
    )
    total = offers.host_item_count + accepted_now + offer.item_count
    if total > MAX_FOLLOWUP_ITEMS:
        raise RiderVerdictRefused(
            AcceptRefusal.ITEMS_CAP,
            f'rider {offer.rider_id} brings {offer.item_count} item(s) and the host would hold {total}; '
            f'at most {MAX_FOLLOWUP_ITEMS} are allowed',
        )


def _without_verdict(plan: Mapping[str, Any], rider_id: int) -> PlanDocument:
    """*plan* with *rider_id*'s verdict gone and its added files taken back.

    A file another accepted rider also declares stays, and becomes that rider's to take back.
    """
    withdrawn = [verdict for verdict in rider_verdicts(plan) if verdict.rider_id == rider_id]
    kept = [verdict for verdict in rider_verdicts(plan) if verdict.rider_id != rider_id]
    offered = _Offers.of(plan).by_rider
    for path in (path for verdict in withdrawn for path in verdict.added_files):
        heir = next(
            (
                index for index, verdict in enumerate(kept)
                if verdict.accepted and verdict.rider_id in offered and path in offered[verdict.rider_id].files
            ),
            None,
        )
        if heir is not None:
            kept[heir] = dataclasses.replace(kept[heir], added_files=(*kept[heir].added_files, path))
    taken_back = {path for verdict in withdrawn for path in verdict.added_files} - {
        path for verdict in kept for path in verdict.added_files
    }
    document = _with_verdicts(_copied(plan), kept)
    document['files'] = [path for path in document.get('files') or [] if path not in taken_back]
    return document


def _with_verdicts(document: PlanDocument, verdicts: Sequence[RiderVerdict]) -> PlanDocument:
    """*document*, edited in place, storing exactly *verdicts*; the key is absent when there are none."""
    document.pop(RIDERS_KEY, None)
    if verdicts:
        document[RIDERS_KEY] = [verdict.to_dict() for verdict in verdicts]
    return document


def _copied(plan: Mapping[str, Any]) -> PlanDocument:
    return copy.deepcopy(dict(plan))


def _steps(plan: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return [step for step in plan.get('steps') or [] if isinstance(step, Mapping)]


def _rider_of(step: Mapping[str, Any]) -> int | None:
    return step.get(STEP_RIDER_KEY)


def _is_pending(step: Mapping[str, Any]) -> bool:
    return step.get('status') == StepStatus.PENDING


def _is_non_blank(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _task_id(field: str, value: object) -> int:
    if type(value) is not int:
        raise InvalidRiderRecord(field, value, 'must be an integer task id')
    return value


def _text(field: str, value: object) -> str:
    if not isinstance(value, str):
        raise InvalidRiderRecord(field, value, 'must be a string')
    return value


def _entries(field: str, value: object) -> tuple[Any, ...]:
    if not isinstance(value, (list, tuple)):
        raise InvalidRiderRecord(field, value, 'must be a list')
    return tuple(value)


def _member(vocabulary: type[_E], field: str, value: object) -> _E:
    try:
        return vocabulary(value)
    except ValueError:
        allowed = ', '.join(member.value for member in vocabulary)
        raise InvalidRiderRecord(field, value, f'must be one of: {allowed}') from None
