"""The plan side of the rider pass and of the carry it starts: offers, answers, and what ends a carry.

Contract: plans/followup-riders-prd.md §4.2, §4.3 and §4.5. A plan offers riders while it carries
``_rider_offers``, written by :func:`opened_pass`; each answer is one :class:`RiderVerdict` under
``_riders``; a step done for a rider carries its id under ``rider_id``. Every function takes a plan
document and returns a new one, and does no I/O: ``mcp/plan_tools.py`` and ``workflow.py`` read and
write plan.json around these calls. The store's half of the rules is
fused-memory/src/fused_memory/middleware/rider_carry.py.

The offers are on disk only while a pass runs: however it ends, its last plan write is a plan
without them (:func:`closed_pass`), so no later session can answer one. Offers found on disk when no
pass runs are therefore those of a process that died in its pass, and :func:`abandoned_pass` undoes it.

A pass is judged whole by :func:`settle_pass`: it may only add steps tagged for a rider, and files an
accepted rider declares. Anything else is a :class:`RiderPassFault`, and the plan it began with stands.

Once the pass is over, :func:`judge_carries` reads off the plan what each carry of its host has come
to, and :func:`without_riders` takes the ended ones out of it. :func:`may_carry_riders` is what is
left to ask when the store does not say what its host carries.

A plan file a rider added is in the ``added_files`` of exactly one accepted verdict, so ending that
rider's carry can take back exactly the files it brought.
"""

from __future__ import annotations

import copy
import dataclasses
import hashlib
import logging
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Final, Protocol, TypeVar

from shared.followup_items import MAX_FOLLOWUP_ITEMS
from shared.rider_ledger import (
    RiderApplied,
    RiderDecline,
    RiderMode,
    RiderOutcome,
    RiderReleaseReason,
    RiderVerdictKind,
    names_carried_riders,
)

from orchestrator.architect_phase_verdict import is_confirmed
from orchestrator.artifacts import Plan
from orchestrator.plan_step_vocabulary import StepStatus

__all__ = [
    'ARCHITECT_DECLINE_REASONS',
    'DECLINE_REASONS',
    'RIDERS_KEY',
    'RIDER_OFFERS_KEY',
    'RIDER_PLAN_KEYS',
    'STEP_RIDER_KEY',
    'AcceptRefusal',
    'CarryJudgement',
    'InvalidRiderRecord',
    'OfferFacts',
    'RiderAuthority',
    'RiderPassFault',
    'RiderSettlement',
    'RiderVerdict',
    'RiderVerdictRefused',
    'abandoned_pass',
    'accept_offer',
    'apply_outcomes',
    'closed_pass',
    'decline_offer',
    'invalid_pass',
    'judge_carries',
    'may_carry_riders',
    'offered_riders',
    'only_rider_steps',
    'opened_pass',
    'parse_rider_id',
    'pass_mode',
    'require_taggable',
    'rider_record_of',
    'rider_verdicts',
    'settle_pass',
    'with_step_placed',
    'without_riders',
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


class RiderPassFault(StrEnum):
    """Why a whole pass is discarded: ``rider_pass_failed.reason``. Every offer of it is declined ``pass_invalid``.

    INVOCATION_ERROR is a run that failed or left a plan nothing can read.
    """

    INVOCATION_ERROR = 'invocation_error'
    MODULES_CHANGED = 'modules_changed'
    HOST_PLAN_CHANGED = 'host_plan_changed'
    PLAN_UNCONFIRMED = 'plan_unconfirmed'
    APPLY_FAILED = 'apply_failed'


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


def parse_rider_id(text: str) -> int:
    """The task id a plan tool was given as text; anything else names no offered rider."""
    if not text.strip().isdecimal():
        raise RiderVerdictRefused(AcceptRefusal.NOT_OFFERED, f'{text!r} is not a task id, so no offered rider has it')
    return int(text)


def opened_pass(
    plan: Mapping[str, Any], offers: Iterable[OfferFacts], *, host_keys: Collection[str], host_item_count: int,
) -> PlanDocument:
    """*plan* offering *offers*, with no verdict yet on any of them; every other rider keeps what it has.

    A rider offered again was accepted by an earlier dispatch and has left its host since, so its
    pending steps and the files it added go too: they are this pass's to bring back.
    """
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
    for entry in recorded:
        document = _without_rider(document, entry['rider_id'])
    document[RIDER_OFFERS_KEY] = {
        'host_keys': sorted(host_keys), 'host_item_count': host_item_count, 'offers': recorded,
    }
    return document


def offered_riders(plan: Mapping[str, Any]) -> tuple[int, ...]:
    """The riders *plan*'s open pass offers, in offer order; none when no pass is open."""
    return tuple(_Offers.of(plan).by_rider)


def closed_pass(plan: Mapping[str, Any]) -> PlanDocument:
    """*plan* offering nothing any more, its verdicts as they stand."""
    return {key: value for key, value in _copied(plan).items() if key != RIDER_OFFERS_KEY}


def abandoned_pass(plan: Mapping[str, Any]) -> PlanDocument:
    """*plan* with its unfinished pass undone; a plan with no open pass comes back equal.

    Each rider the pass offers loses its verdict, its pending steps and the files it added. The host's
    own plan stays, and so does a rider carried before that pass.
    """
    document = _copied(plan)
    for rider_id in offered_riders(plan):
        document = _without_rider(document, rider_id)
    return closed_pass(document)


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
    return _with_verdict(document, verdict)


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
    return _with_verdict(_without_verdict(plan, rider_id), verdict)


@dataclass(frozen=True)
class RiderSettlement:
    """What a pass came to: the plan to keep, and the fault that discarded the pass, if any.

    ``plan`` still holds the offers, because :attr:`verdicts` and :func:`apply_outcomes` read them.
    """

    plan: PlanDocument
    fault: RiderPassFault | None = None

    @property
    def verdicts(self) -> tuple[RiderVerdict, ...]:
        """The one verdict on each offer of this pass, in offer order."""
        by_rider = {verdict.rider_id: verdict for verdict in rider_verdicts(self.plan)}
        return tuple(by_rider[rider_id] for rider_id in offered_riders(self.plan))


def settle_pass(
    before: Mapping[str, Any],
    after: Mapping[str, Any],
    *,
    invoked: bool,
    holds_host_locks: Callable[[Sequence[str]], bool],
) -> RiderSettlement:
    """The plan and verdicts of a pass that began with *before* and left *after*.

    *invoked* is False when the architect's run failed. *holds_host_locks* answers whether a plan
    declaring these files needs exactly the lock modules the host holds. The settled plan keeps
    *before*'s lifecycle: the pass reviewed riders, not the host plan, so its own confirmation is
    checked and then dropped.
    """
    fault = _pass_fault(before, after, invoked=invoked, holds_host_locks=holds_host_locks)
    if fault is not None:
        return invalid_pass(before, fault)
    document = _copied(after)
    document[RIDER_OFFERS_KEY] = _copied(before)[RIDER_OFFERS_KEY]
    for rider_id in offered_riders(before):
        document = _with_settled_offer(document, rider_id)
    brought = {path for verdict in rider_verdicts(document) for path in verdict.added_files}
    declared = {*(before.get('files') or []), *brought}
    document['files'] = [path for path in document.get('files') or [] if path in declared]
    lifecycle = Plan.from_json(before).lifecycle
    return RiderSettlement(plan=Plan.from_json(document).with_lifecycle(lifecycle).to_json())


def invalid_pass(before: Mapping[str, Any], fault: RiderPassFault) -> RiderSettlement:
    """The settlement of a discarded pass: *before*, every offer in it declined ``pass_invalid``."""
    document = _copied(before)
    for rider_id in offered_riders(before):
        document = _with_verdict(document, _harness_decline(rider_id, RiderDecline.PASS_INVALID))
    return RiderSettlement(plan=document, fault=fault)


def apply_outcomes(settlement: RiderSettlement, outcomes: Mapping[int, RiderOutcome]) -> RiderSettlement:
    """*settlement* after the store applied its verdicts, by rider id.

    A carried rider's verdict gains the item keys the store merged. An accept with any other
    outcome, or none, is demoted to ``stale_offer``: its pending steps and the files it brought go,
    because that rider will be dispatched on its own.
    """
    document = settlement.plan
    accepted = [verdict.rider_id for verdict in settlement.verdicts if verdict.accepted]
    for rider_id in accepted:
        outcome = outcomes.get(rider_id)
        if outcome is None or outcome.applied is not RiderApplied.CARRIED:
            document = _with_verdict(
                _without_rider(document, rider_id), _harness_decline(rider_id, RiderDecline.STALE_OFFER),
            )
        else:
            verdict = _verdict_on(document, rider_id)
            assert verdict is not None
            document = _with_verdict(document, dataclasses.replace(verdict, merged_keys=outcome.merged_keys))
    return dataclasses.replace(settlement, plan=document)


@dataclass(frozen=True)
class CarryJudgement:
    """What the carries of one host have come to; a rider is in at most one of the four.

    ``released`` riders are carried in the store and their host will not deliver them, each for its
    reason. ``withdrawn`` ones are accepted on the plan and no longer carried in the store.
    ``deliverable`` ones have every step done, and ``waiting`` ones a step that may still run.
    """

    released: Mapping[int, RiderReleaseReason] = dataclasses.field(default_factory=dict)
    withdrawn: tuple[int, ...] = ()
    deliverable: tuple[int, ...] = ()
    waiting: tuple[int, ...] = ()


def judge_carries(
    plan: Mapping[str, Any], carried: Mapping[int, Collection[str]], *, execute_is_over: bool,
) -> CarryJudgement:
    """What *plan* says of the riders the store says its host carries, given as rider id to declared files.

    *execute_is_over* is whether no step of the plan will run any more, so a pending one is undone.
    """
    released: dict[int, RiderReleaseReason] = {}
    deliverable: list[int] = []
    waiting: list[int] = []
    for rider_id, files in carried.items():
        reason = _undeliverable(plan, rider_id, files)
        if reason is not None:
            released[rider_id] = reason
        elif not any(_rider_of(step) == rider_id and _is_pending(step) for step in _steps(plan)):
            deliverable.append(rider_id)
        elif execute_is_over:
            released[rider_id] = RiderReleaseReason.STEPS_UNDONE
        else:
            waiting.append(rider_id)
    return CarryJudgement(
        released=released,
        withdrawn=tuple(
            verdict.rider_id for verdict in rider_verdicts(plan)
            if verdict.accepted and verdict.rider_id not in carried
        ),
        deliverable=tuple(deliverable),
        waiting=tuple(waiting),
    )


def _undeliverable(plan: Mapping[str, Any], rider_id: int, files: Collection[str]) -> RiderReleaseReason | None:
    """Why no step of *plan*, done or to come, can deliver *rider_id*; None when one can."""
    verdict = _verdict_on(plan, rider_id)
    if verdict is None or not verdict.accepted:
        return RiderReleaseReason.RECORDS_LOST
    if not any(_rider_of(step) == rider_id for step in _steps(plan)):
        return RiderReleaseReason.STEP_REMOVED
    if set(files).isdisjoint(plan.get('files') or []):
        return RiderReleaseReason.FILE_DROPPED
    return None


def may_carry_riders(plan: Mapping[str, Any], host_details: str | None) -> bool:
    """Whether its host may still carry a rider, as far as can be told without the store.

    *plan* alone cannot say no: a replan or recut ruling moves the plan that named the riders aside,
    and they stay carried. The ``Riders:`` block in the host's own text outlives that.
    """
    return names_carried_riders(host_details) or any(verdict.accepted for verdict in rider_verdicts(plan))


def without_riders(
    plan: Mapping[str, Any],
    rider_ids: Collection[int],
    *,
    untouched: Collection[str],
    carried: Mapping[int, Collection[str]],
) -> PlanDocument:
    """*plan* once the carries of *rider_ids* are over: without their verdicts and pending steps.

    A file such a rider added leaves the plan only if the branch left it *untouched*; a touched one
    is the host's now. One that a rider still *carried* declares stays, as that rider's to take back.
    """
    staying = {rider_id: files for rider_id, files in carried.items() if rider_id not in rider_ids}
    document = _copied(plan)
    for rider_id in rider_ids:
        document = _without_pending_steps(
            _verdict_withdrawn(document, rider_id, declared_by=staying, may_leave=untouched), rider_id,
        )
    return document


def pass_mode(mode: RiderMode, *, run_id: str, host_id: int, sample: float) -> RiderMode:
    """The mode one dispatch runs in: *mode* itself, except a shadow host outside the *sample*, which only observes.

    The draw is a sha256 of the run and the host, so a dispatch gets one answer in every process.
    """
    if mode is not RiderMode.SHADOW:
        return mode
    digest = hashlib.sha256(f'{run_id}\0{host_id}'.encode()).digest()
    draw = int.from_bytes(digest[:8], 'big') / 2**64
    return RiderMode.SHADOW if draw < sample else RiderMode.OBSERVE


def only_rider_steps(pending: Sequence[Mapping[str, Any]]) -> bool:
    """Whether steps are *pending* and every one of them is a rider's, so the host's own work is done."""
    return bool(pending) and all(_rider_of(step) is not None for step in pending)


def require_taggable(plan: Mapping[str, Any], rider_id: int) -> None:
    """Refuse a step for *rider_id*, typed ``not_offered``, unless it is offered now or already accepted."""
    verdict = _verdict_on(plan, rider_id)
    if verdict is None or not verdict.accepted:
        _Offers.of(plan).offered(rider_id)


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


def _pass_fault(
    before: Mapping[str, Any],
    after: Mapping[str, Any],
    *,
    invoked: bool,
    holds_host_locks: Callable[[Sequence[str]], bool],
) -> RiderPassFault | None:
    if not invoked:
        return RiderPassFault.INVOCATION_ERROR
    if not holds_host_locks(after.get('files') or []):
        return RiderPassFault.MODULES_CHANGED
    if not _keeps_host_plan(before, after):
        return RiderPassFault.HOST_PLAN_CHANGED
    if not is_confirmed(Plan.from_json(after)):
        return RiderPassFault.PLAN_UNCONFIRMED
    return None


def _keeps_host_plan(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    """Whether *after* only added to *before*: no earlier item altered, removed or moved, no untagged step, no file dropped."""
    earlier = {step.get('id') for step in _steps(before)}
    kept = [step for step in _steps(after) if step.get('id') in earlier]
    added = [step for step in _steps(after) if step.get('id') not in earlier]
    return (
        (after.get('prerequisites') or []) == (before.get('prerequisites') or [])
        and kept == _steps(before)
        and all(_rider_of(step) is not None for step in added)
        and set(before.get('files') or []) <= set(after.get('files') or [])
    )


def _with_settled_offer(plan: Mapping[str, Any], rider_id: int) -> PlanDocument:
    """*plan* with one final answer to *rider_id*'s offer, and that rider's pending steps only if it is accepted.

    The answer to an offer nobody answered, or an accept with no step left, is ``no_verdict``. An
    accept names every step the plan tags for its rider, whichever the architect listed.
    """
    verdict = _verdict_on(plan, rider_id)
    step_ids = tuple(str(step.get('id')) for step in _steps(plan) if _rider_of(step) == rider_id)
    if verdict is not None and verdict.accepted and step_ids:
        return _with_verdict(plan, dataclasses.replace(verdict, step_ids=step_ids))
    document = _without_pending_steps(plan, rider_id)
    if verdict is None or verdict.accepted:
        document = _with_verdict(
            _without_verdict(document, rider_id), _harness_decline(rider_id, RiderDecline.NO_VERDICT),
        )
    return document


def _harness_decline(rider_id: int, reason: RiderDecline) -> RiderVerdict:
    return RiderVerdict(
        rider_id=rider_id, verdict=RiderVerdictKind.DECLINE, reason=reason.value, authority=RiderAuthority.HARNESS,
    )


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


def _without_rider(plan: Mapping[str, Any], rider_id: int) -> PlanDocument:
    """*plan* without *rider_id*'s verdict, the files it added and its pending steps; a step already done stays."""
    return _without_pending_steps(_without_verdict(plan, rider_id), rider_id)


def _without_verdict(plan: Mapping[str, Any], rider_id: int) -> PlanDocument:
    """*plan* with *rider_id*'s verdict gone and its added files taken back, during an open pass."""
    offered = {offer.rider_id: offer.files for offer in _Offers.of(plan).by_rider.values()}
    return _verdict_withdrawn(plan, rider_id, declared_by=offered)


def _verdict_withdrawn(
    plan: Mapping[str, Any],
    rider_id: int,
    *,
    declared_by: Mapping[int, Collection[str]],
    may_leave: Collection[str] | None = None,
) -> PlanDocument:
    """*plan* with *rider_id*'s verdict gone, and its added files too, or only those that *may_leave*.

    A file another accepted rider also declares, by *declared_by*, stays, and becomes that rider's
    to take back.
    """
    withdrawn = [verdict for verdict in rider_verdicts(plan) if verdict.rider_id == rider_id]
    kept = [verdict for verdict in rider_verdicts(plan) if verdict.rider_id != rider_id]
    added = [path for verdict in withdrawn for path in verdict.added_files]
    for path in added:
        heir = next(
            (
                index for index, verdict in enumerate(kept)
                if verdict.accepted and path in declared_by.get(verdict.rider_id, ())
            ),
            None,
        )
        if heir is not None:
            kept[heir] = dataclasses.replace(kept[heir], added_files=(*kept[heir].added_files, path))
    taken_back = set(added) - {path for verdict in kept for path in verdict.added_files}
    if may_leave is not None:
        taken_back &= set(may_leave)
    document = _with_verdicts(_copied(plan), kept)
    document['files'] = [path for path in document.get('files') or [] if path not in taken_back]
    return document


def _verdict_on(plan: Mapping[str, Any], rider_id: int) -> RiderVerdict | None:
    return next((verdict for verdict in rider_verdicts(plan) if verdict.rider_id == rider_id), None)


def _with_verdict(plan: Mapping[str, Any], verdict: RiderVerdict) -> PlanDocument:
    """*plan* storing *verdict* where its rider's stands, or last when that rider has none."""
    by_rider = {stored.rider_id: stored for stored in rider_verdicts(plan)}
    by_rider[verdict.rider_id] = verdict
    return _with_verdicts(_copied(plan), list(by_rider.values()))


def _without_pending_steps(plan: Mapping[str, Any], rider_id: int) -> PlanDocument:
    document = _copied(plan)
    document['steps'] = [step for step in _steps(plan) if not (_rider_of(step) == rider_id and _is_pending(step))]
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
