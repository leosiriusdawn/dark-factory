"""Run the lineage judge in shadow beside today's base rules and record every difference (task 13293).

plans/merge-lane-verify-base-class-2026-12-08.md §8 item 4: before the lane
adopts the lineage rule (option C), measure what it would change.  The lane's
behaviour is unchanged: the worker calls :class:`LineageShadow`'s hooks at
five sites (base_choice, launch, detector, death, cascade), each hook builds
one :class:`~orchestrator.merge_lane.lineage.Lineage` from what the lane
records, and a ``merge_lineage_shadow`` row is written only where the two
disagree, where the judge does not judge, or where the hook itself failed.
``merge_lineage_shadow_data`` writes the row and ``read_merge_lineage_shadow``
is its one reader.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, ClassVar, Self

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane import wire
from orchestrator.merge_lane.dead_base_ledger import DeadBaseLedger
from orchestrator.merge_lane.lineage import (
    Death,
    DeathCause,
    Dependent,
    Lineage,
    NotJudgedReason,
    verify_running,
)
from orchestrator.merge_lane.pipeline_items import (
    InflightEntry,
    RealMergeItem,
    RemergeBase,
    SpeculativeItem,
)
from orchestrator.merge_lane.remerge_base import entry_commit, entry_successor_base
from orchestrator.merge_verify_facts import RemergeReason

if TYPE_CHECKING:
    from orchestrator.merge_lane.batch_state import EntryVerdict

logger = logging.getLogger(__name__)

__all__ = [
    'BaseChoiceDifference',
    'CascadeDifference',
    'Chooser',
    'DeathDifference',
    'DependentRecord',
    'DetectorDifference',
    'FailedFinding',
    'LaunchDifference',
    'LineageReads',
    'LineageShadow',
    'NotJudgedFinding',
    'ShadowBody',
    'ShadowFinding',
    'ShadowRow',
    'ShadowSite',
    'built_items_of',
    'event_store_emit',
    'merge_lineage_shadow_data',
    'read_merge_lineage_shadow',
]


class ShadowSite(StrEnum):
    """Where the lane made the decision the lineage judge is compared with."""

    #: A base was chosen for a re-merge, a dispatch restack or the merger's offer.
    BASE_CHOICE = 'base_choice'
    #: A real verify is about to launch on its item's base.
    LAUNCH = 'launch'
    #: A commit died with verifies built on it.
    DEATH = 'death'
    #: The head-failure cascade tore down what stood behind a failed head.
    CASCADE = 'cascade'
    #: The verify-base detector's expected tip, beside the lineage's live tip.
    DETECTOR = 'detector'


class ShadowFinding(StrEnum):
    DIFFERENCE = 'difference'
    NOT_JUDGED = 'not_judged'
    FAILED = 'failed'


class Chooser(StrEnum):
    """Which worker decision reached choose_remerge_base."""

    #: A re-merge claimed its base (worker.py::SpeculativeMergeWorker._claim_remerge_base).
    CLAIM = 'claim'
    #: A dispatch restacked its item (worker.py::SpeculativeMergeWorker._dispatch_anchor).
    DISPATCH = 'dispatch'
    #: The live tip offered to the merger for a fresh dequeue.
    OFFER = 'offer'
    #: The live tip the merger re-anchors on after a base it holds died.
    REANCHOR = 'reanchor'
    #: The live tip the verify-base detector compares a dispatch with.
    DETECTOR = 'detector'


def _opt(row: Mapping[str, Any], key: str, kind: type = str) -> Any:
    return wire.field(row, '', key, kind, optional=True)


def _req(row: Mapping[str, Any], key: str, kind: type = str) -> Any:
    return wire.field(row, '', key, kind)


@dataclass(frozen=True)
class BaseChoiceDifference:
    """Today's anchor and the lineage's live tip named different bases."""

    chooser: Chooser
    request_id: str | None
    today_tip: str | None
    today_reason: str
    lineage_tip: str | None
    lineage_owner: str | None

    def to_wire(self) -> dict[str, Any]:
        return {
            'chooser': self.chooser.value, 'request_id': self.request_id,
            'today_tip': self.today_tip, 'today_reason': self.today_reason,
            'lineage_tip': self.lineage_tip, 'lineage_owner': self.lineage_owner,
        }

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(
            chooser=wire.member(Chooser, row, '', 'chooser'), request_id=_opt(row, 'request_id'),
            today_tip=_opt(row, 'today_tip'), today_reason=_req(row, 'today_reason'),
            lineage_tip=_opt(row, 'lineage_tip'), lineage_owner=_opt(row, 'lineage_owner'),
        )


@dataclass(frozen=True)
class LaunchDifference:
    """A verify launched on a base the lineage judges dead, and the nearest death below it.

    *death_request_id* is that death's lineage.py::Death.request_id.
    """

    request_id: str
    task_id: str
    base: str
    dead_commit: str
    cause: DeathCause
    detail: str | None
    death_request_id: str | None

    def to_wire(self) -> dict[str, Any]:
        return {
            'request_id': self.request_id, 'task_id': self.task_id, 'base': self.base,
            'dead_commit': self.dead_commit, 'cause': self.cause.value, 'detail': self.detail,
            'death_request_id': self.death_request_id,
        }

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(
            request_id=_req(row, 'request_id'), task_id=_req(row, 'task_id'), base=_req(row, 'base'),
            dead_commit=_req(row, 'dead_commit'), cause=wire.member(DeathCause, row, '', 'cause'),
            detail=_opt(row, 'detail'), death_request_id=_opt(row, 'death_request_id'),
        )


@dataclass(frozen=True)
class DetectorDifference:
    """The detector's expected tip is not the lineage's live tip; a missing tip reads as main."""

    request_id: str
    task_id: str
    expected_tip: str
    lineage_tip: str

    def to_wire(self) -> dict[str, Any]:
        return {
            'request_id': self.request_id, 'task_id': self.task_id,
            'expected_tip': self.expected_tip, 'lineage_tip': self.lineage_tip,
        }

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(
            request_id=_req(row, 'request_id'), task_id=_req(row, 'task_id'),
            expected_tip=_req(row, 'expected_tip'), lineage_tip=_req(row, 'lineage_tip'),
        )


@dataclass(frozen=True)
class DependentRecord:
    """A verify built on a dead commit: its request, task, whether it runs, and since when."""

    request_id: str
    task_id: str
    running: bool
    started_at: float | None

    @classmethod
    def of(cls, dependent: Dependent) -> DependentRecord:
        started = dependent.started_at
        return cls(dependent.request_id, dependent.task_id, dependent.running,
                   None if started is None else float(started))

    def to_wire(self) -> dict[str, Any]:
        return {
            'request_id': self.request_id, 'task_id': self.task_id,
            'running': self.running, 'started_at': self.started_at,
        }

    @classmethod
    def from_wire(cls, data: object, at: str) -> DependentRecord:
        row = wire.mapping(data, at)
        return cls(
            request_id=wire.field(row, at, 'request_id', str),
            task_id=wire.field(row, at, 'task_id', str),
            running=wire.field(row, at, 'running', bool),
            started_at=wire.field(row, at, 'started_at', float, optional=True),
        )


@dataclass(frozen=True)
class DeathDifference:
    """A commit died, first seen here, while verifies stood on it: the lane learns of it later or never.

    *death_request_id* is that death's lineage.py::Death.request_id.
    """

    dead_commit: str
    cause: DeathCause
    detail: str | None
    death_request_id: str | None
    dependents: tuple[DependentRecord, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'dead_commit': self.dead_commit, 'cause': self.cause.value, 'detail': self.detail,
            'death_request_id': self.death_request_id,
            'dependents': [d.to_wire() for d in self.dependents],
        }

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        dependents = _req(row, 'dependents', list)
        return cls(
            dead_commit=_req(row, 'dead_commit'), cause=wire.member(DeathCause, row, '', 'cause'),
            detail=_opt(row, 'detail'), death_request_id=_opt(row, 'death_request_id'),
            dependents=tuple(
                DependentRecord.from_wire(d, f'dependents[{i}]') for i, d in enumerate(dependents)
            ),
        )


@dataclass(frozen=True)
class CascadeDifference:
    """The cascade tore down a verify that holds none of the failed head's commits."""

    head_request_id: str
    failed_commits: tuple[str, ...]
    request_id: str
    task_id: str
    running: bool
    elapsed_secs: float | None

    def to_wire(self) -> dict[str, Any]:
        return {
            'head_request_id': self.head_request_id, 'failed_commits': list(self.failed_commits),
            'request_id': self.request_id, 'task_id': self.task_id,
            'running': self.running, 'elapsed_secs': self.elapsed_secs,
        }

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(
            head_request_id=_req(row, 'head_request_id'),
            failed_commits=tuple(wire.strings(row, '', 'failed_commits')),
            request_id=_req(row, 'request_id'), task_id=_req(row, 'task_id'),
            running=_req(row, 'running', bool), elapsed_secs=_opt(row, 'elapsed_secs', float),
        )


@dataclass(frozen=True)
class NotJudgedFinding:
    """The lineage judge left this site's judgement open, and why."""

    reason: NotJudgedReason
    request_id: str | None
    commit: str | None

    def to_wire(self) -> dict[str, Any]:
        return {'reason': self.reason.value, 'request_id': self.request_id, 'commit': self.commit}

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(
            reason=wire.member(NotJudgedReason, row, '', 'reason'),
            request_id=_opt(row, 'request_id'), commit=_opt(row, 'commit'),
        )


@dataclass(frozen=True)
class FailedFinding:
    """A hook raised; the lane went on (INV-11: the degradation shows in the readout)."""

    error_type: str
    message: str

    def to_wire(self) -> dict[str, Any]:
        return {'error_type': self.error_type, 'message': self.message}

    @classmethod
    def from_wire(cls, row: Mapping[str, Any]) -> Self:
        return cls(error_type=_req(row, 'error_type'), message=_req(row, 'message'))


ShadowBody = (
    BaseChoiceDifference | LaunchDifference | DetectorDifference | DeathDifference
    | CascadeDifference | NotJudgedFinding | FailedFinding
)

_DIFFERENCES: Mapping[ShadowSite, type[ShadowBody]] = {
    ShadowSite.BASE_CHOICE: BaseChoiceDifference,
    ShadowSite.LAUNCH: LaunchDifference,
    ShadowSite.DETECTOR: DetectorDifference,
    ShadowSite.DEATH: DeathDifference,
    ShadowSite.CASCADE: CascadeDifference,
}


def _body_kind(site: ShadowSite, finding: ShadowFinding) -> type[ShadowBody]:
    if finding is ShadowFinding.FAILED:
        return FailedFinding
    if finding is ShadowFinding.NOT_JUDGED:
        return NotJudgedFinding
    return _DIFFERENCES[site]


@dataclass(frozen=True)
class ShadowRow:
    """One ``merge_lineage_shadow`` row; *body* is the one its site and finding name."""

    site: ShadowSite
    finding: ShadowFinding
    at: float
    body: ShadowBody

    def __post_init__(self) -> None:
        kind = _body_kind(self.site, self.finding)
        if type(self.body) is not kind:
            raise ValueError(
                f'body: a {self.finding.value} row at {self.site.value} carries a {kind.__name__}; '
                f'got {type(self.body).__name__}',
            )


def merge_lineage_shadow_data(row: ShadowRow) -> dict[str, Any]:
    return {'site': row.site.value, 'finding': row.finding.value, 'at': row.at, **row.body.to_wire()}


def read_merge_lineage_shadow(data: object) -> ShadowRow:
    """One ``merge_lineage_shadow`` row; ``MergeEvidenceDecodeError`` names a bad field."""
    row = wire.mapping(data, '')
    site = wire.member(ShadowSite, row, '', 'site')
    finding = wire.member(ShadowFinding, row, '', 'finding')
    at = wire.field(row, '', 'at', float)
    return ShadowRow(site, finding, at, _body_kind(site, finding).from_wire(row))


@dataclass(frozen=True)
class LineageReads:
    """What the shadow reads of the lane, read afresh at every hook."""

    frontier: Callable[[], Sequence[InflightEntry]]
    built_items: Callable[[], Sequence[RealMergeItem]]
    ledger: Callable[[], DeadBaseLedger]


EmitPort = Callable[[str | None, dict[str, Any]], None]


def built_items_of(live: Iterable[object]) -> list[RealMergeItem]:
    """The built items among the lane's live objects."""
    return [obj for obj in live if isinstance(obj, RealMergeItem)]


def event_store_emit(store: Callable[[], EventStore | None]) -> EmitPort:
    """An emit port writing ``merge_lineage_shadow`` rows to the event store *store* returns.

    *store* is read at each row, so a store set after the port was made is the
    one written; a row is dropped while it returns None.
    """
    def emit(task_id: str | None, data: dict[str, Any]) -> None:
        events = store()
        if events is not None:
            events.emit(EventType.merge_lineage_shadow, task_id=task_id, phase='merge', data=data)
    return emit


class _FirstSeen:
    """A bounded FIFO of keys: :meth:`first` is True once per key, until it is evicted past *cap*."""

    def __init__(self, cap: int) -> None:
        if cap < 1:
            raise ValueError(f'LineageShadow cap must be >= 1, got cap={cap}')
        self._cap = cap
        self._keys: dict[Hashable, None] = {}

    def first(self, key: Hashable) -> bool:
        if key in self._keys:
            return False
        self._keys[key] = None
        while len(self._keys) > self._cap:
            del self._keys[next(iter(self._keys))]
        return True


def _death_event(death: Death) -> tuple[object, ...]:
    """The one event a direct death belongs to: an owner's link or red kills several commits at once."""
    return (death.cause, death.detail, death.request_id or death.commit)


class LineageShadow:
    """The worker's shadow of the lineage rule: compares at each hook, writes a row per difference.

    It holds two bounded FIFOs and nothing else: the commits whose death it
    has seen (first sight is the death's time), and the (site, key) of every
    row already written, so one persistent disagreement counts once however
    often the lane re-asks.  No hook awaits, runs git or raises.
    """

    #: Falls to main that a base rule did not decide: the permit rule's.
    _NOT_COMPARED: ClassVar[frozenset[RemergeReason]] = frozenset({RemergeReason.NO_PERMIT})

    def __init__(self, reads: LineageReads, *, emit: EmitPort, now: Callable[[], float], cap: int) -> None:
        self._reads = reads
        self._emit = emit
        self._now = now
        self._seen_deaths = _FirstSeen(cap)
        self._reported = _FirstSeen(cap)

    # -- hooks -------------------------------------------------------------

    def on_base_choice(
        self,
        chooser: Chooser,
        request_id: str | None,
        anchor: RemergeBase,
        frontier: Sequence[InflightEntry],
        pending_dead: Collection[str],
        main_sha: str,
    ) -> None:
        """Compare today's *anchor* over *frontier* with the lineage's live tip.

        A fall to main for want of a permit is the permit rule, not a base
        rule, so it is not compared.
        """
        self._guard(ShadowSite.BASE_CHOICE, None, lambda: self._base_choice(
            chooser, request_id, anchor, frontier, pending_dead, main_sha,
        ))

    def on_dispatch(self, item: SpeculativeItem, main_sha: str, *, expected_tip: str) -> None:
        """At a real verify's launch: judge its base (launch) and the detector's expected tip (detector)."""
        task_id = item.request.task_id
        self._guard(ShadowSite.LAUNCH, task_id, lambda: self._dispatch(item, main_sha, expected_tip))

    def on_ledger_death(self, shas: Collection[str]) -> None:
        """After the lane recorded *shas* dead in its ledger."""
        self._guard(ShadowSite.DEATH, None, lambda: self._deaths(shas))

    def on_verdict(self, verdict: EntryVerdict) -> None:
        """After an entry's verdict was published on it; a pass kills nothing, and only a red one kills."""
        if verdict.passed:
            return
        self._guard(ShadowSite.DEATH, None, lambda: self._deaths(()))

    def watch_decisions(self, entry: InflightEntry) -> None:
        """Run the death check when *entry*'s own request, or one of its reserved links, is decided.

        Either decision can kill commits verifies stand on (OWNER_DECIDED,
        LINK_DECIDED) at a moment no lane hook observes.
        """
        self._guard(ShadowSite.DEATH, None, lambda: self._watch(entry))

    def on_cascade(self, head: InflightEntry, downstream: Sequence[InflightEntry]) -> None:
        """When the cascade tears down *downstream* behind the failed *head*."""
        self._guard(ShadowSite.CASCADE, None, lambda: self._cascade(head, downstream))

    # -- comparisons -------------------------------------------------------

    def _watch(self, entry: InflightEntry) -> None:
        plan = entry.chain_plan
        links = () if plan is None else plan.links
        for request in (entry.item.request, *links):
            if not request.result.done():
                request.result.add_done_callback(
                    lambda _f: self._guard(ShadowSite.DEATH, None, lambda: self._deaths(())),
                )

    def _lineage(
        self, frontier: Sequence[InflightEntry], main_sha: str, pending_dead: Collection[str] = (),
    ) -> Lineage:
        return Lineage.of(
            frontier, self._reads.built_items(), main_sha=main_sha,
            ledger=self._reads.ledger(), pending_dead=pending_dead,
        )

    def _base_choice(
        self,
        chooser: Chooser,
        request_id: str | None,
        anchor: RemergeBase,
        frontier: Sequence[InflightEntry],
        pending_dead: Collection[str],
        main_sha: str,
    ) -> None:
        tip = self._lineage(frontier, main_sha, pending_dead).live_tip()
        if tip.not_judged is not None:
            self._not_judged(ShadowSite.BASE_CHOICE, None, tip.not_judged, request_id, tip.unjudged_base)
            return
        lineage_tip = None if tip.tip == main_sha.strip() else tip.tip
        if anchor.reason in self._NOT_COMPARED or anchor.tip == lineage_tip:
            return
        body = BaseChoiceDifference(
            chooser, request_id, anchor.tip, anchor.reason.value, lineage_tip, tip.owner_request_id,
        )
        self._difference(ShadowSite.BASE_CHOICE, None, body, body)

    def _dispatch(self, item: SpeculativeItem, main_sha: str, expected_tip: str) -> None:
        if not isinstance(item, RealMergeItem):
            return
        lineage = self._lineage(self._reads.frontier(), main_sha)
        self._launch(lineage, item)
        self._detector(lineage, item, main_sha.strip(), expected_tip.strip() or main_sha.strip())

    def _launch(self, lineage: Lineage, item: RealMergeItem) -> None:
        request = item.request
        base = item.base_sha.strip()
        judged = lineage.landable(base)
        if judged.not_judged is not None:
            self._not_judged(ShadowSite.LAUNCH, request.task_id, judged.not_judged, request.request_id, base)
        death = judged.death
        if death is None:
            return
        body = LaunchDifference(
            request.request_id, request.task_id, base, death.commit, death.cause,
            death.detail, death.request_id,
        )
        self._difference(ShadowSite.LAUNCH, request.task_id, body, (request.request_id, base))

    def _detector(self, lineage: Lineage, item: RealMergeItem, main: str, expected: str) -> None:
        request = item.request
        tip = lineage.live_tip()
        if tip.not_judged is not None:
            self._not_judged(
                ShadowSite.DETECTOR, request.task_id, tip.not_judged, request.request_id, tip.unjudged_base,
            )
            return
        lineage_tip = tip.tip or main
        if lineage_tip == expected:
            return
        body = DetectorDifference(request.request_id, request.task_id, expected, lineage_tip)
        self._difference(ShadowSite.DETECTOR, request.task_id, body, body)

    def _deaths(self, pending: Collection[str]) -> None:
        """Write a death row for each newly seen death event with verifies built on it."""
        lineage = self._lineage(self._reads.frontier(), '', pending)
        events: dict[tuple[object, ...], list[Death]] = {}
        for commit, death in lineage.deaths().items():
            if self._seen_deaths.first(commit):
                events.setdefault(_death_event(death), []).append(death)
        for deaths in events.values():
            self._death_row(lineage, deaths)

    def _death_row(self, lineage: Lineage, deaths: Sequence[Death]) -> None:
        """One row per event, naming its newest dead commit and every verify on any of its commits."""
        dependents: dict[str, DependentRecord] = {}
        for death in deaths:
            for dependent in lineage.dependents(death.commit):
                dependents.setdefault(dependent.request_id, DependentRecord.of(dependent))
        if not dependents:
            return
        newest = deaths[-1]
        body = DeathDifference(
            newest.commit, newest.cause, newest.detail, newest.request_id, tuple(dependents.values()),
        )
        self._emit_row(None, ShadowSite.DEATH, ShadowFinding.DIFFERENCE, body)

    def _cascade(self, head: InflightEntry, downstream: Sequence[InflightEntry]) -> None:
        frontier = [head, *(e for e in downstream if e is not head)]
        lineage = self._lineage(frontier, '')
        failed = tuple(dict.fromkeys(filter(None, (entry_commit(head), entry_successor_base(head)))))
        holding = {d.request_id for commit in failed for d in lineage.dependents(commit)}
        now = self._now()
        for entry in frontier[1:]:
            request = entry.item.request
            if not isinstance(entry.item, RealMergeItem) or request.request_id in holding:
                continue
            started = entry.started_at
            body = CascadeDifference(
                head.item.request.request_id, failed, request.request_id, request.task_id,
                verify_running(entry), None if started is None else float(now - started),
            )
            self._difference(ShadowSite.CASCADE, request.task_id, body, (body.head_request_id, request.request_id))

    # -- writing -----------------------------------------------------------

    def _not_judged(
        self, site: ShadowSite, task_id: str | None, reason: NotJudgedReason,
        request_id: str | None, commit: str | None,
    ) -> None:
        body = NotJudgedFinding(reason, request_id, commit)
        if self._reported.first((site, ShadowFinding.NOT_JUDGED, body)):
            self._emit_row(task_id, site, ShadowFinding.NOT_JUDGED, body)

    def _difference(self, site: ShadowSite, task_id: str | None, body: ShadowBody, key: Hashable) -> None:
        if self._reported.first((site, ShadowFinding.DIFFERENCE, key)):
            self._emit_row(task_id, site, ShadowFinding.DIFFERENCE, body)

    def _guard(self, site: ShadowSite, task_id: str | None, body: Callable[[], None]) -> None:
        """Run a hook's *body*; an exception becomes one failed row and never reaches the lane."""
        try:
            body()
        except Exception as exc:
            self._emit_row(task_id, site, ShadowFinding.FAILED, FailedFinding(type(exc).__name__, str(exc)))

    def _emit_row(self, task_id: str | None, site: ShadowSite, finding: ShadowFinding, body: ShadowBody) -> None:
        try:
            row = ShadowRow(site, finding, float(self._now()), body)
            self._emit(task_id, merge_lineage_shadow_data(row))
        except Exception:
            logger.warning('merge_lineage_shadow row at %s not written', site.value, exc_info=True)
