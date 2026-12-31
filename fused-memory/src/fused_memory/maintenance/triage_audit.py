"""The blind preview audit: who is audited, what the sweep said, and what ζ is handed (PRD write-triage-shadow §4, leaf ε).

PRD ``plans/write-triage-shadow-prd.md`` §§3, 4, 6. Read-only over three
stores: the rollout store (``services/triage_store.py::TriageStore``, the only
holder of pair text), the link-heal ledger (``link_heal.db``, opened
``mode=ro`` by ``maintenance/triage_sweep_evidence.py``) and the audit's own
text-free ledger (``maintenance/triage_audit_ledger.py``).

Membership (:func:`collect_membership`) pages an epoch's settled trials to the
end:

* a *baseline link* is a trial whose durable write linked the parent its pair
  froze, with both write-time text hashes;
* a *changed* op is a baseline link the candidate would have separated
  (STANDALONE or STANDALONE_WITH_PREVIEW); a *retained* link is one it kept;
* a *treated separation*, a separating verdict whose durable write stored a
  standalone, is a changed op through its *withheld link*
  (:func:`withheld_link`). It is rendered and controlled like any change, but
  it is never a baseline link: the sweep is never asked about it and no sweep
  label is imputed (PRD §5 Canary);
* *controls* are retained links chosen deterministically (:class:`ControlSampler`,
  the seeded control sampling of PRD §4): each changed op, in settle order,
  takes the unchosen retained link settled at or before it with the lowest
  ``sha256(seed ‖ epoch ‖ write_key ‖ lifetime)``. A changed op takes its
  control only once every baseline link settled at or before it has a
  verdict; until then its control is *deferred*. So a late verdict can never
  displace a control once chosen (and perhaps already asked): the choice is a
  pure function of the store that never changes, and so is never persisted.

Nothing is dropped silently: a pending verdict, a member whose pair text is
gone, a link whose parent is not the one its pair froze and a control
shortfall each keep the membership incomplete, and so the snapshot refused.

Each member is asked about through opaque per-question item ids
(:meth:`Membership.items`), so a changed op and a control look alike.

:func:`audit_snapshot` hands ζ the whole picture of a membership, text-free:
both readers' answers separately, the earliest exact sweep examination of
every baseline link, the repair backlog, the rendering facts of every changed
op and the reader lineage (Opus shares the sweep's family and brief, so there
are never three independent raters). Any drift or unreadable store is a typed
:class:`AuditRefusal`, and a refused snapshot is never decisive. Each op also
carries typed :class:`OpFlag` facts ζ blocks on (a CORRECTS sweep match, a
reader's conflict, a loss span a read hides, a hidden dispute, an unresolved
or overdue answer).

:func:`survey_epoch` is the one membership read: it reads the epoch's
membership once, renders its changed ops and takes the snapshot of both. A
run asks about exactly those members, and its closing snapshot reports them,
so a trial settled mid-run waits for the next run.

:func:`run_audit` is one bounded run. In a BASELINE epoch, whose
separations are not audited, it proves both readers live on a synthetic pair
(``maintenance/triage_reader_proof.py``) and surveys nothing.

In an audited phase it is one run of the queue: it refuses before calling on
any refusal but an incomplete membership, withdraws the open receipts of
questions that left the membership (a member whose pair is gone), enrolls
every askable member's questions as receipts, renders each earlier record
once, then asks the due questions one request at a time, MEMBERSHIP before
HARM before RENDERED, in item-id order. Only a key the ledger holds is asked:
one shed at ``pending_capacity`` waits for a later run. An answer fault
(malformed, incomplete, invalid evidence) is retried in later runs up to
``answer_fault_limit``, then the key is exhausted and its answer left
unresolved. A RENDERED answer is due again when its earlier record's worst
rendering changed. A route fault (a 429, a timeout, a refused key, a drifted
model) is recorded on the route and sheds that reader's remaining work for the
run, so a route that reopens takes one probe first. A plan-billed route's 429
(PLAN_CAPPED) is the plan's cap, so it is deferred instead: no reading is
recorded and the item stays due, and the route backs off without counting
toward its latch. The daily cap and the wall deadline end the run. Every run
leaves a heartbeat with its :class:`RunOutcome`, even when disabled. Nothing
here writes ``link_heal.db`` or the rollout store, and no note text, prompt or
reply is logged.
"""

from __future__ import annotations

import asyncio
import hashlib
import heapq
import json
import logging
import uuid
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Protocol

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit_calls import CallsEnded, ReaderCalls
from fused_memory.maintenance.triage_audit_ledger import (
    AuditKey,
    AuditLedger,
    AuditLedgerUnavailable,
    RunOutcome,
    StoredReading,
)
from fused_memory.maintenance.triage_audit_render import (
    EarlierRecord,
    RendererCommand,
    RenderFault,
    Rendering,
    RenderRefused,
    Separation,
    SpanState,
    counterfactual_renderings,
    span_visibility,
    worst_rendering,
)
from fused_memory.maintenance.triage_reader_proof import prove_readers, synthetic_rendering
from fused_memory.maintenance.triage_readers import (
    ModelFamily,
    Question,
    QuoteField,
    ReaderCall,
    ReaderId,
    ReaderItem,
    ReaderRoute,
    normalized,
    questions_digest,
)
from fused_memory.maintenance.triage_sweep_evidence import (
    AdjudicatorFingerprint,
    BaselineLink,
    ProjectBacklog,
    SweepEvidenceUnavailable,
    SweepMatch,
    SweepRating,
    first_examinations,
    repair_backlog,
)
from fused_memory.server.grouped_read import DEFAULT_AMENDMENT_TEXT_CHARS
from fused_memory.services.triage_evidence import (
    SEPARATIONS,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    Phase,
    TrialKey,
    TrialRecord,
    WorkState,
)
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import MAX_PAGE, TriageStore, TriageStoreUnavailable

__all__ = [
    'AUDITED_PHASES',
    'CONTROL_SAMPLER_VERSION',
    'SWEEP_FAMILY',
    'AuditDeps',
    'AuditExpectations',
    'AuditItem',
    'AuditRefusal',
    'AuditSnapshot',
    'ControlChoice',
    'ControlSampler',
    'MemberRole',
    'Membership',
    'OpAudit',
    'OpFlag',
    'ReaderLineage',
    'RenderReport',
    'RunReport',
    'SiblingSource',
    'Survey',
    'audit_snapshot',
    'collect_membership',
    'render_separations',
    'run_audit',
    'select_controls',
    'survey_epoch',
    'withheld_link',
]

logger = logging.getLogger(__name__)

#: Bump when the control rule or the rank's inputs change; reported in every snapshot.
CONTROL_SAMPLER_VERSION: Final = 1
#: Hex characters of an item id.
ITEM_ID_CHARS: Final = 24
#: The sweep adjudicator is the Claude CLI, so it is of this family by construction.
SWEEP_FAMILY: Final = ModelFamily.ANTHROPIC
#: Wall bound on each of the snapshot's store and ledger reads.
READ_TIMEOUT_SECONDS: Final = 60.0

#: The questions every member is asked on its original pair.
_PAIR_QUESTIONS: Final[tuple[Question, ...]] = (Question.MEMBERSHIP, Question.HARM)


class MemberRole(StrEnum):
    CHANGED = 'changed'
    CONTROL = 'control'


class OpFlag(StrEnum):
    """A fact about one op that ζ blocks a changed op on (PRD §4)."""

    #: The earliest exact sweep examination judged the link CORRECTS.
    CORRECTS = 'corrects'
    #: A reader answered CONFLICT YES on the original pair.
    CONFLICT = 'conflict'
    #: A reader-quoted loss span shows in none of some read of the earlier record.
    MISSING_SPAN = 'missing_span'
    #: A reader found a necessary detail missing from the worst rendering, or could not tell.
    MISSING_DETAIL = 'missing_detail'
    #: The earlier record carries a contesting child that the separated note, read on its own, hides.
    HIDDEN_DISPUTE = 'hidden_dispute'
    #: Some reader's answer is missing, stale or ambiguous: never read as a NO.
    UNRESOLVED = 'unresolved'
    #: A question is still unanswered past its receipt deadline.
    OVERDUE = 'overdue'


class AuditRefusal(StrEnum):
    """Why a snapshot may not decide anything."""

    #: The epoch runs under a policy other than the one the audit was configured for.
    DRIFT_POLICY = 'drift_policy'
    #: A sweep examination was judged by another adjudicator model or prompt.
    DRIFT_ADJUDICATOR = 'drift_adjudicator'
    #: The frozen question texts on disk differ from the configured digest.
    DRIFT_QUESTIONS = 'drift_questions'
    #: The δ2 renderer named another version than the configured one.
    RENDERER_DRIFT = 'renderer_drift'
    #: The renderer failed, timed out or the earlier record's siblings were unreadable.
    RENDER_UNAVAILABLE = 'render_unavailable'
    #: The snapshot was built without the rendered evidence of its changed ops.
    RENDERINGS_ABSENT = 'renderings_absent'
    #: ``link_heal.db`` is missing, outdated or unreadable.
    LEDGER_UNAVAILABLE = 'ledger_unavailable'
    #: The audit's own ledger is unreadable.
    AUDIT_LEDGER_UNAVAILABLE = 'audit_ledger_unavailable'
    #: The rollout store is closed, busy or unreadable.
    STORE_UNAVAILABLE = 'store_unavailable'
    #: A verdict is pending, a member's pair is gone, a link is unhashed or controls ran short.
    MEMBERSHIP_INCOMPLETE = 'membership_incomplete'


@dataclass(frozen=True)
class ControlSampler:
    """The deterministic retained-control sampler: its seed and version."""

    seed: int
    version: int = CONTROL_SAMPLER_VERSION

    def rank(self, epoch_id: str, key: TrialKey) -> str:
        joined = '\x00'.join((str(self.seed), epoch_id, key.write_key, str(key.lifetime)))
        return hashlib.sha256(joined.encode('utf-8')).hexdigest()

    def as_record(self) -> dict[str, int]:
        return {'seed': self.seed, 'version': self.version}


@dataclass(frozen=True)
class AuditExpectations:
    """What the audit was configured with; a snapshot refuses where the evidence differs."""

    policy_digest: str
    adjudicator: AdjudicatorFingerprint
    renderer_version: int
    questions_digest: str
    sampler: ControlSampler

    def as_record(self) -> dict[str, Any]:
        return {
            'policy_digest': self.policy_digest,
            'adjudicator': _fingerprint_record(self.adjudicator),
            'renderer_version': self.renderer_version,
            'questions_digest': self.questions_digest,
            'sampler': self.sampler.as_record(),
        }


def _key(trial: EvaluatedTrial) -> TrialKey:
    return trial.evidence.record.key


def _action(trial: EvaluatedTrial) -> ObservedAction | None:
    verdict = trial.evidence.verdict
    return None if verdict is None else verdict.action


def baseline_link(trial: EvaluatedTrial) -> BaselineLink | None:
    """The link *trial*'s durable write made, at the texts its pair froze; ``None`` when it made none.

    A write linked to a parent other than the one its pair froze has no
    parent hash of its own; see :attr:`Membership.unhashed_links`.
    """
    record = trial.evidence.record
    if record.linked_parent_id != record.parent_id:
        return None
    return _link(record, record.linked_parent_id)


def withheld_link(trial: EvaluatedTrial) -> BaselineLink | None:
    """The link a treated separation's baseline decision made and the live writer withheld; else ``None``.

    The same rule by which ``services/triage_store.py::_evaluable`` keeps its
    pair: a separating verdict with a standalone receipt. Never examined by the
    sweep.
    """
    record = trial.evidence.record
    if _action(trial) not in SEPARATIONS or record.linked_parent_id is not None:
        return None
    return _link(record, record.parent_id)


def _link(record: TrialRecord, parent_id: str | None) -> BaselineLink | None:
    """*record*'s stored write linked to *parent_id* at its pair's write-time texts; ``None`` when any is unknown."""
    if (
        parent_id is None or record.stored_id is None
        or record.parent_sha256 is None or record.child_sha256 is None
    ):
        return None
    return BaselineLink(
        project_id=record.project_id,
        child_id=record.stored_id,
        parent_id=parent_id,
        child_sha256=record.child_sha256,
        parent_sha256=record.parent_sha256,
    )


def _unhashed(trial: EvaluatedTrial) -> bool:
    record = trial.evidence.record
    return record.linked_parent_id is not None and baseline_link(trial) is None


@dataclass(frozen=True)
class AuditItem:
    """One question about one member, under an opaque id that says nothing of its role."""

    item_id: str
    question: Question
    role: MemberRole
    trial: EvaluatedTrial = field(repr=False)

    @property
    def key(self) -> TrialKey:
        return _key(self.trial)


def item_id(epoch: EpochState, key: TrialKey, question: Question) -> str:
    """The blinded id of *question* about *key*, salted by the epoch's routing salt."""
    joined = '\x00'.join((
        'triage-audit-item', epoch.routing_salt, key.write_key, str(key.lifetime), question.value,
    ))
    return hashlib.sha256(joined.encode('utf-8')).hexdigest()[:ITEM_ID_CHARS]


@dataclass(frozen=True)
class Membership:
    """Who an epoch's audit covers; see the module docstring."""

    epoch: EpochState
    sampler: ControlSampler
    changed: tuple[EvaluatedTrial, ...]
    retained: tuple[EvaluatedTrial, ...]
    controls: tuple[EvaluatedTrial, ...]
    baseline_links: tuple[BaselineLink, ...]
    #: Treated separations: changed members whose link was never written, so never sweep-examined.
    withheld_links: tuple[BaselineLink, ...]
    #: The projects of the epoch's trials: all in its frozen scope, since
    #: ``server/triage_observer.py::TriageObserver`` enrolls no other.
    projects: frozenset[str]
    #: Baseline links whose evaluation is still pending: any could be a separation.
    unevaluated: int
    #: Baseline links whose evaluation ended without a verdict (shed, or the source erased first).
    verdict_lost: int
    #: Baseline links whose pair text is gone (purged or erased).
    evidence_lost: int
    #: Linked writes whose linked parent is not the parent their pair froze.
    unhashed_links: int
    controls_short: int
    #: Changed ops whose control waits for an earlier-settled baseline link's verdict.
    controls_deferred: int

    @property
    def members_without_pair(self) -> int:
        return sum(1 for trial in (*self.changed, *self.controls) if trial.pair is None)

    @property
    def complete(self) -> bool:
        return not (
            self.unevaluated or self.members_without_pair or self.unhashed_links or self.controls_short
        )

    def role(self, trial: EvaluatedTrial) -> MemberRole:
        return MemberRole.CHANGED if _action(trial) in SEPARATIONS else MemberRole.CONTROL

    def items(self) -> tuple[AuditItem, ...]:
        """Every question about every member, in item-id order.

        Members are asked MEMBERSHIP and HARM; a preview-bearing changed op is
        also asked RENDERED.
        """
        items: list[AuditItem] = []
        for role, trials in ((MemberRole.CHANGED, self.changed), (MemberRole.CONTROL, self.controls)):
            for trial in trials:
                questions: list[Question] = list(_PAIR_QUESTIONS)
                if _action(trial) is ObservedAction.STANDALONE_WITH_PREVIEW:
                    questions.append(Question.RENDERED)
                items += [
                    AuditItem(item_id(self.epoch, _key(trial), question), question, role, trial)
                    for question in questions
                ]
        return tuple(sorted(items, key=lambda item: item.item_id))

    def as_record(self) -> dict[str, Any]:
        return {
            'changed': len(self.changed),
            'retained': len(self.retained),
            'controls': len(self.controls),
            'baseline_links': len(self.baseline_links),
            'withheld_links': len(self.withheld_links),
            'unevaluated': self.unevaluated,
            'verdict_lost': self.verdict_lost,
            'evidence_lost': self.evidence_lost,
            'members_without_pair': self.members_without_pair,
            'unhashed_links': self.unhashed_links,
            'controls_short': self.controls_short,
            'controls_deferred': self.controls_deferred,
            'complete': self.complete,
        }


@dataclass(frozen=True)
class ControlChoice:
    """The controls of the changed ops, in their settle order, and the ops left without one."""

    controls: tuple[EvaluatedTrial, ...]
    #: Changed ops with no unchosen retained link settled at or before them.
    short: int
    #: Changed ops settled at or after the frontier: their control waits for its verdict.
    deferred: int


def select_controls(
    changed: Sequence[EvaluatedTrial], retained: Sequence[EvaluatedTrial], *,
    epoch_id: str, sampler: ControlSampler, frontier_at: datetime | None = None,
) -> ControlChoice:
    """The controls of *changed*, in its settle order.

    Each changed op takes the unchosen retained link settled at or before it
    with the lowest :meth:`ControlSampler.rank`. *frontier_at* is the settle
    TIME of the earliest baseline link still awaiting a verdict: a changed op
    settled at or after it takes no control yet, since that link may still
    become a lower-ranked retained link (or a changed op) before it. Only the
    time is compared, never the full settle order: a pending link settled at
    the same instant as a changed op but ordered after it by write key is
    still eligible as its control (eligibility is ``settled_at <=``).
    """
    pool = sorted(retained, key=lambda trial: _settle_order(trial.cursor))
    heap: list[tuple[str, int]] = []
    next_index = 0
    controls: list[EvaluatedTrial] = []
    short = deferred = 0
    for trial in sorted(changed, key=lambda trial: _settle_order(trial.cursor)):
        settled = trial.cursor.settled_at
        if frontier_at is not None and settled >= frontier_at:
            deferred += 1
            continue
        while next_index < len(pool) and pool[next_index].cursor.settled_at <= settled:
            heapq.heappush(heap, (sampler.rank(epoch_id, _key(pool[next_index])), next_index))
            next_index += 1
        if heap:
            controls.append(pool[heapq.heappop(heap)[1]])
        else:
            short += 1
    return ControlChoice(controls=tuple(controls), short=short, deferred=deferred)


def _awaiting_verdict(trial: EvaluatedTrial) -> bool:
    return trial.evidence.verdict is None and trial.evidence.record.work is WorkState.PENDING


def _settle_order(cursor: EvaluatedCursor) -> tuple[datetime, str, int]:
    return (cursor.settled_at, cursor.write_key, cursor.lifetime)


async def collect_membership(
    store: TriageStore, epoch: EpochState, *, sampler: ControlSampler, page: int = MAX_PAGE,
) -> Membership:
    """*epoch*'s membership, read page by page to the end. :class:`TriageStoreUnavailable` propagates."""
    trials: list[EvaluatedTrial] = []
    after: EvaluatedCursor | None = None
    while rows := await store.evaluated_trials(epoch.epoch_id, after=after, limit=page):
        trials.extend(rows)
        after = rows[-1].cursor
    links: dict[BaselineLink, None] = {}
    withheld_links: list[BaselineLink] = []
    linked: list[EvaluatedTrial] = []
    changed: list[EvaluatedTrial] = []
    retained: list[EvaluatedTrial] = []
    for trial in trials:
        link = baseline_link(trial)
        if link is None:
            if (withheld := withheld_link(trial)) is not None:
                withheld_links.append(withheld)
                changed.append(trial)
            continue
        links[link] = None
        linked.append(trial)
        action = _action(trial)
        if action in SEPARATIONS:
            changed.append(trial)
        elif action is ObservedAction.KEEP:
            retained.append(trial)
    frontier_at = min(
        (trial.cursor.settled_at for trial in linked if _awaiting_verdict(trial)), default=None,
    )
    choice = select_controls(
        changed, retained, epoch_id=epoch.epoch_id, sampler=sampler, frontier_at=frontier_at,
    )
    return Membership(
        epoch=epoch,
        sampler=sampler,
        changed=tuple(changed),
        retained=tuple(retained),
        controls=choice.controls,
        baseline_links=tuple(links),
        withheld_links=tuple(withheld_links),
        projects=frozenset(trial.evidence.record.project_id for trial in trials),
        unevaluated=sum(1 for trial in linked if _awaiting_verdict(trial)),
        verdict_lost=sum(
            1 for trial in linked if trial.evidence.verdict is None and not _awaiting_verdict(trial)
        ),
        evidence_lost=sum(1 for trial in linked if trial.pair is None),
        unhashed_links=sum(1 for trial in trials if _unhashed(trial)),
        controls_short=choice.short,
        controls_deferred=choice.deferred,
    )


# ---------------------------------------------------------------------------
# Rendered evidence.
# ---------------------------------------------------------------------------


class SiblingSource(Protocol):
    """An earlier record's existing children, as ``grouped_read.build_grouped_document`` groups them."""

    async def grouped_block(self, project_id: str, earlier_id: str) -> Mapping[str, Any] | None: ...


@dataclass(frozen=True)
class RenderReport:
    """Every changed op's earlier record, rendered; or why the rendering was refused."""

    renderings: Mapping[tuple[str, str], tuple[Rendering, ...]] = field(default_factory=dict)
    refusal: RenderFault | None = None
    #: The earlier records whose grouped block holds a contesting child.
    disputed: frozenset[tuple[str, str]] = frozenset()

    def of(self, project_id: str, earlier_id: str) -> tuple[Rendering, ...]:
        return self.renderings.get((project_id, earlier_id), ())


def _earlier_key(trial: EvaluatedTrial) -> tuple[str, str]:
    record = trial.evidence.record
    assert record.parent_id is not None
    return (record.project_id, record.parent_id)


def separation_groups(membership: Membership) -> dict[tuple[str, str], list[EvaluatedTrial]]:
    """The changed ops with their pair, grouped by (project, earlier record), in settle order.

    Separations of one earlier record are rendered together, so references
    accumulate as they would in the briefing.
    """
    groups: dict[tuple[str, str], list[EvaluatedTrial]] = {}
    for trial in membership.changed:
        if trial.pair is not None:
            groups.setdefault(_earlier_key(trial), []).append(trial)
    return groups


async def render_separations(
    membership: Membership,
    *,
    siblings: SiblingSource,
    renderer: RendererCommand,
    text_cap: int = DEFAULT_AMENDMENT_TEXT_CHARS,
) -> RenderReport:
    """Render each earlier record with all of its separations kept apart; one refusal refuses the report.

    The earlier record's text is the latest settled pair's frozen parent text.
    """
    renderings: dict[tuple[str, str], tuple[Rendering, ...]] = {}
    disputed: set[tuple[str, str]] = set()
    for (project_id, earlier_id), trials in separation_groups(membership).items():
        latest = trials[-1].pair
        assert latest is not None
        earlier = EarlierRecord(project_id, earlier_id, text=latest.parent_text, created_at=None)
        separations = [_separation(trial) for trial in trials]
        try:
            block = await siblings.grouped_block(project_id, earlier_id)
            renderings[(project_id, earlier_id)] = await counterfactual_renderings(
                earlier, block, separations, renderer=renderer, text_cap=text_cap,
            )
        except RenderRefused as refused:
            return RenderReport(refusal=refused.reason)
        if _contested(block):
            disputed.add((project_id, earlier_id))
    return RenderReport(renderings=renderings, disputed=frozenset(disputed))


def _contested(block: Mapping[str, Any] | None) -> bool:
    """Whether *block* (``grouped_read`` shape) holds a child that contests its parent."""
    amendments = (block or {}).get('amendments') or ()
    return any(isinstance(entry, Mapping) and entry.get('contested') for entry in amendments)


def _separation(trial: EvaluatedTrial) -> Separation:
    record, pair = trial.evidence.record, trial.pair
    assert pair is not None and record.stored_id is not None and record.settled_at is not None
    return Separation(
        source_id=record.stored_id,
        child_text=pair.child_text,
        preview=_action(trial) is ObservedAction.STANDALONE_WITH_PREVIEW,
        created_at=record.settled_at.isoformat(),
    )


# ---------------------------------------------------------------------------
# The snapshot.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReaderLineage:
    reader: ReaderId
    family: ModelFamily
    shares_sweep_family: bool
    #: Both readers are asked MEMBERSHIP through the sweep's own brief and prompt rendering.
    shares_membership_brief: bool

    def as_record(self) -> dict[str, Any]:
        return {
            'reader': self.reader.value,
            'family': self.family.value,
            'shares_sweep_family': self.shares_sweep_family,
            'shares_membership_brief': self.shares_membership_brief,
        }


def reader_lineage() -> tuple[ReaderLineage, ...]:
    return tuple(
        ReaderLineage(reader, reader.family, reader.family is SWEEP_FAMILY, True) for reader in ReaderId
    )


def independent_families(lineage: Sequence[ReaderLineage]) -> int:
    """Distinct model families among the sweep and the readers: never one per rater."""
    return len({SWEEP_FAMILY, *(entry.family for entry in lineage)})


def _fingerprint_record(fingerprint: AdjudicatorFingerprint | None) -> dict[str, Any] | None:
    if fingerprint is None:
        return None
    return {'model': fingerprint.model, 'prompt_sha256': fingerprint.prompt_sha256}


def _link_record(link: BaselineLink) -> dict[str, Any]:
    return {
        'project_id': link.project_id, 'child_id': link.child_id, 'parent_id': link.parent_id,
        'child_sha256': link.child_sha256, 'parent_sha256': link.parent_sha256,
    }


def _match_record(match: SweepMatch) -> dict[str, Any]:
    verdict: Verdict | None = match.verdict
    return {
        'link': _link_record(match.link),
        'rating': match.rating.value,
        'examination_id': match.examination_id,
        'run_id': match.run_id,
        'verdict': None if verdict is None else verdict.value,
        'corrects': match.corrects,
        'fingerprint': _fingerprint_record(match.fingerprint),
    }


def _backlog_record(backlog: ProjectBacklog) -> dict[str, Any]:
    return {
        'overdue_heals': backlog.overdue_heals,
        'last_sweep_finished_at': (
            None if backlog.last_sweep_finished_at is None else backlog.last_sweep_finished_at.isoformat()
        ),
        'sweep_overdue': backlog.sweep_overdue,
    }


@dataclass(frozen=True)
class OpAudit:
    """One member's audit, text-free: its identity, both readers' answers, the sweep and the renderings."""

    key: TrialKey
    role: MemberRole
    project_id: str
    child_id: str | None
    parent_id: str | None
    action: ObservedAction | None
    items: Mapping[Question, str]
    #: reader → question → the latest answer's record (with ``stale``), ``None`` when unanswered.
    readings: Mapping[ReaderId, Mapping[Question, Mapping[str, Any] | None]]
    sweep: SweepMatch | None
    rendering: Mapping[str, Any] | None
    flags: frozenset[OpFlag] = frozenset()

    @property
    def preview(self) -> bool:
        return self.action is ObservedAction.STANDALONE_WITH_PREVIEW

    def as_record(self) -> dict[str, Any]:
        return {
            'write_key': self.key.write_key,
            'lifetime': self.key.lifetime,
            'role': self.role.value,
            'project_id': self.project_id,
            'child_id': self.child_id,
            'parent_id': self.parent_id,
            'action': None if self.action is None else self.action.value,
            'preview': self.preview,
            'items': {question.value: item for question, item in self.items.items()},
            'readings': {
                reader.value: {
                    question.value: None if answer is None else dict(answer)
                    for question, answer in by_question.items()
                }
                for reader, by_question in self.readings.items()
            },
            'sweep': None if self.sweep is None else _match_record(self.sweep),
            'rendering': None if self.rendering is None else dict(self.rendering),
            'flags': sorted(flag.value for flag in self.flags),
        }


@dataclass(frozen=True)
class AuditSnapshot:
    """What ζ reads of one epoch's audit; :meth:`to_json` holds no note text."""

    epoch_id: str
    phase: str
    policy_digest: str
    taken_at: datetime
    expected: AuditExpectations
    refusals: frozenset[AuditRefusal]
    membership: Mapping[str, Any] | None
    ops: tuple[OpAudit, ...]
    sweep_matches: tuple[SweepMatch, ...]
    repair_backlog: Mapping[str, ProjectBacklog]
    lineage: tuple[ReaderLineage, ...]
    queue: Mapping[str, Any]

    @property
    def decisive(self) -> bool:
        return not self.refusals

    @property
    def independent_families(self) -> int:
        return independent_families(self.lineage)

    def as_record(self) -> dict[str, Any]:
        return {
            'epoch_id': self.epoch_id,
            'phase': self.phase,
            'policy_digest': self.policy_digest,
            'taken_at': self.taken_at.isoformat(),
            'expected': self.expected.as_record(),
            'sampler': self.expected.sampler.as_record(),
            'decisive': self.decisive,
            'refusals': sorted(refusal.value for refusal in self.refusals),
            'membership': None if self.membership is None else dict(self.membership),
            'ops': [op.as_record() for op in self.ops],
            'sweep_matches': [_match_record(match) for match in self.sweep_matches],
            'repair_backlog': {
                project: _backlog_record(backlog) for project, backlog in sorted(self.repair_backlog.items())
            },
            'lineage': {
                'readers': [entry.as_record() for entry in self.lineage],
                'independent_families': self.independent_families,
            },
            'queue': dict(self.queue),
        }

    def to_json(self) -> str:
        return json.dumps(self.as_record(), sort_keys=True, ensure_ascii=False)


@dataclass(frozen=True)
class _LedgerView:
    readings: tuple[StoredReading, ...]
    queue: Mapping[str, Any]
    overdue_items: frozenset[str] = frozenset()


def _ledger_view(audit_ledger: AuditLedger, epoch_id: str, now: datetime) -> _LedgerView:
    summary = audit_ledger.queue_summary(epoch_id, at=now)
    return _LedgerView(
        overdue_items=summary.overdue_items,
        readings=audit_ledger.readings(epoch_id),
        queue=summary.as_record(),
    )


async def audit_snapshot(
    ledger_path: Path,
    audit_ledger: AuditLedger,
    *,
    epoch: EpochState,
    membership: Membership | None,
    expected: AuditExpectations,
    now: datetime,
    renders: RenderReport | None,
    read_timeout: float = READ_TIMEOUT_SECONDS,
) -> AuditSnapshot:
    """*epoch*'s audit as ζ reads it. Never raises for an unreadable ledger: it refuses instead.

    *membership* is :func:`collect_membership`'s read of the same epoch,
    ``None`` when the rollout store could not be read (STORE_UNAVAILABLE);
    this reads no rollout store itself. *renders* is the
    :func:`render_separations` report of that membership; ``None`` refuses a
    snapshot that has changed ops (RENDERINGS_ABSENT).
    """
    refusals = await _configured_drift(epoch, expected)
    if membership is None:
        refusals.add(AuditRefusal.STORE_UNAVAILABLE)
    elif not membership.complete:
        refusals.add(AuditRefusal.MEMBERSHIP_INCOMPLETE)

    links = membership.baseline_links if membership is not None else ()
    projects = membership.projects if membership is not None else frozenset()
    matches: tuple[SweepMatch, ...] = ()
    backlog: Mapping[str, ProjectBacklog] = {}
    try:
        async with asyncio.timeout(read_timeout):
            matches = tuple(await asyncio.to_thread(
                first_examinations, ledger_path, links, expected=expected.adjudicator,
            ))
            backlog = await asyncio.to_thread(repair_backlog, ledger_path, projects=projects, now=now)
    except (SweepEvidenceUnavailable, TimeoutError):
        refusals.add(AuditRefusal.LEDGER_UNAVAILABLE)
    if any(match.rating is SweepRating.DRIFTED for match in matches):
        refusals.add(AuditRefusal.DRIFT_ADJUDICATOR)

    view = _LedgerView(readings=(), queue={})
    try:
        async with asyncio.timeout(read_timeout):
            view = await asyncio.to_thread(_ledger_view, audit_ledger, epoch.epoch_id, now)
    except (AuditLedgerUnavailable, TimeoutError):
        refusals.add(AuditRefusal.AUDIT_LEDGER_UNAVAILABLE)

    if membership is not None and membership.changed:
        refusals |= _render_refusals(renders, expected.renderer_version)

    ops = () if membership is None else _ops(membership, matches, view, renders)
    return AuditSnapshot(
        epoch_id=epoch.epoch_id,
        phase=epoch.phase.value,
        policy_digest=epoch.policy_digest,
        taken_at=now,
        expected=expected,
        refusals=frozenset(refusals),
        membership=None if membership is None else membership.as_record(),
        ops=ops,
        sweep_matches=matches,
        repair_backlog=backlog,
        lineage=reader_lineage(),
        queue=view.queue,
    )


async def _configured_drift(epoch: EpochState, expected: AuditExpectations) -> set[AuditRefusal]:
    """Where *epoch*'s policy and the frozen questions on disk differ from what the audit was configured with."""
    drift: set[AuditRefusal] = set()
    if epoch.policy_digest != expected.policy_digest:
        drift.add(AuditRefusal.DRIFT_POLICY)
    if await asyncio.to_thread(questions_digest) != expected.questions_digest:
        drift.add(AuditRefusal.DRIFT_QUESTIONS)
    return drift


def _render_refusals(renders: RenderReport | None, renderer_version: int) -> set[AuditRefusal]:
    if renders is None:
        return {AuditRefusal.RENDERINGS_ABSENT}
    if renders.refusal is RenderFault.WITNESS_MISMATCH:
        return {AuditRefusal.RENDERER_DRIFT}
    if renders.refusal is not None:
        return {AuditRefusal.RENDER_UNAVAILABLE}
    witnessed = {
        json.dumps(dict(rendering.witness), sort_keys=True)
        for renderings in renders.renderings.values()
        for rendering in renderings if rendering.witness is not None
    }
    expected = json.dumps({'related_notes': renderer_version}, sort_keys=True)
    return {AuditRefusal.RENDERER_DRIFT} if witnessed - {expected} else set()


def _ops(
    membership: Membership,
    matches: Sequence[SweepMatch],
    view: _LedgerView,
    renders: RenderReport | None,
) -> tuple[OpAudit, ...]:
    by_link = {match.link: match for match in matches}
    by_item = {(reading.key.item_id, reading.key.reader): reading for reading in view.readings}
    disputed = renders.disputed if renders is not None else frozenset()
    items_of: dict[TrialKey, dict[Question, str]] = {}
    for item in membership.items():
        items_of.setdefault(item.key, {})[item.question] = item.item_id
    ops: list[OpAudit] = []
    for role, trials in ((MemberRole.CHANGED, membership.changed), (MemberRole.CONTROL, membership.controls)):
        for trial in trials:
            record = trial.evidence.record
            items = items_of.get(_key(trial), {})
            renderings = _op_renderings(trial, renders) if role is MemberRole.CHANGED else None
            worst = worst_rendering(renderings) if renderings else None
            answers = {
                reader: {
                    question: _answer(by_item.get((item, reader)), question, worst)
                    for question, item in items.items()
                }
                for reader in ReaderId
            }
            link = baseline_link(trial)
            sweep = None if link is None else by_link.get(link)
            facts = None if renderings is None else _rendering_facts(trial, renderings, worst, answers)
            flags = _flags(items, answers, sweep, facts, overdue_items=view.overdue_items)
            if role is MemberRole.CHANGED and _earlier_key(trial) in disputed:
                flags.add(OpFlag.HIDDEN_DISPUTE)
            ops.append(OpAudit(
                key=_key(trial),
                role=role,
                project_id=record.project_id,
                child_id=record.stored_id,
                parent_id=record.parent_id,
                action=_action(trial),
                items=items,
                readings=answers,
                sweep=sweep,
                rendering=facts,
                flags=frozenset(flags),
            ))
    return tuple(ops)


#: A rendered answer that leaves a necessary detail unverified.
_DETAIL_WORDS: Final = frozenset({'YES', 'UNCLEAR'})


def _flags(
    items: Mapping[Question, str],
    answers: Mapping[ReaderId, Mapping[Question, Mapping[str, Any] | None]],
    sweep: SweepMatch | None,
    facts: Mapping[str, Any] | None,
    *,
    overdue_items: frozenset[str],
) -> set[OpFlag]:
    """The op facts readable from its answers, sweep match and rendering facts."""
    flags: set[OpFlag] = set()
    if sweep is not None and sweep.corrects:
        flags.add(OpFlag.CORRECTS)
    for by_question in answers.values():
        for question, answer in by_question.items():
            if answer is None or answer.get('stale'):
                flags.add(OpFlag.UNRESOLVED)
                continue
            reading = answer.get('reading') or {}
            if question is Question.HARM:
                if reading.get('conflict') == 'YES':
                    flags.add(OpFlag.CONFLICT)
                if reading.get('unclear'):
                    flags.add(OpFlag.UNRESOLVED)
            elif question is Question.RENDERED and reading.get('missing_detail') in _DETAIL_WORDS:
                flags.add(OpFlag.MISSING_DETAIL)
    if facts is not None and any(
        SpanState.MISSING.value in states for read in facts['reads'] for states in read['spans'].values()
    ):
        flags.add(OpFlag.MISSING_SPAN)
    if any(item in overdue_items for item in items.values()):
        flags.add(OpFlag.OVERDUE)
    return flags


def _answer(
    reading: StoredReading | None, question: Question, worst: Rendering | None,
) -> Mapping[str, Any] | None:
    if reading is None:
        return None
    stale = question is Question.RENDERED and (worst is None or reading.rendering_digest != worst.digest)
    return {
        **reading.record,
        'rendering_digest': reading.rendering_digest,
        'at': reading.at.isoformat(),
        'stale': stale,
    }


def _op_renderings(trial: EvaluatedTrial, renders: RenderReport | None) -> tuple[Rendering, ...] | None:
    """The reads of *trial*'s earlier record alone or with *trial*'s own source; ``None`` when unrendered."""
    if renders is None or renders.refusal is not None or trial.pair is None:
        return None
    every = renders.of(*_earlier_key(trial))
    if not every:
        return None
    source = trial.evidence.record.stored_id
    return tuple(r for r in every if r.source_id in (None, source))


def loss_spans(trial: EvaluatedTrial, harm: Mapping[str, Any] | None) -> tuple[str, ...]:
    """The child passages a reader's HARM answer quoted as lost, recovered from the frozen pair."""
    if harm is None or trial.pair is None:
        return ()
    reading = harm.get('reading') or {}
    child = normalized(trial.pair.child_text)
    return tuple(
        child[span['start']:span['start'] + span['length']]
        for span in reading.get('loss_spans') or ()
        if span.get('field') == QuoteField.CHILD.value
    )


def _rendering_facts(
    trial: EvaluatedTrial,
    renderings: Sequence[Rendering],
    worst: Rendering | None,
    answers: Mapping[ReaderId, Mapping[Question, Mapping[str, Any] | None]],
) -> dict[str, Any]:
    spans = {reader: loss_spans(trial, answers[reader].get(Question.HARM)) for reader in ReaderId}
    return {
        'worst': None if worst is None else worst.as_record(),
        'reads': [
            {
                **rendering.as_record(),
                'spans': {
                    reader.value: [state.value for state in span_visibility(rendering, spans[reader])]
                    for reader in ReaderId
                },
            }
            for rendering in renderings
        ],
    }


# ---------------------------------------------------------------------------
# One bounded run.
# ---------------------------------------------------------------------------

#: The phases whose separations are audited (PRD §4: "in shadow and canary", and on). A BASELINE epoch's
#: are not, and a quiet one may have none: its run proves the readers on a synthetic pair instead
#: (``maintenance/triage_reader_proof.py``).
AUDITED_PHASES: Final = frozenset({Phase.SHADOW, Phase.CANARY, Phase.FULL})
#: A refusal that makes any reader call pointless or unsafe. An incomplete membership is not one:
#: in a live epoch some verdict is nearly always pending, and the members already known can be asked.
_CALL_BLOCKING: Final = frozenset(AuditRefusal) - {AuditRefusal.MEMBERSHIP_INCOMPLETE}
_QUESTION_ORDER: Final[Mapping[Question, int]] = {
    Question.MEMBERSHIP: 0, Question.HARM: 1, Question.RENDERED: 2,
}
_COUNT_KEYS: Final = (
    'calls', 'readings', 'faults', 'plan_capped', 'enrolled', 'shed', 'withdrawn', 'skipped', 'unrouted', 'proven',
)


@dataclass(frozen=True)
class AuditDeps:
    """Everything one audit run reads, asks and writes through."""

    store: TriageStore
    link_heal_path: Path
    audit_ledger: AuditLedger
    #: The configured reader routes; an unconfigured reader has none.
    routes: Mapping[ReaderId, ReaderRoute]
    #: The transport each routed reader is asked on.
    calls: Mapping[ReaderId, ReaderCall]
    siblings: SiblingSource
    renderer: RendererCommand
    config: TriageAuditConfig
    expected: AuditExpectations
    clock: Callable[[], datetime]
    text_cap: int = DEFAULT_AMENDMENT_TEXT_CHARS
    read_timeout: float = READ_TIMEOUT_SECONDS


@dataclass(frozen=True)
class RunReport:
    """One run's outcome, its counts and the snapshot it left; text-free.

    ``epoch_id`` names the epoch the run audited, or whose readers it proved
    in BASELINE; it is ``None`` when the run reached no live epoch (DISABLED,
    IDLE, an unreadable rollout store, or a cut before the epoch was read). A
    BASELINE run takes no snapshot. Nor does a run its wall bound cut
    (DEADLINE): it still names its epoch, but its ``snapshot`` is ``None`` and
    so its record's ``decisive`` is ``None``. A DEADLINE run that stopped
    before a call it could not finish in time took its closing snapshot, as a
    finished run does.
    """

    run_id: str
    outcome: RunOutcome
    counts: Mapping[str, int]
    refusals: frozenset[AuditRefusal] = frozenset()
    epoch_id: str | None = None
    snapshot: AuditSnapshot | None = None

    def as_record(self) -> dict[str, Any]:
        return {
            'run_id': self.run_id,
            'outcome': self.outcome.value,
            'counts': dict(self.counts),
            'refusals': sorted(refusal.value for refusal in self.refusals),
            'epoch_id': self.epoch_id,
            'decisive': None if self.snapshot is None else self.snapshot.decisive,
        }


@dataclass
class _Progress:
    """What a run has learnt so far, held outside its wall bound so a run the bound cuts still reports it."""

    counts: Counter[str] = field(default_factory=lambda: Counter(dict.fromkeys(_COUNT_KEYS, 0)))
    #: The epoch under audit, once the run has read it and found it live.
    epoch_id: str | None = None

    def report(self, run_id: str, outcome: RunOutcome, **fields: Any) -> RunReport:
        return RunReport(run_id=run_id, outcome=outcome, counts=dict(self.counts), epoch_id=self.epoch_id, **fields)


@dataclass(frozen=True)
class _Work:
    item: AuditItem
    reader: ReaderId
    #: The worst rendering a RENDERED question is asked on; ``None`` for a pair question.
    rendering: Rendering | None


async def run_audit(deps: AuditDeps, *, now: datetime, deadline: datetime) -> RunReport:
    """One bounded audit run started at *now*.

    The whole run (the survey, the reader calls and the closing snapshot) is
    bounded by ``deadline - now`` of wall time: a run cut there ends DEADLINE
    with its counts so far. No reader call is charged or started unless its
    ``call_timeout_seconds`` ends by *deadline* on *deps.clock*, so a call the
    bound would only cut is never made.

    Always leaves a finished heartbeat: the run's outcome, or FAILED when it
    raised. Raises :class:`AuditLedgerUnavailable` when the audit ledger
    cannot record the run at all.
    """
    ledger = deps.audit_ledger
    run_id = f'audit-{uuid.uuid4().hex}'
    await asyncio.to_thread(ledger.begin_run, run_id, at=now)
    progress = _Progress()
    try:
        report = await _bounded_run(deps, run_id, progress, now=now, deadline=deadline)
    except BaseException:
        try:
            ledger.finish_run(run_id, RunOutcome.FAILED, dict(progress.counts), at=deps.clock())
        except Exception:  # the original failure is the one to raise
            logger.exception('triage audit run %s: could not record its failure', run_id)
        raise
    await asyncio.to_thread(ledger.finish_run, run_id, report.outcome, report.counts, at=deps.clock())
    logger.info('triage audit run %s: %s %s', run_id, report.outcome.value, dict(report.counts))
    return report


async def _bounded_run(
    deps: AuditDeps, run_id: str, progress: _Progress, *, now: datetime, deadline: datetime,
) -> RunReport:
    """:func:`_run`, cut after ``deadline - now`` of wall time; a cut run is DEADLINE with its progress so far.

    Only this bound's own expiry is DEADLINE: any other TimeoutError raises.
    """
    bound = asyncio.timeout((deadline - now).total_seconds())
    try:
        async with bound:
            return await _run(deps, run_id, progress, now=now, deadline=deadline)
    except TimeoutError:
        if not bound.expired():
            raise
        return progress.report(run_id, RunOutcome.DEADLINE)


async def _run(
    deps: AuditDeps, run_id: str, progress: _Progress, *, now: datetime, deadline: datetime,
) -> RunReport:
    counts = progress.counts

    def report(outcome: RunOutcome, **fields: Any) -> RunReport:
        return progress.report(run_id, outcome, **fields)

    if not deps.config.enabled:
        return report(RunOutcome.DISABLED)
    try:
        async with asyncio.timeout(deps.read_timeout):
            epoch = await deps.store.current_epoch()
    except (TriageStoreUnavailable, TimeoutError):
        return report(RunOutcome.REFUSED, refusals=frozenset({AuditRefusal.STORE_UNAVAILABLE}))
    calls = ReaderCalls(deps.audit_ledger, deps.routes, deps.calls, deps.clock, deadline, counts)
    if epoch is not None and epoch.phase is Phase.BASELINE:
        progress.epoch_id = epoch.epoch_id
        outcome, refusals = await _prove_baseline_readers(deps, epoch, calls)
        return report(outcome, refusals=refusals)
    if epoch is None or epoch.phase not in AUDITED_PHASES:
        return report(RunOutcome.IDLE)
    progress.epoch_id = epoch.epoch_id

    surveyed = await survey_epoch(deps, epoch, now=now)
    membership, renders, snapshot = surveyed.membership, surveyed.renders, surveyed.snapshot
    if membership is None or snapshot.refusals & _CALL_BLOCKING:
        return report(RunOutcome.REFUSED, refusals=snapshot.refusals, snapshot=snapshot)

    askable = [item for item in membership.items() if item.trial.pair is not None]
    keys = [AuditKey(item.item_id, reader, item.question) for item in askable for reader in ReaderId]
    counts['withdrawn'] += await asyncio.to_thread(
        deps.audit_ledger.withdraw, epoch.epoch_id, keep=keys, at=now,
    )
    enrolled = await asyncio.to_thread(deps.audit_ledger.enroll, epoch.epoch_id, keys, at=now)
    counts['enrolled'] += enrolled.enrolled
    counts['shed'] += enrolled.shed
    if not deps.routes:
        return report(RunOutcome.REFUSED, refusals=snapshot.refusals, snapshot=snapshot)

    readings = await asyncio.to_thread(deps.audit_ledger.readings, epoch.epoch_id)
    work = _work(askable, readings, renders, held=enrolled.askable)
    outcome = await _drain(deps, epoch, work, calls) if work else RunOutcome.IDLE
    # Taken again for the drain's readings; membership and renderings stay the survey's (see survey_epoch).
    after = await audit_snapshot(
        deps.link_heal_path, deps.audit_ledger, epoch=epoch, membership=membership,
        expected=deps.expected, now=deps.clock(), renders=renders, read_timeout=deps.read_timeout,
    )
    return report(outcome, refusals=after.refusals, snapshot=after)


async def _prove_baseline_readers(
    deps: AuditDeps, epoch: EpochState, calls: ReaderCalls,
) -> tuple[RunOutcome, frozenset[AuditRefusal]]:
    """What a BASELINE *epoch*'s run does; it is REFUSED before any call on drift, no route or no rendering."""
    if drift := await _configured_drift(epoch, deps.expected):
        return RunOutcome.REFUSED, frozenset(drift)
    if not deps.routes:
        return RunOutcome.REFUSED, frozenset()
    try:
        rendering = await synthetic_rendering(deps.renderer, text_cap=deps.text_cap)
    except RenderRefused as refused:
        renders = RenderReport(refusal=refused.reason)
        return RunOutcome.REFUSED, frozenset(_render_refusals(renders, deps.expected.renderer_version))
    return await prove_readers(calls, epoch.epoch_id, rendering), frozenset()


@dataclass(frozen=True)
class Survey:
    """One read of an epoch's audit before any call: its membership, their renderings and the snapshot they make.

    ``membership`` is ``None`` when the rollout store could not be read, and
    ``renders`` is ``None`` with it.
    """

    membership: Membership | None
    renders: RenderReport | None
    snapshot: AuditSnapshot


async def survey_epoch(deps: AuditDeps, epoch: EpochState, *, now: datetime) -> Survey:
    """*epoch*'s membership, read ONCE, its renderings and the snapshot they make, as of *now*.

    The one place an audit reads membership: a run asks about exactly the
    members this read, and its closing snapshot reports those. Never raises
    for an unreadable store: a membership read that fails or outlives
    ``deps.read_timeout`` gives a snapshot refused STORE_UNAVAILABLE.
    """
    membership: Membership | None = None
    renders: RenderReport | None = None
    try:
        async with asyncio.timeout(deps.read_timeout):
            membership = await collect_membership(deps.store, epoch, sampler=deps.expected.sampler)
    except (TriageStoreUnavailable, TimeoutError):
        membership = None
    if membership is not None:
        renders = await render_separations(
            membership, siblings=deps.siblings, renderer=deps.renderer, text_cap=deps.text_cap,
        )
    snapshot = await audit_snapshot(
        deps.link_heal_path, deps.audit_ledger, epoch=epoch, membership=membership,
        expected=deps.expected, now=now, renders=renders, read_timeout=deps.read_timeout,
    )
    return Survey(membership=membership, renders=renders, snapshot=snapshot)


def _work(
    items: Sequence[AuditItem],
    readings: Sequence[StoredReading],
    renders: RenderReport | None,
    *,
    held: frozenset[AuditKey],
) -> list[_Work]:
    """What is due: each unanswered held (item, reader), and each RENDERED answer whose worst rendering changed.

    MEMBERSHIP, then HARM, then RENDERED; item-id order within each.
    """
    answered = {(reading.key.item_id, reading.key.reader): reading.rendering_digest for reading in readings}
    work: list[_Work] = []
    for item in sorted(items, key=lambda item: (_QUESTION_ORDER[item.question], item.item_id)):
        rendering: Rendering | None = None
        if item.question is Question.RENDERED:
            renderings = _op_renderings(item.trial, renders)
            rendering = worst_rendering(renderings) if renderings else None
            if rendering is None:
                continue
        for reader in ReaderId:
            if AuditKey(item.item_id, reader, item.question) not in held:
                continue
            key = (item.item_id, reader)
            if key in answered and (rendering is None or answered[key] == rendering.digest):
                continue
            work.append(_Work(item, reader, rendering))
    return work


async def _drain(
    deps: AuditDeps, epoch: EpochState, work: Sequence[_Work], calls: ReaderCalls,
) -> RunOutcome:
    """Ask *work* one request at a time, recording each reading, until it is done or *calls* ends the run."""
    for entry in work:
        try:
            outcome = await calls.ask(entry.reader, entry.item.question, _reader_item(entry))
        except CallsEnded as ended:
            return ended.outcome
        if outcome is None:
            continue
        await asyncio.to_thread(
            deps.audit_ledger.record_reading,
            epoch.epoch_id,
            AuditKey(entry.item.item_id, entry.reader, entry.item.question),
            rendering_digest=None if entry.rendering is None else entry.rendering.digest,
            outcome=outcome,
            at=deps.clock(),
        )
        calls.counts['readings' if outcome.fault is None else 'faults'] += 1
    return RunOutcome.COMPLETED


def _reader_item(entry: _Work) -> ReaderItem:
    pair = entry.item.trial.pair
    assert pair is not None
    if entry.rendering is not None:
        return ReaderItem(
            item_id=entry.item.item_id,
            child_text=pair.child_text,
            rendered_text=entry.rendering.text,
            preview_ids=entry.rendering.preview_ids,
        )
    return ReaderItem(item_id=entry.item.item_id, child_text=pair.child_text, parent_text=pair.parent_text)
