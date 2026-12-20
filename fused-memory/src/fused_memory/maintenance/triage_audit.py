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
* *controls* are retained links chosen deterministically (:class:`ControlSampler`):
  each changed op, in settle order, takes the unchosen retained link settled at
  or before it with the lowest ``sha256(seed ‖ epoch ‖ write_key ‖ lifetime)``.
  The choice is a pure function of the store, so it is never persisted.

Nothing is dropped silently: a pending verdict, a member whose pair text is
gone, a link whose parent is not the one its pair froze and a control
shortfall each keep the membership incomplete, and so the snapshot refused.

Each member is asked about through opaque per-question item ids
(:meth:`Membership.items`), so a changed op and a control look alike.

:func:`audit_snapshot` hands ζ the whole picture, text-free: both readers'
answers separately, the earliest exact sweep examination of every baseline
link, the repair backlog, the rendering facts of every changed op and the
reader lineage (Opus shares the sweep's family and brief, so there are never
three independent raters). Any drift or unreadable store is a typed
:class:`AuditRefusal`, and a refused snapshot is never decisive.
"""

from __future__ import annotations

import asyncio
import hashlib
import heapq
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Protocol

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    AuditLedgerUnavailable,
    StoredReading,
)
from fused_memory.maintenance.triage_audit_render import (
    EarlierRecord,
    RendererCommand,
    RenderFault,
    Rendering,
    RenderRefused,
    Separation,
    counterfactual_renderings,
    span_visibility,
    worst_rendering,
)
from fused_memory.maintenance.triage_readers import (
    ModelFamily,
    Question,
    QuoteField,
    ReaderId,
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
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    TrialKey,
    WorkState,
)
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import MAX_PAGE, TriageStore, TriageStoreUnavailable

__all__ = [
    'CONTROL_SAMPLER_VERSION',
    'SWEEP_FAMILY',
    'AuditExpectations',
    'AuditItem',
    'AuditRefusal',
    'AuditSnapshot',
    'ControlSampler',
    'MemberRole',
    'Membership',
    'OpAudit',
    'ReaderLineage',
    'RenderReport',
    'SiblingSource',
    'audit_snapshot',
    'collect_membership',
    'render_separations',
    'select_controls',
]

#: Bump when the control rule or the rank's inputs change; reported in every snapshot.
CONTROL_SAMPLER_VERSION: Final = 1
#: Hex characters of an item id.
ITEM_ID_CHARS: Final = 24
#: The sweep adjudicator is the Claude CLI, so it is of this family by construction.
SWEEP_FAMILY: Final = ModelFamily.ANTHROPIC
#: Wall bound on each of the snapshot's store and ledger reads.
READ_TIMEOUT_SECONDS: Final = 60.0

_SEPARATIONS: Final = frozenset({ObservedAction.STANDALONE, ObservedAction.STANDALONE_WITH_PREVIEW})
#: The questions every member is asked on its original pair.
_PAIR_QUESTIONS: Final[tuple[Question, ...]] = (Question.MEMBERSHIP, Question.HARM)


class MemberRole(StrEnum):
    CHANGED = 'changed'
    CONTROL = 'control'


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
    if (
        record.linked_parent_id is None or record.stored_id is None
        or record.parent_sha256 is None or record.child_sha256 is None
        or record.linked_parent_id != record.parent_id
    ):
        return None
    return BaselineLink(
        project_id=record.project_id,
        child_id=record.stored_id,
        parent_id=record.linked_parent_id,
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

    @property
    def members_without_pair(self) -> int:
        return sum(1 for trial in (*self.changed, *self.controls) if trial.pair is None)

    @property
    def complete(self) -> bool:
        return not (
            self.unevaluated or self.members_without_pair or self.unhashed_links or self.controls_short
        )

    def role(self, trial: EvaluatedTrial) -> MemberRole:
        return MemberRole.CHANGED if _action(trial) in _SEPARATIONS else MemberRole.CONTROL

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
            'unevaluated': self.unevaluated,
            'verdict_lost': self.verdict_lost,
            'evidence_lost': self.evidence_lost,
            'members_without_pair': self.members_without_pair,
            'unhashed_links': self.unhashed_links,
            'controls_short': self.controls_short,
            'complete': self.complete,
        }


def select_controls(
    changed: Sequence[EvaluatedTrial], retained: Sequence[EvaluatedTrial], *,
    epoch_id: str, sampler: ControlSampler,
) -> tuple[tuple[EvaluatedTrial, ...], int]:
    """The controls of *changed*, in its settle order, and how many it ran short.

    Each changed op takes the unchosen retained link settled at or before it
    with the lowest :meth:`ControlSampler.rank`.
    """
    pool = sorted(retained, key=lambda trial: _settle_order(trial.cursor))
    heap: list[tuple[str, int]] = []
    next_index = 0
    controls: list[EvaluatedTrial] = []
    short = 0
    for trial in sorted(changed, key=lambda trial: _settle_order(trial.cursor)):
        settled = trial.cursor.settled_at
        while next_index < len(pool) and pool[next_index].cursor.settled_at <= settled:
            heapq.heappush(heap, (sampler.rank(epoch_id, _key(pool[next_index])), next_index))
            next_index += 1
        if heap:
            controls.append(pool[heapq.heappop(heap)[1]])
        else:
            short += 1
    return tuple(controls), short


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
    linked: list[EvaluatedTrial] = []
    changed: list[EvaluatedTrial] = []
    retained: list[EvaluatedTrial] = []
    for trial in trials:
        link = baseline_link(trial)
        if link is None:
            continue
        links[link] = None
        linked.append(trial)
        action = _action(trial)
        if action in _SEPARATIONS:
            changed.append(trial)
        elif action is ObservedAction.KEEP:
            retained.append(trial)
    controls, short = select_controls(changed, retained, epoch_id=epoch.epoch_id, sampler=sampler)
    return Membership(
        epoch=epoch,
        sampler=sampler,
        changed=tuple(changed),
        retained=tuple(retained),
        controls=controls,
        baseline_links=tuple(links),
        projects=frozenset(trial.evidence.record.project_id for trial in trials),
        unevaluated=sum(1 for trial in linked if _awaiting_verdict(trial)),
        verdict_lost=sum(
            1 for trial in linked if trial.evidence.verdict is None and not _awaiting_verdict(trial)
        ),
        evidence_lost=sum(1 for trial in linked if trial.pair is None),
        unhashed_links=sum(1 for trial in trials if _unhashed(trial)),
        controls_short=short,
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
    return RenderReport(renderings=renderings)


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


def _ledger_view(audit_ledger: AuditLedger, epoch_id: str, now: datetime) -> _LedgerView:
    due = audit_ledger.due(epoch_id, at=now)
    return _LedgerView(
        readings=audit_ledger.readings(epoch_id),
        queue={
            'due': len(due),
            'overdue': sum(1 for item in due if item.overdue),
            'gaps': {kind.value: count for kind, count in audit_ledger.gaps(epoch_id).items()},
            'faults': {fault.value: count for fault, count in audit_ledger.fault_counts(epoch_id).items()},
        },
    )


async def audit_snapshot(
    store: TriageStore,
    ledger_path: Path,
    audit_ledger: AuditLedger,
    *,
    epoch: EpochState,
    expected: AuditExpectations,
    now: datetime,
    renders: RenderReport | None,
    read_timeout: float = READ_TIMEOUT_SECONDS,
) -> AuditSnapshot:
    """*epoch*'s audit as ζ reads it. Never raises for an unreadable store: it refuses instead.

    *renders* is the :func:`render_separations` report of the same epoch;
    ``None`` refuses a snapshot that has changed ops (RENDERINGS_ABSENT).
    """
    refusals: set[AuditRefusal] = set()
    if epoch.policy_digest != expected.policy_digest:
        refusals.add(AuditRefusal.DRIFT_POLICY)
    if await asyncio.to_thread(questions_digest) != expected.questions_digest:
        refusals.add(AuditRefusal.DRIFT_QUESTIONS)

    membership: Membership | None = None
    try:
        async with asyncio.timeout(read_timeout):
            membership = await collect_membership(store, epoch, sampler=expected.sampler)
    except (TriageStoreUnavailable, TimeoutError):
        refusals.add(AuditRefusal.STORE_UNAVAILABLE)
    if membership is not None and not membership.complete:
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

    ops = () if membership is None else _ops(membership, matches, view.readings, renders)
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
    readings: Sequence[StoredReading],
    renders: RenderReport | None,
) -> tuple[OpAudit, ...]:
    by_link = {match.link: match for match in matches}
    by_item = {(reading.key.item_id, reading.key.reader): reading for reading in readings}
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
            ops.append(OpAudit(
                key=_key(trial),
                role=role,
                project_id=record.project_id,
                child_id=record.stored_id,
                parent_id=record.parent_id,
                action=_action(trial),
                items=items,
                readings=answers,
                sweep=None if link is None else by_link.get(link),
                rendering=(
                    None if renderings is None
                    else _rendering_facts(trial, renderings, worst, answers)
                ),
            ))
    return tuple(ops)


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
