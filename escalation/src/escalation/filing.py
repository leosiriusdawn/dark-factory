"""The one escalation filing entry point: subject -> draft -> policy -> outcome -> filer.

A filer builds an :class:`EscalationDraft` about a :data:`Subject`, picks a
:class:`FilingPolicy`, and hands both to :class:`EscalationFiler`, which runs
one ordered pipeline (PRD ``plans/review-all-s1-one-escalation-filing-entry-point-prd.md``,
C2): the draft is validated at construction (1), severity and level are
decided (2) and the eval-lane containment decision is taken (3) on the
calling thread; ``file()`` awaits the task lookups (4); then, in one worker
thread under the subject lock, it writes a contained record (5), a note to
file (6) or a terminal-task auto-resolve (7), applies the policy's dedup (8)
and mints, constructs and submits the one ``Escalation`` (9).  Every path
returns a typed :data:`FilingOutcome` whose ``tool_response()`` is the MCP
tools' dict.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, TypeVar

from shared.eval_lane import eval_lane_provenance

from escalation.canonical import canonical_root_cause
from escalation.categories import EscalationCategory, require_registered_category
from escalation.dedupe import DedupeConfig, attach_to_parent, folded_response, resolve_dedupe_parent
from escalation.models import (
    BORN_AT_L2_SEVERITIES,
    EVAL_LANE_CONTAINMENT_RESOLVER,
    NOTE_TO_FILE_CLASS,
    PRE_SUBMIT_CHECK_RESOLVER,
    PREFIX_SENTINELS,
    PROMOTED_LEVEL,
    CallerChannel,
    DeliveredCheckOwner,
    Escalation,
    EvidenceEntry,
    EwaRateTripFacts,
    FilingSite,
    IndexHealthState,
    ParkStopTripFacts,
    RetryCapTripFacts,
    ReviewDueState,
    Sentinel,
    Severity,
    TaskMetaGcFailureFacts,
    TrainState,
    VerifyFailure,
    check_evidence,
    is_harness_sentinel_role,
    is_sentinel_subject,
    parse_caller_channel,
    parse_filing_site,
    parse_original_severity,
    parse_severity,
)
from escalation.note_to_file import NOTE_TO_FILE_RESOLUTION, NOTE_TO_FILE_RESOLVER
from escalation.queue import (
    REFRESH_FIELDS,
    EscalationQueue,
    RefreshField,
    UnconfirmedPersist,
    closed_at_filing_response,
    observe_persisted,
    queued_response,
    root_cause_lock,
    subject_lock,
    unpersisted_response,
)
from escalation.task_status import TERMINAL_TASK_STATUSES, AsyncTaskStatusLookup

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Subjects
# ---------------------------------------------------------------------------

_VALUE_TO_SENTINEL: Mapping[str, Sentinel] = MappingProxyType({m.value: m for m in Sentinel})
#: Longest first, so the first prefix that matches is the longest one.
_PREFIXES_LONGEST_FIRST: tuple[Sentinel, ...] = tuple(
    sorted(PREFIX_SENTINELS, key=lambda m: (-len(m.value), m.value)),
)


def _registered_prefix(task_id: str) -> Sentinel | None:
    """The longest prefix member *task_id* extends (strictly), else None."""
    for member in _PREFIXES_LONGEST_FIRST:
        if task_id.startswith(member.value) and len(task_id) > len(member.value):
            return member
    return None


@dataclass(frozen=True)
class TaskSubject:
    """A record about one store task.  A system escalation id is refused, naming the member to use."""

    task_id: str

    def __post_init__(self) -> None:
        task_id = self.task_id
        if not isinstance(task_id, str) or not task_id:
            raise ValueError(f'TaskSubject needs a non-empty task id; got {task_id!r}')
        exact = _VALUE_TO_SENTINEL.get(task_id)
        if exact is not None:
            raise ValueError(
                f'{task_id!r} is the system escalation id Sentinel.{exact.name}; '
                f'file it as SentinelSubject(Sentinel.{exact.name}), not a TaskSubject'
            )
        prefix = _registered_prefix(task_id)
        if prefix is not None:
            rest = task_id[len(prefix.value):]
            raise ValueError(
                f'{task_id!r} carries the system prefix Sentinel.{prefix.name} '
                f'({prefix.value!r}); file it as SentinelSubject(Sentinel.{prefix.name}, {rest!r})'
            )
        if is_sentinel_subject(task_id):
            raise ValueError(
                f'{task_id!r} is dunder-shaped, so it names no store task, and no Sentinel '
                'member has that value; add it to escalation/models.py::Sentinel and file '
                'it as a SentinelSubject'
            )


@dataclass(frozen=True)
class SentinelSubject:
    """A record about no store task: a registered Sentinel, plus a qualifier for a prefix member."""

    sentinel: Sentinel
    qualifier: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.sentinel, Sentinel):
            raise TypeError(f'SentinelSubject needs a Sentinel member; got {self.sentinel!r}')
        if self.qualifier is None:
            return
        name = self.sentinel.name
        if self.sentinel not in PREFIX_SENTINELS:
            raise ValueError(
                f'Sentinel.{name} is not a prefix member (models.PREFIX_SENTINELS), so it '
                f'takes no qualifier; got {self.qualifier!r}'
            )
        if not self.qualifier:
            raise ValueError(f'Sentinel.{name} with an empty qualifier is just SentinelSubject(Sentinel.{name})')
        rendered = self.task_id
        parsed = _VALUE_TO_SENTINEL.get(rendered) or _registered_prefix(rendered)
        if parsed is not None and parsed is not self.sentinel:
            raise ValueError(
                f'{rendered!r} parses as Sentinel.{parsed.name}, not Sentinel.{name}; '
                f'file it under Sentinel.{parsed.name}'
            )

    @property
    def task_id(self) -> str:
        """The persisted ``task_id``: the member's value, then the qualifier."""
        return f'{self.sentinel.value}{self.qualifier or ""}'


Subject = TaskSubject | SentinelSubject


def subject_for(task_id: str) -> Subject:
    """Parse a string id at a boundary: an exact Sentinel value, else the longest prefix, else a store task."""
    exact = _VALUE_TO_SENTINEL.get(task_id)
    if exact is not None:
        return SentinelSubject(exact)
    prefix = _registered_prefix(task_id)
    if prefix is not None:
        return SentinelSubject(prefix, task_id[len(prefix.value):])
    return TaskSubject(task_id)


# ---------------------------------------------------------------------------
# The draft
# ---------------------------------------------------------------------------

_FACT_FIELDS: tuple[str, ...] = (
    'train_state', 'index_health', 'delivered_check_owner', 'verify_failure', 'review_due',
    'ewa_rate_trip', 'park_stop_trip', 'retry_cap_trip', 'task_meta_gc_failure',
)


def _frozen(value: object) -> object:
    """*value* detached from the caller and read-only at every depth: lists as tuples, mappings as views."""
    if isinstance(value, Mapping):
        return _read_only(value)
    if isinstance(value, list | tuple):
        return tuple(_frozen(item) for item in value)
    return copy.deepcopy(value)


def _read_only(mapping: Mapping[str, object]) -> MappingProxyType[str, object]:
    return MappingProxyType({key: _frozen(item) for key, item in mapping.items()})


def _thawed(value: object) -> object:
    """The mutable inverse of :func:`_frozen`, for the record: views as dicts, tuples as lists."""
    if isinstance(value, Mapping):
        return _thawed_mapping(value)
    if isinstance(value, tuple):
        return [_thawed(item) for item in value]
    return copy.deepcopy(value)


def _thawed_mapping(mapping: Mapping[str, object]) -> dict[str, object]:
    return {key: _thawed(item) for key, item in mapping.items()}


@dataclass(frozen=True)
class ReservedId:
    """An id minted ahead of its filing by :meth:`EscalationFiler.reserve_id`, under *key*, in *queue_dir*."""

    id: str
    key: str
    queue_dir: Path


@dataclass(frozen=True, kw_only=True)
class EscalationDraft:
    """What a filer says about one escalation; the filer computes id, level, claimant and status.

    Validated at construction: a registered category (stored as its member),
    a known severity, and a known filing_site and original_severity when
    given (each stored as its member), a non-empty summary and well-formed
    evidence.  A failure_signature is stored stripped, and a blank one as
    None.  Frozen deeply: the draft holds its own copy, with
    every list or tuple stored as a tuple and every mapping as a read-only
    view at every depth, so neither the caller's references nor the draft
    itself can change what a filing writes.  The record is rebuilt mutable
    (lists and dicts) at write time.

    ``reserved_id`` is for a record whose content names its own id: the
    filer writes that id instead of minting one.

    ``filed_via`` / ``resolved_via`` (S2 PRD ε, C6) are parsed to CallerChannel
    members.  The MCP tools pass the parsed channel of their request; an
    in-process filer keeps the ``IN_PROCESS`` default.  ``resolved_via`` is set
    only by ``promote_to_l2``, whose mint is itself an authority-bearing act.
    """

    subject: Subject
    agent_role: str
    severity: str
    category: EscalationCategory
    summary: str
    detail: str = ''
    suggested_action: str = ''
    worktree: str | None = None
    workflow_state: str | None = None
    filing_claimant_run_id: str | None = None
    dedupe_fingerprint: str | None = None
    root_cause: str = ''
    options: tuple[str, ...] = ()
    members: tuple[str, ...] = ()
    evidence: tuple[EvidenceEntry, ...] = ()
    project_id: str | None = None
    train_state: TrainState | None = None
    index_health: IndexHealthState | None = None
    delivered_check_owner: DeliveredCheckOwner | None = None
    verify_failure: VerifyFailure | None = None
    citation_sha: str | None = None
    review_due: ReviewDueState | None = None
    review_due_withheld: str | None = None
    target_task_id: str | None = None
    pin_declared_by: tuple[str, ...] = ()
    pin_declared_reason: str = ''
    cancel_children: tuple[Mapping[str, object], ...] | None = None
    ewa_rate_trip: EwaRateTripFacts | None = None
    park_stop_trip: ParkStopTripFacts | None = None
    retry_cap_trip: RetryCapTripFacts | None = None
    task_meta_gc_failure: TaskMetaGcFailureFacts | None = None
    note_to_file: bool = False
    id_namespace: str | None = None
    reserved_id: ReservedId | None = None
    filing_site: FilingSite | None = None
    failure_signature: str | None = None
    original_severity: str | None = None
    hypothesis: str | None = None
    filed_via: CallerChannel = CallerChannel.IN_PROCESS
    resolved_via: CallerChannel | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.subject, TaskSubject | SentinelSubject):
            raise TypeError(f'EscalationDraft.subject must be a Subject; got {self.subject!r}')
        task_id = self.subject.task_id
        require_registered_category(self.category)
        object.__setattr__(self, 'category', EscalationCategory(self.category))
        object.__setattr__(self, 'severity', parse_severity(self.severity, record_id=task_id))
        if self.filing_site is not None:
            object.__setattr__(self, 'filing_site', parse_filing_site(self.filing_site, record_id=task_id))
        if self.original_severity is not None:
            object.__setattr__(
                self, 'original_severity', parse_original_severity(self.original_severity, record_id=task_id),
            )
        if self.failure_signature is not None:
            object.__setattr__(self, 'failure_signature', self.failure_signature.strip() or None)
        object.__setattr__(
            self, 'filed_via', parse_caller_channel(self.filed_via, field_name='filed_via', record_id=task_id),
        )
        if self.resolved_via is not None:
            object.__setattr__(
                self, 'resolved_via',
                parse_caller_channel(self.resolved_via, field_name='resolved_via', record_id=task_id),
            )
        if not isinstance(self.summary, str) or not self.summary.strip():
            raise ValueError(f'EscalationDraft for {task_id!r} needs a non-empty summary')
        entries = [dict(e) if isinstance(e, Mapping) else e for e in self.evidence]
        check_evidence(entries, task_id)
        object.__setattr__(self, 'evidence', tuple(_read_only(e) for e in entries))
        for name in ('options', 'members', 'pin_declared_by'):
            object.__setattr__(self, name, tuple(getattr(self, name)))
        if self.cancel_children is not None:
            object.__setattr__(
                self, 'cancel_children', tuple(_read_only(row) for row in self.cancel_children),
            )
        for name in _FACT_FIELDS:
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, _read_only(value))


# ---------------------------------------------------------------------------
# The policy
# ---------------------------------------------------------------------------


def _check_level(owner: str, level: object, allowed: tuple[int | None, ...]) -> None:
    if isinstance(level, bool) or level not in allowed:
        raise ValueError(f'{owner}: level must be one of {allowed}; got {level!r}')


@dataclass(frozen=True)
class NoDedup:
    """Always write a record of its own."""


@dataclass(frozen=True)
class OpenAtLevel:
    """Skip the filing when a matching pending record is open.

    ``level`` None means the level the filer stamps; ``any_level`` matches a
    pending record at every level and takes no level.  ``same_fingerprint``
    matches ``draft.dedupe_fingerprint``.
    """

    level: Literal[0, 1, 2] | None = None
    category: EscalationCategory | None = None
    agent_role: str | None = None
    same_fingerprint: bool = False
    any_level: bool = False

    def __post_init__(self) -> None:
        _check_level('OpenAtLevel', self.level, (None, 0, 1, 2))
        if self.any_level and self.level is not None:
            raise ValueError(
                f'OpenAtLevel: any_level=True matches every level and takes no level; got level={self.level!r}'
            )
        if self.category is not None:
            require_registered_category(self.category)
            object.__setattr__(self, 'category', EscalationCategory(self.category))


@dataclass(frozen=True)
class Fingerprint:
    """Fold into a pending parent by the dedupe.py matcher under *config*; never at level 2."""

    config: DedupeConfig


@dataclass(frozen=True)
class RootCause:
    """One pending level-2 record per canonical ``draft.root_cause``."""


@dataclass(frozen=True)
class RefreshOpen:
    """Refresh the open record at *level* in place (the stamped level when None), else file."""

    level: Literal[0, 1, 2] | None = None
    refresh: frozenset[RefreshField] = REFRESH_FIELDS

    def __post_init__(self) -> None:
        _check_level('RefreshOpen (an alarm refreshes at level 1 or 2)', self.level, (None, 1, 2))
        unknown = sorted(set(self.refresh) - REFRESH_FIELDS)
        if unknown:
            raise ValueError(
                f'RefreshOpen: unknown refresh field(s) {unknown}; expected a subset of {sorted(REFRESH_FIELDS)}'
            )
        object.__setattr__(self, 'refresh', frozenset(self.refresh))


Dedup = NoDedup | OpenAtLevel | Fingerprint | RootCause | RefreshOpen


class TerminalTask(StrEnum):
    """What a filing about a done or cancelled store task does."""

    AUTO_RESOLVE = 'auto_resolve'
    FILE = 'file'


class EvalLaneScope(StrEnum):
    """Which filings an eval-lane provenance contains."""

    ABOVE_L0 = 'above_l0'
    ALL_LEVELS = 'all_levels'


@dataclass(frozen=True)
class FilingPolicy:
    """How a filing dedups and at which entry level it lands.

    A born-at-L2 severity surviving the role downgrade, or ``promotion``,
    stamps level 2 whatever ``level`` says.  ``promotion`` requires
    ``RootCause()`` dedup.
    """

    dedup: Dedup
    level: Literal[0, 1] = 1
    terminal_task: TerminalTask = TerminalTask.AUTO_RESOLVE
    eval_lane: EvalLaneScope = EvalLaneScope.ABOVE_L0
    promotion: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.dedup, NoDedup | OpenAtLevel | Fingerprint | RootCause | RefreshOpen):
            raise TypeError(f'FilingPolicy.dedup must be a Dedup member; got {self.dedup!r}')
        _check_level('FilingPolicy (the entry level)', self.level, (0, 1))
        if self.promotion and not isinstance(self.dedup, RootCause):
            raise ValueError(
                f'FilingPolicy: promotion=True requires dedup=RootCause(); got dedup={self.dedup!r}'
            )
        object.__setattr__(self, 'terminal_task', TerminalTask(self.terminal_task))
        object.__setattr__(self, 'eval_lane', EvalLaneScope(self.eval_lane))

    @classmethod
    def none(cls, level: Literal[0, 1] = 1) -> FilingPolicy:
        return cls(dedup=NoDedup(), level=level)

    @classmethod
    def open_l1(
        cls, *, category: EscalationCategory | None = None, agent_role: str | None = None,
        same_fingerprint: bool = False,
    ) -> FilingPolicy:
        return cls(
            dedup=OpenAtLevel(
                category=category, agent_role=agent_role, same_fingerprint=same_fingerprint,
            ),
            level=1,
        )

    @classmethod
    def folded(cls, config: DedupeConfig, *, level: Literal[0, 1] = 1) -> FilingPolicy:
        return cls(dedup=Fingerprint(config), level=level)

    @classmethod
    def born_at_l2(cls) -> FilingPolicy:
        return cls(dedup=RootCause())

    @classmethod
    def promoted_l2(cls) -> FilingPolicy:
        return cls(dedup=RootCause(), terminal_task=TerminalTask.FILE, promotion=True)

    @classmethod
    def refresh_open(
        cls, *, level: Literal[0, 1, 2] | None = None, refresh: frozenset[RefreshField] = REFRESH_FIELDS,
    ) -> FilingPolicy:
        return cls(dedup=RefreshOpen(level=level, refresh=refresh))


# ---------------------------------------------------------------------------
# Outcomes
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Filed:
    """This filing wrote a record; *status* is what the post-write re-read observed."""

    id: str
    level: int
    status: str
    resolution: str | None = None
    resolved_by: str | None = None

    def tool_response(self) -> dict[str, Any]:
        if self.status == 'pending':
            return queued_response(self.id, self.level)
        return closed_at_filing_response(self.id, self.status, self.resolution, self.resolved_by, self.level)


@dataclass(frozen=True)
class Folded:
    """This filing folded into the pending record *parent_id*."""

    parent_id: str
    child_id: str
    level: int

    def tool_response(self) -> dict[str, Any]:
        return folded_response(self.parent_id, self.child_id, self.level)


@dataclass(frozen=True)
class Suppressed:
    """An open record (*open_id*) already covers this filing; nothing was written."""

    open_id: str
    level: int

    def tool_response(self) -> dict[str, Any]:
        return {'id': self.open_id, 'status': 'suppressed', 'level': self.level}


@dataclass(frozen=True)
class Refreshed:
    """The open record *id* was refreshed in place."""

    id: str
    level: int

    def tool_response(self) -> dict[str, Any]:
        return {'id': self.id, 'status': 'refreshed', 'level': self.level}


@dataclass(frozen=True)
class Contained:
    """An eval-lane filing written resolved ``close_only``; *reason* is its provenance."""

    id: str
    reason: str
    level: int
    status: str
    resolution: str | None
    resolved_by: str | None

    def tool_response(self) -> dict[str, Any]:
        return closed_at_filing_response(self.id, self.status, self.resolution, self.resolved_by, self.level)


@dataclass(frozen=True)
class AutoResolved:
    """A filing about a terminal store task (*task_status*), written resolved benign."""

    id: str
    task_status: str
    level: int
    status: str
    resolution: str | None
    resolved_by: str | None

    def tool_response(self) -> dict[str, Any]:
        return closed_at_filing_response(self.id, self.status, self.resolution, self.resolved_by, self.level)


@dataclass(frozen=True)
class NotedToFile:
    """A note to file, written resolved and requesting nothing."""

    id: str
    level: int
    status: str
    resolution_class: str | None

    def tool_response(self) -> dict[str, Any]:
        return {
            'id': self.id, 'status': self.status, 'resolution_class': self.resolution_class,
            'level': self.level,
        }


@dataclass(frozen=True)
class Unpersisted:
    """The write was accepted but the re-read could not confirm it (*persist_check*)."""

    id: str
    persist_check: str
    level: int

    def tool_response(self) -> dict[str, Any]:
        return unpersisted_response(self.id, self.level, self.persist_check)


FilingOutcome = Filed | Folded | Suppressed | Refreshed | Contained | AutoResolved | NotedToFile | Unpersisted


class UnexpectedFilingOutcome(RuntimeError):
    """A filing returned an outcome its policy and filer can never produce."""


def written_id(outcome: FilingOutcome) -> str | None:
    """The id of the record this filing wrote of its own, or None when it wrote none.

    The one home of "which outcomes wrote a record": every member but Folded,
    Suppressed and Refreshed, which name another filing's record.  Of those
    written, only Filed and Unpersisted can still be open; Contained,
    AutoResolved and NotedToFile were written closed
    (:meth:`EscalationFiler.resolve_filed` acts on the open ones only).
    """
    if isinstance(outcome, Filed | Unpersisted | Contained | AutoResolved | NotedToFile):
        return outcome.id
    return None


def expect_written(outcome: FilingOutcome, context: str) -> str:
    """:func:`written_id` for a filing whose policy can only write; raise UnexpectedFilingOutcome otherwise.

    *context* names the filing and its policy, for the error message.
    """
    filed = written_id(outcome)
    if filed is None:
        raise UnexpectedFilingOutcome(f'{context} returned {outcome!r}, which wrote no record of its own')
    return filed


# ---------------------------------------------------------------------------
# Lookups and errors
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FilingLookups:
    """The async store lookups ``file()`` awaits for a TaskSubject; each is fail-open."""

    task_status: AsyncTaskStatusLookup | None = field(default=None)
    task_claimant: Callable[[str], Awaitable[str | None]] | None = field(default=None)


class FilingFailed(RuntimeError):
    """The write raised; the cause is chained."""

    def __init__(self, message: str, *, subject: str, category: str) -> None:
        super().__init__(message)
        self.subject = subject
        self.category = category


class FilingOnLoopThread(RuntimeError):
    """``file_blocking`` was called on a thread running an event loop."""


class FilingMisuse(TypeError):
    """An entry was called where it cannot work: no loop for ``file_soon``, lookups for ``file_blocking``."""


# ---------------------------------------------------------------------------
# The filer
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Decided:
    """What the steps before the write decided for one filing.

    *level*, *severity* and *original_severity* are step 2's; *contained* is
    step 3's eval-lane provenance; the claimant and *task_status* are step 4's.
    """

    level: int
    severity: str
    filing_claimant_run_id: str | None
    original_severity: str | None = None
    contained: str | None = None
    task_status: str | None = None


_TD = TypeVar('_TD', bound=Mapping[str, object])


def _rebuilt(value: _TD, kind: Callable[..., _TD]) -> _TD:
    """A draft's read-only mapping as a fresh mutable *kind* for the record."""
    return kind(**_thawed_mapping(value))


def _thaw(value: _TD | None, kind: Callable[..., _TD]) -> _TD | None:
    """:func:`_rebuilt` for a fact the draft may leave out."""
    return None if value is None else _rebuilt(value, kind)


def _record_from_draft(
    draft: EscalationDraft, *, esc_id: str, decided: _Decided,
    resolution_action: str | None = None,
) -> Escalation:
    """The one ``Escalation`` a filing writes: the draft's fields, plus what the filer decided."""
    cancel_children = (
        None if draft.cancel_children is None
        else [_thawed_mapping(row) for row in draft.cancel_children]
    )
    return Escalation(
        id=esc_id,
        task_id=draft.subject.task_id,
        agent_role=draft.agent_role,
        severity=decided.severity,
        category=draft.category,
        summary=draft.summary,
        detail=draft.detail,
        suggested_action=draft.suggested_action,
        worktree=draft.worktree,
        workflow_state=draft.workflow_state,
        level=decided.level,
        dedupe_fingerprint=draft.dedupe_fingerprint,
        members=list(draft.members),
        root_cause=draft.root_cause,
        options=list(draft.options),
        evidence=[_rebuilt(entry, EvidenceEntry) for entry in draft.evidence],
        train_state=_thaw(draft.train_state, TrainState),
        index_health=_thaw(draft.index_health, IndexHealthState),
        delivered_check_owner=_thaw(draft.delivered_check_owner, DeliveredCheckOwner),
        verify_failure=_thaw(draft.verify_failure, VerifyFailure),
        review_due=_thaw(draft.review_due, ReviewDueState),
        review_due_withheld=draft.review_due_withheld,
        filing_claimant_run_id=decided.filing_claimant_run_id,
        citation_sha=draft.citation_sha,
        pin_declared_by=list(draft.pin_declared_by),
        pin_declared_reason=draft.pin_declared_reason,
        project_id=draft.project_id,
        note_to_file=draft.note_to_file,
        ewa_rate_trip=_thaw(draft.ewa_rate_trip, EwaRateTripFacts),
        park_stop_trip=_thaw(draft.park_stop_trip, ParkStopTripFacts),
        retry_cap_trip=_thaw(draft.retry_cap_trip, RetryCapTripFacts),
        task_meta_gc_failure=_thaw(draft.task_meta_gc_failure, TaskMetaGcFailureFacts),
        cancel_children=cancel_children,
        target_task_id=draft.target_task_id,
        filing_site=draft.filing_site,
        failure_signature=draft.failure_signature,
        original_severity=decided.original_severity,
        hypothesis=draft.hypothesis,
        filed_via=draft.filed_via,
        resolved_via=draft.resolved_via,
        resolution_action=resolution_action,
    )


class EscalationFiler:
    """Files drafts into one queue through the one pipeline; see the module docstring."""

    def __init__(self, queue: EscalationQueue, *, lookups: FilingLookups | None = None) -> None:
        self._queue = queue
        self._lookups = lookups or FilingLookups()
        self._scheduled: set[asyncio.Task[FilingOutcome]] = set()

    @classmethod
    def for_queue_dir(cls, queue_dir: Path) -> EscalationFiler:
        """A lookup-less filer over the queue at *queue_dir*."""
        return cls(EscalationQueue(queue_dir))

    @property
    def queue(self) -> EscalationQueue:
        return self._queue

    async def reserve_id(self, subject: Subject, *, id_namespace: str | None = None) -> ReservedId:
        """Mint the id a draft about *subject* (with *id_namespace*) will be written under, off the loop."""
        key = id_namespace or subject.task_id
        esc_id = await asyncio.to_thread(self._queue.make_id, key)
        return ReservedId(id=esc_id, key=key, queue_dir=self._queue.queue_dir)

    async def file(self, draft: EscalationDraft, policy: FilingPolicy) -> FilingOutcome:
        """File *draft* from a coroutine; the blocking body runs on a worker thread."""
        return await self._file_decided(draft, policy, self._decide(draft, policy))

    async def _file_decided(
        self, draft: EscalationDraft, policy: FilingPolicy, decided: _Decided,
    ) -> FilingOutcome:
        decided = await self._looked_up(draft, policy, decided)
        return await asyncio.to_thread(self._write, draft, policy, decided)

    def file_soon(self, draft: EscalationDraft, policy: FilingPolicy) -> None:
        """Schedule *draft* from synchronous code on the loop thread; a failure is logged, never raised.

        Raises only before scheduling: ``FilingMisuse`` with no running loop on
        this thread, ``ValueError`` from the pure steps' refusals.
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            raise FilingMisuse(
                f'file_soon({draft.subject.task_id!r}) needs a running event loop on this '
                'thread; call file_blocking() from a thread without one'
            ) from None
        decided = self._decide(draft, policy)
        task = loop.create_task(self._file_decided(draft, policy, decided))
        self._scheduled.add(task)
        task.add_done_callback(lambda done: self._scheduled_done(done, draft))

    def _scheduled_done(self, task: asyncio.Task[FilingOutcome], draft: EscalationDraft) -> None:
        self._scheduled.discard(task)
        if task.cancelled():
            # Cancelled at loop shutdown or while awaiting the lookups.  A cancel
            # after the worker thread started may still have written, so the
            # outcome is unknown rather than known lost (INV-11: never silent).
            logger.warning(
                'scheduled filing about task_id=%r (category %s, agent_role=%r) was cancelled '
                'before its outcome was observed; it may or may not have been written',
                draft.subject.task_id, draft.category, draft.agent_role,
            )
            return
        exc = task.exception()
        if exc is not None:
            logger.error(
                'scheduled filing about task_id=%r (category %s, agent_role=%r) failed: %s',
                draft.subject.task_id, draft.category, draft.agent_role, exc,
                exc_info=exc,
            )

    async def drain(self, timeout_secs: float) -> int:
        """Await the filings ``file_soon`` scheduled, up to *timeout_secs*; return how many are still running."""
        pending = set(self._scheduled)
        if not pending:
            return 0
        _, still_running = await asyncio.wait(pending, timeout=timeout_secs)
        return len(still_running)

    async def resolve_filed(
        self, outcome: FilingOutcome, resolution: str, *, resolution_class: str, resolved_by: str,
    ) -> bool:
        """Resolve the record this filing wrote open (Filed or Unpersisted only), off the loop.

        Folded, Suppressed and Refreshed name a record that carries other
        filings' history, and Contained, AutoResolved and NotedToFile wrote
        their record already closed (:func:`written_id`), so every other
        outcome is left alone and this returns False.
        """
        if not isinstance(outcome, Filed | Unpersisted):
            return False
        record = await asyncio.to_thread(
            self._queue.resolve, outcome.id, resolution,
            resolved_by=resolved_by, resolution_class=resolution_class,
        )
        return record is not None

    def file_blocking(self, draft: EscalationDraft, policy: FilingPolicy) -> FilingOutcome:
        """File *draft* synchronously, from a thread that runs no event loop, on a lookup-less filer."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise FilingOnLoopThread(
                f'file_blocking({draft.subject.task_id!r}) called on a thread running an event '
                'loop; await file() or call file_soon() there instead'
            )
        if self._lookups.task_status is not None or self._lookups.task_claimant is not None:
            raise FilingMisuse(
                'file_blocking cannot await the task lookups this filer holds; await file() instead'
            )
        return self._write(draft, policy, self._decide(draft, policy))

    def _decide(self, draft: EscalationDraft, policy: FilingPolicy) -> _Decided:
        """C2 steps 2 and 3, pure: severity and level, the filing-time refusals, eval-lane containment."""
        task_id = draft.subject.task_id
        severity, original_severity = draft.severity, draft.original_severity
        if draft.note_to_file:
            if severity != 'info':
                raise ValueError(f'note_to_file=True requires severity=info, got {severity!r}')
        elif (
            severity in BORN_AT_L2_SEVERITIES and not policy.promotion
            and not is_harness_sentinel_role(draft.agent_role)
        ):
            # The request is kept as a record fact; the summary stays as written (S2 PRD C4).
            original_severity, severity = severity, Severity.BLOCKING
        if policy.promotion:
            level = PROMOTED_LEVEL
        elif severity in BORN_AT_L2_SEVERITIES:
            level = 2
        else:
            level = policy.level
        self._refuse_at_filing_time(draft, policy, level)
        self._refuse_foreign_reservation(draft)
        contained = None
        if level >= 1 or policy.eval_lane is EvalLaneScope.ALL_LEVELS:
            contained = eval_lane_provenance(task_id, draft.worktree)
        if severity != draft.severity and contained is None:
            # Logged only once containment is decided: a contained filing is
            # written as filed (``_contain``), so no downgrade happens to it.
            logger.warning(
                'Downgraded severity %r → blocking for agent_role=%r task_id=%r (C4/D3)',
                draft.severity, draft.agent_role, task_id,
            )
        return _Decided(
            level=level, severity=severity, original_severity=original_severity,
            filing_claimant_run_id=draft.filing_claimant_run_id, contained=contained,
        )

    @staticmethod
    def _refuse_at_filing_time(draft: EscalationDraft, policy: FilingPolicy, level: int) -> None:
        dedup = policy.dedup
        task_id = draft.subject.task_id
        if isinstance(dedup, RefreshOpen) and dedup.level is None and level == 0:
            raise ValueError(
                f'RefreshOpen for {task_id!r} resolves to level 0; a refreshable alarm files at level 1 or 2'
            )
        if isinstance(dedup, RefreshOpen) and dedup.level is not None and dedup.level != level:
            # A miss files at the stamped level, so a refresh level that differs
            # from it would never find its own record and would file anew on
            # every call: the opposite of refresh-in-place.
            raise ValueError(
                f'RefreshOpen(level={dedup.level}) for {task_id!r} differs from the stamped level '
                f'{level}; the alarm would never find the record it files'
            )
        if isinstance(dedup, OpenAtLevel) and dedup.same_fingerprint and draft.dedupe_fingerprint is None:
            raise ValueError(
                f'OpenAtLevel(same_fingerprint=True) for {task_id!r} needs draft.dedupe_fingerprint; got None'
            )
        if isinstance(dedup, RootCause) and not canonical_root_cause(draft.root_cause):
            raise ValueError(
                f'RootCause() for {task_id!r} needs a non-empty draft.root_cause; got {draft.root_cause!r}'
            )

    def _refuse_foreign_reservation(self, draft: EscalationDraft) -> None:
        reserved = draft.reserved_id
        if reserved is None:
            return
        key = draft.id_namespace or draft.subject.task_id
        if reserved.key != key:
            raise ValueError(
                f'reserved id {reserved.id!r} was minted under key {reserved.key!r}, but the draft '
                f'is keyed {key!r}; reserve it with the draft\'s id_namespace'
            )
        if reserved.queue_dir != self._queue.queue_dir:
            raise ValueError(
                f'reserved id {reserved.id!r} was minted in queue {reserved.queue_dir}, but this '
                f'filer writes to {self._queue.queue_dir}'
            )

    async def _looked_up(self, draft: EscalationDraft, policy: FilingPolicy, decided: _Decided) -> _Decided:
        """C2 step 4, on the loop: the claimant and status lookups, each fail-open."""
        if decided.contained is not None or not isinstance(draft.subject, TaskSubject):
            return decided
        task_id = draft.subject.task_id
        claimant, status = decided.filing_claimant_run_id, None
        claimant_lookup, status_lookup = self._lookups.task_claimant, self._lookups.task_status
        if claimant_lookup is not None and not claimant and not policy.promotion:
            try:
                claimant = (await claimant_lookup(task_id) or '').strip() or None
            except Exception as exc:
                logger.warning(
                    'task_claimant_lookup raised for task %s, leaving filing identity unknown: %s',
                    task_id, exc,
                )
        if (
            status_lookup is not None and not draft.note_to_file
            and policy.terminal_task is TerminalTask.AUTO_RESOLVE
        ):
            try:
                status = await status_lookup(task_id)
            except Exception as exc:
                logger.warning('task_status_lookup raised for task %s, failing open: %s', task_id, exc)
        return dataclasses.replace(decided, filing_claimant_run_id=claimant, task_status=status)

    def _write(self, draft: EscalationDraft, policy: FilingPolicy, decided: _Decided) -> FilingOutcome:
        """C2 steps 5-9, on a worker thread."""
        task_id = draft.subject.task_id
        try:
            return self._write_unguarded(draft, policy, decided)
        except Exception as exc:
            raise FilingFailed(
                f'filing about {task_id!r} (category {draft.category}) failed: {exc}',
                subject=task_id, category=str(draft.category),
            ) from exc

    def _write_unguarded(
        self, draft: EscalationDraft, policy: FilingPolicy, decided: _Decided,
    ) -> FilingOutcome:
        queue = self._queue
        if isinstance(policy.dedup, RootCause):
            lock = root_cause_lock(queue.queue_dir, canonical_root_cause(draft.root_cause))
        else:
            lock = subject_lock(queue.queue_dir, draft.subject.task_id)
        with lock:
            return self._locked_write(draft, policy, decided)

    def _locked_write(
        self, draft: EscalationDraft, policy: FilingPolicy, decided: _Decided,
    ) -> FilingOutcome:
        """C2 steps 5-9 inside the subject (or root-cause) lock."""
        queue = self._queue
        if decided.contained is not None:
            return self._contain(draft, policy, self._mint(draft), decided.contained)
        if draft.note_to_file:
            return self._note(draft, decided)
        if decided.task_status in TERMINAL_TASK_STATUSES:
            record = queue.submit_resolved(
                _record_from_draft(draft, esc_id=self._mint(draft), decided=decided),
                f'auto-resolved: task already terminal (status={decided.task_status})',
                resolved_by=PRE_SUBMIT_CHECK_RESOLVER,
                resolution_class='benign',
            )
            return AutoResolved(
                id=record.id, task_status=decided.task_status, level=record.level,
                status=record.status, resolution=record.resolution, resolved_by=record.resolved_by,
            )
        deduped = self._dedup(draft, policy.dedup, decided)
        if not isinstance(deduped, Escalation | None):
            return deduped
        esc = deduped or _record_from_draft(draft, esc_id=self._mint(draft), decided=decided)
        queue.submit(esc)
        return self._observed(esc.id, decided.level)

    def _mint(self, draft: EscalationDraft) -> str:
        """The record's id: the draft's reservation, unless it already names a record, else a fresh one."""
        reserved = draft.reserved_id
        if reserved is None:
            return self._queue.make_id(draft.id_namespace or draft.subject.task_id)
        if self._queue.get(reserved.id) is not None:
            raise ValueError(f'reserved id {reserved.id!r} already names a record; refusing to overwrite it')
        return reserved.id

    def _dedup(
        self, draft: EscalationDraft, dedup: Dedup, decided: _Decided,
    ) -> Suppressed | Folded | Refreshed | Escalation | None:
        """C2 step 8: an outcome that ends the filing, else the record to write (None: build it)."""
        queue, task_id = self._queue, draft.subject.task_id
        if isinstance(dedup, OpenAtLevel):
            level = None if dedup.any_level else (dedup.level if dedup.level is not None else decided.level)
            open_records = queue.find_open(
                task_id, level=level, category=dedup.category, agent_role=dedup.agent_role,
                dedupe_fingerprint=draft.dedupe_fingerprint if dedup.same_fingerprint else None,
            )
            if open_records:
                return Suppressed(open_id=open_records[0].id, level=open_records[0].level)
            return None
        if isinstance(dedup, RootCause):
            open_id = queue.find_pending_l2_by_root_cause(draft.root_cause)
            return None if open_id is None else Suppressed(open_id=open_id, level=2)
        if isinstance(dedup, Fingerprint):
            if decided.level >= 2:
                return None
            esc = _record_from_draft(draft, esc_id=self._mint(draft), decided=decided)
            parent_id = resolve_dedupe_parent(queue, esc, dedup.config)
            if parent_id is not None and attach_to_parent(queue, parent_id, esc):
                return Folded(parent_id=parent_id, child_id=esc.id, level=esc.level)
            return esc
        if isinstance(dedup, RefreshOpen):
            level = dedup.level if dedup.level is not None else decided.level
            for match in queue.find_open(task_id, level=level):
                refreshed = queue.refresh_pending(
                    match.id, level=level, summary=draft.summary, detail=draft.detail,
                    fields=dedup.refresh,
                )
                if refreshed is not None:
                    return Refreshed(id=refreshed.id, level=refreshed.level)
            return None
        return None

    def _note(self, draft: EscalationDraft, decided: _Decided) -> NotedToFile:
        """C2 step 6: a note to file, written resolved ``close_only`` and archived, requesting nothing."""
        noted = self._queue.submit_resolved(
            _record_from_draft(draft, esc_id=self._mint(draft), decided=decided, resolution_action='close_only'),
            NOTE_TO_FILE_RESOLUTION,
            resolved_by=NOTE_TO_FILE_RESOLVER,
            resolution_class=NOTE_TO_FILE_CLASS,
        )
        return NotedToFile(
            id=noted.id, level=noted.level, status=noted.status, resolution_class=noted.resolution_class,
        )

    def _contain(self, draft: EscalationDraft, policy: FilingPolicy, esc_id: str, reason: str) -> Contained:
        """C2 step 5: the draft as filed (caller severity, policy.level), resolved close_only."""
        as_filed = _Decided(
            level=policy.level, severity=draft.severity, original_severity=draft.original_severity,
            filing_claimant_run_id=draft.filing_claimant_run_id,
        )
        logger.info(
            'Eval-lane containment: filing %s as resolved (%s); task_id=%r '
            'agent_role=%r severity=%r level=%r',
            esc_id, reason, draft.subject.task_id, draft.agent_role, draft.severity, policy.level,
        )
        record = self._queue.submit_resolved(
            _record_from_draft(draft, esc_id=esc_id, decided=as_filed, resolution_action='close_only'),
            f'contained: eval-lane artifact ({reason}); not a production signal, the eval '
            'measurement is scored from the cell result artifacts',
            resolved_by=EVAL_LANE_CONTAINMENT_RESOLVER,
            resolution_class=NOTE_TO_FILE_CLASS if draft.note_to_file else 'benign',
        )
        return Contained(
            id=record.id, reason=reason, level=record.level, status=record.status,
            resolution=record.resolution, resolved_by=record.resolved_by,
        )

    def _observed(self, esc_id: str, level: int) -> Filed | Unpersisted:
        observed = observe_persisted(self._queue, esc_id)
        if isinstance(observed, UnconfirmedPersist):
            return Unpersisted(id=esc_id, persist_check=observed.persist_check, level=level)
        return Filed(
            id=observed.id, level=observed.level, status=observed.status,
            resolution=observed.resolution, resolved_by=observed.resolved_by,
        )
