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

import copy
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Literal

from escalation.categories import EscalationCategory, require_registered_category
from escalation.dedupe import DedupeConfig
from escalation.models import (
    PREFIX_SENTINELS,
    STATUS_ACCEPTED_UNPERSISTED,
    DeliveredCheckOwner,
    EvidenceEntry,
    EwaRateTripFacts,
    IndexHealthState,
    ParkStopTripFacts,
    RetryCapTripFacts,
    ReviewDueState,
    Sentinel,
    TaskMetaGcFailureFacts,
    TrainState,
    VerifyFailure,
    check_evidence,
    is_sentinel_subject,
    parse_severity,
)
from escalation.queue import REFRESH_FIELDS, RefreshField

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


def _read_only(mapping: Mapping[str, object]) -> MappingProxyType[str, object]:
    return MappingProxyType(copy.deepcopy(dict(mapping)))


@dataclass(frozen=True, kw_only=True)
class EscalationDraft:
    """What a filer says about one escalation; the filer computes id, level, claimant and status.

    Validated at construction: a registered category (stored as its member),
    a known severity (stored as its member), a non-empty summary and
    well-formed evidence.  Frozen deeply: sequences are stored as tuples and
    every mapping as a read-only copy, so a caller cannot change a draft it
    has handed over.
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

    def __post_init__(self) -> None:
        if not isinstance(self.subject, TaskSubject | SentinelSubject):
            raise TypeError(f'EscalationDraft.subject must be a Subject; got {self.subject!r}')
        task_id = self.subject.task_id
        require_registered_category(self.category)
        object.__setattr__(self, 'category', EscalationCategory(self.category))
        object.__setattr__(self, 'severity', parse_severity(self.severity, record_id=task_id))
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


def _resolved_shape(
    esc_id: str, status: str, resolution: str | None, resolved_by: str | None, level: int,
) -> dict[str, Any]:
    return {
        'id': esc_id, 'status': status, 'resolution': resolution,
        'resolved_by': resolved_by, 'level': level,
    }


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
            return {'id': self.id, 'status': 'queued', 'level': self.level}
        return _resolved_shape(self.id, self.status, self.resolution, self.resolved_by, self.level)


@dataclass(frozen=True)
class Folded:
    """This filing folded into the pending record *parent_id*."""

    parent_id: str
    child_id: str
    level: int

    def tool_response(self) -> dict[str, Any]:
        return {
            'id': self.parent_id, 'status': 'dedup_skipped', 'parent_id': self.parent_id,
            'child_id': self.child_id, 'level': self.level,
        }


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
        return _resolved_shape(self.id, self.status, self.resolution, self.resolved_by, self.level)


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
        return _resolved_shape(self.id, self.status, self.resolution, self.resolved_by, self.level)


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
        return {
            'id': self.id, 'status': STATUS_ACCEPTED_UNPERSISTED,
            'persist_check': self.persist_check, 'level': self.level,
        }


FilingOutcome = Filed | Folded | Suppressed | Refreshed | Contained | AutoResolved | NotedToFile | Unpersisted


# ---------------------------------------------------------------------------
# Lookups and errors
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FilingLookups:
    """The async store lookups ``file()`` awaits for a TaskSubject; each is fail-open."""

    task_status: Callable[[str], Awaitable[str | None]] | None = field(default=None)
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
