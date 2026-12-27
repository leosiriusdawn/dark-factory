"""What caused an agent session: the closed vocabulary runs.db records as ``invocation_end.data['trigger']``.

What each kind means, and what its references point at, is in OPERATIONS.md
§"What caused an agent session". Stdlib only: the orchestrator writes these
values, and shared/src/shared/runs_read/session_triggers.py reads them back.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields, replace
from enum import StrEnum
from types import MappingProxyType
from typing import TypeVar

V = TypeVar('V')


class TriggerKind(StrEnum):
    FIRST_ATTEMPT = 'first_attempt'
    TASK_VERIFY_RED = 'task_verify_red'
    MERGE_RED = 'merge_red'
    REVIEW_ISSUES = 'review_issues'
    ESCALATION = 'escalation'
    CONFLICT = 'conflict'
    UNCLASSIFIED = 'unclassified'


class SpawnSite(StrEnum):
    ARCHITECT_PLAN = 'architect_plan'
    ARCHITECT_PLAN_COMPLETION = 'architect_plan_completion'
    ARCHITECT_PLAN_REVISION = 'architect_plan_revision'
    ARCHITECT_GROWTH_REVALIDATION = 'architect_growth_revalidation'
    ARCHITECT_DEFECT_PLAN_REPAIR = 'architect_defect_plan_repair'
    ARCHITECT_SCHEMA_REPAIR = 'architect_schema_repair'
    ARCHITECT_PLAN_NARROWING = 'architect_plan_narrowing'
    ARCHITECT_RIDER_PASS = 'architect_rider_pass'
    SIMPLE_TASK = 'simple_task'
    LEAF_OWNER = 'leaf_owner'
    IMPLEMENTER_ITERATION = 'implementer_iteration'
    COMPLETION_JUDGE = 'completion_judge'
    REVIEWER = 'reviewer'
    BLOCKER_SEVERITY_CHECK = 'blocker_severity_check'
    RESETTLED_ADJUDICATOR = 'resettled_adjudicator'
    DEBUGGER = 'debugger'
    ARCHITECT_REPLAN = 'architect_replan'
    IMPLEMENTER_AMEND = 'implementer_amend'
    IMPLEMENTER_ESCALATION_RESUME = 'implementer_escalation_resume'
    IMPLEMENTER_SCOPE_DRIFT_FOLLOWUP = 'implementer_scope_drift_followup'
    MERGER_CONFLICT = 'merger_conflict'
    MERGER_SETTLE = 'merger_settle'
    STEWARD = 'steward'
    DRY_RUN_UNBLOCK = 'dry_run_unblock'
    RESUME_WITHOUT_RECORDED_TRIGGER = 'resume_without_recorded_trigger'


CARRIED_KINDS = frozenset({
    TriggerKind.FIRST_ATTEMPT,
    TriggerKind.REVIEW_ISSUES,
    TriggerKind.ESCALATION,
    TriggerKind.MERGE_RED,
})
"""The kinds a task's pass cause can hold, recorded by every forward-path site."""

_CARRIED_SITES = (
    SpawnSite.ARCHITECT_PLAN,
    SpawnSite.ARCHITECT_PLAN_COMPLETION,
    SpawnSite.ARCHITECT_PLAN_REVISION,
    SpawnSite.ARCHITECT_GROWTH_REVALIDATION,
    SpawnSite.ARCHITECT_DEFECT_PLAN_REPAIR,
    SpawnSite.ARCHITECT_SCHEMA_REPAIR,
    SpawnSite.ARCHITECT_PLAN_NARROWING,
    SpawnSite.ARCHITECT_RIDER_PASS,
    SpawnSite.SIMPLE_TASK,
    SpawnSite.LEAF_OWNER,
    SpawnSite.IMPLEMENTER_ITERATION,
    SpawnSite.COMPLETION_JUDGE,
    SpawnSite.REVIEWER,
    SpawnSite.BLOCKER_SEVERITY_CHECK,
    SpawnSite.RESETTLED_ADJUDICATOR,
)

SITE_KINDS: Mapping[SpawnSite, frozenset[TriggerKind]] = MappingProxyType({
    **{site: CARRIED_KINDS for site in _CARRIED_SITES},
    SpawnSite.DEBUGGER: frozenset({TriggerKind.TASK_VERIFY_RED}),
    SpawnSite.ARCHITECT_REPLAN: frozenset({TriggerKind.REVIEW_ISSUES}),
    SpawnSite.IMPLEMENTER_AMEND: frozenset({TriggerKind.REVIEW_ISSUES}),
    SpawnSite.IMPLEMENTER_ESCALATION_RESUME: frozenset({TriggerKind.ESCALATION, TriggerKind.UNCLASSIFIED}),
    SpawnSite.IMPLEMENTER_SCOPE_DRIFT_FOLLOWUP: frozenset({TriggerKind.UNCLASSIFIED}),
    SpawnSite.MERGER_CONFLICT: frozenset({TriggerKind.CONFLICT}),
    SpawnSite.MERGER_SETTLE: frozenset({TriggerKind.CONFLICT}),
    SpawnSite.STEWARD: frozenset({TriggerKind.ESCALATION, TriggerKind.MERGE_RED}),
    SpawnSite.DRY_RUN_UNBLOCK: frozenset({TriggerKind.UNCLASSIFIED}),
    SpawnSite.RESUME_WITHOUT_RECORDED_TRIGGER: frozenset({TriggerKind.UNCLASSIFIED}),
})
"""The kinds each spawn site may record: a trigger outside its site's set cannot be built."""


@dataclass(frozen=True)
class _RefRule:
    takes: frozenset[str]
    requires: frozenset[str] = frozenset()


_REF_RULES: Mapping[TriggerKind, _RefRule] = MappingProxyType({
    TriggerKind.FIRST_ATTEMPT: _RefRule(frozenset()),
    TriggerKind.UNCLASSIFIED: _RefRule(frozenset()),
    TriggerKind.TASK_VERIFY_RED: _RefRule(frozenset({'event_id'})),
    TriggerKind.MERGE_RED: _RefRule(frozenset({'event_id', 'merge_request_id'})),
    TriggerKind.REVIEW_ISSUES: _RefRule(
        frozenset({'event_id', 'review_cycle'}), requires=frozenset({'review_cycle'})
    ),
    TriggerKind.ESCALATION: _RefRule(
        frozenset({'escalation_ids'}), requires=frozenset({'escalation_ids'})
    ),
    TriggerKind.CONFLICT: _RefRule(frozenset({'event_id', 'merge_request_id'})),
})
"""The one home of which references each kind takes and which it requires."""


def _is_positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _is_nonempty_str(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def _ids_are_valid(value: object) -> bool:
    return (
        isinstance(value, tuple)
        and all(_is_nonempty_str(item) for item in value)
        and len(set(value)) == len(value)
    )


_REF_VALUE_RULES = MappingProxyType({
    'event_id': ('a runs.db events row id (an int >= 1)', _is_positive_int),
    'merge_request_id': ('a non-empty str', _is_nonempty_str),
    'review_cycle': ('an int >= 1', _is_positive_int),
    'escalation_ids': ('distinct non-empty str ids', _ids_are_valid),
})


def _is_unset(value: object) -> bool:
    return value is None or value == ()


@dataclass(frozen=True)
class SessionCause:
    """Why a session ran: a kind plus the records it references, per the kind's rule."""

    kind: TriggerKind
    event_id: int | None = None
    escalation_ids: tuple[str, ...] = ()
    merge_request_id: str | None = None
    review_cycle: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.kind, TriggerKind):
            raise TypeError(f"kind must be a TriggerKind, got {self.kind!r}")
        if isinstance(self.escalation_ids, str):
            raise TypeError(
                f"escalation_ids must be a collection of escalation ids, got the str "
                f"{self.escalation_ids!r}"
            )
        object.__setattr__(self, 'escalation_ids', tuple(self.escalation_ids))
        rule = _REF_RULES[self.kind]
        for name, (expected, is_valid) in _REF_VALUE_RULES.items():
            value = getattr(self, name)
            if _is_unset(value):
                if name in rule.requires:
                    raise ValueError(
                        f"a {self.kind.value} cause requires {name}, got {name}={value!r}"
                    )
                continue
            if name not in rule.takes:
                raise ValueError(
                    f"a {self.kind.value} cause takes no {name}, got {name}={value!r}"
                )
            if not is_valid(value):
                raise ValueError(
                    f"{name} of a {self.kind.value} cause must be {expected}, "
                    f"got {name}={value!r}"
                )

    def at(self, site: SpawnSite) -> SessionTrigger:
        return SessionTrigger(self, site)

    def to_event_data(self) -> dict[str, object]:
        """The cause as a flat JSON-safe dict: the cause keys of a trigger payload."""
        return {
            'kind': self.kind.value,
            'event_id': self.event_id,
            'escalation_ids': list(self.escalation_ids),
            'merge_request_id': self.merge_request_id,
            'review_cycle': self.review_cycle,
        }

    @classmethod
    def from_event_data(cls, data: Mapping[str, object]) -> SessionCause:
        """Parse a :meth:`to_event_data` payload through the constructor; ValueError on any breach."""
        _refuse_unknown_keys(data, _CAUSE_KEYS, 'cause')
        return cls._parse(data)

    @classmethod
    def _parse(cls, data: Mapping[str, object]) -> SessionCause:
        if 'kind' not in data:
            raise ValueError(f"a trigger payload must carry kind: {dict(data)!r}")
        return cls(
            TriggerKind(data['kind']),
            event_id=_payload_value(data, 'event_id', int),
            escalation_ids=_payload_ids(data),
            merge_request_id=_payload_value(data, 'merge_request_id', str),
            review_cycle=_payload_value(data, 'review_cycle', int),
        )


_CAUSE_KEYS = frozenset(f.name for f in fields(SessionCause))
_TRIGGER_KEYS = _CAUSE_KEYS | {'site', 'resumed_session_id'}


def _refuse_unknown_keys(data: Mapping[str, object], known: frozenset[str], what: str) -> None:
    unknown = sorted(set(data) - known)
    if unknown:
        raise ValueError(f"a {what} payload carries unknown keys {unknown}: {dict(data)!r}")


@dataclass(frozen=True)
class SessionTrigger:
    """A cause recorded at the spawn site that started the session; a resume names the session it resumes."""

    cause: SessionCause
    site: SpawnSite
    resumed_session_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.cause, SessionCause):
            raise TypeError(f"cause must be a SessionCause, got {self.cause!r}")
        if not isinstance(self.site, SpawnSite):
            raise TypeError(f"site must be a SpawnSite, got {self.site!r}")
        allowed = SITE_KINDS[self.site]
        if self.cause.kind not in allowed:
            raise ValueError(
                f"site {self.site.value} cannot record kind {self.cause.kind.value}; "
                f"it records {sorted(kind.value for kind in allowed)}"
            )
        if self.resumed_session_id is not None and not _is_nonempty_str(
            self.resumed_session_id
        ):
            raise ValueError(
                f"resumed_session_id must be a non-empty str or None, "
                f"got resumed_session_id={self.resumed_session_id!r}"
            )

    def resumed(self, session_id: str) -> SessionTrigger:
        return replace(self, resumed_session_id=session_id)

    def to_event_data(self) -> dict[str, object]:
        return {
            **self.cause.to_event_data(),
            'site': self.site.value,
            'resumed_session_id': self.resumed_session_id,
        }

    @classmethod
    def from_event_data(cls, data: Mapping[str, object]) -> SessionTrigger:
        """Parse a :meth:`to_event_data` payload through the constructors; ValueError on any breach."""
        _refuse_unknown_keys(data, _TRIGGER_KEYS, 'trigger')
        if 'site' not in data:
            raise ValueError(f"a trigger payload must carry site: {dict(data)!r}")
        return cls(
            SessionCause._parse(data),
            SpawnSite(data['site']),
            resumed_session_id=_payload_value(data, 'resumed_session_id', str),
        )


def _payload_value(data: Mapping[str, object], name: str, kind: type[V]) -> V | None:
    value = data.get(name)
    if value is None or isinstance(value, kind):
        return value
    raise ValueError(
        f"{name} of a trigger payload must be {kind.__name__} or null, got {name}={value!r}"
    )


def _payload_ids(data: Mapping[str, object]) -> tuple[str, ...]:
    value = data.get('escalation_ids')
    if value is None:
        return ()
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return tuple(str(item) for item in value)
    raise ValueError(
        f"escalation_ids of a trigger payload must be a list of str, got escalation_ids={value!r}"
    )
