"""The steward shadow shape's pure policy (plans/live-shadow-eval-prd.md, task 5820).

A steward cell pairs production's handling of one L0 with the other
``steward_session_mode`` arm's handling of the same L0. This module holds what
that pairing decides without I/O beyond its own result file: what production
concluded (``production_reference``), what the shadow arm did
(``recorded_action``), the arm's persisted result (``StewardCellResult``), the
in-process stash a conclusion waits in until its cell can settle
(``StewardConclusions``), and the eval candidate an arm runs as
(``steward_arm_config``).

Imports point downward only; ``shadow_eval`` imports this module.
Rationale: ``plans/live-shadow-eval-prd.md`` §"Steward shape (task 5820)".
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, assert_never

from escalation.action_effects import (
    ACTION_EFFECTS,
    WORKFLOW_ABANDON,
    WORKFLOW_NONE,
    WORKFLOW_PARK,
    WORKFLOW_RESTART,
    WORKFLOW_RESUME,
)
from escalation.models import Escalation

from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.results import ResultLoadError
from orchestrator.shadow_types import ReferenceKind, StewardAction
from orchestrator.steward_session_mode import STEWARD_SESSION_MODES, StewardSessionMode
from orchestrator.workflow_types import (
    StewardBudgetExhausted,
    StewardInterrupted,
    StewardOutcome,
    StewardReescalatedL1,
    StewardResolved,
    StewardTerminalDecision,
)

__all__ = [
    'ProductionL0Record',
    'RecordedCall',
    'StewardCellResult',
    'StewardConclusions',
    'load_steward_result',
    'production_reference',
    'recorded_action',
    'steward_arm_config',
    'write_steward_result',
]

_RECORD_STATUS_KINDS: Mapping[str, ReferenceKind] = MappingProxyType({
    'resolved': ReferenceKind.L0_RESOLVED,
    'dismissed': ReferenceKind.L0_DISMISSED,
})


@dataclass(frozen=True)
class ProductionL0Record:
    """The two fields of production's escalation record that a steward settle reads."""

    status: str
    level: int

    @classmethod
    def of(cls, record: Escalation) -> ProductionL0Record:
        return cls(status=record.status, level=record.level)


def production_reference(
    outcome: StewardOutcome | None, record: ProductionL0Record | None,
) -> ReferenceKind | None:
    """What production's steward concluded on one L0, or None while it has not concluded.

    The published outcome decides where it says more than the record can: an
    L1 hand-off (re-escalation, a spent budget, a wip-less interruption) and a
    wip-gated give-up. Otherwise the escalation record decides: its level
    first, then its status (rationale: ``plans/live-shadow-eval-prd.md``
    §"Steward shape (task 5820)").
    """
    match outcome:
        case StewardReescalatedL1() | StewardBudgetExhausted():
            return ReferenceKind.L0_ESCALATED
        case StewardInterrupted(wip_commits_present=wip):
            return ReferenceKind.L0_ABANDONED if wip else ReferenceKind.L0_ESCALATED
        case StewardResolved() | StewardTerminalDecision() | None:
            return _record_reference(record)
        case _:
            assert_never(outcome)


def _record_reference(record: ProductionL0Record | None) -> ReferenceKind | None:
    if record is None:
        return None
    if record.level > 0:
        return ReferenceKind.L0_ESCALATED
    return _RECORD_STATUS_KINDS.get(record.status)


@dataclass(frozen=True)
class RecordedCall:
    """One escalation-tool call the shadow arm made, as the recording server captured it."""

    tool: str
    arguments: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {'tool': self.tool, 'arguments': dict(self.arguments)}

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> RecordedCall:
        return cls(tool=raw['tool'], arguments=dict(raw['arguments']))


_DISPOSITION_ACTIONS: Mapping[str, StewardAction] = MappingProxyType({
    WORKFLOW_RESUME: StewardAction.RESOLVE,
    WORKFLOW_RESTART: StewardAction.RESOLVE,
    WORKFLOW_PARK: StewardAction.ESCALATE,
    WORKFLOW_ABANDON: StewardAction.DISMISS,
    WORKFLOW_NONE: StewardAction.DISMISS,
})

# Keyed off the live server's action table, so a new resolve_issue action is classified here or nowhere.
_RESOLVE_ACTIONS: Mapping[str, StewardAction] = MappingProxyType({
    action: _DISPOSITION_ACTIONS[effect.workflow_disposition]
    for (action, _, _), effect in ACTION_EFFECTS.items()
})

_ESCALATING_TOOLS = frozenset({'escalate_blocker', 'escalate_info'})


def recorded_action(calls: Sequence[RecordedCall]) -> StewardAction:
    """What the shadow arm did with its L0: its last resolve_issue, else any escalation, else nothing."""
    resolves = [call for call in calls if call.tool == 'resolve_issue']
    if resolves:
        return _RESOLVE_ACTIONS.get(str(resolves[-1].arguments.get('action')), StewardAction.NONE)
    if any(call.tool in _ESCALATING_TOOLS for call in calls):
        return StewardAction.ESCALATE
    return StewardAction.NONE


def _session_mode(value: object, field_name: str) -> StewardSessionMode:
    for mode in STEWARD_SESSION_MODES:
        if value == mode:
            return mode
    raise ValueError(
        f'StewardCellResult: unknown {field_name} {value!r}; expected one of {STEWARD_SESSION_MODES}'
    )


@dataclass(frozen=True)
class StewardCellResult:
    """One shadow steward L0 run, persisted beside its cell (``result_path``)."""

    escalation_id: str
    arm: StewardSessionMode
    production_mode: StewardSessionMode
    cost_usd: float
    turns: int
    duration_ms: int
    budget_killed: bool
    fresh_fallbacks: int
    resumed_session: bool
    action: StewardAction
    calls: tuple[RecordedCall, ...]
    committed: bool
    verify_passed: bool | None
    served_model: str | None

    def __post_init__(self) -> None:
        for name in ('cost_usd', 'turns', 'duration_ms', 'fresh_fallbacks'):
            value = getattr(self, name)
            if value < 0:
                raise ValueError(f'StewardCellResult: {name} must be >= 0 (got {value!r})')
        if (self.verify_passed is None) is self.committed:
            raise ValueError(
                'StewardCellResult: verify_passed is None iff nothing was committed '
                f'(got committed={self.committed!r}, verify_passed={self.verify_passed!r})'
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            'escalation_id': self.escalation_id,
            'arm': self.arm,
            'production_mode': self.production_mode,
            'cost_usd': self.cost_usd,
            'turns': self.turns,
            'duration_ms': self.duration_ms,
            'budget_killed': self.budget_killed,
            'fresh_fallbacks': self.fresh_fallbacks,
            'resumed_session': self.resumed_session,
            'action': self.action.value,
            'calls': [call.to_dict() for call in self.calls],
            'committed': self.committed,
            'verify_passed': self.verify_passed,
            'served_model': self.served_model,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> StewardCellResult:
        try:
            action = StewardAction(raw['action'])
        except ValueError:
            raise ValueError(f"StewardCellResult: unknown action {raw['action']!r}") from None
        return cls(
            escalation_id=raw['escalation_id'],
            arm=_session_mode(raw['arm'], 'arm'),
            production_mode=_session_mode(raw['production_mode'], 'production_mode'),
            cost_usd=raw['cost_usd'],
            turns=raw['turns'],
            duration_ms=raw['duration_ms'],
            budget_killed=raw['budget_killed'],
            fresh_fallbacks=raw['fresh_fallbacks'],
            resumed_session=raw['resumed_session'],
            action=action,
            calls=tuple(RecordedCall.from_dict(call) for call in raw['calls']),
            committed=raw['committed'],
            verify_passed=raw['verify_passed'],
            served_model=raw['served_model'],
        )


def write_steward_result(path: Path, result: StewardCellResult) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result.to_dict(), indent=2))


def load_steward_result(path: Path) -> StewardCellResult:
    """The steward result persisted at *path*; one that cannot be read raises ResultLoadError naming it."""
    try:
        raw = json.loads(path.read_text())
        if not isinstance(raw, dict):
            raise ValueError(f'not a JSON object but {type(raw).__name__}')
        return StewardCellResult.from_dict(raw)
    except (ValueError, OSError, TypeError, KeyError) as e:
        raise ResultLoadError(path, f'{type(e).__name__}: {e}') from e


class StewardConclusions:
    """Production conclusions waiting for their steward cell to become settleable.

    An entry lives until its escalation's cell settles or otherwise ends; a
    lineage end drops only the entries whose escalation has no live cell.
    In-process only: a cell that could read a stashed conclusion never
    outlives the process that stashed it, because a restart fails every cell
    its dead run held.
    """

    def __init__(self) -> None:
        self._by_escalation: dict[str, tuple[str, StewardOutcome]] = {}

    def record(self, lineage_id: str, escalation_id: str, outcome: StewardOutcome) -> None:
        self._by_escalation[escalation_id] = (lineage_id, outcome)

    def outcome_of(self, escalation_id: str) -> StewardOutcome | None:
        entry = self._by_escalation.get(escalation_id)
        return None if entry is None else entry[1]

    def discard(self, escalation_id: str) -> None:
        self._by_escalation.pop(escalation_id, None)

    def forget(self, lineage_id: str, *, keep: Collection[str]) -> None:
        self._by_escalation = {
            escalation_id: entry
            for escalation_id, entry in self._by_escalation.items()
            if entry[0] != lineage_id or escalation_id in keep
        }


def steward_arm_config(arm: StewardSessionMode, *, model: str, effort: str | None) -> EvalConfig:
    """The eval candidate a steward arm runs as: named by its session mode, on production's claude steward."""
    if arm not in STEWARD_SESSION_MODES:
        raise ValueError(f'unknown steward arm {arm!r}; expected one of {STEWARD_SESSION_MODES}')
    return EvalConfig(arm, 'claude', model, effort, role=RoleUnderTest.STEWARD)
