"""The request a reconciliation run is driven from, and the context each stage receives.

Contract: C1/C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Generic, TypeVar
from uuid import uuid4

from fused_memory.models.reconciliation import (
    AssembledPayload,
    ReconciliationEvent,
    RunType,
    StageId,
)
from fused_memory.models.scope import ProjectScope
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from fused_memory.utils.validation import require_run_id

C = TypeVar('C')


@dataclass
class TierConfig:
    """Model tier configuration for a reconciliation cycle."""

    model: str = 'sonnet'
    episode_limit: int = 125
    memory_limit: int = 250


class RunKind(StrEnum):
    FULL = 'full'
    BACKLOG_CHUNK = 'backlog_chunk'
    REMEDIATION = 'remediation'

    @property
    def policy(self) -> RunPolicy:
        """This kind's row of the run policy table: every choice ``drive`` makes per kind."""
        return _POLICY_BY_KIND[self]

    @property
    def run_type(self) -> RunType:
        return self.policy.run_type


class EventIntake(StrEnum):
    """How a run takes its events: drain the buffer, drain exactly some ids, or none."""

    drain = 'drain'
    by_ids = 'by_ids'
    none = 'none'


@dataclass(frozen=True)
class EventSource:
    """Where a run's events come from; only ``by_ids`` carries events."""

    intake: EventIntake
    events: tuple[ReconciliationEvent, ...] = ()

    def __post_init__(self) -> None:
        if self.events and self.intake is not EventIntake.by_ids:
            raise ValueError(
                f'EventSource.{self.intake.value} carries no events, '
                f'got {len(self.events)}'
            )

    @classmethod
    def drain(cls) -> EventSource:
        return cls(EventIntake.drain)

    @classmethod
    def by_ids(cls, events: Sequence[ReconciliationEvent]) -> EventSource:
        return cls(EventIntake.by_ids, tuple(events))

    @classmethod
    def none(cls) -> EventSource:
        return cls(EventIntake.none)

    @property
    def ids(self) -> tuple[str, ...]:
        return tuple(event.id for event in self.events)


class RunPreparation(StrEnum):
    """What a run reads before its first stage."""

    prologue = 'prologue'
    scope_freshness = 'scope_freshness'


class RunTail(StrEnum):
    """The last step of a durably completed run's post-completion tail."""

    remediate = 'remediate'
    escalate_persistent_findings = 'escalate_persistent_findings'


@dataclass(frozen=True)
class RunPolicy:
    """One kind's row of the run policy table (D1 of the S12 PRD).

    ``shows_overreach_flags`` hands Stage 1 the project's next page of
    overreach flags, which the run acknowledges once durably completed. A
    remediation pass's Stage 1 payload does not render them, so showing it a
    page would acknowledge flags no stage ever saw.
    """

    run_type: RunType
    intake: EventIntake
    preparation: RunPreparation
    remediation_mode: bool
    advances_watermark: bool
    shows_overreach_flags: bool
    failure_category: str
    tail: RunTail


_PIPELINE_FAILURE_CATEGORY = 'recon_failure'

RECON_INTEGRITY_ISSUE_CATEGORY = 'recon_integrity_issue'
"""The recon-queue category of a Stage-3 integrity finding, and the category
that keys the finding's persistence identity
(``fused_memory/reconciliation/harness.py::_recon_finding_fingerprint``).
The routed orchestrator record carries that identity, so the recon filing, the
persistence count, the pending check and the routed filer must all read this
one spelling: a drifted literal would silently stop folding. A remediation
pass's own failure is filed under it too (the REMEDIATION row below), and
changing that row's category must not move this one."""

_POLICY_BY_KIND = MappingProxyType({
    RunKind.FULL: RunPolicy(
        run_type=RunType.full,
        intake=EventIntake.drain,
        preparation=RunPreparation.prologue,
        remediation_mode=False,
        advances_watermark=True,
        shows_overreach_flags=True,
        failure_category=_PIPELINE_FAILURE_CATEGORY,
        tail=RunTail.remediate,
    ),
    RunKind.BACKLOG_CHUNK: RunPolicy(
        run_type=RunType.full,
        intake=EventIntake.by_ids,
        preparation=RunPreparation.prologue,
        remediation_mode=False,
        advances_watermark=True,
        shows_overreach_flags=True,
        failure_category=_PIPELINE_FAILURE_CATEGORY,
        tail=RunTail.remediate,
    ),
    RunKind.REMEDIATION: RunPolicy(
        run_type=RunType.remediation,
        intake=EventIntake.none,
        preparation=RunPreparation.scope_freshness,
        remediation_mode=True,
        advances_watermark=False,
        shows_overreach_flags=False,
        failure_category=RECON_INTEGRITY_ISSUE_CATEGORY,
        tail=RunTail.escalate_persistent_findings,
    ),
})


@dataclass(frozen=True)
class RunRequest:
    kind: RunKind
    project_id: str
    trigger_reason: str
    tier: TierConfig
    events: EventSource
    run_id: str
    assembled_payload: AssembledPayload | None = None
    parent_run_id: str | None = None
    findings: tuple[dict, ...] = ()
    scope: ProjectScope | None = None
    tree: TreeSnapshot | None = None

    def __post_init__(self) -> None:
        expected = self.kind.policy.intake
        if self.events.intake is not expected:
            raise ValueError(
                f'a {self.kind.value} run takes events={expected.value}, '
                f'got events={self.events.intake.value}'
            )
        if self.assembled_payload is not None and self.kind is not RunKind.BACKLOG_CHUNK:
            raise ValueError(
                f'a {self.kind.value} run takes no assembled_payload; '
                f'only {RunKind.BACKLOG_CHUNK.value} does'
            )
        if self.kind is RunKind.REMEDIATION:
            self._check_remediation_fields()
        else:
            self._refuse_remediation_fields()

    def _check_remediation_fields(self) -> None:
        if self.parent_run_id is None:
            raise ValueError(f'a {self.kind.value} run takes a parent_run_id; got None')
        if self.scope is None:
            raise ValueError(f'a {self.kind.value} run takes a scope; got None')
        if self.scope.project_id != self.project_id:
            raise ValueError(
                f'a {self.kind.value} run takes project_id=scope.project_id '
                f'({self.scope.project_id!r}), got project_id={self.project_id!r}'
            )

    def _refuse_remediation_fields(self) -> None:
        carried = {
            'parent_run_id': self.parent_run_id is not None,
            'findings': bool(self.findings),
            'scope': self.scope is not None,
            'tree': self.tree is not None,
        }
        for name, present in carried.items():
            if present:
                raise ValueError(
                    f'a {self.kind.value} run takes no {name}; '
                    f'only {RunKind.REMEDIATION.value} does'
                )

    @classmethod
    def full(
        cls,
        project_id: str,
        trigger_reason: str,
        *,
        tier: TierConfig | None = None,
        run_id: str | None = None,
    ) -> RunRequest:
        return cls(
            kind=RunKind.FULL,
            project_id=project_id,
            trigger_reason=trigger_reason,
            tier=tier or TierConfig(),
            events=EventSource.drain(),
            run_id=run_id or str(uuid4()),
        )

    @classmethod
    def backlog_chunk(
        cls,
        project_id: str,
        trigger_reason: str,
        *,
        events: Sequence[ReconciliationEvent],
        tier: TierConfig | None = None,
        assembled_payload: AssembledPayload | None = None,
        run_id: str | None = None,
    ) -> RunRequest:
        return cls(
            kind=RunKind.BACKLOG_CHUNK,
            project_id=project_id,
            trigger_reason=trigger_reason,
            tier=tier or TierConfig(),
            events=EventSource.by_ids(events),
            run_id=run_id or str(uuid4()),
            assembled_payload=assembled_payload,
        )

    @classmethod
    def remediation(
        cls,
        scope: ProjectScope,
        *,
        parent_run_id: str,
        findings: Sequence[dict],
        tier: TierConfig | None = None,
        tree: TreeSnapshot | None = None,
        run_id: str | None = None,
    ) -> RunRequest:
        """A remediation pass over *findings*, flagged by run *parent_run_id*.

        *scope* is the parent's pre-cycle scope (task 1163), so the pass never
        re-resolves the registry. *tree* is the parent's task tree with the
        instant it was read; without one the pass fetches its own.
        """
        return cls(
            kind=RunKind.REMEDIATION,
            project_id=scope.project_id,
            trigger_reason=f'integrity_findings:{len(findings)}',
            tier=tier or TierConfig(),
            events=EventSource.none(),
            run_id=run_id or str(uuid4()),
            parent_run_id=parent_run_id,
            findings=tuple(findings),
            scope=scope,
            tree=tree,
        )


@dataclass(frozen=True)
class TreeSnapshot:
    """A task tree with the instant it was read; the instant must be tz-aware."""

    tree: FilteredTaskTree
    read_at: datetime

    def __post_init__(self) -> None:
        if self.read_at.tzinfo is None or self.read_at.utcoffset() is None:
            raise ValueError(
                f'TreeSnapshot takes a timezone-aware read_at, got naive read_at={self.read_at!r}'
            )


@dataclass(frozen=True)
class RunContext:
    run_id: str
    kind: RunKind
    scope: ProjectScope
    stage: StageId
    model: str | None
    window_start: datetime | None
    cycle_fence: datetime
    tree_read_at: datetime | None

    def __post_init__(self) -> None:
        require_run_id(self.run_id)

    def for_stage(self, stage: StageId) -> RunContext:
        return dataclasses.replace(self, stage=stage)


@dataclass(frozen=True)
class PayloadResult(Generic[C]):
    """What assemble_payload hands back: the prompt text, the stats BaseStage.run merges into the report, and the stage-typed carry its after_report reads (PRD D6)."""

    text: str
    stats: Mapping[str, Any]
    carry: C | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'stats', MappingProxyType(dict(self.stats)))
