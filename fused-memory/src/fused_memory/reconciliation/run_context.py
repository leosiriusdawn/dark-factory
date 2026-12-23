"""The request a reconciliation run is driven from, and the context each stage receives.

Contract: C1/C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from uuid import uuid4

from fused_memory.models.reconciliation import (
    AssembledPayload,
    ReconciliationEvent,
    RunType,
    StageId,
)
from fused_memory.models.scope import ProjectScope
from fused_memory.reconciliation.task_filter import FilteredTaskTree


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
    def run_type(self) -> RunType:
        return _RUN_TYPE_BY_KIND[self]


_RUN_TYPE_BY_KIND = MappingProxyType({
    RunKind.FULL: RunType.full,
    RunKind.BACKLOG_CHUNK: RunType.full,
    RunKind.REMEDIATION: RunType.remediation,
})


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


_INTAKE_BY_KIND = MappingProxyType({
    RunKind.FULL: EventIntake.drain,
    RunKind.BACKLOG_CHUNK: EventIntake.by_ids,
    RunKind.REMEDIATION: EventIntake.none,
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

    def __post_init__(self) -> None:
        expected = _INTAKE_BY_KIND[self.kind]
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


@dataclass(frozen=True)
class TreeSnapshot:
    tree: FilteredTaskTree
    read_at: datetime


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

    def for_stage(self, stage: StageId) -> RunContext:
        return dataclasses.replace(self, stage=stage)
