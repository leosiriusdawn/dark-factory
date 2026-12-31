"""A Scheduler rig for start-on-queued-work tests at the scheduler boundary.

``plans/start-on-queued-work-prd.md``: a real Scheduler on the code defaults,
with one-holder keys except ``two.py``, an event store, and helpers that make a
task a writer, a sealed holder, or a holder built on others through the
Scheduler's own attempt register and lock table.  ``wide.py``'s limit is
``max_concurrent_tasks``, so a holder of it never refuses anyone.  The
Scheduler runs on the code defaults: pydantic-settings would otherwise merge
the operational yaml's own ``module_overrides`` into the test's holder limits.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import HermeticMcpSession
from _park_test_helpers import make_task
from _scheduler_owner import Schedulers
from escalation.queue import EscalationQueue
from shared.scheduler_overrides import OverrideStore
from shared.task_read import TaskAbsent, TaskFound, TaskRead

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.lock_table import Edge, EdgeKind
from orchestrator.scheduler import Scheduler

FIXED_DT = datetime(2026, 12, 4, 0, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class Rig:
    scheduler: Scheduler
    store: EventStore

    def claim(self, task_id: str, origin: AttemptOrigin = AttemptOrigin.CLAIM) -> None:
        self.scheduler.attempts.create(task_id, origin)

    def seal(self, task_id: str) -> None:
        attempt = self.scheduler.attempts.current(task_id)
        assert attempt is not None, task_id
        self.scheduler.attempts.seal(attempt)

    def end(self, task_id: str) -> None:
        attempt = self.scheduler.attempts.current(task_id)
        assert attempt is not None, task_id
        self.scheduler.attempts.end(attempt)

    def edges(self, task_id: str, *built_on: str, kind: EdgeKind = EdgeKind.LOCK) -> tuple[Edge, ...]:
        attempts = self.scheduler.attempts
        found = []
        for other in built_on:
            attempt, other_attempt = attempts.current(task_id), attempts.current(other)
            assert attempt is not None and other_attempt is not None, (task_id, other)
            found.append(Edge(attempt, other_attempt, kind))
        return tuple(found)

    def writer(self, task_id: str, *keys: str) -> None:
        self.claim(task_id)
        assert self.scheduler.lock_table.try_acquire(task_id, list(keys))

    def sealed(self, task_id: str, *keys: str) -> None:
        self.writer(task_id, *keys)
        self.seal(task_id)

    def built_on(
        self, task_id: str, *keys: str, on: tuple[str, ...], kind: EdgeKind = EdgeKind.LOCK,
    ) -> bool:
        self.claim(task_id)
        return self.scheduler.lock_table.try_acquire(
            task_id, list(keys), edges=self.edges(task_id, *on, kind=kind),
        )


def rig_config(project_root: Path, **fields: Any) -> OrchestratorConfig:
    """The rig's holder limits on the code defaults, the switch at its code default, the merge-entry task-text re-check off (its scheduler serves no task text); *fields* set or override any other field."""
    return OrchestratorConfig(**{
        'project_root': project_root,
        'max_per_module': 1,
        'lock_depth': 12,
        'max_concurrent_tasks': 36,
        'module_overrides': {'two.py': 2, 'wide.py': 36},
        'plan_text_merge_gate_enabled': False,
        **fields,
    })


def pin_switch(config: OrchestratorConfig, switch: bool | None) -> None:
    """Pin *config*'s ``early_start.enabled`` to *switch*; None leaves the code default."""
    if switch is not None:
        config.early_start.enabled = switch


def build_rig(
    schedulers: Schedulers,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    switch: bool | None = None,
    project_root: Path | None = None,
    pinned: tuple[str, ...] = (),
    time_source: Callable[[], float] | None = None,
    escalations: Path | None = None,
    config: OrchestratorConfig | None = None,
    mcp_session: HermeticMcpSession | None = None,
) -> Rig:
    """A started Scheduler whose status writes are mocked.

    *switch* goes to :func:`pin_switch`.  *project_root* defaults to
    *tmp_path*; each id in *pinned* is pinned in order; *time_source* is the
    monotonic clock (the real one when None).  *escalations*, when given, is the escalation queue's directory,
    wired before start-up as the harness wires it.  *config*, when given,
    replaces the one *switch* and *project_root* describe; *mcp_session*
    replaces a fresh :class:`HermeticMcpSession`.
    """
    if config is None:
        config = rig_config(project_root or tmp_path)
        pin_switch(config, switch)
    overrides = OverrideStore(tmp_path / 'overrides.db')
    for task_id in pinned:
        overrides.set_override(str(config.project_root), task_id, pinned=True)
    store = EventStore(tmp_path / 'runs.db', 'run-1')
    scheduler = schedulers.own(Scheduler(
        config,
        mcp_session=mcp_session if mcp_session is not None else HermeticMcpSession(),
        wall_time_source=lambda: FIXED_DT,
        time_source=time_source,
        event_store=store,
        override_store=overrides,
    ))
    if escalations is not None:
        scheduler.escalation_queue = EscalationQueue(escalations)
    scheduler.finish_startup()
    monkeypatch.setattr(scheduler, 'set_task_status', AsyncMock())
    return Rig(scheduler=scheduler, store=store)


def offer(scheduler: Scheduler, *tasks: dict) -> None:
    scheduler.get_tasks = AsyncMock(return_value=list(tasks))


def store_rows(scheduler: Scheduler, *rows: dict, statuses: dict[str, str] | None = None) -> None:
    """The store as it stands now, as the re-read of a claimed winner sees it.

    Only a test marked ``real_dispatch_row_refresh`` re-reads through it.
    """
    by_id = {str(row['id']): copy.deepcopy(row) for row in rows}
    known = dict(statuses or {})

    async def read_task(task_id: str) -> TaskRead:
        row = by_id.get(task_id)
        return TaskAbsent() if row is None else TaskFound(copy.deepcopy(row))

    async def get_statuses(ids: list[str] | None = None) -> tuple[dict[str, str], Exception | None]:
        return ({i: known[i] for i in (ids if ids is not None else known) if i in known}, None)

    scheduler.read_task = AsyncMock(side_effect=read_task)
    scheduler.get_statuses = AsyncMock(side_effect=get_statuses)


def running(task_id: str, *files: str, dependencies: tuple[str, ...] = ()) -> dict:
    task = make_task(task_id, 'medium', list(files), status='in-progress')
    task['dependencies'] = list(dependencies)
    return task


def pending(task_id: str, *files: str, priority: str = 'high') -> dict:
    return make_task(task_id, priority, list(files))


def acquired_rows(store: EventStore, task_id: str) -> list[dict]:
    return [
        event['data']
        for event in store.fetch_events_by_type(EventType.lock_acquired)
        if event['task_id'] == task_id
    ]


def released_rows(store: EventStore, task_id: str) -> list[dict]:
    return [
        event['data']
        for event in store.fetch_events_by_type(EventType.lock_released)
        if event['task_id'] == task_id
    ]


async def dispatch(rig: Rig, task: dict, *beside: dict) -> None:
    offer(rig.scheduler, task, *beside)
    assignment = await rig.scheduler.acquire_next()
    assert assignment is not None and assignment.task_id == task['id']
