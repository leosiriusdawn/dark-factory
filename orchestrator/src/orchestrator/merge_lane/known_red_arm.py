"""Whether the known-red arm would take a red verify, and the detached root control mode ``log`` runs for it.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (the red path's arm) and §7 row 48. The
eligibility is one pure function, :func:`arm_decision`, shared by ``log`` now and ``on`` later.
:class:`LogControls` starts a control as a background task of the merge worker, so the worker's
stop() cancels it; it holds no verify host and no lease (K12). This module imports neither
``observation.py`` nor ``verify_failure_outcome.py``: the latter imports it.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol

from shared.merge_evidence import CheckKind, Evidence, VerdictFacts

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.culprit_scan import TreeRun
from orchestrator.merge_lane.known_red import KnownRedBook
from orchestrator.merge_lane.root_control import (
    FileCheck,
    control_run_data,
    file_checks_of,
    run_control,
)

logger = logging.getLogger(__name__)


class ArmRefusal(StrEnum):
    """Why the arm would not take a red verify; checked in this order, the first that holds wins."""

    NO_BOOK = 'no_book'
    NOT_RED = 'not_red'
    BLOCKED = 'blocked'
    INCOMPLETE = 'incomplete'
    NON_TEST_CHECK = 'non_test_check'
    UNMAPPED_IDS = 'unmapped_ids'
    NO_ROOT = 'no_root'
    SCANNED = 'scanned'
    NONE_STALE = 'none_stale'


@dataclass(frozen=True)
class ArmCandidate:
    """One red verify as the arm sees it.

    ``stale_files`` None means every failing file is stale at the root, which holds while the
    schedule's effective mode is not ``on``.
    """

    book_present: bool
    facts: VerdictFacts | None
    red_test_modules: frozenset[str]
    root_commit: str | None
    will_be_scanned: bool
    stale_files: frozenset[str] | None


@dataclass(frozen=True)
class ArmDecision:
    """The checks a control would run, or why there is none."""

    checks: tuple[FileCheck, ...]
    refusal: ArmRefusal | None

    @property
    def takes(self) -> bool:
        return self.refusal is None


def _refused(refusal: ArmRefusal) -> ArmDecision:
    return ArmDecision(checks=(), refusal=refusal)


def _red_refusal(facts: VerdictFacts | None) -> ArmRefusal | None:
    if facts is None or facts.evidence is not Evidence.RED or facts.failing is None:
        return ArmRefusal.NOT_RED
    failing = facts.failing
    if failing.blocker is not None:
        return ArmRefusal.BLOCKED
    if not failing.complete:
        return ArmRefusal.INCOMPLETE
    if any(check.kind is not CheckKind.TEST for check in failing.checks):
        return ArmRefusal.NON_TEST_CHECK
    return None


def arm_decision(candidate: ArmCandidate) -> ArmDecision:
    """Whether the arm takes *candidate*: its FileChecks, or the first refusal in :class:`ArmRefusal` order."""
    if not candidate.book_present:
        return _refused(ArmRefusal.NO_BOOK)
    refusal = _red_refusal(candidate.facts)
    if refusal is not None or candidate.facts is None or candidate.facts.failing is None:
        return _refused(refusal or ArmRefusal.NOT_RED)
    checks = file_checks_of(candidate.facts.failing.checks, candidate.red_test_modules)
    if not checks:
        return _refused(ArmRefusal.UNMAPPED_IDS)
    if candidate.root_commit is None:
        return _refused(ArmRefusal.NO_ROOT)
    if candidate.will_be_scanned:
        return _refused(ArmRefusal.SCANNED)
    stale = candidate.stale_files
    if stale is not None and not any(check.file in stale for check in checks):
        return _refused(ArmRefusal.NONE_STALE)
    return ArmDecision(checks=checks, refusal=None)


class ControlRunner(Protocol):
    """``root_control.py::run_control``'s shape; tests pass a gated fake."""

    async def __call__(
        self,
        git_ops: Any,
        config: Any,
        module_configs: Mapping[str, Any],
        sha: str,
        checks: Collection[FileCheck],
        *,
        budget_secs: float,
    ) -> TreeRun: ...


def control_task_name(root_commit: str) -> str:
    """The background task name of the control of *root_commit*; one runs per root at a time."""
    return f'known-red-control-{root_commit}'


class LogControls:
    """Starts detached root controls in the merge worker's *background_tasks* and records each one."""

    def __init__(self, background_tasks: set[asyncio.Task[Any]], run: ControlRunner = run_control) -> None:
        self._tasks = background_tasks
        self._run = run

    def _running(self, name: str) -> bool:
        return any(task.get_name() == name and not task.done() for task in self._tasks)

    def start(
        self,
        decision: ArmDecision,
        *,
        mode: KnownRedMode,
        git_ops: Any,
        config: Any,
        module_configs: Mapping[str, Any],
        event_store: EventStore | None,
        root_commit: str,
        request_id: str | None,
        task_id: str | None,
        budget_secs: float,
    ) -> bool:
        """Start a control of *decision*'s checks on *root_commit* unless mode is off; True when one started."""
        if mode is KnownRedMode.OFF or not decision.takes:
            return False
        name = control_task_name(root_commit)
        if self._running(name):
            logger.info('known-red: a control of root %s is already running; not starting another', root_commit)
            return False
        task = asyncio.get_running_loop().create_task(
            self._control(
                decision.checks, mode=mode, git_ops=git_ops, config=config, module_configs=module_configs,
                event_store=event_store, root_commit=root_commit, request_id=request_id, task_id=task_id,
                budget_secs=budget_secs,
            ),
            name=name,
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return True

    async def _control(
        self,
        checks: tuple[FileCheck, ...],
        *,
        mode: KnownRedMode,
        git_ops: Any,
        config: Any,
        module_configs: Mapping[str, Any],
        event_store: EventStore | None,
        root_commit: str,
        request_id: str | None,
        task_id: str | None,
        budget_secs: float,
    ) -> None:
        try:
            run = await self._run(git_ops, config, module_configs, root_commit, checks, budget_secs=budget_secs)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning('known-red: the control of root %s failed; no row written', root_commit, exc_info=True)
            return
        data = control_run_data(
            run, checks, mode=mode.value, detached=True, sha=root_commit, request_id=request_id,
            budget_secs=budget_secs, armed=0,
        )
        if event_store is not None:
            await asyncio.to_thread(event_store.emit, EventType.control_run, task_id=task_id, data=data)


@dataclass(frozen=True)
class KnownRedHandles:
    """The book and the worker's control spawner, carried together into a red verify's context."""

    book: KnownRedBook
    controls: LogControls


def known_red_handles(
    book: KnownRedBook | None, background_tasks: set[asyncio.Task[Any]], run: ControlRunner = run_control,
) -> KnownRedHandles | None:
    """The merge worker's bundle over its *background_tasks*; None without a book."""
    return None if book is None else KnownRedHandles(book, LogControls(background_tasks, run=run))


def known_red_status(handles: KnownRedHandles | None, now: datetime) -> dict[str, Any] | None:
    """The lane snapshot's ``known_red`` block: the book's status, or None without a book."""
    return None if handles is None else handles.book.status(now)
