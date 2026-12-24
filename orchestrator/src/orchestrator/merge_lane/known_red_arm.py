"""The known-red arm: what a red merge verify does with main's known reds, in each ``merge_known_red`` mode.

Contract: plans/rotating-merge-test-schedule-prd.md §6.6, §6.7 (the red path's arm) and §7 row 48.
The eligibility is one pure function, :func:`arm_decision`, shared by ``log`` and ``on``.
:func:`take_red` is the arm itself: in ``log`` a detached control that steers nothing, in ``on`` a
control awaited on the root whose answer releases the request (capped by ``release_cap``, past
which one L1 is raised), narrows its blame, or leaves today's path, whose confirming main probe
arms through :func:`arm_from_probe`.
:class:`LogControls` starts a control as a background task of the merge worker, so the worker's
stop() cancels it; it holds no verify host and no lease (K12), so at most
:data:`MAX_RUNNING_CONTROLS` run at once. A start past that cap starts nothing and writes no ``control_run``
row (a row records only a control that ran); it is counted in the known_red block's
``controls.skipped_at_cap`` (:func:`known_red_status`). This module imports neither
``observation.py`` nor ``verify_failure_outcome.py``: the latter imports it.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection, Coroutine, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol

from escalation.categories import EscalationCategory
from shared.merge_evidence import CheckKind, Evidence, VerdictFacts

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.known_red_wire import covered_checks_field
from orchestrator.main_probe_answer import MainProbeVerdict
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import TreeRun
from orchestrator.merge_lane.known_red import (
    ROLE as KNOWN_RED_ROLE,
)
from orchestrator.merge_lane.known_red import (
    ArmEvidence,
    ArmSource,
    KnownRedBook,
    MainRedRelease,
)
from orchestrator.merge_lane.root_control import (
    FileCheck,
    control_run_data,
    failed_twice,
    file_checks_of,
    run_control,
)
from orchestrator.merge_lane.tested_tree import TestedTree
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1
from orchestrator.verify import VerifyResult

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
        git_ops: GitOps,
        config: OrchestratorConfig,
        module_configs: Mapping[str, ModuleConfig],
        sha: str,
        checks: Collection[FileCheck],
        *,
        budget_secs: float,
    ) -> TreeRun: ...


def control_task_name(root_commit: str) -> str:
    """The background task name of the control of *root_commit*; one runs per root at a time."""
    return f'known-red-control-{root_commit}'


#: Controls running at once; each provisions a worktree on the dispatching host and holds no verify host.
MAX_RUNNING_CONTROLS = 2

class LogControls:
    """Starts detached root controls in the merge worker's *background_tasks* and records each one."""

    def __init__(
        self,
        background_tasks: set[asyncio.Task[Any]],
        run: ControlRunner = run_control,
        max_running: int = MAX_RUNNING_CONTROLS,
    ) -> None:
        self._tasks = background_tasks
        self._run = run
        self._max_running = max_running
        self._controls: set[asyncio.Task[Any]] = set()
        self._skipped_at_cap = 0

    @property
    def run(self) -> ControlRunner:
        """The control runner; mode on awaits it under the held lease instead of starting it detached."""
        return self._run

    def status(self) -> dict[str, int]:
        """The known_red block's ``controls``: controls running, the cap, and starts refused at it."""
        return {'running': len(self._live()), 'cap': self._max_running, 'skipped_at_cap': self._skipped_at_cap}

    def _live(self) -> list[asyncio.Task[Any]]:
        return [task for task in self._controls if not task.done()]

    def _running(self, name: str) -> bool:
        return any(task.get_name() == name for task in self._live())

    def _spawn(self, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any]:
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    def _skip(self, root_commit: str) -> None:
        logger.warning(
            'known-red: %d controls already running; not starting the control of root %s',
            self._max_running, root_commit,
        )
        self._skipped_at_cap += 1

    def start(
        self,
        decision: ArmDecision,
        *,
        mode: KnownRedMode,
        git_ops: GitOps,
        config: OrchestratorConfig,
        module_configs: Mapping[str, ModuleConfig],
        event_store: EventStore | None,
        root_commit: str,
        request_id: str | None,
        task_id: str | None,
        budget_secs: float,
    ) -> bool:
        """Start a control of *decision*'s checks on *root_commit* unless mode is off; True when one started.

        A start past :data:`MAX_RUNNING_CONTROLS` starts nothing and writes no ``control_run`` row; it is
        counted in :meth:`status`'s ``skipped_at_cap``, which the known_red block reports.
        """
        if mode is KnownRedMode.OFF or not decision.takes:
            return False
        name = control_task_name(root_commit)
        if self._running(name):
            logger.info('known-red: a control of root %s is already running; not starting another', root_commit)
            return False
        if len(self._live()) >= self._max_running:
            self._skip(root_commit)
            return False
        task = self._spawn(
            self._control(
                decision.checks, mode=mode, git_ops=git_ops, config=config, module_configs=module_configs,
                event_store=event_store, root_commit=root_commit, request_id=request_id, task_id=task_id,
                budget_secs=budget_secs,
            ),
            name=name,
        )
        self._controls.add(task)
        task.add_done_callback(self._controls.discard)
        return True

    async def _control(
        self,
        checks: tuple[FileCheck, ...],
        *,
        mode: KnownRedMode,
        git_ops: GitOps,
        config: OrchestratorConfig,
        module_configs: Mapping[str, ModuleConfig],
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


#: Learns the ancestry of ``(ancestor, descendant)`` pairs before the book is asked them synchronously.
AncestryPrefetch = Callable[[Iterable[tuple[str, str]]], Awaitable[None]]


async def no_prefetch(pairs: Iterable[tuple[str, str]]) -> None:
    """The prefetch of an Ancestry that answers without one, such as a test's fake."""


class WouldScan(Protocol):
    """Whether the culprit scan would take a red of *own_members* over *tree* now
    (``merge_lane/scan_lane.py::ScanQueue.would_scan``)."""

    def __call__(
        self, own_members: int, facts: VerdictFacts | None, tree: TestedTree | None, result: VerifyResult | None,
    ) -> bool: ...


def never_scans(
    own_members: int, facts: VerdictFacts | None, tree: TestedTree | None, result: VerifyResult | None,
) -> bool:
    return False


@dataclass(frozen=True)
class KnownRedHandles:
    """The book, the worker's control spawner, the book's ancestry prefetch and the scan queue's would-scan rule."""

    book: KnownRedBook
    controls: LogControls
    prefetch: AncestryPrefetch = no_prefetch
    would_scan: WouldScan = never_scans


def known_red_handles(
    book: KnownRedBook | None,
    background_tasks: set[asyncio.Task[Any]],
    run: ControlRunner = run_control,
    *,
    prefetch: AncestryPrefetch = no_prefetch,
    would_scan: WouldScan = never_scans,
) -> KnownRedHandles | None:
    """The merge worker's bundle over its *background_tasks*; None without a book."""
    if book is None:
        return None
    return KnownRedHandles(book, LogControls(background_tasks, run=run), prefetch=prefetch, would_scan=would_scan)


def known_red_status(handles: KnownRedHandles | None, now: datetime) -> dict[str, Any] | None:
    """The ``known_red`` block: the book's status plus its ``controls``, or None without a book."""
    if handles is None:
        return None
    return {**handles.book.status(now), 'controls': handles.controls.status()}


# ---------------------------------------------------------------------------
# Mode on: the control awaited on the root, and what its answer does to the red
# ---------------------------------------------------------------------------

#: The sentinel prefix of a request's one release-cap L1; the request id follows it.
RELEASE_CAP_SENTINEL_PREFIX = '__known_red_release_cap__'


@dataclass(frozen=True)
class Release:
    """Every failing check fails on the root and is armed: the request is released, not blamed."""

    release: MainRedRelease


@dataclass(frozen=True)
class BlameOnly:
    """Some failing checks are main's (*armed*); the request is blamed for the rest.

    A main probe runs only for *probe_checks*: the non-collecting checks, when nothing else is left
    to blame. A probe confirming them on main arms them; any other remainder gets no probe.
    """

    armed: tuple[FileCheck, ...]
    probe_checks: tuple[FileCheck, ...] = ()


@dataclass(frozen=True)
class TodaysPath:
    """The red takes today's probe and task fault; a probe confirming it on main arms *probe_checks*."""

    probe_checks: tuple[FileCheck, ...] = ()


ArmResult = Release | BlameOnly | TodaysPath


@dataclass(frozen=True)
class RedAtRoot:
    """One red verify as the on arm sees it: the eligibility input, the tree's tasks and the request."""

    candidate: ArmCandidate
    member_task_ids: frozenset[str]
    request_id: str | None
    task_id: str | None


@dataclass(frozen=True)
class ArmPorts:
    """Where the on arm runs its control and writes its rows."""

    git_ops: GitOps
    config: OrchestratorConfig
    module_configs: Mapping[str, ModuleConfig]
    event_store: EventStore | None
    escalation_queue: Any


def _collects(check: FileCheck) -> bool:
    return '::' in check.test_id


def _mapped_checks(candidate: ArmCandidate) -> tuple[FileCheck, ...]:
    facts = candidate.facts
    if facts is None or facts.failing is None:
        return ()
    return file_checks_of(facts.failing.checks, candidate.red_test_modules) or ()


async def _emit(ports: ArmPorts, event_type: EventType, task_id: str | None, data: dict[str, Any]) -> None:
    if ports.event_store is not None:
        await asyncio.to_thread(ports.event_store.emit, event_type, task_id=task_id, data=data)


async def take_red(
    handles: KnownRedHandles | None, red: RedAtRoot, *, settings: MergeKnownRedConfig, ports: ArmPorts,
) -> ArmResult:
    """What the known-red arm does with one red verify, in first-match order (PRD §6.7).

    Mode off or no book: today's path. Mode log: B1's detached control, then today's path. Mode on:
    a refused red takes today's path; checks the tree owns, or that do not collect, are never
    controlled; the rest run on the root under the held lease and those that fail twice are armed.
    """
    if handles is None or settings.mode is KnownRedMode.OFF:
        return TodaysPath()
    decision = arm_decision(red.candidate)
    root = red.candidate.root_commit
    if settings.mode is KnownRedMode.LOG:
        if root is not None:
            handles.controls.start(
                decision, mode=settings.mode, git_ops=ports.git_ops, config=ports.config,
                module_configs=ports.module_configs, event_store=ports.event_store, root_commit=root,
                request_id=red.request_id, task_id=red.task_id, budget_secs=settings.root_control_budget_secs,
            )
        return TodaysPath()
    probe_checks = _mapped_checks(red.candidate)
    if not decision.takes or root is None or handles.book.storming_now():
        return TodaysPath(probe_checks)
    return await _on_arm(
        handles, red, decision.checks, root, settings=settings, ports=ports, probe_checks=probe_checks,
    )


async def _on_arm(
    handles: KnownRedHandles,
    red: RedAtRoot,
    checks: tuple[FileCheck, ...],
    root: str,
    *,
    settings: MergeKnownRedConfig,
    ports: ArmPorts,
    probe_checks: tuple[FileCheck, ...],
) -> ArmResult:
    own = handles.book.owned_by(red.member_task_ids) & frozenset(checks)
    candidates = tuple(check for check in checks if check not in own and _collects(check))
    blamed_without_control = len(candidates) < len(checks)
    armed = await _control_and_arm(handles, red, candidates, root, settings=settings, ports=ports)
    if not armed:
        return BlameOnly(armed=()) if own else TodaysPath(probe_checks)
    if blamed_without_control or len(armed) < len(checks):
        return BlameOnly(armed=armed, probe_checks=_left_to_probe(checks, own, candidates, armed))
    return await _release(handles, red, armed, root, settings=settings, ports=ports, probe_checks=probe_checks)


def _left_to_probe(
    checks: tuple[FileCheck, ...], own: frozenset[FileCheck], candidates: tuple[FileCheck, ...],
    armed: tuple[FileCheck, ...],
) -> tuple[FileCheck, ...]:
    """The non-collecting checks of *checks*, when they are all the arm left blamed; else nothing."""
    if own or len(armed) < len(candidates):
        return ()
    return tuple(check for check in checks if not _collects(check))


async def _control_and_arm(
    handles: KnownRedHandles,
    red: RedAtRoot,
    candidates: tuple[FileCheck, ...],
    root: str,
    *,
    settings: MergeKnownRedConfig,
    ports: ArmPorts,
) -> tuple[FileCheck, ...]:
    """Run *candidates* on *root*, arm those that failed twice, write the control_run row; the checks open after."""
    if not candidates:
        return ()
    book = handles.book
    await handles.prefetch([(root, entry.first_red_sha) for entry in book.open() if entry.check in candidates])
    budget = settings.root_control_budget_secs
    try:
        run = await handles.controls.run(
            ports.git_ops, ports.config, ports.module_configs, root, candidates, budget_secs=budget,
        )
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.warning('known-red: the control of root %s failed; the red takes today\'s path', root, exc_info=True)
        return ()
    failed = failed_twice(run, candidates) if run.problem is None else frozenset()
    if failed:
        await book.arm(
            sorted(failed, key=lambda check: (check.file, check.test_id)), first_red_sha=root,
            source=ArmSource.ROOT_CONTROL, evidence=ArmEvidence.of_control(run, candidates, root),
        )
    open_checks = {entry.check for entry in book.open()}
    armed = tuple(check for check in candidates if check in failed and check in open_checks)
    data = control_run_data(
        run, candidates, mode=KnownRedMode.ON.value, detached=False, sha=root, request_id=red.request_id,
        budget_secs=budget, armed=len(armed),
    )
    await _emit(ports, EventType.control_run, red.task_id, data)
    return armed


async def _release(
    handles: KnownRedHandles,
    red: RedAtRoot,
    armed: tuple[FileCheck, ...],
    root: str,
    *,
    settings: MergeKnownRedConfig,
    ports: ArmPorts,
    probe_checks: tuple[FileCheck, ...],
) -> ArmResult:
    """Release the request unless it is past ``release_cap``; past it, one L1 for the request and today's path."""
    request_id = red.request_id or red.task_id or ''
    count = await handles.book.note_release(request_id)
    if count > settings.release_cap:
        await asyncio.to_thread(file_sentinel_l1, ports.escalation_queue, _release_cap_l1(red, count, settings))
        return TodaysPath(probe_checks)
    first_red = next(
        (entry.first_red_sha for entry in handles.book.open() if entry.check == armed[0]), root,
    )
    await _emit(ports, EventType.merge_main_red_release, red.task_id, main_red_release_data(
        request_id=red.request_id, task_id=red.task_id, checks=armed, first_red_sha=first_red, root_sha=root,
        source=ArmSource.ROOT_CONTROL, release_count=count,
    ))
    return Release(MainRedRelease(checks=armed, first_red_sha=first_red))


def main_red_release_data(
    *,
    request_id: str | None,
    task_id: str | None,
    checks: Sequence[FileCheck],
    first_red_sha: str,
    root_sha: str,
    source: ArmSource,
    release_count: int,
) -> dict[str, Any]:
    """The ``merge_main_red_release`` row of one release past *checks*, whichever path released it."""
    listed = covered_checks_field(check.covered for check in checks)
    return {
        'request_id': request_id,
        'task_id': task_id,
        'checks': listed['checks'],
        'checks_overflow': listed['overflow'],
        'first_red_sha': first_red_sha,
        'root_sha': root_sha,
        'source': source.value,
        'release_count': release_count,
    }


def _release_cap_l1(red: RedAtRoot, count: int, settings: MergeKnownRedConfig) -> SentinelL1:
    return SentinelL1(
        sentinel=f'{RELEASE_CAP_SENTINEL_PREFIX}{red.request_id or red.task_id}',
        category=EscalationCategory.KNOWN_RED_RELEASE_CAP.value,
        summary=f'Task {red.task_id}: released past known-red checks {count - 1} times; now blamed as a red',
        detail=f'Merge request {red.request_id} of task {red.task_id} failed only on checks main already fails, '
        f'and was released {settings.release_cap} times (merge_known_red.release_cap). This red takes the '
        'ordinary path instead: a main that stays red this long, or a request that keeps landing on it, '
        'needs a look.',
        suggested_action='Check the known-red book (orchestrator known-red list) and the fix task of these checks.',
        agent_role=KNOWN_RED_ROLE,
    )


async def arm_confirmed(
    book: KnownRedBook,
    checks: Iterable[FileCheck],
    sha: str,
    *,
    source: ArmSource,
    fix_task_id: str | None = None,
    last_green_sha: str | None = None,
) -> None:
    """Arm *checks*, each already proven to fail twice on main commit *sha* by *source* (K1).

    A check that does not collect is recorded with ``collects=False``: owned, never covered.
    """
    listed = tuple(dict.fromkeys(checks))
    proof = ArmEvidence(sha=sha, failed_twice=frozenset(listed))
    for collects in (True, False):
        group = [check for check in listed if _collects(check) is collects]
        if group:
            await book.arm(
                group, first_red_sha=sha, source=source, evidence=proof, collects=collects,
                fix_task_id=fix_task_id, last_green_sha=last_green_sha,
            )


async def arm_from_probe(
    book: KnownRedBook, checks: Iterable[FileCheck], verdict: MainProbeVerdict, fix_task_id: str | None,
) -> None:
    """Arm those of *checks* the confirming *verdict* saw failing on main, owned by *fix_task_id* (PRD §6.6).

    Only a check one of whose printed spellings is in ``verdict.failing_on_main`` is armed, on
    ``verdict.main_sha``; none is when none matches. Main's probe run is K1's first failure. Its second is the
    3597 confirm gate's isolated re-run only when the gate could run one: an unconfirmable gate still leaves the
    verdict PREEXISTING, so a check can be armed here on one main run.
    """
    seen = [check for check in checks if check.covered.node_ids & verdict.failing_on_main]
    await arm_confirmed(book, seen, verdict.main_sha, source=ArmSource.PROBE, fix_task_id=fix_task_id)
