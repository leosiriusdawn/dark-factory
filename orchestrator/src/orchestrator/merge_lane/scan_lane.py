"""The lane's culprit scans: which red batch is scanned, one scan at a time, and how its verdict is applied.

plans/merge-pool-batches-prd.md 6.4. ``ScanQueue`` is the lane's single owner
of running scans. The merger hands it each dispatched entry's verdict as an
``EntryVerdict``; a red batch it can scan begins a scan in the batch state,
and the queue runs open scans one at a time through a ``ScanRunner``
(``CulpritScanRunner`` over ``culprit_scan.run_scan`` in production). A
scan's verdict is first read through the known-red book (an await), then
applied to the batch state in one step with no await; a ``merge_scan`` row
records it, and the merger is woken. A supervisor abandons a scan whose
run dies or outlives twice its trees' budget; an open scan reached while
``scan`` is off is abandoned unrun; a scan the lane's shutdown interrupts
stays open and runs again after the restart (S3); a drain that dies turns
scanning off until the restart and files one L1. When the root
fails, the main-health probe is spawned for the owner, from the verify result
kept in memory beside the scan. In ``merge_known_red`` mode on, the root's
twice-failed checks are armed in the known-red book (source SCAN), no probe
runs for them, and a release only those checks explain is not counted
(``merge_lane/scan_known_red.py``).
"""
from __future__ import annotations

import asyncio
import dataclasses
import functools
import logging
import uuid
from collections.abc import Callable, Mapping, Sequence
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Protocol

from shared.merge_evidence import Check, Evidence, VerdictFacts

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import batch_rule, wire
from orchestrator.merge_lane.batch_rule import Rates
from orchestrator.merge_lane.batch_state import (
    BatchState,
    EntryVerdict,
    check_from_wire,
    scan_route,
    scan_verdict_from_wire,
    scan_verdict_to_wire,
)
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    FailureEvidence,
    MemberVerdict,
    ScanInput,
    ScanInputViolation,
    ScanVerdict,
    TreeProblem,
    TreeRun,
    attribute,
    run_scan,
    scan_input,
)
from orchestrator.merge_lane.known_red import ArmSource, KnownRedBook
from orchestrator.merge_lane.known_red_arm import main_red_release_data
from orchestrator.merge_lane.ports import ClockPort, EscalationPort
from orchestrator.merge_lane.root_control import result_red_test_modules
from orchestrator.merge_lane.scan_known_red import scan_book_outcome
from orchestrator.merge_lane.tested_tree import TestedTree
from orchestrator.merge_lane.types import EscalationRecord, MergeRequest
from orchestrator.verify import VerifyResult

logger = logging.getLogger('orchestrator.merge_lane')

__all__ = [
    'AUTO_OFF_TASK_ID',
    'AbandonReason',
    'CulpritScanRunner',
    'ESCALATION_TASK_ID',
    'MergeScanRecord',
    'ScanEnd',
    'ScanProbe',
    'ScanQueue',
    'ScanRunner',
    'ScanTreeRecord',
    'UNSETTLED_STREAK',
    'merge_scan_data',
    'read_merge_scan',
    'scan_candidate',
]


class ScanEnd(StrEnum):
    APPLIED = 'applied'
    ABANDONED = 'abandoned'


class AbandonReason(StrEnum):
    DIED = 'died'
    CANCELLED = 'cancelled'
    OVERRAN = 'overran'
    SCAN_OFF = 'scan_off'


#: Scans in a row that neither convict nor clear a member before one L1 is filed.
UNSETTLED_STREAK = 20
#: The task id the scan queue's L1 is filed under.
ESCALATION_TASK_ID = '__merge_scan__'
#: The task id of the L1 filed while ``scan: auto`` is off by the tree cost.
AUTO_OFF_TASK_ID = '__merge_scan_auto_off__'
#: What a settle-failure L1 says of the scan, by how the scan ended.
_SETTLE_FAILURE_ENDS: Mapping[ScanEnd, str] = MappingProxyType({
    ScanEnd.ABANDONED: 'The scan was abandoned and its members take the fallback.',
    ScanEnd.APPLIED: "The scan's verdict had already been applied, so its members stand as it left them.",
})
_SETTLE_FAILURE_TAIL = (
    ' The drain carries on with the next scan; later settle failures before the next restart are logged, '
    'not filed. The orchestrator log holds the traceback.'
)


class _Abandoned(Exception):
    def __init__(self, reason: AbandonReason) -> None:
        super().__init__(reason.value)
        self.reason = reason


def _tree_count(scan: ScanInput) -> int:
    controls = 2 if scan.base_commit == scan.root_commit else 3
    return controls + len(scan.members)


def _settles(verdict: ScanVerdict) -> bool:
    """Whether the verdict convicts or clears a member."""
    return any(v in (MemberVerdict.CULPRIT, MemberVerdict.CLEARED) for v in verdict.members.values())


def _shutting_down() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


@dataclasses.dataclass(frozen=True)
class ScanProbe:
    """The main-health probe a scan spawns for its batch's owner when the root fails."""

    owner: MergeRequest
    result: VerifyResult
    origin_is_local: bool


class ScanRunner(Protocol):
    """Runs one scan's trees, and removes scan worktrees no live process owns."""

    async def run(self, scan: ScanInput, *, tree_budget_secs: float, concurrency: int) -> tuple[TreeRun, ...]: ...

    async def reclaim_leaked(self) -> None: ...


@dataclasses.dataclass(frozen=True)
class CulpritScanRunner:
    """The production ``ScanRunner``: ``culprit_scan.run_scan`` over the project's full module set."""

    git_ops: GitOps
    config: OrchestratorConfig

    async def run(self, scan: ScanInput, *, tree_budget_secs: float, concurrency: int) -> tuple[TreeRun, ...]:
        return await run_scan(
            self.git_ops, self.config, self.config.module_configs_or_empty, scan,
            tree_budget_secs=tree_budget_secs, concurrency=concurrency,
        )

    async def reclaim_leaked(self) -> None:
        await self.git_ops.reclaim_leaked(WorktreeKind.CULPRIT_SCAN)


#: The observation id of a candidate built only to be asked about (``ScanQueue.would_scan``), never begun.
_ASKED_OBSERVATION_ID = 'would-scan'


def scan_candidate(verdict: EntryVerdict, observation_id: str) -> ScanInput | None:
    """The scan of *verdict*'s red under *observation_id*, or None when it cannot be scanned."""
    if verdict.passed:
        return None
    return _candidate(verdict.facts, verdict.tree, verdict.result, observation_id)


def _candidate(
    facts: VerdictFacts | None, tree: TestedTree | None, result: VerifyResult | None, observation_id: str,
) -> ScanInput | None:
    if tree is None or facts is None:
        return None
    if facts.evidence is not Evidence.RED or facts.failing is None:
        return None
    try:
        return scan_input(observation_id, tree, facts.failing, red_test_modules=result_red_test_modules(result))
    except ScanInputViolation:
        return None


def _statuses_to_wire(statuses: Mapping[Check, CheckStatus]) -> list[dict[str, Any]]:
    return [{'check': check.to_event_data(), 'status': status.value} for check, status in statuses.items()]


def _run_to_wire(run: TreeRun) -> dict[str, Any]:
    return {
        'tree': run.tree,
        'statuses': _statuses_to_wire(run.statuses),
        'confirm': _statuses_to_wire(run.confirm),
        'secs': run.secs,
        'problem': None if run.problem is None else run.problem.value,
    }


def merge_scan_data(
    scan: ScanInput,
    *,
    outcome: ScanEnd,
    reason: str | None,
    runs: Sequence[TreeRun],
    verdict: ScanVerdict | None,
    waited_secs: float | None,
    probe: bool,
) -> dict[str, Any]:
    """The ``merge_scan`` row of one scan applied or abandoned."""
    return {
        'observation_id': scan.observation_id,
        'request_ids': [m.request_id for m in scan.members],
        'outcome': outcome.value,
        'reason': reason,
        'trees': [_run_to_wire(run) for run in runs],
        'verdict': None if verdict is None else scan_verdict_to_wire(verdict),
        'waited_secs': waited_secs,
        'probe': probe,
    }


@dataclasses.dataclass(frozen=True)
class ScanTreeRecord:
    """One scanned tree as its ``merge_scan`` row records it: a ``TreeRun`` less its failure evidence."""

    tree: str
    statuses: Mapping[Check, CheckStatus]
    confirm: Mapping[Check, CheckStatus]
    secs: float
    problem: TreeProblem | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'statuses', MappingProxyType(dict(self.statuses)))
        object.__setattr__(self, 'confirm', MappingProxyType(dict(self.confirm)))


@dataclasses.dataclass(frozen=True)
class MergeScanRecord:
    """A ``merge_scan`` row read back: the scan it records, how it ended and why, its verdict and each tree."""

    observation_id: str
    request_ids: tuple[str, ...]
    outcome: ScanEnd
    reason: AbandonReason | None
    verdict: ScanVerdict | None
    trees: tuple[ScanTreeRecord, ...]
    waited_secs: float | None
    probe: bool

    @property
    def tree_secs(self) -> tuple[float, ...]:
        return tuple(tree.secs for tree in self.trees)


def _statuses_from_wire(row: Mapping[str, Any], at: str, key: str) -> dict[Check, CheckStatus]:
    where = wire.path(at, key)
    statuses: dict[Check, CheckStatus] = {}
    for i, raw in enumerate(wire.field(row, at, key, list)):
        entry_at = f'{where}[{i}]'
        entry = wire.mapping(raw, entry_at)
        check = check_from_wire(wire.field(entry, entry_at, 'check', dict), wire.path(entry_at, 'check'))
        statuses[check] = wire.member(CheckStatus, entry, entry_at, 'status')
    return statuses


def _run_from_wire(data: object, at: str) -> ScanTreeRecord:
    """The tree ``_run_to_wire`` wrote, read at *at*."""
    row = wire.mapping(data, at)
    problem = wire.field(row, at, 'problem', str, optional=True)
    return ScanTreeRecord(
        tree=wire.field(row, at, 'tree', str),
        statuses=_statuses_from_wire(row, at, 'statuses'),
        confirm=_statuses_from_wire(row, at, 'confirm'),
        secs=wire.seconds(row, at, 'secs'),
        problem=None if problem is None else wire.member(TreeProblem, row, at, 'problem'),
    )


def _optional_seconds(row: Mapping[str, Any], at: str, key: str) -> float | None:
    """*row*'s *key* as seconds, or None when it is null."""
    if key in row and row[key] is None:
        return None
    return wire.seconds(row, at, key)


def read_merge_scan(data: object) -> MergeScanRecord:
    """The row ``merge_scan_data`` wrote; ``MergeEvidenceDecodeError`` names a bad field."""
    row = wire.mapping(data, '')
    verdict = wire.field(row, '', 'verdict', dict, optional=True)
    reason = wire.field(row, '', 'reason', str, optional=True)
    return MergeScanRecord(
        observation_id=wire.field(row, '', 'observation_id', str),
        request_ids=tuple(wire.strings(row, '', 'request_ids')),
        outcome=wire.member(ScanEnd, row, '', 'outcome'),
        reason=None if reason is None else wire.member(AbandonReason, row, '', 'reason'),
        verdict=None if verdict is None else scan_verdict_from_wire(verdict, 'verdict'),
        trees=tuple(_run_from_wire(tree, f'trees[{i}]') for i, tree in enumerate(wire.field(row, '', 'trees', list))),
        waited_secs=_optional_seconds(row, '', 'waited_secs'),
        probe=wire.field(row, '', 'probe', bool),
    )


def _evidenced(verdict: ScanVerdict, runs: Sequence[TreeRun]) -> tuple[ScanVerdict, dict[str, FailureEvidence]]:
    """*verdict* with each culprit whose tree recorded no failure evidence taking the fallback instead."""
    failures = {run.tree: run.failure for run in runs if run.failure is not None}
    members = {
        rid: MemberVerdict.FALLBACK if v is MemberVerdict.CULPRIT and rid not in failures else v
        for rid, v in verdict.members.items()
    }
    culprits = [rid for rid, v in members.items() if v is MemberVerdict.CULPRIT]
    kept = dataclasses.replace(
        verdict, members=members,
        culprit_checks={rid: checks for rid, checks in verdict.culprit_checks.items() if rid in culprits},
    )
    return kept, {rid: failures[rid] for rid in culprits}


def _no_book() -> KnownRedBook | None:
    return None


class ScanQueue:
    """The lane's scans: begun from red batches, run one at a time, applied to the batch state."""

    def __init__(
        self,
        *,
        batch_state: BatchState,
        runner: ScanRunner | None,
        settings: MergeEvidenceConfig,
        rates: Callable[[], Rates],
        event_store: EventStore | None,
        escalations: EscalationPort,
        clock: ClockPort,
        wake: Callable[[], None],
        spawn_probe: Callable[[ScanProbe], None],
        background_tasks: set[asyncio.Task[Any]],
        known_red_book: Callable[[], KnownRedBook | None] = _no_book,
    ) -> None:
        self._batch_state = batch_state
        self._runner = runner
        self._settings = settings
        self._rates = rates
        self._event_store = event_store
        self._escalations = escalations
        self._clock = clock
        self._wake = wake
        self._spawn_probe = spawn_probe
        self._background_tasks = background_tasks
        self._known_red_book = known_red_book
        self._ready = asyncio.Event()
        self._running: str | None = None
        self._begun_at: dict[str, float] = {}
        self._probe_for: dict[str, ScanProbe] = {}
        self._unsettled = 0
        self._drain_task: asyncio.Task[None] | None = None
        self._settle_failure_filed = False

    # -- reads ---------------------------------------------------------------

    @property
    def scanning(self) -> bool:
        """Whether a red batch is scanned now: a runner exists, its drain has not ended outside ``stop``
        (died, or cancelled by another owner), and the scan mode, at the fitted tree cost, says so."""
        return self._scanning_at(self._rates())

    def _scanning_at(self, rates: Rates) -> bool:
        return self._can_scan and batch_rule.scanning(
            self._settings.scan, rates, max_tree_cost=self._settings.scan_max_tree_cost,
        )

    @property
    def _can_scan(self) -> bool:
        """A runner exists and the drain has not ended outside ``stop`` since the last ``start``."""
        return self._runner is not None and not self._drain_died

    @property
    def _drain_died(self) -> bool:
        """The drain task has ended without ``stop``: it died, or another owner cancelled it.

        ``stop`` drops the task before cancelling it, so a stop never reads as a death.
        """
        return self._drain_task is not None and self._drain_task.done()

    @property
    def waiting(self) -> tuple[ScanInput, ...]:
        """The open scans not running, in begin order."""
        return tuple(s for s in self._batch_state.open_scans() if s.observation_id != self._running)

    @property
    def busy(self) -> bool:
        return len(self.waiting) >= self._settings.scan_queue_max

    def would_scan(
        self, own_members: int, facts: VerdictFacts | None, tree: TestedTree | None, result: VerifyResult | None,
    ) -> bool:
        """Whether ``note_verdict`` would begin a scan of this red now: the rule the known-red arm defers to
        (plans/rotating-merge-test-schedule-prd.md §6.7 'will not be scanned')."""
        scanning = self.scanning
        busy = self.busy
        candidate = _candidate(facts, tree, result, _ASKED_OBSERVATION_ID) if scanning else None
        route = scan_route(own_members, False, facts, candidate, scanning=scanning, busy=busy)
        return isinstance(route, ScanInput)

    def snapshot(self) -> list[dict[str, Any]]:
        """The open scans in begin order, each with its request ids and whether it runs."""
        return [
            {
                'observation_id': s.observation_id,
                'request_ids': [m.request_id for m in s.members],
                'running': s.observation_id == self._running,
            }
            for s in self._batch_state.open_scans()
        ]

    # -- the merger's call ---------------------------------------------------

    def note_verdict(self, verdict: EntryVerdict) -> bool:
        """Settle *verdict* in the batch state; True when it began a scan, which the drain then runs."""
        observation_id = verdict.observation_id or uuid.uuid4().hex
        rates = self._rates()
        scanning = self._scanning_at(rates)
        self._alarm_if_auto_off(rates, scanning=scanning)
        began = self._batch_state.note_verdict(
            verdict.members, passed=verdict.passed, facts=verdict.facts, observation_id=observation_id,
            scan=scan_candidate(verdict, observation_id) if scanning else None,
            scanning=scanning, scan_busy=self.busy,
        )
        if began:
            self._begun_at[observation_id] = self._clock.monotonic()
            if verdict.result is not None:
                self._probe_for[observation_id] = ScanProbe(verdict.owner, verdict.result, verdict.origin_is_local)
            self._ready.set()
        return began

    def _alarm_if_auto_off(self, rates: Rates, *, scanning: bool) -> None:
        """File the auto-off L1 when the queue can scan and ``auto`` is off by the tree cost."""
        if self._can_scan and self._settings.scan == 'auto' and not scanning:
            self._file_auto_off(rates)

    def _file_auto_off(self, rates: Rates) -> None:
        """One L1 while ``auto`` is off by the tree cost, unless one is open; a failure is logged, never raised."""
        try:
            if self._escalations.has_open_l1(AUTO_OFF_TASK_ID, category='infra_issue'):
                return
        except Exception:
            logger.error('merge scan queue: probing for an open auto-off L1 raised', exc_info=True)
            return
        self._file_l1(
            f'merge culprit scans are off under scan: auto: a scanned tree costs '
            f'{rates.scan_tree_cost:.3g} of a verify, above scan_max_tree_cost '
            f'{self._settings.scan_max_tree_cost:g} (fitted over {rates.n.scan_tree_cost} trees)',
            'Red batches now take the fallback: their members verify alone instead of being scanned '
            'for their culprit. No tree is scanned while scanning is off, so the numerator of the tree cost '
            '(mean scanned-tree seconds) stops moving; only its denominator (mean passed-verify seconds) '
            'still moves, so auto will rarely turn back on by itself.',
            'Decide whether scanning pays in this project: set merge_evidence.scan to on (scan whatever '
            'a tree costs) or off (always take the fallback), and apply it with reload_config.',
            task_id=AUTO_OFF_TASK_ID,
        )

    def _file_l1(self, summary: str, detail: str, action: str, *, task_id: str = ESCALATION_TASK_ID) -> None:
        """File one level-1 infra_issue; a failure to file is logged, never raised."""
        try:
            self._escalations.file(EscalationRecord(
                task_id=task_id,
                agent_role='orchestrator-merge-scan',
                severity='blocking',
                level=1,
                category='infra_issue',
                summary=summary,
                detail=detail,
                suggested_action=action,
            ))
        except Exception:
            logger.error('merge scan queue: filing the L1 %r raised', summary, exc_info=True)

    # -- lifetime ------------------------------------------------------------

    def start(self) -> None:
        """Run the drain in the background, open scans first; with no runner nothing is ever scanned."""
        if self._runner is None or self._drain_task is not None:
            return
        self._settle_failure_filed = False
        self._drain_task = asyncio.create_task(self._drain(self._runner), name='merge-scan-queue')
        self._background_tasks.add(self._drain_task)
        self._drain_task.add_done_callback(self._background_tasks.discard)
        self._drain_task.add_done_callback(self._on_drain_done)

    async def stop(self) -> None:
        task, self._drain_task = self._drain_task, None
        if task is None:
            return
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    def _on_drain_done(self, task: asyncio.Task[None]) -> None:
        """A drain that raised: log it, file one L1, and wake the merger, which now reads ``scanning`` off."""
        if task.cancelled():
            return
        exc = task.exception()
        logger.error('merge scan queue: the drain died; scanning is off until a restart', exc_info=exc)
        self._file_l1(
            'merge culprit scans: the scan drain died, so scanning is off until the orchestrator restarts',
            f'The drain running the scans raised {type(exc).__name__}: {exc}. Until the orchestrator restarts, '
            'red batches take the fallback: their members verify alone instead of being scanned for their '
            'culprit. Scans still open when it died stay open and run again after the restart.',
            'Read the traceback in the orchestrator log, then restart the orchestrator.',
        )
        self._wake()

    # -- the drain -----------------------------------------------------------

    async def _drain(self, runner: ScanRunner) -> None:
        try:
            await runner.reclaim_leaked()
        except Exception:
            logger.warning('merge scan queue: reclaiming leaked scan worktrees failed', exc_info=True)
        while True:
            scan = next(iter(self._batch_state.open_scans()), None)
            if scan is None:
                self._ready.clear()
                await self._ready.wait()
            elif self.scanning:
                await self._run_one(runner, scan)
            else:
                self._abandon(scan, AbandonReason.SCAN_OFF, self._waited(scan.observation_id))

    async def _run_one(self, runner: ScanRunner, scan: ScanInput) -> None:
        waited = self._waited(scan.observation_id)
        self._running = scan.observation_id
        try:
            runs = await self._supervised(runner, scan)
        except _Abandoned as abandoned:
            settle = functools.partial(self._settle_abandoned, scan, abandoned.reason, waited)
            attempted = ScanEnd.ABANDONED
        else:
            settle = functools.partial(self._apply, scan, runs, waited)
            attempted = ScanEnd.APPLIED
        finally:
            self._running = None
        try:
            await settle()
        except Exception:
            self._contain_settle_failure(scan, attempted)

    async def _settle_abandoned(self, scan: ScanInput, reason: AbandonReason, waited: float | None) -> None:
        self._abandon(scan, reason, waited)

    def _contain_settle_failure(self, scan: ScanInput, attempted: ScanEnd) -> None:
        """Abandon *scan* if settling it as *attempted* left it open, so the drain moves on; one L1 per start.

        The L1 says how the scan ended. Raises only when the scan cannot be
        abandoned either: the drain would otherwise run it forever.
        """
        logger.error('merge scan %s: settling the scan raised', scan.observation_id, exc_info=True)
        self._probe_for.pop(scan.observation_id, None)
        ended = attempted
        if self._is_open(scan.observation_id):
            self._batch_state.abandon_scan(scan.observation_id)
            ended = ScanEnd.ABANDONED
        if not self._settle_failure_filed:
            self._settle_failure_filed = True
            self._file_l1(
                f'merge culprit scan {scan.observation_id}: settling its verdict raised',
                _SETTLE_FAILURE_ENDS[ended] + _SETTLE_FAILURE_TAIL,
                'Read the traceback beside this scan id in the orchestrator log.',
            )
        self._wake()

    def _is_open(self, observation_id: str) -> bool:
        return any(s.observation_id == observation_id for s in self._batch_state.open_scans())

    async def _supervised(self, runner: ScanRunner, scan: ScanInput) -> tuple[TreeRun, ...]:
        """The scan's runs; ``_Abandoned`` when the run died, was cancelled or overran.

        The lane's own shutdown cancels the run and re-raises, leaving the scan open.
        """
        budget = self._settings.scan_tree_budget_secs
        child = asyncio.create_task(
            runner.run(scan, tree_budget_secs=budget, concurrency=self._settings.scan_concurrency),
            name=f'merge-scan-{scan.observation_id}',
        )
        try:
            async with self._clock.deadline(budget * 2 * _tree_count(scan)):
                return await child
        except TimeoutError:
            raise _Abandoned(AbandonReason.OVERRAN if child.cancelled() else AbandonReason.DIED) from None
        except asyncio.CancelledError:
            if _shutting_down():
                raise
            raise _Abandoned(AbandonReason.CANCELLED) from None
        except Exception:
            logger.warning('merge scan %s: the run raised', scan.observation_id, exc_info=True)
            raise _Abandoned(AbandonReason.DIED) from None
        finally:
            if not child.done():
                child.cancel()
                await asyncio.wait([child])

    def _waited(self, observation_id: str) -> float | None:
        begun = self._begun_at.pop(observation_id, None)
        return None if begun is None else self._clock.monotonic() - begun

    async def _apply(self, scan: ScanInput, runs: Sequence[TreeRun], waited: float | None) -> None:
        verdict, evidence = _evidenced(attribute(scan, runs), runs)
        outcome = await scan_book_outcome(self._known_red_book(), scan, runs, verdict)
        self._batch_state.apply_scan(scan.observation_id, verdict, evidence, uncounted=outcome.uncounted)
        kept = self._probe_for.pop(scan.observation_id, None)
        probe = kept if outcome.probes(verdict) else None
        self._write(merge_scan_data(
            scan, outcome=ScanEnd.APPLIED, reason=None, runs=runs, verdict=verdict, waited_secs=waited,
            probe=probe is not None,
        ))
        for release in outcome.releases:
            self._emit(EventType.merge_main_red_release, main_red_release_data(
                request_id=release.request_id, task_id=None, checks=release.checks,
                first_red_sha=release.first_red_sha, root_sha=release.root_sha, source=ArmSource.SCAN,
                release_count=release.release_count,
            ))
        self._note_streak(settled=_settles(verdict))
        if probe is not None:
            self._spawn_probe(probe)
        self._wake()

    def _abandon(self, scan: ScanInput, reason: AbandonReason, waited: float | None) -> None:
        self._batch_state.abandon_scan(scan.observation_id)
        self._probe_for.pop(scan.observation_id, None)
        self._write(merge_scan_data(
            scan, outcome=ScanEnd.ABANDONED, reason=reason.value, runs=(), verdict=None, waited_secs=waited,
            probe=False,
        ))
        if reason is not AbandonReason.SCAN_OFF:
            self._note_streak(settled=False)
        self._wake()

    def _note_streak(self, *, settled: bool) -> None:
        if settled:
            self._unsettled = 0
            return
        self._unsettled += 1
        if self._unsettled == UNSETTLED_STREAK:
            self._file_l1(
                f'merge culprit scans: {UNSETTLED_STREAK} scans in a row convicted and cleared nobody',
                'Every red batch since took the fallback after its scan (merge_scan rows in the events db '
                'record each tree); the members verified alone, so merging continues at single-verify cost.',
                "Read the newest merge_scan rows for why the scans settle nothing (a control failing, "
                "problems building trees, unmappable ids). merge_evidence.scan: off stops scanning.",
            )

    def _write(self, data: dict[str, Any]) -> None:
        self._emit(EventType.merge_scan, data)

    def _emit(self, event_type: EventType, data: dict[str, Any]) -> None:
        if self._event_store is not None:
            self._event_store.emit_checked(event_type, data=data)
