"""The merge gate's one seam into the rotating merge test schedule.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3 to §6.5. The gate calls it at four points:
at dispatch (plan once per verify, ``ScheduledDispatch``), at the verdict (what it credits, and the
``schedule`` block of the merge_verify row), at the landing (one move per verdict) and for status.
It imports nothing of verify_runner or of the merge lane's runtime, so both can import it.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import dataclasses
import logging
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from escalation.categories import EscalationCategory
from escalation.dedupe import DedupeConfig, content_fingerprint_key, submit_or_dedupe_off_loop
from escalation.models import Escalation
from shared.run_events import EventType

from orchestrator.merge_test_schedule.git_reads import GitCli, ScheduleGit
from orchestrator.merge_test_schedule.model import Mode, RunReason, ScheduleParams, is_scheduling
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    TestFileIndex,
    excluded_bits,
    is_rotation_turn,
    owning_module,
    select_or_unavailable,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    encode_run_reasons,
)
from orchestrator.merge_test_schedule.state import (
    BoundCheck,
    ScheduleStore,
    WouldLeakRow,
    advance_cursor,
    effective_mode,
    read_mode_state,
    read_model_fit,
    read_snapshot,
    read_store_status,
    recent_red_rows,
    record_move,
    record_verdict,
    record_would_leaks,
    schedule_db_path,
    settle_would_leaks,
)
from orchestrator.merge_test_schedule.wire import WireSelection, encode
from orchestrator.verify_evidence import Leg, UnitOutcome, VerifyUnit, module_leg_name

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.config import ModuleConfig, OrchestratorConfig
    from orchestrator.event_store import EventStore
    from orchestrator.merge_lane.tested_tree import TestedTree
    from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
    from orchestrator.verify import VerifyResult

logger = logging.getLogger(__name__)

#: The most failing files a block lists; the rest are counted in ``failing_overflow`` (S11).
FAILING_CAP = 20
#: The most breached files a bound-breach event or escalation lists.
BREACH_LIST_CAP = 10

#: How long the synchronous status read waits on a locked store; it runs on the loop thread (INV-8).
STATUS_BUSY_TIMEOUT_MS = 50
#: The one fingerprint every bound-breach escalation carries, so a breach while one is open folds into it.
BOUND_BREACH_FINGERPRINT = 'merge_schedule_bound_breach'
_NO_TREE = 'no tested tree reached this dispatch'

#: The unit outcomes of a test leg that ran green (would_hit and unavailable ran; a cache hit is a replay).
_RAN_GREEN = frozenset({UnitOutcome.RAN_GREEN, UnitOutcome.WOULD_HIT, UnitOutcome.UNAVAILABLE})


@dataclass(frozen=True)
class ScheduleTree:
    """The tree a dispatch verifies, and how many in-flight entries below it are not yet on main."""

    tree: TestedTree
    in_flight_below: int

    @classmethod
    def of(cls, tree: TestedTree, live_trees: Iterable[TestedTree]) -> ScheduleTree:
        """Count the live trees of other owners whose own members this tree was built on.

        One such entry is one move when it lands, however many members it has.
        """
        built_on = {member.merge_commit for member in tree.members if not member.own}
        owner = tree.owner.request_id
        below = sum(
            1
            for live in live_trees
            if live.owner.request_id != owner and any(m.merge_commit in built_on for m in live.own_members)
        )
        return cls(tree=tree, in_flight_below=below)


@dataclass(frozen=True)
class ScheduledDispatch:
    """The schedule's one plan for one merge verify, reused by every attempt, runner and record of it (S5)."""

    run_key: str
    configured: Mode
    mode: Mode
    params: ScheduleParams
    snapshot: ScheduleSnapshot | None
    planned: MergeTestSelection | ScheduleUnavailable
    tree: ScheduleTree | None
    store: ScheduleStore | None = None
    git: ScheduleGit | None = None
    config: MergeTestScheduleConfig | None = None

    @property
    def selection(self) -> MergeTestSelection | None:
        return self.planned if isinstance(self.planned, MergeTestSelection) else None

    @property
    def wire(self) -> WireSelection | None:
        """What a runner decodes; None when the plan is unavailable."""
        selection = self.selection
        return None if selection is None else encode(selection, self.mode)


def next_heat_cursor(path: str, cursor: int, period: int) -> int:
    """The first dispatch cursor after *cursor* at which *path* has its rotation turn."""
    candidate = cursor + 1
    while not is_rotation_turn(path, candidate, period):
        candidate += 1
    return candidate


def credited(
    selection: MergeTestSelection | None,
    enumeration: Sequence[str],
    module_prefixes: Iterable[str],
    verify: VerifyResult,
) -> dict[str, frozenset[str]]:
    """§6.3's credit table: each module whose test leg ran green, to its enumerated files that ran.

    It credits conservatively: a replay, a red, a partial verdict, a verdict with no units, and every module
    a flake suppression touches credit nothing, and a file the selection left out is never credited. The one
    red that credits is row 2: a leg red only on known reds the verify passed over credits its files but theirs.
    """
    if verify.units is None or verify.timed_out or verify.trivial or verify.narrow_gate is not None:
        return {}
    configured = {prefix.strip('/'): prefix for prefix in module_prefixes}
    owners = frozenset(configured)
    withheld = _withheld_modules(verify, enumeration, owners)
    if withheld is None:
        return {}
    excluded = frozenset() if selection is None else selection.excluded
    files: defaultdict[str, set[str]] = defaultdict(set)
    for path in enumeration:
        module = owning_module(path, owners)
        if module is not None and path not in excluded:
            files[module].add(path)
    units = {unit.unit: unit for unit in verify.units}
    passed_over = _passed_over_files(verify)
    result: dict[str, frozenset[str]] = {}
    for module, prefix in configured.items():
        unit = units.get(module_leg_name(prefix, Leg.TEST))
        if module in withheld or unit is None or not files.get(module):
            continue
        if _ran_green(unit):
            result[module] = frozenset(files[module])
        elif module in passed_over and _red_only_on_known_reds(unit, module, verify):
            result[module] = frozenset(files[module] - passed_over[module])
    return result


def _passed_over_files(verify: VerifyResult) -> dict[str, frozenset[str]]:
    """The files of the known-red checks *verify* passed over, by module (task 12439)."""
    files: defaultdict[str, set[str]] = defaultdict(set)
    for check in verify.over_known_red:
        if check.module is not None:
            files[check.module.strip('/')].add(check.file)
    return {module: frozenset(paths) for module, paths in files.items()}


def _red_only_on_known_reds(unit: VerifyUnit, module: str, verify: VerifyResult) -> bool:
    """§6.3 row 2: *module*'s leg ran red, and once the known reds were subtracted no failing id of it remains."""
    if unit.outcome is not UnitOutcome.RAN_RED or unit.replayed_through_tests:
        return False
    by_module = {prefix.strip('/'): ids for prefix, ids in (verify.failing_test_ids_by_module or {}).items()}
    return module in by_module and not by_module[module]


def _ran_green(unit: VerifyUnit) -> bool:
    return unit.outcome in _RAN_GREEN and not unit.replayed_through_tests


def _withheld_modules(
    verify: VerifyResult, enumeration: Sequence[str], owners: frozenset[str],
) -> frozenset[str] | None:
    """The modules a passed verdict's flake suppression touches; None when one of its ids maps to no module."""
    suppression = verify.flake_suppression
    if not verify.passed or suppression is None:
        return frozenset()
    if not suppression.test_ids:
        return None
    by_module = verify.failing_test_ids_by_module or {}
    withheld: set[str] = set()
    files_of = TestFileIndex(enumeration)
    for test_id in suppression.test_ids:
        modules = {module.strip('/') for module, ids in by_module.items() if test_id in ids}
        named = (owning_module(path, owners) for path in files_of.files_of(test_id, ''))
        modules |= {module for module in named if module is not None}
        if not modules:
            return None
        withheld |= modules
    return frozenset(withheld)


def _failing_paths(verify: VerifyResult, files_of: TestFileIndex) -> list[str]:
    paths: set[str] = set()
    for module, ids in (verify.failing_test_ids_by_module or {}).items():
        for test_id in ids:
            paths.update(files_of.files_of(test_id, module))
    return sorted(paths)


def schedule_block(dispatch: ScheduledDispatch, verdict: VerifyResult, *, runner_is_local: bool) -> dict[str, Any]:
    """§6.5's ``schedule`` block of a merge_verify row; its size is bounded whatever the tree (S11)."""
    selection = dispatch.selection
    if selection is None or dispatch.snapshot is None:
        unavailable = dispatch.planned
        assert isinstance(unavailable, ScheduleUnavailable)
        return {
            'mode': dispatch.mode.value,
            'status': 'unavailable',
            'run_key': dispatch.run_key,
            'reason': unavailable.reason.value,
            'detail': unavailable.detail,
        }
    snapshot = dispatch.snapshot
    decisions = selection.decisions
    failing = _failing_entries(selection, snapshot, verdict)
    report = getattr(verdict, 'schedule_report', None)
    return {
        'mode': dispatch.mode.value,
        'status': 'planned',
        'run_key': dispatch.run_key,
        'fit_id': selection.fit_id,
        'prices': dataclasses.asdict(dispatch.params.prices),
        'bound': dispatch.params.bound_main_moves,
        'cursor': selection.cursor,
        'new_members': snapshot.new_members,
        'root_input_changed': snapshot.root_input_changed,
        'helper_changed': sorted(snapshot.helper_changed_modules | snapshot.tree_helper_changed_modules),
        'enumeration_digest': selection.enumeration_digest,
        'excluded_bits': excluded_bits(selection),
        RUN_REASONS_FIELD: encode_run_reasons(
            FileRunCode(d.run, d.bound_due, d.rotation_turn) for d in decisions
        ),
        'by_reason': _by_reason(decisions),
        'by_class': _by_class(decisions, snapshot.new_members),
        'bound_deficit_seconds': sum(-d.value for d in decisions if d.run is RunReason.BOUND),
        'remote_report': None if runner_is_local or report is None else report.to_dict(),
        'failing': failing[:FAILING_CAP],
        'failing_overflow': max(0, len(failing) - FAILING_CAP),
    }


def _by_reason(decisions: Sequence[FileDecision]) -> dict[str, dict[str, float | int]]:
    files: Counter[RunReason] = Counter()
    seconds: defaultdict[RunReason, float] = defaultdict(float)
    for decision in decisions:
        if decision.run is not None:
            files[decision.run] += 1
            seconds[decision.run] += decision.seconds
    return {reason.value: {'files': files[reason], 'seconds': seconds[reason]} for reason in RunReason if files[reason]}


def _by_class(decisions: Sequence[FileDecision], new_members: int) -> dict[str, dict[str, int]]:
    files = Counter(decision.cls for decision in decisions)
    run = Counter(decision.cls for decision in decisions if decision.run is not None)
    return {
        cls.value: {'files': files[cls], 'files_run': run[cls], 'file_members': run[cls] * new_members}
        for cls in files
    }


def _failing_entries(
    selection: MergeTestSelection, snapshot: ScheduleSnapshot, verdict: VerifyResult,
) -> list[dict[str, Any]]:
    decisions: Mapping[str, FileDecision] = {decision.path: decision for decision in selection.decisions}
    states = {state.path: state for state in snapshot.files}
    excluded = selection.excluded
    return [
        {
            'path': path,
            'cls': decisions[path].cls.value,
            'uncovered_members': states[path].uncovered_members,
            'value': decisions[path].value,
            'would_exclude': path in excluded,
        }
        for path in _failing_paths(verdict, TestFileIndex(decisions))
        if path in states
    ]


def _store_of(config: OrchestratorConfig, busy_timeout_ms: int | None = None) -> ScheduleStore:
    path = schedule_db_path(Path(config.project_root))
    return ScheduleStore(path) if busy_timeout_ms is None else ScheduleStore(path, busy_timeout_ms=busy_timeout_ms)


def _git_of(config: OrchestratorConfig) -> GitCli:
    return GitCli(Path(config.project_root), config.git.main_branch)


async def plan_dispatch(
    config: OrchestratorConfig,
    module_configs: Sequence[ModuleConfig],
    tree: ScheduleTree | None,
    *,
    now: datetime,
) -> ScheduledDispatch | None:
    """The one plan of one merge verify: None in mode off, before any read; otherwise never raises (S1).

    It advances the rotation cursor once and plans at the advanced value, whatever another dispatch does to
    the stored cursor meanwhile.
    """
    return await _plan(config, module_configs, tree, cursor=None, now=now)


async def plan_at(
    config: OrchestratorConfig,
    module_configs: Sequence[ModuleConfig],
    tree: ScheduleTree | None,
    cursor: int,
    *,
    now: datetime,
) -> ScheduledDispatch | None:
    """``plan_dispatch`` at a given cursor, without advancing it: the pure re-plan of a dispatch (S6)."""
    return await _plan(config, module_configs, tree, cursor=cursor, now=now)


async def _plan(
    config: OrchestratorConfig,
    module_configs: Sequence[ModuleConfig],
    tree: ScheduleTree | None,
    *,
    cursor: int | None,
    now: datetime,
) -> ScheduledDispatch | None:
    schedule = config.merge_test_schedule
    configured = schedule.mode
    if not is_scheduling(configured):
        return None
    params = schedule.schedule_params()
    store = _store_of(config)
    dispatch = ScheduledDispatch(
        run_key=uuid.uuid4().hex, configured=configured, mode=configured, params=params, snapshot=None,
        planned=ScheduleUnavailable(ScheduleUnavailableReason.STATE_UNREADABLE, 'not planned'), tree=tree,
        store=store, git=_git_of(config), config=schedule,
    )
    try:
        return await _planned(dispatch, config, module_configs, cursor, now)
    except Exception as exc:  # S1: a schedule fault never fails a merge verify
        logger.warning('merge test schedule: dispatch %s unplanned: %r', dispatch.run_key, exc, exc_info=True)
        detail = f'planning raised {exc!r}'
        return dataclasses.replace(
            dispatch, planned=ScheduleUnavailable(ScheduleUnavailableReason.STATE_UNREADABLE, detail),
        )


async def _planned(
    dispatch: ScheduledDispatch,
    config: OrchestratorConfig,
    module_configs: Sequence[ModuleConfig],
    cursor: int | None,
    now: datetime,
) -> ScheduledDispatch:
    store, git = dispatch.store, dispatch.git
    assert store is not None and git is not None
    schedule = config.merge_test_schedule
    mode_state = await read_mode_state(store)
    if isinstance(mode_state, ScheduleUnavailable):
        return dataclasses.replace(dispatch, planned=mode_state)
    mode = effective_mode(dispatch.configured, mode_state)
    dispatch = dataclasses.replace(dispatch, mode=mode)
    at = await advance_cursor(store) if cursor is None else cursor
    if isinstance(at, ScheduleUnavailable):
        return dataclasses.replace(dispatch, planned=at)
    if dispatch.tree is None:
        logger.warning('merge test schedule: dispatch %s: %s', dispatch.run_key, _NO_TREE)
        return dataclasses.replace(
            dispatch, planned=ScheduleUnavailable(ScheduleUnavailableReason.TIP_UNRESOLVED, _NO_TREE),
        )
    project_root = Path(config.project_root)
    since = now - timedelta(days=schedule.older_red_days)
    flake_rows = await asyncio.to_thread(recent_red_rows, project_root, since)
    snapshot = await read_snapshot(
        store, git, flake_rows, dispatch.tree.tree, dispatch.tree.in_flight_below, module_configs,
        frozenset(), False, now, config=schedule, cursor=at,
    )
    if isinstance(snapshot, ScheduleUnavailable):
        return dataclasses.replace(dispatch, planned=snapshot)
    planned = select_or_unavailable(mode, snapshot, await read_model_fit(store), dispatch.params)
    return dataclasses.replace(dispatch, snapshot=snapshot, planned=planned)


async def record_verdict_outcome(
    dispatch: ScheduledDispatch | None,
    verdict: VerifyResult,
    module_configs: Sequence[ModuleConfig],
    *,
    tip_commit: str,
    infrastructure_red: bool,
    now: datetime,
) -> None:
    """Cover what the verdict credits; under log, record the would-leaks of a red only left-out files failed.

    Never raises: a store fault is a WARNING.
    """
    if dispatch is None or dispatch.snapshot is None:
        return
    store, git, schedule = dispatch.store, dispatch.git, dispatch.config
    if store is None or git is None or schedule is None:
        return
    try:
        await _record_verdict_outcome(dispatch, store, git, schedule, dispatch.snapshot, verdict, module_configs,
                                      tip_commit, infrastructure_red, now)
    except Exception as exc:  # S1: recording never fails a merge verify
        logger.warning('merge test schedule: verdict of %s unrecorded: %r', dispatch.run_key, exc, exc_info=True)


async def _record_verdict_outcome(
    dispatch: ScheduledDispatch,
    store: ScheduleStore,
    git: ScheduleGit,
    schedule: MergeTestScheduleConfig,
    snapshot: ScheduleSnapshot,
    verdict: VerifyResult,
    module_configs: Sequence[ModuleConfig],
    tip_commit: str,
    infrastructure_red: bool,
    now: datetime,
) -> None:
    enumeration = tuple(state.path for state in snapshot.files)
    selection = dispatch.selection
    credits = credited(selection, enumeration, (module.prefix for module in module_configs), verdict)
    if credits:
        await record_verdict(
            store, git, selection, credits, tip_commit, dispatch.run_key, dispatch.mode, now=now, config=schedule,
        )
    if dispatch.mode is not Mode.LOG or selection is None or verdict.passed or infrastructure_red:
        return
    leaked = _would_leaked_files(verdict, enumeration, selection)
    if leaked:
        await record_would_leaks(store, _would_leak_rows(dispatch, selection, leaked, now))


def _would_leaked_files(
    verdict: VerifyResult, enumeration: Sequence[str], selection: MergeTestSelection,
) -> tuple[str, ...]:
    """The failing files of a red when every failing id maps to a file and every such file was left out."""
    failing: set[str] = set()
    files_of = TestFileIndex(enumeration)
    for module, ids in (verdict.failing_test_ids_by_module or {}).items():
        for test_id in ids:
            files = files_of.files_of(test_id, module)
            if not files:
                return ()
            failing.update(files)
    if not failing or not failing <= selection.excluded:
        return ()
    return tuple(sorted(failing))


def _would_leak_rows(
    dispatch: ScheduledDispatch, selection: MergeTestSelection, files: Sequence[str], now: datetime,
) -> list[WouldLeakRow]:
    own = () if dispatch.tree is None else dispatch.tree.tree.own_members
    classes = {decision.path: decision.cls.value for decision in selection.decisions}
    period = dispatch.params.bound_main_moves
    return [
        WouldLeakRow(
            run_key=dispatch.run_key,
            file=path,
            cls=classes[path],
            cursor=selection.cursor,
            heat_from_cursor=next_heat_cursor(path, selection.cursor, period),
            settled=False,
            joined_to=None,
            observed_at=now,
            request_ids=frozenset(member.request_id for member in own),
            task_ids=frozenset(member.task_id for member in own),
        )
        for path in files
    ]


async def main_probe_answered(dispatch: ScheduledDispatch | None, preexisting: bool) -> None:
    """Main's probe answered for a red of *dispatch*: unless main was already red, its would-leaks settle.

    A probe that was skipped or raised never calls this, so its would-leaks stay unsettled.
    """
    if dispatch is None or dispatch.store is None or preexisting:
        return
    try:
        await settle_would_leaks(dispatch.store, dispatch.run_key)
    except Exception as exc:  # S1
        logger.warning('merge test schedule: would-leaks of %s unsettled: %r', dispatch.run_key, exc, exc_info=True)


@dataclass(frozen=True)
class ScheduleLanding:
    """One verdict's landing: main moved from *moved_from* to *tip_commit* with *members* requests."""

    dispatch: ScheduledDispatch | None
    tip_commit: str
    moved_from: str | None
    members: int
    task_id: str


async def record_landing(
    config: OrchestratorConfig,
    landing: ScheduleLanding,
    *,
    event_store: EventStore | None,
    escalation_queue: EscalationQueue | None,
    now: datetime,
) -> BoundCheck | None:
    """Record one move of main; a left-out file the move took past the bound is an event and an L1 (S2).

    Nothing in configured mode off. Never raises.
    """
    schedule = config.merge_test_schedule
    if not is_scheduling(schedule.mode):
        return None
    dispatch = landing.dispatch
    run_key = uuid.uuid4().hex if dispatch is None else dispatch.run_key
    try:
        check = await record_move(
            _store_of(config), _git_of(config), landing.tip_commit, landing.members, run_key,
            schedule.mode if dispatch is None else dispatch.mode,
            None if dispatch is None else dispatch.selection,
            now=now, config=schedule, moved_from=landing.moved_from,
        )
        if check.breaches:
            await _announce_breach(check, run_key, landing, event_store, escalation_queue)
    except Exception as exc:  # S1
        logger.warning('merge test schedule: landing at %s unrecorded: %r', landing.tip_commit, exc, exc_info=True)
        return None
    return check


async def _announce_breach(
    check: BoundCheck,
    run_key: str,
    landing: ScheduleLanding,
    event_store: EventStore | None,
    escalation_queue: EscalationQueue | None,
) -> None:
    breaches = [{'path': b.path, 'uncovered': b.uncovered, 'bound': b.bound} for b in check.breaches]
    logger.warning(
        'merge test schedule: move to %s left out %d bound-due file(s)', landing.tip_commit, len(breaches),
    )
    if event_store is not None:
        event_store.emit(
            EventType.merge_schedule_bound_breach, task_id=landing.task_id, phase='merge',
            data={'run_key': run_key, 'tip_commit': landing.tip_commit, 'count': len(breaches), 'breaches': breaches},
        )
    if escalation_queue is None:
        return
    shown = check.breaches[:BREACH_LIST_CAP]
    overflow = len(check.breaches) - len(shown)
    lines = [
        f'- {b.path}: {"no usable coverage" if b.uncovered is None else f"{b.uncovered} moves uncovered"}, '
        f'bound N={b.bound}'
        for b in shown
    ]
    if overflow:
        lines.append(f'- and {overflow} more (the merge_schedule_bound_breach event lists every one)')
    detail = (
        f'Main moved to {landing.tip_commit} (run key {run_key}) past {len(check.breaches)} test file(s) the '
        f'merge test schedule left out although N-1 moves had missed them (PRD S2).\n' + '\n'.join(lines)
    )
    escalation = Escalation(
        id=escalation_queue.make_id(landing.task_id),
        task_id=landing.task_id,
        agent_role='orchestrator',
        severity='blocking',
        category=EscalationCategory.MERGE_SCHEDULE_BOUND_BREACH,
        summary=f'merge test schedule bound breached: {len(check.breaches)} file(s), first {shown[0].path}',
        detail=detail,
        suggested_action='review_schedule_bound',
        dedupe_fingerprint=BOUND_BREACH_FINGERPRINT,
        level=1,
    )
    await submit_or_dedupe_off_loop(
        escalation_queue,
        escalation,
        DedupeConfig(
            infra_dedupe_enabled=True,
            infra_dedupe_window_secs=float('inf'),
            infra_dedupe_categories=(EscalationCategory.MERGE_SCHEDULE_BOUND_BREACH,),
            key_fn=content_fingerprint_key,
        ),
    )


#: How many of the newest merge_verify rows the status call scans for one carrying a block (INV-8: it is on the loop).
STATUS_ROW_SCAN = 20


def newest_schedule_row(event_store: EventStore | None) -> Mapping[str, Any] | None:
    """The newest of the last ``STATUS_ROW_SCAN`` merge_verify rows that carries a ``schedule`` block, if any."""
    if event_store is None:
        return None
    rows = event_store.fetch_recent_events_by_type(EventType.merge_verify, limit=STATUS_ROW_SCAN)
    return next(
        (row for row in reversed(rows) if isinstance(row.get('data'), Mapping) and 'schedule' in row['data']),
        None,
    )


def _block_summary(block: object) -> dict[str, Any] | None:
    """The status's view of one block: its identity and reason, and how many files it enumerated and left out."""
    if not isinstance(block, Mapping):
        return None
    code = block.get(RUN_REASONS_FIELD)
    return {
        'run_key': block.get('run_key'),
        'status': block.get('status'),
        'mode': block.get('mode'),
        'fit_id': block.get('fit_id'),
        'cursor': block.get('cursor'),
        'files': len(code) if isinstance(code, str) else None,
        'excluded': _set_bits(block.get('excluded_bits')),
        'reason': block.get('reason'),
    }


def _set_bits(bits: object) -> int | None:
    """How many files ``excluded_bits`` leaves out; None when it is absent or no bitmap."""
    if not isinstance(bits, str):
        return None
    try:
        bitmap = base64.b64decode(bits, validate=True)
    except (binascii.Error, ValueError):
        return None
    return sum(byte.bit_count() for byte in bitmap)


def schedule_status(config: OrchestratorConfig, newest_merge_verify: Mapping[str, Any] | None) -> dict[str, Any]:
    """The halt-status entry: configured and effective mode, cursor, newest fit id and the newest block.

    Synchronous and on the loop thread, so the store is read with a short busy timeout; an unreadable store
    reports 'unknown' and the reason.
    """
    configured = config.merge_test_schedule.mode
    data = None if newest_merge_verify is None else newest_merge_verify.get('data')
    last_block = _block_summary(data.get('schedule') if isinstance(data, Mapping) else None)
    status = read_store_status(_store_of(config, STATUS_BUSY_TIMEOUT_MS))
    if isinstance(status, ScheduleUnavailable):
        return {
            'configured_mode': configured.value, 'effective_mode': 'unknown', 'cursor': 'unknown',
            'latest_fit_id': 'unknown', 'last_block': last_block, 'reason': status.detail,
        }
    return {
        'configured_mode': configured.value,
        'effective_mode': effective_mode(configured, status.mode_state).value,
        'cursor': status.cursor,
        'latest_fit_id': status.latest_fit_id,
        'last_block': last_block,
    }
