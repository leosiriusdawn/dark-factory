"""The merge gate's one seam into the rotating merge test schedule.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3 to §6.5. The gate calls it at four points:
at dispatch (plan once per verify, ``ScheduledDispatch``), at the verdict (what it credits, and the
``schedule`` block of the merge_verify row), at the landing (one move per verdict) and for status.
It imports nothing of verify_runner or of the merge lane's runtime, so both can import it.
"""
from __future__ import annotations

import dataclasses
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from orchestrator.merge_test_schedule.model import Mode, RunReason, ScheduleParams
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    excluded_bits,
    is_rotation_turn,
    is_under_module,
    owning_module,
)
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    encode_run_reasons,
)
from orchestrator.merge_test_schedule.wire import WireSelection, encode
from orchestrator.verify_evidence import Leg, UnitOutcome, VerifyUnit, module_leg_name

if TYPE_CHECKING:
    from orchestrator.merge_lane.tested_tree import TestedTree
    from orchestrator.verify import VerifyResult

#: The most failing files a block lists; the rest are counted in ``failing_overflow`` (S11).
FAILING_CAP = 20
#: The most breached files a bound-breach event or escalation lists.
BREACH_LIST_CAP = 10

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
    a flake suppression touches credit nothing, and a file the selection left out is never credited.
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
    result: dict[str, frozenset[str]] = {}
    for module, prefix in configured.items():
        unit = units.get(module_leg_name(prefix, Leg.TEST))
        if module in withheld or unit is None or not _ran_green(unit) or not files.get(module):
            continue
        result[module] = frozenset(files[module])
    return result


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
    for test_id in suppression.test_ids:
        modules = {module.strip('/') for module, ids in by_module.items() if test_id in ids}
        named = (owning_module(path, owners) for path in _files_of_test_id(test_id, '', enumeration))
        modules |= {module for module in named if module is not None}
        if not modules:
            return None
        withheld |= modules
    return frozenset(withheld)


def _files_of_test_id(test_id: str, module: str, enumeration: Iterable[str]) -> list[str]:
    """Each enumerated file under *module* that a test id names; an empty *module* reads the id repo-relative.

    A junit id names its file as a dotted classname (``verify.py::_junit_dotted_path``), possibly followed by
    a class; a pytest node id names it as a path. Either is relative to the module's root.
    """
    owner = test_id.split('::', 1)[0]
    found = []
    for path in enumeration:
        if not is_under_module(path, module):
            continue
        relative = path if module in ('', '.') else path[len(module.strip('/')) + 1:]
        dotted = relative.removesuffix('.py').replace('/', '.')
        if owner in (relative, dotted) or owner.startswith(dotted + '.'):
            found.append(path)
    return found


def _failing_paths(verify: VerifyResult, enumeration: Sequence[str]) -> list[str]:
    paths: set[str] = set()
    for module, ids in (verify.failing_test_ids_by_module or {}).items():
        for test_id in ids:
            paths.update(_files_of_test_id(test_id, module, enumeration))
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
    present = dict.fromkeys(decision.cls for decision in decisions)
    run = Counter(decision.cls for decision in decisions if decision.run is not None)
    return {cls.value: {'files_run': run[cls], 'file_members': run[cls] * new_members} for cls in present}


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
        for path in _failing_paths(verdict, tuple(decisions))
        if path in states
    ]
