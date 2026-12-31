"""The schedule's planner: which test files a merge verify runs, and why; pure.

Contract: plans/rotating-merge-test-schedule-prd.md §6.2. It never leaves out a changed file or one with
no usable coverage (S1), runs any file that N-1 moves have missed (S2, ``is_bound_due``), and gives equal
selections for equal inputs, with no clock, file or environment read (S6).
"""
from __future__ import annotations

import base64
import binascii
import hashlib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

from orchestrator.merge_test_schedule.model import (
    FileClass,
    Mode,
    ModelFit,
    RunReason,
    ScheduleParams,
    file_class,
    require_aware,
    value,
)
from orchestrator.verify_plan import VerifyPlan, is_collectable_test_file


@dataclass(frozen=True)
class FileState:
    path: str
    uncovered_members: int | None
    uncovered_moves: int | None
    last_red_at: datetime | None
    guard: bool
    gate_only: bool
    changed: bool

    def __post_init__(self) -> None:
        require_aware('FileState.last_red_at', self.last_red_at)


@dataclass(frozen=True)
class ScheduleSnapshot:
    tip_commit: str
    new_members: int
    cursor: int
    files: tuple[FileState, ...]
    helper_changed_modules: frozenset[str]
    root_input_changed: bool
    must_run: frozenset[str]
    full_breadth: bool
    taken_at: datetime
    tree_helper_changed_modules: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        require_aware('ScheduleSnapshot.taken_at', self.taken_at)
        paths = [state.path for state in self.files]
        if paths != sorted(set(paths)):
            raise ValueError('ScheduleSnapshot.files must be sorted by path with no repeats (the enumeration)')


class ScheduleUnavailableReason(StrEnum):
    MODE_OFF = 'mode_off'
    NO_MODEL_FIT = 'no_model_fit'
    STATE_UNREADABLE = 'state_unreadable'
    CURSOR_UNAVAILABLE = 'cursor_unavailable'
    TIP_UNRESOLVED = 'tip_unresolved'
    NO_MODULE_PLAN = 'no_module_plan'
    ENUMERATION_MISMATCH = 'enumeration_mismatch'


@dataclass(frozen=True)
class ScheduleUnavailable:
    reason: ScheduleUnavailableReason
    detail: str


@dataclass(frozen=True)
class FileDecision:
    path: str
    cls: FileClass
    run: RunReason | None
    value: float
    seconds: float
    bound_due: bool = False
    rotation_turn: bool = False


@dataclass(frozen=True)
class MergeTestSelection:
    tip_commit: str
    cursor: int
    fit_id: int
    enumeration_digest: str
    decisions: tuple[FileDecision, ...]
    trimmed: int

    @property
    def excluded(self) -> frozenset[str]:
        return frozenset(decision.path for decision in self.decisions if decision.run is None)

    @property
    def complete(self) -> bool:
        return not self.excluded

    @property
    def left_out_seconds(self) -> Mapping[str, float]:
        """Each left-out file's seconds, the order a too-long ``--ignore`` list is trimmed in."""
        return {decision.path: decision.seconds for decision in self.decisions if decision.run is None}

    def with_trimmed(self, plan: VerifyPlan) -> MergeTestSelection:
        """This selection counting the left-out files *plan* dropped so its commands fit."""
        return replace(self, trimmed=sum(run.trimmed_exclusions for run in plan.runs))


def enumerate_test_files(tree_paths: Iterable[str]) -> tuple[str, ...]:
    """The collectable test files of a tree, sorted: the enumeration."""
    return tuple(sorted({path for path in tree_paths if is_collectable_test_file(path)}))


def enumeration_digest(paths: Iterable[str]) -> str:
    """The one digest of an enumeration: SHA-256 over its sorted paths."""
    return hashlib.sha256('\n'.join(sorted(paths)).encode('utf-8')).hexdigest()


def is_bound_due(uncovered: int | None, bound: int) -> bool:
    return uncovered is None or uncovered >= bound - 1


def is_rotation_turn(path: str, cursor: int, period: int) -> bool:
    return (cursor + int(hashlib.sha1(path.encode('utf-8')).hexdigest(), 16)) % period == 0


def uncovered_moves(
    covered_position: int | None,
    moves_after: Iterable[str | None],
    unrecorded_advances: int,
    in_flight_below: int,
) -> int | None:
    """Moves with no green run of the file: distinct run keys, one per keyless advance, plus the extras."""
    if covered_position is None:
        return None
    keys = list(moves_after)
    lane_moves = len({key for key in keys if key is not None})
    return lane_moves + keys.count(None) + unrecorded_advances + in_flight_below


def plan_selection(snapshot: ScheduleSnapshot, fit: ModelFit, params: ScheduleParams) -> MergeTestSelection:
    return MergeTestSelection(
        tip_commit=snapshot.tip_commit,
        cursor=snapshot.cursor,
        fit_id=fit.fit_id,
        enumeration_digest=enumeration_digest(state.path for state in snapshot.files),
        decisions=tuple(_decide(state, snapshot, fit, params) for state in snapshot.files),
        trimmed=0,
    )


def _decide(state: FileState, snapshot: ScheduleSnapshot, fit: ModelFit, params: ScheduleParams) -> FileDecision:
    cls = file_class(state.changed, state.gate_only, state.last_red_at, state.guard, snapshot.taken_at, params)
    seconds = fit.seconds.get(state.path, 0.0)

    def decided(run: RunReason | None, worth: float = 0.0) -> FileDecision:
        return FileDecision(path=state.path, cls=cls, run=run, value=worth, seconds=seconds)

    if snapshot.full_breadth:
        return decided(RunReason.FULL_BREADTH)
    if state.changed:
        return decided(RunReason.CHANGED)
    if any(is_under_module(state.path, module) for module in snapshot.helper_changed_modules):
        return decided(RunReason.HELPER_CHANGED)
    if state.gate_only:
        return decided(RunReason.GATE_ONLY)
    if state.path in snapshot.must_run:
        return decided(RunReason.MUST_RUN)
    if state.uncovered_members is None:
        return decided(RunReason.NO_COVERAGE)
    flake_rate = None if fit.flake_rate is None else fit.flake_rate.get(state.path)
    worth = value(cls, seconds, flake_rate, snapshot.new_members, state.uncovered_members, fit, params.prices)
    bound_due = is_bound_due(state.uncovered_moves, params.bound_main_moves)
    rotation_turn = is_rotation_turn(state.path, snapshot.cursor, params.bound_main_moves)
    if worth >= 0:
        return FileDecision(
            path=state.path,
            cls=cls,
            run=RunReason.VALUE,
            value=worth,
            seconds=seconds,
            bound_due=bound_due,
            rotation_turn=rotation_turn,
        )
    if bound_due:
        return decided(RunReason.BOUND, worth)
    if rotation_turn:
        return decided(RunReason.ROTATION, worth)
    return decided(None, worth)


def is_under_module(path: str, module_prefix: str) -> bool:
    """True when *path* sits under the module *module_prefix*; the root module holds every path."""
    prefix = module_prefix.strip('/')
    return prefix in ('', '.') or path.startswith(prefix + '/')


def owning_module(path: str, prefixes: frozenset[str]) -> str | None:
    """The deepest module prefix holding *path*; the root module when no deeper one does."""
    parts = path.split('/')
    for depth in range(len(parts) - 1, 0, -1):
        candidate = '/'.join(parts[:depth])
        if candidate in prefixes:
            return candidate
    return next((root for root in ('.', '') if root in prefixes), None)


class TestFileIndex:
    """Which enumerated test files a failing test id names, answered by lookup rather than a scan per id.

    A junit id names its file as a dotted classname (``junit_ids.py::junit_dotted_path``), possibly followed
    by a class; a pytest node id names it as a path. Either is relative to the module's root, and an empty
    module reads the id repo-relative. Build one per verdict: each module's index is built once, on first
    use, so mapping K ids over N files costs O(N + K x the id's dotted depth), not O(K x N) (INV-8).
    """

    __test__ = False

    def __init__(self, enumeration: Iterable[str]) -> None:
        self._enumeration = tuple(enumeration)
        self._modules: dict[str, tuple[dict[str, list[int]], dict[str, list[int]]]] = {}

    def files_of(self, test_id: str, module: str) -> list[str]:
        """Each enumerated file under *module* that *test_id* names, in enumeration order."""
        by_relative, by_dotted = self._module_index(module)
        owner = test_id.split('::', 1)[0]
        found: set[int] = set(by_relative.get(owner, ())) | set(by_dotted.get(owner, ()))
        parts = owner.split('.')
        for depth in range(len(parts) - 1, 0, -1):
            found.update(by_dotted.get('.'.join(parts[:depth]), ()))
        return [self._enumeration[position] for position in sorted(found)]

    def _module_index(self, module: str) -> tuple[dict[str, list[int]], dict[str, list[int]]]:
        key = module.strip('/')
        if key == '.':
            key = ''
        index = self._modules.get(key)
        if index is None:
            by_relative: dict[str, list[int]] = {}
            by_dotted: dict[str, list[int]] = {}
            for position, path in enumerate(self._enumeration):
                if not is_under_module(path, key):
                    continue
                relative = path[len(key) + 1:] if key else path
                by_relative.setdefault(relative, []).append(position)
                by_dotted.setdefault(relative.removesuffix('.py').replace('/', '.'), []).append(position)
            index = self._modules[key] = (by_relative, by_dotted)
        return index


def excluded_bits(selection: MergeTestSelection) -> str:
    """The left-out files as base64 of an MSB-first bitmap over the decisions' order."""
    bitmap = bytearray((len(selection.decisions) + 7) // 8)
    for index, decision in enumerate(selection.decisions):
        if decision.run is None:
            bitmap[index // 8] |= 0x80 >> (index % 8)
    return base64.b64encode(bytes(bitmap)).decode('ascii')


def excluded_from_bits(bits: str, digest: str, enumeration: Sequence[str]) -> frozenset[str] | ScheduleUnavailable:
    """Decode ``excluded_bits`` against the enumeration it was written over, checked by digest."""
    actual = enumeration_digest(enumeration)
    if actual != digest:
        return _mismatch(f'bits were written over enumeration {digest}, this enumeration is {actual}')
    ordered = sorted(enumeration)
    bitmap = _decode_bitmap(bits, len(ordered))
    if bitmap is None:
        return _mismatch(f'excluded bits {bits!r} do not decode to a bitmap of {len(ordered)} files')
    return frozenset(path for index, path in enumerate(ordered) if bitmap[index // 8] & (0x80 >> (index % 8)))


def _decode_bitmap(bits: str, count: int) -> bytes | None:
    try:
        bitmap = base64.b64decode(bits, validate=True)
    except (binascii.Error, ValueError):
        return None
    if len(bitmap) != (count + 7) // 8:
        return None
    padding = len(bitmap) * 8 - count
    if bitmap and padding and bitmap[-1] & ((1 << padding) - 1):
        return None
    return bitmap


def _mismatch(detail: str) -> ScheduleUnavailable:
    return ScheduleUnavailable(ScheduleUnavailableReason.ENUMERATION_MISMATCH, detail)


def select_or_unavailable(
    mode: Mode,
    snapshot: ScheduleSnapshot | ScheduleUnavailable,
    fit: ModelFit | ScheduleUnavailable,
    params: ScheduleParams,
) -> MergeTestSelection | ScheduleUnavailable:
    """The one reason precedence: mode off, then the snapshot's reason, then the fit's, else the plan."""
    if mode is Mode.OFF:
        return ScheduleUnavailable(ScheduleUnavailableReason.MODE_OFF, 'merge_test_schedule.mode is off')
    if isinstance(snapshot, ScheduleUnavailable):
        return snapshot
    if isinstance(fit, ScheduleUnavailable):
        return fit
    return plan_selection(snapshot, fit, params)
