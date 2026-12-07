"""The culprit scan: run a red batch's failing checks on the root, the base, the tip and each member alone.

plans/merge-pool-batches-prd.md §6.3. The module holds no lane state: every
call carries what it needs. ``scan_input`` builds a ``ScanInput`` from a
tested tree and its failing checks; ``run_scan`` runs the trees and returns
one ``TreeRun`` each; ``attribute`` turns those runs into a ``ScanVerdict``,
purely. ``run_tree`` runs one tree on its own.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum, StrEnum
from types import MappingProxyType

from shared.merge_evidence import Check, FailingChecks

from orchestrator.merge_lane.tested_tree import TestedTree

__all__ = [
    'CheckStatus',
    'FailureEvidence',
    'MemberVerdict',
    'ScanInput',
    'ScanInputViolation',
    'ScanMember',
    'ScanOutcome',
    'ScanVerdict',
    'TreeProblem',
    'TreeRun',
    'attribute',
    'scan_input',
]


class CheckStatus(StrEnum):
    PASS = 'pass'
    FAIL = 'fail'
    ABSENT = 'absent'
    ERROR = 'error'


class TreeProblem(StrEnum):
    NO_TREE = 'no_tree'
    MERGE_FAILED = 'merge_failed'
    PROVISION_FAILED = 'provision_failed'
    OVER_BUDGET = 'over_budget'


class ScanOutcome(StrEnum):
    ATTRIBUTED = 'attributed'
    CONTROL_FAILED = 'control_failed'
    NOT_REPRODUCED = 'not_reproduced'
    INCOMPLETE = 'incomplete'


class MemberVerdict(StrEnum):
    CULPRIT = 'culprit'
    CLEARED = 'cleared'
    RELEASED = 'released'
    FALLBACK = 'fallback'


class ScanInputViolation(ValueError):
    """A scan input breaks an invariant; the message names it and the values."""

    def __init__(self, invariant: str, what: str, values: str) -> None:
        super().__init__(f'{invariant}: {what} ({values})')
        self.invariant = invariant


def _require(holds: bool, invariant: str, what: str, values: str) -> None:
    if not holds:
        raise ScanInputViolation(invariant, what, values)


@dataclass(frozen=True)
class ScanMember:
    """An own member of the red batch; ``own_tree`` is a commit holding the root plus it alone."""

    request_id: str
    tip: str | None
    own_tree: str | None


@dataclass(frozen=True)
class ScanInput:
    """What one scan runs.

    ``base_commit`` equals ``root_commit`` for a batch built on main;
    ``tip_commit`` is the tree the verify ran on; ``members`` are the own
    members in land order. ``red_test_modules`` are the modules whose test
    unit ran red in the verify: an id whose path exists in several modules
    is mapped to the one of them in this set.
    """

    observation_id: str
    root_commit: str
    base_commit: str
    tip_commit: str
    members: tuple[ScanMember, ...]
    checks: tuple[Check, ...]
    complete: bool
    red_test_modules: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        for name in ('observation_id', 'root_commit', 'base_commit', 'tip_commit'):
            value = getattr(self, name)
            _require(bool(value), name, f'{name} must be set', f'{name}={value!r}')
        _require(bool(self.members), 'members', 'a scan needs a member', f'members={self.members!r}')
        _require(bool(self.checks), 'checks', 'a scan needs a check', f'checks={self.checks!r}')
        ids = [m.request_id for m in self.members]
        twice = sorted({r for r in ids if ids.count(r) > 1})
        _require(not twice, 'members', 'a request is listed twice', f'request_ids={twice!r}')


def scan_input(
    observation_id: str,
    tree: TestedTree,
    failing: FailingChecks,
    *,
    red_test_modules: frozenset[str] = frozenset(),
) -> ScanInput:
    """The scan of *tree*'s red: its own members in land order, its root, base and tip.

    The owner's own tree is its merge commit exactly when the batch was built
    on main; no other member has one. A tree with no root, or a red with a
    blocker, cannot be scanned.
    """
    _require(
        tree.root_commit is not None, 'root', 'a tree with no root cannot be scanned',
        f'base_commit={tree.base_commit!r}',
    )
    _require(
        failing.blocker is None, 'blocker',
        f'a red with a blocker cannot be scanned: {failing.blocker and failing.blocker.value}',
        f'checks={len(failing.checks)}',
    )
    on_main = tree.base_commit == tree.root_commit
    own = [m for m in tree.members if m.own]
    return ScanInput(
        observation_id=observation_id,
        root_commit=tree.root_commit or '',
        base_commit=tree.base_commit,
        tip_commit=tree.verified_commit,
        members=tuple(
            ScanMember(m.request_id, m.tip, m.merge_commit if on_main and i == 0 else None)
            for i, m in enumerate(own)
        ),
        checks=failing.checks,
        complete=failing.complete,
        red_test_modules=red_test_modules,
    )


@dataclass(frozen=True)
class FailureEvidence:
    """The verify result of a tree's first failing run."""

    category: str
    cause_hint: str | None
    report: str


@dataclass(frozen=True)
class TreeRun:
    """One tree's runs: ``statuses`` of the first, ``confirm`` of the second run of what failed."""

    tree: str
    statuses: Mapping[Check, CheckStatus]
    confirm: Mapping[Check, CheckStatus]
    failure: FailureEvidence | None
    secs: float
    problem: TreeProblem | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'statuses', MappingProxyType(dict(self.statuses)))
        object.__setattr__(self, 'confirm', MappingProxyType(dict(self.confirm)))


@dataclass(frozen=True)
class ScanVerdict:
    outcome: ScanOutcome
    members: Mapping[str, MemberVerdict]
    culprit_checks: Mapping[str, tuple[Check, ...]]
    main_failed: tuple[Check, ...] = ()
    ahead_failed: tuple[Check, ...] = ()
    dropped: tuple[Check, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'members', MappingProxyType(dict(self.members)))
        object.__setattr__(self, 'culprit_checks', MappingProxyType(dict(self.culprit_checks)))


# ---------------------------------------------------------------------------
# Attributing (pure)
# ---------------------------------------------------------------------------


class _Class(Enum):
    DROPPED = 'dropped'
    UNRESOLVED = 'unresolved'
    MAIN = 'main'
    AHEAD = 'ahead'
    LIVE = 'live'


class _Judgement(Enum):
    FAILS = 'fails'
    PASSES = 'passes'
    UNSURE = 'unsure'


_CLEAN = (CheckStatus.PASS, CheckStatus.ABSENT)


@dataclass(frozen=True)
class _Controls:
    root: TreeRun
    base: TreeRun | None
    tip: TreeRun


@dataclass(frozen=True)
class _Classified:
    by_class: Mapping[_Class, tuple[Check, ...]] = field(default_factory=dict)

    def of(self, kind: _Class) -> tuple[Check, ...]:
        return self.by_class.get(kind, ())


def attribute(scan: ScanInput, runs: Sequence[TreeRun]) -> ScanVerdict:
    """The verdict of *runs* on *scan*: the §6.3 outcome table, then the member rules, first match."""
    by_tree = {run.tree: run for run in runs}
    controls = _controls(scan, by_tree)
    if controls is None:
        return _everyone(scan, ScanOutcome.INCOMPLETE, MemberVerdict.FALLBACK, _Classified())
    classified = _classify(scan.checks, controls)
    member_runs = {m.request_id: by_tree.get(m.request_id) for m in scan.members}
    if classified.of(_Class.LIVE) and None in member_runs.values():
        return _everyone(scan, ScanOutcome.INCOMPLETE, MemberVerdict.FALLBACK, classified)
    failed_on_tip = [c for c in scan.checks if controls.tip.statuses.get(c) is CheckStatus.FAIL]
    if not failed_on_tip:
        return _everyone(scan, ScanOutcome.NOT_REPRODUCED, MemberVerdict.FALLBACK, classified)
    if len(classified.of(_Class.MAIN)) + len(classified.of(_Class.AHEAD)) == len(failed_on_tip):
        return _everyone(scan, ScanOutcome.CONTROL_FAILED, MemberVerdict.RELEASED, classified)
    return _attributed(scan, classified, member_runs)


def _controls(scan: ScanInput, by_tree: Mapping[str, TreeRun]) -> _Controls | None:
    """The root, the base (when it differs) and the tip, or None when one is missing or has a problem."""
    names = ('root', 'base', 'tip') if scan.base_commit != scan.root_commit else ('root', 'tip')
    found = [by_tree.get(name) for name in names]
    if any(run is None or run.problem is not None for run in found):
        return None
    root, *middle, tip = found
    assert root is not None and tip is not None
    return _Controls(root=root, base=middle[0] if middle else None, tip=tip)


def _classify(checks: Sequence[Check], controls: _Controls) -> _Classified:
    by_class: dict[_Class, tuple[Check, ...]] = {}
    for check in checks:
        kind = _control_class(check, controls)
        by_class[kind] = (*by_class.get(kind, ()), check)
    return _Classified(by_class)


def _control_class(check: Check, controls: _Controls) -> _Class:
    """dropped (PASS on the tip), main's, ahead's, live, or unresolved (anything the controls cannot decide)."""
    on_tip = controls.tip.statuses.get(check)
    if on_tip is CheckStatus.PASS:
        return _Class.DROPPED
    if on_tip is not CheckStatus.FAIL:
        return _Class.UNRESOLVED
    on_root = controls.root.statuses.get(check)
    if on_root is CheckStatus.FAIL:
        return _Class.MAIN
    on_base = None if controls.base is None else controls.base.statuses.get(check)
    if on_base is CheckStatus.FAIL:
        return _Class.AHEAD
    if on_root in _CLEAN and (controls.base is None or on_base in _CLEAN):
        return _Class.LIVE
    return _Class.UNRESOLVED


def _judge(run: TreeRun | None, check: Check) -> _Judgement:
    """A member's own tree fails a check with two FAIL runs and passes it with a first PASS or ABSENT."""
    if run is None or run.problem is not None:
        return _Judgement.UNSURE
    first = run.statuses.get(check)
    if first is CheckStatus.FAIL and run.confirm.get(check) is CheckStatus.FAIL:
        return _Judgement.FAILS
    if first in _CLEAN:
        return _Judgement.PASSES
    return _Judgement.UNSURE


def _attributed(
    scan: ScanInput, classified: _Classified, member_runs: Mapping[str, TreeRun | None],
) -> ScanVerdict:
    live = classified.of(_Class.LIVE)
    judged = {m: {c: _judge(run, c) for c in live} for m, run in member_runs.items()}
    fails = {m: tuple(c for c in live if j[c] is _Judgement.FAILS) for m, j in judged.items()}
    explained = {c for checks in fails.values() for c in checks}
    undecided = bool(classified.of(_Class.UNRESOLVED)) or len(explained) < len(live)
    control_failed = bool(classified.of(_Class.MAIN) or classified.of(_Class.AHEAD))
    clearable = scan.complete and not control_failed

    def verdict(member: str) -> MemberVerdict:
        if fails[member]:
            return MemberVerdict.CULPRIT
        if undecided:
            return MemberVerdict.FALLBACK
        passes_all = all(j is _Judgement.PASSES for j in judged[member].values())
        return MemberVerdict.CLEARED if passes_all and clearable else MemberVerdict.RELEASED

    return _verdict(
        ScanOutcome.ATTRIBUTED,
        {m.request_id: verdict(m.request_id) for m in scan.members},
        {m: checks for m, checks in fails.items() if checks},
        classified,
    )


def _everyone(
    scan: ScanInput, outcome: ScanOutcome, each: MemberVerdict, classified: _Classified,
) -> ScanVerdict:
    return _verdict(outcome, {m.request_id: each for m in scan.members}, {}, classified)


def _verdict(
    outcome: ScanOutcome,
    members: Mapping[str, MemberVerdict],
    culprit_checks: Mapping[str, tuple[Check, ...]],
    classified: _Classified,
) -> ScanVerdict:
    return ScanVerdict(
        outcome=outcome,
        members=members,
        culprit_checks=culprit_checks,
        main_failed=classified.of(_Class.MAIN),
        ahead_failed=classified.of(_Class.AHEAD),
        dropped=classified.of(_Class.DROPPED),
    )
