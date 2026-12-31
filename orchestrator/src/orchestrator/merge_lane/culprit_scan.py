"""The culprit scan: run a red batch's failing checks on the root, the base, the tip and each member alone.

plans/merge-pool-batches-prd.md §6.3. The module holds no lane state: every
call carries what it needs. ``scan_input`` builds a ``ScanInput`` from a
tested tree and its failing checks; ``run_scan`` runs the trees and returns
one ``TreeRun`` each; ``attribute`` turns those runs into a ``ScanVerdict``,
purely. ``live_checks`` names the checks the control runs leave to the
members. ``run_tree`` runs one tree on its own. ``main`` is the read-only
command ``python -m orchestrator.merge_lane.culprit_scan <observation id>``.

A test check runs as its node id in its module's test leg; a lint or
type-check check runs as its module's leg alone (``LEG_OF_CHECK_KIND``); a
run-all member check runs as that member alone, through the project's own
command for one (``run_all_member.py::run_member_alone``).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum, StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol

from shared.asyncio_tasks import gather_unwound
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    VerdictFacts,
)
from shared.project_layout import runs_db

from orchestrator.config import ModuleConfig, OrchestratorConfig, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.merge_lane.tested_tree import TestedTree, TestedTreeViolation
from orchestrator.run_all_member import run_member_alone
from orchestrator.verify import (
    LegVerdict,
    NodeIdCollection,
    NodeIdGroup,
    NodeIdGroupRun,
    NodeIdResult,
    VerifyResult,
    node_id_collections,
    node_id_module_candidates,
    provision_merge_tree,
    run_leg_alone,
    run_node_id_groups,
)
from orchestrator.verify_event_channel import MemberOutcome
from orchestrator.verify_evidence import Leg, module_leg_of, red_module_legs, units_from_wire

logger = logging.getLogger(__name__)

__all__ = [
    'LEG_OF_CHECK_KIND',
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
    'live_checks',
    'main',
    'run_scan',
    'run_tree',
    'scan_input',
]


#: The module leg each leg check kind runs as.
LEG_OF_CHECK_KIND: Mapping[CheckKind, Leg] = MappingProxyType({CheckKind.LINT: Leg.LINT, CheckKind.TYPE: Leg.TYPE})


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


#: The names the control trees' runs go by; a member's request id is never one of them.
_CONTROL_TREES = frozenset({'root', 'base', 'tip'})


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
    is mapped to the one of them in this set. ``tree_task_ids`` are the
    tasks of every member of the tested tree, built-on members included.
    """

    observation_id: str
    root_commit: str
    base_commit: str
    tip_commit: str
    members: tuple[ScanMember, ...]
    checks: tuple[Check, ...]
    complete: bool
    red_test_modules: frozenset[str] = frozenset()
    tree_task_ids: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        for name in ('observation_id', 'root_commit', 'base_commit', 'tip_commit'):
            value = getattr(self, name)
            _require(bool(value), name, f'{name} must be set', f'{name}={value!r}')
        _require(bool(self.members), 'members', 'a scan needs a member', f'members={self.members!r}')
        _require(bool(self.checks), 'checks', 'a scan needs a check', f'checks={self.checks!r}')
        ids = [m.request_id for m in self.members]
        twice = sorted({r for r in ids if ids.count(r) > 1})
        _require(not twice, 'members', 'a request is listed twice', f'request_ids={twice!r}')
        controls = sorted(_CONTROL_TREES.intersection(ids))
        _require(
            not controls, 'members', "a member's request id is a control tree's name", f'request_ids={controls!r}',
        )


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
        tree_task_ids=tree.task_ids,
    )


@dataclass(frozen=True)
class FailureEvidence:
    """The first run's verify result of a check that failed on both of a tree's runs."""

    category: str
    cause_hint: str | None
    report: str


@dataclass(frozen=True)
class TreeRun:
    """One tree's runs: ``statuses`` of the first, ``confirm`` of the second run of what failed.

    ``failure`` is the evidence of the first check that failed both runs; None when none did.
    """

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


@dataclass(frozen=True)
class _MemberRules:
    """The §6.3 member rules, first match, once the scan's undecided and clearable facts are known."""

    undecided: bool
    clearable: bool

    def verdict(self, fails: tuple[Check, ...], judged: Mapping[Check, _Judgement]) -> MemberVerdict:
        if fails:
            return MemberVerdict.CULPRIT
        if self.undecided:
            return MemberVerdict.FALLBACK
        passes_all = all(j is _Judgement.PASSES for j in judged.values())
        return MemberVerdict.CLEARED if passes_all and self.clearable else MemberVerdict.RELEASED


def _member_rules(
    scan: ScanInput, classified: _Classified, fails: Mapping[str, tuple[Check, ...]],
) -> _MemberRules:
    """Undecided: a check is unresolved or a live check is unexplained; clearable: complete, no control failed."""
    explained = {c for checks in fails.values() for c in checks}
    control_failed = bool(classified.of(_Class.MAIN) or classified.of(_Class.AHEAD))
    return _MemberRules(
        undecided=bool(classified.of(_Class.UNRESOLVED)) or len(explained) < len(classified.of(_Class.LIVE)),
        clearable=scan.complete and not control_failed,
    )


def _attributed(
    scan: ScanInput, classified: _Classified, member_runs: Mapping[str, TreeRun | None],
) -> ScanVerdict:
    live = classified.of(_Class.LIVE)
    judged = {m: {c: _judge(run, c) for c in live} for m, run in member_runs.items()}
    fails = {m: tuple(c for c in live if j[c] is _Judgement.FAILS) for m, j in judged.items()}
    rules = _member_rules(scan, classified, fails)
    return _verdict(
        ScanOutcome.ATTRIBUTED,
        {m.request_id: rules.verdict(fails[m.request_id], judged[m.request_id]) for m in scan.members},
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


# ---------------------------------------------------------------------------
# Running one tree
# ---------------------------------------------------------------------------

#: Where a test check runs: its module's prefix and its root-qualified id; None when it runs nowhere.
_Target = tuple[str, str] | None


def _map_check(
    tree: Path, module_configs: Mapping[str, ModuleConfig], check: Check, red_test_modules: frozenset[str],
) -> _Target:
    """Test *check*'s module on *tree*, with the flake gate's mapping; None for no module or several.

    A root-qualified id whose file is not in *tree* still names its module by
    its leading prefix, so it can read ABSENT there.
    """
    if not check.test_id:
        return None
    candidates = node_id_module_candidates(tree, module_configs, check.test_id, require_file=False)
    if len(candidates) > 1:
        candidates = tuple(c for c in candidates if c[0] in red_test_modules)
    return candidates[0] if len(candidates) == 1 else None


def _map_checks(
    tree: Path,
    module_configs: Mapping[str, ModuleConfig],
    checks: Sequence[Check],
    red_test_modules: frozenset[str],
) -> dict[Check, _Target]:
    """Each test check's target; a leg check names its module and a member check itself, so neither needs one."""
    return {
        check: _map_check(tree, module_configs, check, red_test_modules)
        for check in checks if check.kind is CheckKind.TEST
    }


@dataclass(frozen=True)
class _Env:
    git_ops: GitOps
    config: OrchestratorConfig
    module_configs: Mapping[str, ModuleConfig]


@dataclass(frozen=True)
class _TreeSpec:
    """A tree to run: its name, the commit its worktree starts at, and a member tip to merge onto it."""

    name: str
    start: str
    merge_tip: str | None = None


class _Gate(Protocol):
    def shared(self) -> contextlib.AbstractAsyncContextManager[None]: ...

    def alone(self) -> contextlib.AbstractAsyncContextManager[None]: ...


class _OpenGate:
    """A gate that admits every tree at once: a tree run on its own needs no other."""

    @contextlib.asynccontextmanager
    async def shared(self) -> AsyncIterator[None]:
        yield

    @contextlib.asynccontextmanager
    async def alone(self) -> AsyncIterator[None]:
        yield


class _OverBudget(Exception):
    pass


class _Budget:
    """A tree's own work time, bounded by its budget; time outside ``work()`` is not counted."""

    def __init__(self, secs: float) -> None:
        self._left = secs
        self.spent = 0.0

    @contextlib.asynccontextmanager
    async def work(self) -> AsyncIterator[None]:
        started = time.monotonic()
        try:
            async with asyncio.timeout(max(self._left, 0.0)) as deadline:
                yield
        except TimeoutError:
            if deadline.expired():
                raise _OverBudget from None
            raise
        finally:
            elapsed = time.monotonic() - started
            self._left -= elapsed
            self.spent += elapsed


@dataclass
class _Progress:
    """What a tree's runs found so far; a local of one tree run, never shared."""

    statuses: dict[Check, CheckStatus] = field(default_factory=dict)
    confirm: dict[Check, CheckStatus] = field(default_factory=dict)
    failure: FailureEvidence | None = None


_Mapper = Callable[[Path], Mapping[Check, _Target]]


async def _run_tree_spec(
    env: _Env, spec: _TreeSpec, checks: Sequence[Check], mapper: _Mapper, *, budget_secs: float, gate: _Gate,
) -> TreeRun:
    """Run *spec*'s tree; never raises but for a cancellation, which follows the worktree's removal."""
    budget, progress = _Budget(budget_secs), _Progress()
    try:
        problem = await _tree_work(env, spec, checks, mapper, budget, gate, progress)
    except _OverBudget:
        problem = TreeProblem.OVER_BUDGET
    except Exception:
        logger.warning(
            'culprit scan: tree %s at %s raised unexpectedly, a defect of the scan itself; '
            'it reads as provision_failed, so the tree is unsure',
            spec.name, spec.start[:12], exc_info=True,
        )
        problem = TreeProblem.PROVISION_FAILED
    return TreeRun(
        tree=spec.name, statuses=progress.statuses, confirm=progress.confirm,
        failure=progress.failure, secs=budget.spent, problem=problem,
    )


async def _tree_work(
    env: _Env,
    spec: _TreeSpec,
    checks: Sequence[Check],
    mapper: _Mapper,
    budget: _Budget,
    gate: _Gate,
    progress: _Progress,
) -> TreeProblem | None:
    async with contextlib.AsyncExitStack() as stack:
        async with gate.shared(), budget.work():
            worktree = await _enter_worktree(env, spec, stack)
            problem = await _prepare(env, spec, worktree)
            if worktree is None or problem is not None:
                return problem or TreeProblem.PROVISION_FAILED
            mapping = mapper(worktree)
            progress.statuses, failed_runs = await _run_checks(env, worktree, checks, mapping)
        failed = [c for c, status in progress.statuses.items() if status is CheckStatus.FAIL]
        if failed:
            async with gate.alone(), budget.work():
                progress.confirm, _ = await _run_checks(env, worktree, failed, mapping)
        progress.failure = _confirmed(failed_runs, progress.confirm)
    return None


async def _enter_worktree(env: _Env, spec: _TreeSpec, stack: contextlib.AsyncExitStack) -> Path | None:
    try:
        return await stack.enter_async_context(
            env.git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, spec.start),
        )
    except Exception:
        logger.warning('culprit scan: no worktree for %s at %s', spec.name, spec.start, exc_info=True)
        return None


async def _prepare(env: _Env, spec: _TreeSpec, worktree: Path | None) -> TreeProblem | None:
    """Merge the member's tip onto the start, then provision as the merge gate does."""
    if worktree is None:
        return TreeProblem.PROVISION_FAILED
    if spec.merge_tip is not None and not await env.git_ops.merge_commit_into_worktree(worktree, spec.merge_tip):
        return TreeProblem.MERGE_FAILED
    if not await provision_merge_tree(worktree, env.config):
        return TreeProblem.PROVISION_FAILED
    return None


@dataclass(frozen=True)
class _FailedRun:
    """The checks one verify of a run failed, a test module's, a leg's or a member's, and that verify's evidence."""

    checks: tuple[Check, ...]
    evidence: FailureEvidence


_Ran = tuple[dict[Check, CheckStatus], tuple[_FailedRun, ...]]


async def _run_checks(
    env: _Env, worktree: Path, checks: Sequence[Check], mapping: Mapping[Check, _Target],
) -> _Ran:
    """One run of *checks* on *worktree*, in the merge role: the tests, then the rest; statuses in *checks* order.

    The failed runs are the test modules' in run order, then the rest's in *checks* order.
    """
    tests = [check for check in checks if check.kind is CheckKind.TEST]
    rest = [check for check in checks if check.kind is not CheckKind.TEST]
    test_statuses, test_failed = await _run_tests(env, worktree, tests, mapping)
    rest_statuses, rest_failed = await _run_each_alone(env, worktree, rest)
    statuses = test_statuses | rest_statuses
    return {check: statuses[check] for check in checks}, test_failed + rest_failed


def _confirmed(failed_runs: Sequence[_FailedRun], confirm: Mapping[Check, CheckStatus]) -> FailureEvidence | None:
    """The evidence of the first failed run with a check the second run failed too; None when none has one."""
    return next(
        (run.evidence for run in failed_runs if any(confirm.get(c) is CheckStatus.FAIL for c in run.checks)),
        None,
    )


async def _run_tests(env: _Env, worktree: Path, checks: Sequence[Check], mapping: Mapping[Check, _Target]) -> _Ran:
    """One run of the test *checks* on *worktree*, by module, serially."""
    statuses: dict[Check, CheckStatus] = {}
    groups: dict[str, dict[Check, str]] = {}
    for check in checks:
        target = mapping.get(check)
        if target is None:
            statuses[check] = CheckStatus.ERROR
        elif not (worktree / target[1].split('::', 1)[0]).exists():
            statuses[check] = CheckStatus.ABSENT
        else:
            groups.setdefault(target[0], {})[check] = target[1]
    group_runs = await run_node_id_groups(worktree, env.config, [
        NodeIdGroup(module=env.module_configs[prefix], qualified_by_id={c.test_id or '': q for c, q in by_check.items()})
        for prefix, by_check in groups.items()
    ])
    failed: list[_FailedRun] = []
    for group_run in group_runs:
        group = groups[group_run.module]
        statuses.update(await _group_statuses(env, worktree, group_run, group))
        failed.extend(_failed_run(group_run.verify, statuses, group))
    return statuses, tuple(failed)


async def _group_statuses(
    env: _Env, worktree: Path, group_run: NodeIdGroupRun, group: Mapping[Check, str],
) -> dict[Check, CheckStatus]:
    """Each check's status from its result; an id the run did not report is ABSENT when its file collects without it."""
    results = {check: group_run.results[check.test_id or ''] for check in group}
    unreported = [group[c] for c, result in results.items() if result.status == 'error' and not result.detail]
    held = await node_id_collections(worktree, env.config, env.module_configs[group_run.module], unreported)
    return {check: _status_of(result, held.get(group[check])) for check, result in results.items()}


def _status_of(result: NodeIdResult, held: NodeIdCollection | None) -> CheckStatus:
    if result.status == 'pass':
        return CheckStatus.PASS
    if result.status == 'fail':
        return CheckStatus.FAIL
    return CheckStatus.ABSENT if held is NodeIdCollection.NOT_IN_FILE else CheckStatus.ERROR


def _failed_run(
    verify: VerifyResult | None, statuses: Mapping[Check, CheckStatus], checks: Iterable[Check],
) -> tuple[_FailedRun, ...]:
    """*verify*'s failed run of the *checks* it ran, when it failed one; else none."""
    failing = tuple(c for c in checks if statuses[c] is CheckStatus.FAIL)
    if verify is None or not failing:
        return ()
    evidence = FailureEvidence(
        category=verify.category, cause_hint=verify.cause_hint or None, report=verify.failure_report(),
    )
    return (_FailedRun(failing, evidence),)


_STATUS_OF_LEG_VERDICT: Mapping[LegVerdict, CheckStatus] = MappingProxyType({
    LegVerdict.PASSED: CheckStatus.PASS, LegVerdict.FAILED: CheckStatus.FAIL, LegVerdict.NO_VERDICT: CheckStatus.ERROR,
})

_STATUS_OF_MEMBER_OUTCOME: Mapping[MemberOutcome, CheckStatus] = MappingProxyType({
    MemberOutcome.PASSED: CheckStatus.PASS,
    MemberOutcome.FAILED: CheckStatus.FAIL,
    MemberOutcome.ABSENT: CheckStatus.ABSENT,
    MemberOutcome.NO_VERDICT: CheckStatus.ERROR,
})


async def _run_each_alone(env: _Env, worktree: Path, checks: Sequence[Check]) -> _Ran:
    """Each leg or member check run alone on *worktree*, serially, in order."""
    statuses: dict[Check, CheckStatus] = {}
    failed: list[_FailedRun] = []
    for check in checks:
        run = _run_member if check.kind is CheckKind.RUN_ALL_MEMBER else _run_leg
        statuses[check], verify = await run(env, worktree, check)
        failed.extend(_failed_run(verify, statuses, (check,)))
    return statuses, tuple(failed)


async def _run_leg(env: _Env, worktree: Path, check: Check) -> tuple[CheckStatus, VerifyResult | None]:
    """*check*'s module leg alone: ERROR for a module not registered, ABSENT for one not in *worktree*."""
    module = env.module_configs.get(check.module or '')
    if module is None:
        return CheckStatus.ERROR, None
    if not (worktree / module.prefix).is_dir():
        return CheckStatus.ABSENT, None
    run = await run_leg_alone(worktree, env.config, module, LEG_OF_CHECK_KIND[check.kind])
    return _STATUS_OF_LEG_VERDICT[run.verdict], run.verify


async def _run_member(env: _Env, worktree: Path, check: Check) -> tuple[CheckStatus, VerifyResult | None]:
    """*check*'s run-all member alone: ABSENT when the suite in *worktree* has no such member."""
    run = await run_member_alone(worktree, env.config, check.test_id or '')
    return _STATUS_OF_MEMBER_OUTCOME[run.outcome], run.verify


async def run_tree(
    git_ops: GitOps,
    config: OrchestratorConfig,
    module_configs: Mapping[str, ModuleConfig],
    commit: str,
    checks: Sequence[Check],
    *,
    budget_secs: float,
    tree: str = 'control',
    red_test_modules: frozenset[str] = frozenset(),
) -> TreeRun:
    """Run *checks* on *commit* alone, its test checks mapped on that tree, the failing ones twice; never raises.

    The tree runs exactly as one of :func:`run_scan`'s trees does: a fresh
    ``CULPRIT_SCAN`` worktree, provisioned as the merge gate provisions its
    own, removed on every exit. A cancellation propagates once it is removed.
    """
    env = _Env(git_ops, config, module_configs)

    def mapper(worktree: Path) -> Mapping[Check, _Target]:
        return _map_checks(worktree, module_configs, checks, red_test_modules)

    return await _run_tree_spec(
        env, _TreeSpec(name=tree, start=commit), checks, mapper, budget_secs=budget_secs, gate=_OpenGate(),
    )


# ---------------------------------------------------------------------------
# Running a scan
# ---------------------------------------------------------------------------


class _TreeGate:
    """Up to *concurrency* trees share the scan; a tree's second run runs alone.

    ``shared()`` admits a tree for its merge, provisioning and first run while
    fewer than *concurrency* hold it and no second run is running or waiting,
    so a waiting second run is never starved. ``alone()`` waits until no tree
    holds ``shared()`` and no other second run is running. Each state change
    is made before the notify that announces it.
    """

    def __init__(self, concurrency: int) -> None:
        self._concurrency = concurrency
        self._changed = asyncio.Condition()
        self._sharing = 0
        self._waiting_alone = 0
        self._alone = False

    def _admits_shared(self) -> bool:
        return self._sharing < self._concurrency and not self._alone and not self._waiting_alone

    def _admits_alone(self) -> bool:
        return not self._sharing and not self._alone

    async def _announce(self) -> None:
        async with self._changed:
            self._changed.notify_all()

    @contextlib.asynccontextmanager
    async def shared(self) -> AsyncIterator[None]:
        async with self._changed:
            await self._changed.wait_for(self._admits_shared)
            self._sharing += 1
        try:
            yield
        finally:
            self._sharing -= 1
            await self._announce()

    @contextlib.asynccontextmanager
    async def alone(self) -> AsyncIterator[None]:
        async with self._changed:
            self._waiting_alone += 1
            try:
                await self._changed.wait_for(self._admits_alone)
            finally:
                self._waiting_alone -= 1
                self._changed.notify_all()
            self._alone = True
        try:
            yield
        finally:
            self._alone = False
            await self._announce()


def _fixed(mapping: Mapping[Check, _Target]) -> _Mapper:
    """A mapper that gives every tree the one mapping made on the tip."""

    def mapper(_worktree: Path) -> Mapping[Check, _Target]:
        return mapping

    return mapper


async def _map_on_tip(env: _Env, scan: ScanInput) -> Mapping[Check, _Target] | None:
    """Each check's module, mapped once in an unprovisioned checkout of the tip; None when there is none."""
    try:
        async with env.git_ops.ephemeral_worktree(WorktreeKind.CULPRIT_SCAN, scan.tip_commit) as tip:
            return _map_checks(tip, env.module_configs, scan.checks, scan.red_test_modules)
    except Exception:
        logger.warning('culprit scan %s: no checkout of the tip %s to map on', scan.observation_id,
                       scan.tip_commit[:12], exc_info=True)
        return None


def _control_specs(scan: ScanInput) -> tuple[_TreeSpec, ...]:
    root, tip = _TreeSpec('root', scan.root_commit), _TreeSpec('tip', scan.tip_commit)
    if scan.base_commit == scan.root_commit:
        return (root, tip)
    return (root, _TreeSpec('base', scan.base_commit), tip)


def live_checks(scan: ScanInput, controls: Sequence[TreeRun]) -> tuple[Check, ...]:
    """The checks that fail on the tip and pass or are absent on the root and the base; none after a problem."""
    found = _controls(scan, {run.tree: run for run in controls})
    return () if found is None else _classify(scan.checks, found).of(_Class.LIVE)


def _member_spec(scan: ScanInput, member: ScanMember) -> _TreeSpec | None:
    """The member's own tree, or the root with its tip merged onto it; None when it has neither."""
    if member.own_tree is not None:
        return _TreeSpec(member.request_id, member.own_tree)
    if member.tip is not None:
        return _TreeSpec(member.request_id, scan.root_commit, merge_tip=member.tip)
    return None


def _no_tree(name: str, problem: TreeProblem) -> TreeRun:
    return TreeRun(tree=name, statuses={}, confirm={}, failure=None, secs=0.0, problem=problem)


async def run_scan(
    git_ops: GitOps,
    config: OrchestratorConfig,
    module_configs: Mapping[str, ModuleConfig],
    scan: ScanInput,
    *,
    tree_budget_secs: float,
    concurrency: int,
) -> tuple[TreeRun, ...]:
    """Run *scan*'s checks on the root, the base (when it differs) and the tip, then on each member alone.

    The test checks are mapped to modules once, on the tip; a leg check names
    its own, and a member check needs none. The controls run one after the other; the members run only on
    the live checks, ``concurrency`` at a time, starting in land order, and
    only when no control has a problem.
    A member's second run starts when no other tree of the scan is running,
    and a tree's budget does not count the wait for it.
    Returns the controls' runs, then the members' in land order; with no
    checkout of the tip to map on, one ``tip`` run with ``PROVISION_FAILED``.
    Every worktree is removed on every exit, a cancellation included.
    """
    if concurrency < 1:
        raise ValueError(f'run_scan needs a concurrency of at least 1 (concurrency={concurrency!r})')
    env = _Env(git_ops, config, module_configs)
    mapping = await _map_on_tip(env, scan)
    if mapping is None:
        return (_no_tree('tip', TreeProblem.PROVISION_FAILED),)
    mapper = _fixed(mapping)
    controls: list[TreeRun] = []
    for spec in _control_specs(scan):
        controls.append(await _run_tree_spec(
            env, spec, scan.checks, mapper, budget_secs=tree_budget_secs, gate=_OpenGate(),
        ))
    live = live_checks(scan, controls)
    if not live:
        return tuple(controls)
    gate = _TreeGate(concurrency)

    async def run_member(member: ScanMember) -> TreeRun:
        spec = _member_spec(scan, member)
        if spec is None:
            return _no_tree(member.request_id, TreeProblem.NO_TREE)
        return await _run_tree_spec(env, spec, live, mapper, budget_secs=tree_budget_secs, gate=gate)

    members = await gather_unwound(*(run_member(member) for member in scan.members))
    return (*controls, *members)


# ---------------------------------------------------------------------------
# The command
# ---------------------------------------------------------------------------

#: The defaults of plans/merge-pool-batches-prd.md §6.7's scan_tree_budget_secs and scan_concurrency.
_DEFAULT_TREE_BUDGET_SECS = 600.0
_DEFAULT_CONCURRENCY = 4


class _Refusal(Exception):
    """Why the command will not scan an observation."""


def _observation_row(store: EventStore, observation_id: str) -> Mapping[str, Any]:
    for row in store.fetch_events_by_type_all_runs(EventType.merge_observation):
        if isinstance(row['data'], Mapping) and row['data'].get('observation_id') == observation_id:
            return row
    raise _Refusal(
        f'no merge_observation row has observation id {observation_id!r} '
        '(a failed read of the event store reads as not found too)'
    )


def _red_test_modules(store: EventStore, task_id: str | None, merge_commit: object) -> frozenset[str]:
    """The modules whose test unit ran red in the newest red merge verify of *task_id* on *merge_commit*."""
    reds = [
        row['data'] for row in store.fetch_events_by_type_all_runs(EventType.merge_verify, task_id=task_id)
        if isinstance(row['data'], Mapping)
        and row['data'].get('merge_sha') == merge_commit and row['data'].get('passed') is False
    ]
    try:
        units = units_from_wire(reds[-1].get('units') or ()) if reds else ()
    except (KeyError, TypeError, ValueError):
        logger.warning('culprit scan: the units of a merge_verify row of task %s do not decode', task_id,
                       exc_info=True)
        return frozenset()
    legs = filter(None, map(module_leg_of, red_module_legs(units)))
    return frozenset(module for module, leg in legs if leg is Leg.TEST)


def _scan_of(store: EventStore, observation_id: str) -> ScanInput:
    row = _observation_row(store, observation_id)
    data = row['data']
    try:
        facts = VerdictFacts.from_event_data(data.get('facts'))
        tree = None if data.get('tree') is None else TestedTree.from_wire(data['tree'])
    except (MergeEvidenceDecodeError, TestedTreeViolation) as exc:
        raise _Refusal(f'observation {observation_id} does not decode: {exc}') from exc
    if facts.evidence is not Evidence.RED or facts.failing is None:
        raise _Refusal(f'observation {observation_id} is not red: its evidence is {facts.evidence.value}')
    if tree is None:
        raise _Refusal(f'observation {observation_id} records no tested tree')
    red_modules = _red_test_modules(store, row['task_id'], data.get('merge_commit'))
    try:
        return scan_input(observation_id, tree, facts.failing, red_test_modules=red_modules)
    except ScanInputViolation as exc:
        raise _Refusal(f'observation {observation_id} cannot be scanned: {exc}') from exc


def _load(root: Path, config_path: Path, observation_id: str) -> tuple[OrchestratorConfig, ScanInput]:
    try:
        config = load_config(config_path)
    except Exception as exc:
        raise _Refusal(f'the config {config_path} does not load: {exc}') from exc
    if config.project_root != root:
        raise _Refusal(
            f"the config's project_root {config.project_root} is not the project root {root}: "
            'its modules would be read from another tree'
        )
    db = runs_db(root)
    if not db.is_file():
        raise _Refusal(f'there is no event store at {db}')
    return config, _scan_of(EventStore(db, run_id='culprit-scan-cli'), observation_id)


def _label(check: Check) -> str:
    return check.test_id or f'{check.module}:{check.kind.value}'


def _labels(checks: Sequence[Check]) -> str:
    return ', '.join(_label(check) for check in checks)


def _render_run(run: TreeRun) -> list[str]:
    lines = [f'tree {run.tree}: {"ok" if run.problem is None else run.problem.value}, {run.secs:.1f}s']
    for check, status in run.statuses.items():
        confirm = run.confirm.get(check)
        lines.append(f'  {_label(check)}: {status.value}' + ('' if confirm is None else f', confirm {confirm.value}'))
    if run.failure is not None:
        hint = f' ({run.failure.cause_hint})' if run.failure.cause_hint else ''
        lines.append(f'  failure: {run.failure.category}{hint}')
    return lines


def _render_verdict(verdict: ScanVerdict) -> list[str]:
    lines = [f'outcome: {verdict.outcome.value}']
    for name, checks in (
        ('main failed', verdict.main_failed), ('ahead failed', verdict.ahead_failed), ('dropped', verdict.dropped),
    ):
        if checks:
            lines.append(f'{name}: {_labels(checks)}')
    for request_id, member_verdict in verdict.members.items():
        culprit_for = verdict.culprit_checks.get(request_id, ())
        lines.append(f'  {request_id}: {member_verdict.value}' + (f' for {_labels(culprit_for)}' if culprit_for else ''))
    return lines


def _render(scan: ScanInput, runs: Sequence[TreeRun], verdict: ScanVerdict) -> str:
    """The command's report: what was scanned, each tree's runs, then the verdict."""
    lines = [
        f'culprit scan of observation {scan.observation_id}',
        f'root {scan.root_commit[:12]}, base {scan.base_commit[:12]}, tip {scan.tip_commit[:12]}; '
        f'{len(scan.members)} members, {len(scan.checks)} checks',
    ]
    for run in runs:
        lines.extend(_render_run(run))
    lines.extend(_render_verdict(verdict))
    return '\n'.join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='python -m orchestrator.merge_lane.culprit_scan',
        description=(
            "Run a red merge observation's culprit scan and print what each tree showed and the verdict. "
            'It writes no event and changes nothing in the lane.'
        ),
    )
    parser.add_argument('observation_id', help='the observation_id of a merge_observation row')
    parser.add_argument('--project-root', type=Path, default=None, help='default: the current directory')
    parser.add_argument('--config', type=Path, default=None,
                        help='default: <project root>/dark-factory-orchestrator.yaml')
    parser.add_argument('--tree-budget-secs', type=float, default=_DEFAULT_TREE_BUDGET_SECS)
    parser.add_argument('--concurrency', type=int, default=_DEFAULT_CONCURRENCY)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Scan one observation and print the report: 0 when the scan ran, 1 for a refusal, 2 for a usage error."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.concurrency < 1 or args.tree_budget_secs <= 0:
        parser.error('--concurrency must be at least 1 and --tree-budget-secs above 0')
    root = (args.project_root or Path.cwd()).resolve()
    try:
        config, scan = _load(root, args.config or root / 'dark-factory-orchestrator.yaml', args.observation_id)
    except _Refusal as refusal:
        print(f'culprit scan: {refusal}', file=sys.stderr)
        return 1
    runs = asyncio.run(run_scan(
        GitOps(config.git, root), config, config.module_configs_or_empty, scan,
        tree_budget_secs=args.tree_budget_secs, concurrency=args.concurrency,
    ))
    print(_render(scan, runs, attribute(scan, runs)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
