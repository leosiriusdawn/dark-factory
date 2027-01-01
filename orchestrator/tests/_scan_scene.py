"""Lane scenes where a red batch is scanned for its culprit (task 11052).

Built on the deep-chain scenes of ``_batch_state_scene.py``: one repo, one
events db, one merge journal, every verify on the local host. A lane here is
handed ``merge_evidence`` with scanning on and a ``TreeScanRunner`` over the
scene's repo, so a scanned member's tree is its own ``*.txt`` files over the
root. ``red_on`` makes a verified tree red with a readable failing test,
``red_leg_on`` red on a lint or type-check leg alone, ``red_member_on`` red on a
run-all member of the global test command alone, and ``fails_where``
makes a scanned tree fail a check (the test by default), all keyed on the
names' files. ``red_of`` makes a tree red with several readable failing ids,
or red in the global test command (``global_unit``), wherever a ``holding`` or
``holding_all`` test selects it. ``answers_by_tree`` answers each scanned tree
from a table keyed by control tree name or member task name. ``stacked``
runs a batch built on an unlanded head whose own verify is held on a remote.
``submit_together`` enqueues requests as the harness does, all reaching the
lane at once, so a cost-rule-sized batch is chosen from every one of them.
For a ``ScanQueue`` driven with no lane, ``batch_verdict`` builds the verdict
the lane would note: own members over ``own_tree``, owned by ``scan_owner``.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from _batch_state_scene import Running, running
from _merge_lane_fakes import (
    RestartScene,
    ScanAnswer,
    TreeAnswer,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    TreeScanRunner,
    TreeTest,
    TreeVerdict,
    lane_scene_config,
    passes,
    pinned_batch_size,
)
from _orch_helpers import make_placeholder_future
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind, Evidence, VerdictFacts

from orchestrator.config import GitConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.batch_rule import Rates
from orchestrator.merge_lane.batch_state import EntryVerdict, MemberTip
from orchestrator.merge_lane.culprit_scan import CheckStatus, ScanInput, ScanMember, TreeRun
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.merge_lane.observation import ChainBuild, write_merge_observation
from orchestrator.merge_lane.scan_lane import ScanEnd, merge_scan_data
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    Leg,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_name,
)

__all__ = [
    'Stacked',
    'T',
    'absent_on_root',
    'answers_by_tree',
    'batch_verdict',
    'event_rows',
    'fails_where',
    'holding',
    'holding_all',
    'member_tip',
    'observations',
    'own_tree',
    'recorded_rates',
    'red_leg_on',
    'red_member_on',
    'red_of',
    'red_on',
    'red_result',
    'scan_on',
    'scan_owner',
    'scan_rows',
    'scan_runner',
    'scanning',
    'seed_scanned_trees',
    'stacked',
    'submit_together',
    'verifies',
]

#: The failing test of every scene here.
T = 'tests/test_t.py::test_t'
_MODULE = 'orchestrator'
_T_CHECK = Check(CheckKind.TEST, None, T)
_LEG_CATEGORY = {Leg.LINT: 'lint_error', Leg.TYPE: 'type_error'}
_EVERY_ROW = 100_000


def scan_on(size: int = 4) -> MergeEvidenceConfig:
    """Scanning on, every batch pinned at *size* members (``pinned_batch_size``; the deep scene's default cap)."""
    return pinned_batch_size(size, scan='on')


def red_result(*test_ids: str, global_unit: bool = False) -> VerifyResult:
    """A red whose failing tests are readable: in the output and by module, the module's test leg ran red.

    With *global_unit* the module is the global test command's, so the red is never complete.
    """
    module = GLOBAL_MODULE if global_unit else _MODULE
    return VerifyResult(
        passed=False, test_output=''.join(f'FAILED {test_id} - AssertionError\n' for test_id in test_ids),
        lint_output='', type_output='', summary=f'red: {", ".join(test_ids)}', category='test',
        failing_test_ids=list(test_ids), failing_test_ids_by_module={module: list(test_ids)},
        units=(VerifyUnit(
            module_leg_name(None if global_unit else module, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED,
        ),),
    )


def holding(*names: str) -> TreeTest:
    """A tree holding one of *names*' files."""
    files = frozenset(f'{name}.txt' for name in names)
    return lambda tree: bool(tree & files)


def holding_all(*names: str) -> TreeTest:
    """A tree holding every one of *names*' files."""
    files = frozenset(f'{name}.txt' for name in names)
    return lambda tree: files <= tree


def red_of(*test_ids: str, where: TreeTest, global_unit: bool = False) -> TreeVerdict:
    """``red_result(*test_ids)`` for any verified tree *where* selects; green otherwise."""
    red = red_result(*test_ids, global_unit=global_unit)
    return lambda files: red if where(files) else passes().result


def red_on(test_id: str, *names: str) -> TreeVerdict:
    """Red on *test_id* for any verified tree holding one of *names*' files; green otherwise."""
    return red_of(test_id, where=holding(*names))


def _leg_red_result(leg: Leg, files: frozenset[str]) -> VerifyResult:
    """A red of *leg* alone: no failing test, the module's test leg green and its *leg* red."""
    output = f'{leg.value} red: {sorted(files)}\n'
    return VerifyResult(
        passed=False, test_output='',
        lint_output=output if leg is Leg.LINT else '', type_output=output if leg is Leg.TYPE else '',
        summary=f'red: {sorted(files)}', category=_LEG_CATEGORY[leg],
        failing_test_ids_by_module={_MODULE: []},
        units=(
            VerifyUnit(module_leg_name(_MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_GREEN),
            VerifyUnit(module_leg_name(_MODULE, leg), UnitTier.MODULE, None, UnitOutcome.RAN_RED),
        ),
    )


def red_leg_on(leg: Leg, *names: str) -> TreeVerdict:
    """Red on module ``orchestrator``'s *leg* alone for any verified tree holding one of *names*' files; green otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)

    def verdict(files: frozenset[str]) -> VerifyResult:
        return _leg_red_result(leg, files) if files & red_files else passes().result
    return verdict


def red_member_on(member: str, *names: str) -> TreeVerdict:
    """Red on the run-all *member* alone, in the global test command and with no readable test id,
    for any verified tree holding one of *names*' files; green otherwise."""
    red = dataclasses.replace(
        red_result(global_unit=True), summary=f'red: {member}', test_leg_failed=True,
        failing_test_ids=None, failing_test_ids_by_module=None, run_all_failed_members=[member],
    )
    where = holding(*names)
    return lambda files: red if where(files) else passes().result


def fails_where(*names: str, check: Check = _T_CHECK) -> ScanAnswer:
    """A scanned tree fails *check* (twice) when it holds one of *names*' files, and passes every check otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)

    def answer(tree: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
        red = files is not None and bool(files & red_files)
        return TreeAnswer(statuses={check: CheckStatus.FAIL} if red and check in checks else {})
    return answer


def answers_by_tree(table: Mapping[str, TreeAnswer], request_ids: Mapping[str, str]) -> ScanAnswer:
    """Each scanned tree answers as *table* names it, by control tree name (``root``, ``base``, ``tip``)
    or by member task name (*request_ids* maps a task name to its request id); any other tree passes."""
    by_tree = {request_ids.get(name, name): said for name, said in table.items()}
    passing = TreeAnswer(statuses={})
    return lambda tree, files, checks: by_tree.get(tree, passing)


def absent_on_root(*names: str, check: Check = _T_CHECK) -> ScanAnswer:
    """*check* absent on the root tree; every other tree answers as ``fails_where(*names)`` does."""
    elsewhere = fails_where(*names, check=check)

    def answer(tree: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
        if tree == 'root':
            return TreeAnswer(statuses={check: CheckStatus.ABSENT} if check in checks else {})
        return elsewhere(tree, files, checks)
    return answer


def scan_runner(scene: RestartScene, *names: str, check: Check = _T_CHECK) -> TreeScanRunner:
    """A runner over *scene*'s repo whose trees fail *check* (``T`` by default) where they hold one of *names*' files."""
    return TreeScanRunner(fails_where(*names, check=check), repo=scene.config.project_root)


@contextlib.asynccontextmanager
async def scanning(
    scene: RestartScene, verifier: TreeKeyedVerifier, runner: TreeScanRunner | None, **lane_kwargs: Any,
) -> AsyncIterator[Running]:
    """A first-process lane over *scene* that scans red batches through *runner*."""
    async with running(
        scene, verifier, merge_evidence=lane_kwargs.pop('merge_evidence', scan_on()), scan_runner=runner,
        **lane_kwargs,
    ) as run:
        yield run


@dataclasses.dataclass(frozen=True)
class Stacked:
    """A running ``stacked`` lane, and the event that releases its head's held verify."""

    run: Running
    release_head: asyncio.Event


def _files(requests: Sequence[MergeRequest]) -> frozenset[str]:
    return frozenset(f'{request.task_id}.txt' for request in requests)


@contextlib.asynccontextmanager
async def stacked(
    scene: RestartScene, head: Sequence[MergeRequest], batch: Sequence[MergeRequest],
    verifier: TreeKeyedVerifier, runner: TreeScanRunner | None, *, head_verdict: TreeVerdict, **lane_kwargs: Any,
) -> AsyncIterator[Stacked]:
    """A scanning lane over *scene* where *batch* is built on the unlanded *head*, yielded once *batch* has verified.

    The head verifies with *head_verdict* on the remote ``ahead-host``, held
    until ``release_head`` is set; the batch, chained on it (speculation depth
    2, ``scan_on(len(batch))`` unless *lane_kwargs* name ``merge_evidence``),
    verifies on the local host with *verifier*.
    """
    head_files, batch_files = _files(head), _files(batch)
    entered, release = asyncio.Event(), asyncio.Event()
    remote = TreeKeyedRemote(
        'ahead-host', scene.config.project_root, verdict=head_verdict,
        hold=lambda files: head_files <= files and not files & batch_files, release=release, entered=entered,
    )
    settings = lane_kwargs.pop('merge_evidence', scan_on(len(batch)))
    waiting = (*head, *batch)
    async with scanning(
        scene, verifier, runner, merge_evidence=settings, speculation_depth=2, remote_runners=[remote], **lane_kwargs,
    ) as run:
        run.put(*waiting)
        await run.run.reaches(entered, label="the head's verify held on the remote", unresolved=waiting)
        await run.run.until(
            lambda: any(batch_files <= files for _owner, files, _seen in verifier.calls),
            label='the stacked batch verified locally', unresolved=waiting,
        )
        yield Stacked(run, release)


async def submit_together(run: Running, events: EventStore, *requests: MergeRequest) -> None:
    """Enqueue *requests* as ``Running.submit`` does, each writing its merge_queued and merge_finalized rows,
    but hand them to the lane in one step: no await separates them, so the merger never picks one alone."""
    staged: asyncio.Queue[Any] = asyncio.Queue()
    for request in requests:
        await enqueue_merge_request(staged, request, events)
    run.put(*(staged.get_nowait() for _ in requests))


def event_rows(scene: RestartScene, event_type: EventType, task_id: str | None = None) -> list[dict[str, Any]]:
    """The data of every *event_type* row, of a verify *task_id* owned when given, from every run, oldest first."""
    rows = scene.events('reader').fetch_events_after([event_type], 0, _EVERY_ROW)
    return [row['data'] for row in rows if task_id is None or row['task_id'] == task_id]


def scan_rows(scene: RestartScene) -> list[dict[str, Any]]:
    """The data of every ``merge_scan`` row, from every run, oldest first."""
    return event_rows(scene, EventType.merge_scan)


def observations(scene: RestartScene, task_id: str) -> list[dict[str, Any]]:
    """The data of every ``merge_observation`` row of a verify *task_id* owned, from every run, oldest first."""
    return event_rows(scene, EventType.merge_observation, task_id)


def verifies(scene: RestartScene, task_id: str) -> list[dict[str, Any]]:
    """The data of every ``merge_verify`` row of a verify *task_id* owned, from every run, oldest first."""
    return event_rows(scene, EventType.merge_verify, task_id)


def recorded_rates(wire: dict[str, Any]) -> Rates:
    """The rates a ``rule_plan`` row records, as the rule reads them."""
    return Rates.from_wire(wire, 'rule_plan.rates')


def seed_scanned_trees(scene: RestartScene, *, trees: int, tree_secs: float, verify_secs: float) -> None:
    """An earlier run's rows: one scan of *trees* trees of *tree_secs* each, and one passed verify of *verify_secs*."""
    store = scene.events('earlier')
    scan = ScanInput(
        observation_id='earlier-red', root_commit='root', base_commit='root', tip_commit='tip',
        members=(ScanMember(request_id='earlier-1', tip='t1', own_tree='tree-1'),), checks=(_T_CHECK,), complete=True,
    )
    runs = [
        TreeRun(tree=f'tree-{i}', statuses={}, confirm={}, failure=None, secs=tree_secs, problem=None)
        for i in range(trees)
    ]
    store.emit_checked(EventType.merge_scan, data=merge_scan_data(
        scan, outcome=ScanEnd.APPLIED, reason=None, runs=runs, verdict=None, waited_secs=None, probe=False,
    ))
    passed = VerdictFacts(evidence=Evidence.PASS, no_evidence=None, failing=None, duration_secs=verify_secs, host='local')
    write_merge_observation(
        store, task_id='earlier', request_id='earlier-1', merge_commit='m1', tree=None, facts=passed, rule_plan=None,
        chain_build=ChainBuild(reserved=1, built=1, truncated_reason=None),
    )


def member_tip(request_id: str) -> str:
    """The tip commit an own member's ``MemberTip`` and ``TreeMember`` carry in a ``batch_verdict``."""
    return f't{request_id}'


def own_tree(own: Sequence[str], *, stacked: bool = False, root: str | None = 'root') -> TestedTree:
    """The tree the own members *own* were verified on, over *root*; *stacked* builds it on unlanded X."""
    built_on = (TreeMember('X', 'X', 'mX', 'tX', False),) if stacked else ()
    members = tuple(TreeMember(rid, rid, f'm{rid}', member_tip(rid), True) for rid in own)
    return TestedTree(base_commit='mX' if stacked else 'root', root_commit=root, members=(*built_on, *members))


def scan_owner() -> MergeRequest:
    """The batch's owner, request S: never run, only named by a scan's probe."""
    config = lane_scene_config(
        Path('/nonexistent'),
        GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        max_concurrent_tasks=1,
    )
    return MergeRequest(
        task_id='S', branch=QueuedBranch.parse('task/S', 'task/'), worktree=Path('/nonexistent/wt'), pre_rebased=False,
        task_files=None, module_configs=[], config=config, result=make_placeholder_future(), lane='normal',
    )


def batch_verdict(
    own: Sequence[str],
    *,
    facts: VerdictFacts | None,
    result: VerifyResult | None,
    observation_id: str,
    passed: bool = False,
    tree: TestedTree | None = None,
) -> EntryVerdict:
    """The verdict on the batch of own members *own*, over ``own_tree(own)`` unless *tree* is named."""
    return EntryVerdict(
        members=tuple(MemberTip(rid, member_tip(rid)) for rid in own),
        passed=passed,
        facts=facts,
        observation_id=observation_id,
        tree=own_tree(own) if tree is None else tree,
        result=result,
        owner=scan_owner(),
        origin_is_local=False,
    )
