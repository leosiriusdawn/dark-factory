"""Lane scenes where a red batch is scanned for its culprit (task 11052).

Built on the deep-chain scenes of ``_batch_state_scene.py``: one repo, one
events db, one merge journal, every verify on the local host. A lane here is
handed ``merge_evidence`` with scanning on and a ``TreeScanRunner`` over the
scene's repo, so a scanned member's tree is its own ``*.txt`` files over the
root. ``red_on`` makes a verified tree red with a readable failing test,
``red_leg_on`` red on a lint or type-check leg alone, and ``fails_where``
makes a scanned tree fail a check (the test by default), all keyed on the
names' files.
"""
from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import Any

from _batch_state_scene import Running, running
from _merge_lane_fakes import (
    RestartScene,
    ScanAnswer,
    TreeAnswer,
    TreeKeyedVerifier,
    TreeScanRunner,
    TreeVerdict,
    passes,
    pinned_batch_size,
)
from shared.merge_evidence import Check, CheckKind, Evidence, VerdictFacts

from orchestrator.event_store import EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Rates
from orchestrator.merge_lane.culprit_scan import CheckStatus, ScanInput, ScanMember, TreeRun
from orchestrator.merge_lane.observation import ChainBuild, write_merge_observation
from orchestrator.merge_lane.scan_lane import ScanEnd, merge_scan_data
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

__all__ = [
    'T',
    'absent_on_root',
    'fails_where',
    'observations',
    'recorded_rates',
    'red_leg_on',
    'red_on',
    'scan_on',
    'scan_rows',
    'scan_runner',
    'scanning',
    'seed_scanned_trees',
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


def _red_result(test_id: str, files: frozenset[str]) -> VerifyResult:
    """A red whose failing test is readable: in the output, by module, and its module's test leg ran red."""
    return VerifyResult(
        passed=False, test_output=f'FAILED {test_id} - AssertionError\n', lint_output='', type_output='',
        summary=f'red: {sorted(files)}', category='test',
        failing_test_ids=[test_id], failing_test_ids_by_module={_MODULE: [test_id]},
        units=(VerifyUnit(module_leg_name(_MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


def red_on(test_id: str, *names: str) -> TreeVerdict:
    """Red on *test_id* for any verified tree holding one of *names*' files; green otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)

    def verdict(files: frozenset[str]) -> VerifyResult:
        return _red_result(test_id, files) if files & red_files else passes().result
    return verdict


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


def fails_where(*names: str, check: Check = _T_CHECK) -> ScanAnswer:
    """A scanned tree fails *check* (twice) when it holds one of *names*' files, and passes every check otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)

    def answer(tree: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
        red = files is not None and bool(files & red_files)
        return TreeAnswer(statuses={check: CheckStatus.FAIL} if red and check in checks else {})
    return answer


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


def scan_rows(scene: RestartScene) -> list[dict[str, Any]]:
    """The data of every ``merge_scan`` row, from every run, oldest first."""
    rows = scene.events('reader').fetch_events_after([EventType.merge_scan], 0, _EVERY_ROW)
    return [row['data'] for row in rows]


def observations(scene: RestartScene, task_id: str) -> list[dict[str, Any]]:
    """The data of every ``merge_observation`` row of a verify *task_id* owned, from every run, oldest first."""
    rows = scene.events('reader').fetch_events_after([EventType.merge_observation], 0, _EVERY_ROW)
    return [row['data'] for row in rows if row['task_id'] == task_id]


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
