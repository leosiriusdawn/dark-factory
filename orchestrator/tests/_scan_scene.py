"""Lane scenes where a red batch is scanned for its culprit (task 11052).

Built on the deep-chain scenes of ``_batch_state_scene.py``: one repo, one
events db, one merge journal, every verify on the local host. A lane here is
handed ``merge_evidence`` with scanning on and a ``TreeScanRunner`` over the
scene's repo, so a scanned member's tree is its own ``*.txt`` files over the
root. ``red_on`` makes a verified tree red with a readable failing test, and
``fails_where`` makes a scanned tree fail that test, both keyed on the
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
)
from shared.merge_evidence import Check, CheckKind

from orchestrator.event_store import EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.culprit_scan import CheckStatus
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

__all__ = [
    'T',
    'fails_where',
    'red_on',
    'scan_on',
    'scan_rows',
    'scan_runner',
    'scanning',
]

#: The failing test of every scene here.
T = 'tests/test_t.py::test_t'
_MODULE = 'orchestrator'
_EVERY_ROW = 100_000


def scan_on() -> MergeEvidenceConfig:
    return MergeEvidenceConfig(scan='on')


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


def fails_where(*names: str) -> ScanAnswer:
    """A scanned tree fails ``T`` (twice) when it holds one of *names*' files, and passes every check otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)
    check = Check(CheckKind.TEST, None, T)

    def answer(tree: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
        red = files is not None and bool(files & red_files)
        return TreeAnswer(statuses={check: CheckStatus.FAIL} if red and check in checks else {})
    return answer


def scan_runner(scene: RestartScene, *names: str) -> TreeScanRunner:
    """A runner over *scene*'s repo whose trees fail ``T`` where they hold one of *names*' files."""
    return TreeScanRunner(fails_where(*names), repo=scene.config.project_root)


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
