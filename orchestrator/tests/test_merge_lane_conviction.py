"""The merger applies a culprit scan's pending conviction before a pick (task 11052).

plans/merge-pool-batches-prd.md 6.4 and section 7 rows 29-31, S1 and S2:
driven through ``merge_lane/conviction.py::apply_pending_convictions`` over a
fake ``ConvictionLane`` (a real ``BatchState`` holding a convicted scan, a dict
of waiting requests, a scripted branch tip, recording resolve and dry-run
callables).
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import make_placeholder_future
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_state import BatchState, Conviction
from orchestrator.merge_lane.conviction import ConvictionLane, apply_pending_convictions
from orchestrator.merge_lane.culprit_scan import (
    FailureEvidence,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    ScanVerdict,
)
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.verify_failure_outcome import conviction_outcome

pytestmark = pytest.mark.asyncio

_T = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_t.py::test_t')
_EVIDENCE = FailureEvidence(category='test_failure', cause_hint='B2: test_t', report='B2 failed test_t')


def _request(rid: str) -> MergeRequest:
    config = OrchestratorConfig(
        project_root=Path('/nonexistent'), max_concurrent_tasks=1,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
    )
    return MergeRequest(
        task_id=rid, branch=QueuedBranch.parse(f'task/{rid}', 'task/'), worktree=Path('/nonexistent/wt'),
        pre_rebased=False, task_files=None, module_configs=[], config=config, result=make_placeholder_future(),
        lane='normal', request_id=rid,
    )


class FakeLane:
    def __init__(self, tmp_path: Path, *, culprit_tip: str | None = 'tB2') -> None:
        self.store = EventStore(tmp_path / 'events.db', 'run-a')
        self.state = BatchState(
            store=self.store, escalations=escalation_port(None), settings=MergeEvidenceConfig(), now=lambda: 0.0,
        )
        members = (ScanMember('B1', 'tB1', None), ScanMember('B2', culprit_tip, None))
        self.state.begin_scan(ScanInput(
            observation_id='obs1', root_commit='root', base_commit='root', tip_commit='mB2', members=members,
            checks=(_T,), complete=True,
        ))
        self.state.apply_scan('obs1', ScanVerdict(
            outcome=ScanOutcome.ATTRIBUTED,
            members={'B1': MemberVerdict.CLEARED, 'B2': MemberVerdict.CULPRIT},
            culprit_checks={'B2': (_T,)},
        ), {'B2': _EVIDENCE})
        self.waiting: dict[str, MergeRequest] = {'B2': _request('B2')}
        self.tips: dict[str, str | None] = {'B2': 'tB2'}
        self.while_reading: Callable[[], None] = lambda: None
        self.resolved: list[tuple[MergeRequest, MergeOutcome]] = []
        self.dry_runs: list[tuple[MergeRequest, MergeOutcome, FailureEvidence]] = []

    async def _branch_tip(self, req: MergeRequest) -> str | None:
        await asyncio.sleep(0)
        self.while_reading()
        return self.tips[req.request_id]

    def port(self) -> ConvictionLane:
        return ConvictionLane(
            batch_state=self.state,
            waiting_request=self.waiting.get,
            branch_tip=self._branch_tip,
            resolve=lambda req, outcome: self.resolved.append((req, outcome)),
            spawn_dry_run=lambda req, outcome, evidence: self.dry_runs.append((req, outcome, evidence)),
        )

    def rows(self) -> list[dict[str, Any]]:
        return [r['data'] for r in self.store.fetch_events_after([EventType.merge_batch_state], 0, 100)]

    def changes(self) -> list[str]:
        return [row['change'] for row in self.rows()]

    def lapsed(self) -> tuple[str, str | None]:
        """The newest row, which must be a lapse: its reason and the tip it read."""
        row = self.rows()[-1]
        assert row['change'] == 'lapsed'
        return row['reason'], row['tip']


async def test_a_waiting_culprit_at_the_scanned_tip_is_blocked_once(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path)
    culprit = lane.waiting['B2']

    await apply_pending_convictions(lane.port())
    await apply_pending_convictions(lane.port())

    expected = conviction_outcome(_EVIDENCE, (_T,))
    assert lane.resolved == [(culprit, expected)]
    assert lane.dry_runs == [(culprit, expected, _EVIDENCE)]
    assert lane.changes()[-1] == 'convicted'
    assert not lane.state.in_scan('B2')
    assert lane.state.pending_convictions() == {}


async def test_row30_another_tip_lapses_the_conviction(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path)
    lane.tips['B2'] = 'tB2-new'

    await apply_pending_convictions(lane.port())

    assert lane.resolved == [] and lane.dry_runs == []
    assert lane.lapsed() == ('moved', 'tB2-new')
    assert not lane.state.in_scan('B2')


async def test_an_unreadable_tip_lapses_the_conviction_and_says_so(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    lane = FakeLane(tmp_path)
    lane.tips['B2'] = None

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        await apply_pending_convictions(lane.port())

    assert lane.resolved == []
    assert lane.lapsed() == ('unreadable', None)
    assert any('B2' in r.getMessage() and 'could not be read' in r.getMessage() for r in caplog.records)


async def test_a_conviction_with_no_tip_lapses(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path, culprit_tip=None)
    lane.tips['B2'] = None

    await apply_pending_convictions(lane.port())

    assert lane.resolved == []
    assert lane.lapsed() == ('unscanned', None)


async def test_row31_a_request_not_waiting_is_left_alone(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path)
    lane.waiting.clear()

    await apply_pending_convictions(lane.port())

    assert lane.resolved == []
    assert lane.state.pending_convictions() == {
        'B2': Conviction(tip='tB2', evidence=_EVIDENCE, checks=(_T,)),
    }
    assert lane.state.in_scan('B2')


@pytest.mark.parametrize('settle', ['applied', 'forgotten', 'left'])
async def test_a_conviction_settled_while_the_tip_was_read_is_not_resolved(tmp_path: Path, settle: str) -> None:
    lane = FakeLane(tmp_path)

    def meanwhile() -> None:
        if settle == 'applied':
            lane.state.conviction_applied('B2')
        elif settle == 'forgotten':
            lane.state.forget('B2')
        else:
            lane.waiting.clear()

    lane.while_reading = meanwhile

    await apply_pending_convictions(lane.port())

    assert lane.resolved == [] and lane.dry_runs == []
    assert 'lapsed' not in lane.changes()


async def test_a_culprit_whose_waiter_cancelled_lapses_without_a_tip_read(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path)
    lane.waiting['B2'].result.cancel()

    def no_read() -> None:
        raise AssertionError('a settled culprit needs no tip read')

    lane.while_reading = no_read

    await apply_pending_convictions(lane.port())

    assert lane.resolved == [] and lane.dry_runs == []
    assert lane.lapsed() == ('left', None)
    assert not lane.state.in_scan('B2')
    assert lane.state.pending_convictions() == {}


async def test_a_culprit_cancelled_while_the_tip_was_read_lapses(tmp_path: Path) -> None:
    lane = FakeLane(tmp_path)

    def waiter_cancels() -> None:
        lane.waiting['B2'].result.cancel()

    lane.while_reading = waiter_cancels

    await apply_pending_convictions(lane.port())

    assert lane.resolved == [] and lane.dry_runs == []
    assert lane.lapsed() == ('left', 'tB2')
    assert not lane.state.in_scan('B2')
