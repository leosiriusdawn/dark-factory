"""Recovery of abandoned merge-deferred members (task 4737).

Part 1 pins the pure ownership discriminator in
``orchestrator/src/orchestrator/merge_deferred_recovery.py``: who, if anyone,
still owns a parked member, and what recovering an abandoned one targets.
Part 2 drives ``AbandonedMemberSweep.run_pass`` against a fake lane and task
store, a real in-flight merge registry fed through the real ``merge_request``
chokepoint, and a real escalation queue.  Part 3 is the regression for members a
restart left parked: real git, a real merge worker and the real train
callbacks.
"""

from __future__ import annotations

import asyncio
import logging
import re
import threading
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _live_merge_worker import running_merge_worker
from _merge_lane_fakes import lane_scene_config
from _parked_task_store import (
    ParkedScheduler,
    abandoned_records,
    single_request,
    submit_single,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.merge_carrier_hold import (
    CARRIER_HOLD_RECORD_SHAPE,
    CarrierHold,
    CarrierHoldRecord,
    LegacyCarrierHold,
)
from test_git_ops_unstack import _commit_files, _init_repo, _make_git_ops, _rev_parse
from test_merge_lane_member_redrive import add_unlanded, land_attributed
from test_merge_lane_parked_custody import held_train_request, until_custody

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.harness import build_train_callback_factory
from orchestrator.merge_deferred_recovery import (
    MERGE_DEFERRED_ABANDONED_CATEGORY,
    AbandonedMemberSweep,
    DeclaredTrainRef,
    OwnershipView,
    ParkedMember,
    ParkedOwner,
    RecoveryTarget,
    TrainPeer,
    owner_of,
    recovery_targets,
)
from orchestrator.merge_lane import (
    InFlightMergeRegistry,
    MemberRedriveOutcome,
    MergeOutcome,
)
from orchestrator.merge_lane.worker import SpeculativeMergeWorker
from orchestrator.scheduler import train_order_key

pytestmark = pytest.mark.medium

NOW = datetime(2026, 10, 14, 12, 0, tzinfo=UTC)
TTL = timedelta(seconds=300)


def _row(tid: Any, *, status: str = 'merge-deferred', train: Any = None, **fields: Any) -> dict:
    metadata: dict[str, Any] = dict(fields.pop('metadata', {}))
    if train is not None:
        metadata['train'] = train
    return {'id': tid, 'status': status, 'metadata': metadata, **fields}


def _parse(row: Mapping[str, Any]) -> ParkedMember | None:
    return ParkedMember.from_task(row, now=NOW, claimant_ttl=TTL)


def _member(tid: str, train_id: str | None = None, order: int = 0) -> ParkedMember:
    train = None if train_id is None else DeclaredTrainRef(train_id, (0, order))
    return ParkedMember(task_id=tid, declared_train=train, claimant_live=False)


def _peer(tid: str, train_id: str, order: int, status: str = 'merge-deferred') -> TrainPeer:
    return TrainPeer(task_id=tid, status=status, train=DeclaredTrainRef(train_id, (0, order)))


def _view(
    *,
    custody: Iterable[str] = (),
    singles: Iterable[str] = (),
    workflow: Iterable[str] = (),
    external: Iterable[str] = (),
    carrier: Iterable[str] = (),
    peers: Iterable[TrainPeer] = (),
) -> OwnershipView:
    trains: dict[str, list[TrainPeer]] = {}
    for peer in peers:
        trains.setdefault(peer.train.train_id, []).append(peer)
    return OwnershipView(
        custody=frozenset(custody),
        single_requests=frozenset(singles),
        workflow_held=frozenset(workflow),
        externally_held=frozenset(external),
        carrier_held=frozenset(carrier),
        declared_trains={tid: tuple(members) for tid, members in trains.items()},
    )


def _sweep_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        rec.getMessage() for rec in caplog.records
        if rec.name == 'orchestrator.merge_deferred_recovery' and rec.levelno == logging.WARNING
    ]


class TestParkedMemberFromTask:
    def test_the_id_is_a_string(self) -> None:
        member = _parse(_row(42))
        assert member == ParkedMember(task_id='42', declared_train=None, claimant_live=False)

    def test_a_train_dict_is_a_declared_train(self) -> None:
        row = _row('a', train={'id': 'T', 'order': 1})
        member = _parse(row)
        assert member is not None
        assert member.declared_train == DeclaredTrainRef('T', train_order_key(row))
        assert member.declared_train == DeclaredTrainRef('T', (0, 1))

    @pytest.mark.parametrize('train', ['T', ['T'], {'order': 0}, {'id': '', 'order': 0}])
    def test_anything_but_a_train_dict_with_an_id_is_no_train(self, train: Any) -> None:
        member = _parse(_row('a', train=train))
        assert member is not None
        assert member.declared_train is None

    def test_no_train_metadata_is_no_train(self) -> None:
        member = _parse(_row('a'))
        assert member is not None
        assert member.declared_train is None

    def test_a_fresh_heartbeat_is_a_live_claimant(self) -> None:
        member = _parse(_row(
            'a', claimant_run_id='run-1', heartbeat_at=(NOW - timedelta(seconds=10)).isoformat(),
        ))
        assert member is not None
        assert member.claimant_live

    def test_the_legacy_infra_hold_flag_is_a_live_claimant(self) -> None:
        member = _parse(_row('a', metadata={'infra_hold': True}))
        assert member is not None
        assert member.claimant_live

    @pytest.mark.parametrize('fields', [
        {},
        {'claimant_run_id': '  ', 'heartbeat_at': NOW.isoformat()},
        {'claimant_run_id': 'run-1', 'heartbeat_at': (NOW - timedelta(hours=1)).isoformat()},
        {'claimant_run_id': 'run-1'},
    ])
    def test_a_stale_or_absent_claimant_is_not_live(self, fields: dict[str, str]) -> None:
        member = _parse(_row('a', **fields))
        assert member is not None
        assert not member.claimant_live

    @pytest.mark.parametrize('tid', [None, ''])
    def test_a_row_without_an_id_is_skipped(self, tid: Any) -> None:
        assert _parse(_row(tid)) is None

    @pytest.mark.parametrize(('value', 'hold'), [
        (
            {'holder': 'prd-session x', 'since': '2026-10-14T09:00:00Z', 'reason': 'lands x'},
            CarrierHoldRecord(
                holder='prd-session x', since=datetime(2026, 10, 14, 9, 0, tzinfo=UTC),
                reason='lands x',
            ),
        ),
        (True, LegacyCarrierHold()),
    ], ids=['record', 'legacy-true'])
    def test_a_carrier_hold_is_carried_typed(self, value: object, hold: CarrierHold) -> None:
        member = _parse(_row('a', metadata={'merge_carrier_hold': value}))
        assert member is not None
        assert member.carrier_hold == hold

    @pytest.mark.parametrize('metadata', [
        {}, {'merge_carrier_hold': False}, {'merge_carrier_hold': None},
    ])
    def test_no_carrier_hold_is_silent(
        self, metadata: dict[str, Any], caplog: pytest.LogCaptureFixture,
    ) -> None:
        member = _parse(_row('a', metadata=metadata))
        assert member is not None
        assert member.carrier_hold is None
        assert caplog.records == []

    @pytest.mark.parametrize(('value', 'defect'), [
        ('yes', "'yes'"), (1, '1, not a record'),
        ({'holder': 'prd-session x', 'reason': 'lands x'}, "'since'"),
    ])
    def test_a_malformed_carrier_hold_does_not_hold_and_warns_once(
        self, value: object, defect: str, caplog: pytest.LogCaptureFixture,
    ) -> None:
        member = _parse(_row('t-7', metadata={'merge_carrier_hold': value}))
        assert member is not None
        assert member.carrier_hold is None
        (warning,) = _sweep_warnings(caplog)
        for part in ('t-7', 'merge_carrier_hold', defect):
            assert part in warning


class TestTrainPeerFromTask:
    def test_a_train_row_is_a_peer_carrying_the_shared_order_key(self) -> None:
        row = _row(7, status='pending', train={'id': 'T', 'order': 'tip'})
        assert TrainPeer.from_task(row) == TrainPeer(
            task_id='7', status='pending', train=DeclaredTrainRef('T', train_order_key(row)),
        )

    def test_a_row_without_a_train_is_no_peer(self) -> None:
        assert TrainPeer.from_task(_row('a')) is None


class TestOwnerOf:
    def test_custody(self) -> None:
        assert owner_of(_member('a'), _view(custody=['a'])) is ParkedOwner.TRAIN_CUSTODY

    def test_a_live_single_request_owns_its_member(self) -> None:
        assert owner_of(_member('a'), _view(singles=['a'])) is ParkedOwner.SINGLE_REQUEST

    def test_a_peer_with_a_live_single_keeps_its_declared_train_active(self) -> None:
        view = _view(peers=[_peer('d0', 'T', 0), _peer('d1', 'T', 1)], singles=['d0'])
        assert owner_of(_member('d1', 'T', 1), view) is ParkedOwner.TRAIN_PEER_ACTIVE

    def test_workflow(self) -> None:
        assert owner_of(_member('a'), _view(workflow=['a'])) is ParkedOwner.WORKFLOW

    def test_external_hold(self) -> None:
        assert owner_of(_member('a'), _view(external=['a'])) is ParkedOwner.EXTERNAL_HOLD

    def test_a_carrier_hold_owns_its_member(self) -> None:
        held = ParkedMember(
            task_id='a', declared_train=None, claimant_live=False,
            carrier_hold=LegacyCarrierHold(),
        )
        assert owner_of(held, _view(carrier=['a'])) is ParkedOwner.CARRIER_HOLD

    def test_an_external_hold_wins_over_a_carrier_hold(self) -> None:
        view = _view(external=['a'], carrier=['a'])
        assert owner_of(_member('a'), view) is ParkedOwner.EXTERNAL_HOLD

    @pytest.mark.parametrize('status', ['pending', 'in-progress', 'blocked'])
    def test_an_unparked_peer_keeps_the_train_active(self, status: str) -> None:
        view = _view(peers=[_peer('d0', 'T', 0, status), _peer('d1', 'T', 1)])
        assert owner_of(_member('d1', 'T', 1), view) is ParkedOwner.TRAIN_PEER_ACTIVE

    @pytest.mark.parametrize('holder', ['custody', 'workflow', 'external', 'carrier'])
    def test_an_owned_parked_peer_keeps_the_train_active(self, holder: str) -> None:
        view = _view(peers=[_peer('d0', 'T', 0), _peer('d1', 'T', 1)], **{holder: ['d0']})
        assert owner_of(_member('d1', 'T', 1), view) is ParkedOwner.TRAIN_PEER_ACTIVE

    def test_a_train_whose_peers_are_all_parked_and_unowned_is_abandoned(self) -> None:
        view = _view(peers=[_peer('d0', 'T', 0), _peer('d1', 'T', 1)])
        assert owner_of(_member('d1', 'T', 1), view) is ParkedOwner.NONE

    def test_a_member_with_no_owner_is_abandoned(self) -> None:
        assert owner_of(_member('a'), _view()) is ParkedOwner.NONE

    def test_custody_wins_over_every_other_signal(self) -> None:
        view = _view(
            custody=['d1'], workflow=['d1'], external=['d1'],
            peers=[_peer('d0', 'T', 0, 'pending'), _peer('d1', 'T', 1)],
        )
        assert owner_of(_member('d1', 'T', 1), view) is ParkedOwner.TRAIN_CUSTODY


class TestRecoveryTargets:
    def test_a_member_of_no_train_is_its_own_target(self) -> None:
        (target,) = recovery_targets([_member('a')], _view())
        assert target.redrive_id == 'a'
        assert target.members == ('a',)
        assert target.strip_unlanded_base
        assert target.declared_train_id is None
        assert 'a' in target.label

    def test_an_abandoned_declared_train_is_one_target_its_tip_unstripped(self) -> None:
        peers = [_peer('d2', 'T', 2), _peer('d0', 'T', 0), _peer('d1', 'T', 1)]
        members = [_member(p.task_id, 'T', p.train.order_key[1]) for p in peers]

        targets = recovery_targets(members, _view(peers=peers))

        assert targets == (RecoveryTarget(
            redrive_id='d2', members=('d0', 'd1', 'd2'), label=targets[0].label,
            strip_unlanded_base=False, declared_train_id='T',
        ),)
        assert 'T' in targets[0].label

    def test_a_member_without_an_integer_order_is_the_tip_as_the_scheduler_sorts_it(
        self,
    ) -> None:
        rows = [
            _row('d0', train={'id': 'T', 'order': 0}),
            _row('dx', train={'id': 'T'}),
            _row('d1', train={'id': 'T', 'order': 1}),
        ]
        assert [train_order_key(row) for row in rows] == [(0, 0), (1, 0), (0, 1)]
        peers = [peer for row in rows if (peer := TrainPeer.from_task(row)) is not None]
        members = [m for row in rows if (m := _parse(row)) is not None]

        (target,) = recovery_targets(members, _view(peers=peers))

        assert target.redrive_id == 'dx'
        assert target.members == ('d0', 'd1', 'dx')


# ---------------------------------------------------------------------------
# Part 2: AbandonedMemberSweep.run_pass
# ---------------------------------------------------------------------------


@dataclass
class _FakeLane:
    custody: set[str] = field(default_factory=set)
    outcomes: dict[str, MemberRedriveOutcome] = field(default_factory=dict)
    raises_for: set[str] = field(default_factory=set)
    calls: list[tuple[list[str], bool]] = field(default_factory=list)
    during_redrive: dict[str, Callable[[], Awaitable[None]]] = field(default_factory=dict)

    def train_member_ids_in_custody(self) -> frozenset[str]:
        return frozenset(self.custody)

    async def redrive_abandoned_members(
        self, label: str, member_ids: Sequence[str], *, strip_unlanded_base: bool,
    ) -> dict[str, MemberRedriveOutcome]:
        self.calls.append((list(member_ids), strip_unlanded_base))
        for mid in member_ids:
            if (hook := self.during_redrive.get(mid)) is not None:
                await hook()
        if self.raises_for & set(member_ids):
            raise RuntimeError('lane exploded')
        return {
            mid: self.outcomes.get(mid, MemberRedriveOutcome.NOT_ON_MAIN) for mid in member_ids
        }


@dataclass
class _FakeTasks:
    rows: list[dict] | None = field(default_factory=list)
    held: set[str] = field(default_factory=set)
    listings: int = 0

    async def get_tasks(
        self, *, statuses: Iterable[str], distinguish_failure: bool,
    ) -> list[dict] | None:
        assert distinguish_failure
        assert 'merge-deferred' in set(statuses)
        self.listings += 1
        wanted = set(statuses)
        if self.rows is None:
            return None
        return [dict(row) for row in self.rows if row['status'] in wanted]

    def is_actively_held(self, tid: str) -> bool:
        return tid in self.held


class _ThreadRecordingQueue(EscalationQueue):
    """A real queue that records the thread each submit ran on."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.submit_threads: list[int] = []

    def submit(self, escalation: Escalation) -> str:
        self.submit_threads.append(threading.get_ident())
        return super().submit(escalation)


class _UnreadableQueue(EscalationQueue):
    def get_by_task(self, task_id: str, status: str | None = None, level: int | None = None,
                    agent_role: str | None = None) -> list[Escalation]:
        raise OSError('escalation store unreadable')


class _UnwritableQueue(EscalationQueue):
    def submit(self, escalation: Escalation) -> str:
        raise OSError('escalation store unwritable')


@dataclass
class _Sweep:
    lane: _FakeLane
    tasks: _FakeTasks
    queue: EscalationQueue | None
    config: OrchestratorConfig
    requests: InFlightMergeRegistry = field(default_factory=InFlightMergeRegistry)
    sweep: AbandonedMemberSweep = field(default_factory=AbandonedMemberSweep)

    async def run(self, *, lane: Any = ...):
        return await self.sweep.run_pass(
            lane=self.lane if lane is ... else lane,
            requests=self.requests,
            tasks=self.tasks,
            escalations=self.queue,
            claimant_ttl=TTL,
        )

    def filed(self, tid: str) -> list[Escalation]:
        assert self.queue is not None
        return [
            esc for esc in self.queue.get_by_task(tid, status='pending')
            if esc.category == MERGE_DEFERRED_ABANDONED_CATEGORY
        ]

    def overdue(self, tid: str) -> list[Escalation]:
        assert self.queue is not None
        return [
            esc for esc in self.queue.get_by_task(tid, status='pending')
            if esc.category == 'merge_carrier_hold_overdue'
        ]

    def redriven(self) -> list[tuple[list[str], bool]]:
        return self.lane.calls


@pytest.fixture
def sweep(tmp_path: Path) -> _Sweep:
    return _Sweep(
        lane=_FakeLane(),
        tasks=_FakeTasks(rows=[_row('a')]),
        queue=EscalationQueue(tmp_path / 'esc'),
        config=OrchestratorConfig(project_root=tmp_path),
    )


def _file(
    queue: EscalationQueue, tid: str, *, category: str, severity: str, level: int = 1,
) -> None:
    queue.submit(Escalation(
        id=queue.make_id(tid), task_id=tid, agent_role='test', severity=severity,
        category=category, summary='pre-existing', level=level,
    ))


@pytest.mark.asyncio
class TestDebounce:
    async def test_the_first_sighting_only_marks_a_suspect(self, sweep: _Sweep) -> None:
        report = await sweep.run()

        assert report.suspects == frozenset({'a'})
        assert sweep.redriven() == []
        assert sweep.filed('a') == []

    async def test_the_second_consecutive_sighting_redrives(self, sweep: _Sweep) -> None:
        await sweep.run()
        report = await sweep.run()

        assert sweep.redriven() == [(['a'], True)]
        assert report.outcomes == {'a': MemberRedriveOutcome.NOT_ON_MAIN}

    @pytest.mark.parametrize('owner', ['workflow', 'custody'])
    async def test_an_owner_between_passes_restarts_the_count(
        self, sweep: _Sweep, owner: str,
    ) -> None:
        holders = sweep.tasks.held if owner == 'workflow' else sweep.lane.custody
        await sweep.run()
        holders.add('a')
        await sweep.run()
        holders.discard('a')
        await sweep.run()
        assert sweep.redriven() == []

        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]

    async def test_a_failed_listing_aborts_and_restarts_the_count(self, sweep: _Sweep) -> None:
        rows = sweep.tasks.rows
        await sweep.run()
        sweep.tasks.rows = None
        await sweep.run()
        sweep.tasks.rows = rows
        await sweep.run()
        assert sweep.redriven() == []

        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]

    async def test_no_lane_is_a_no_op(self, sweep: _Sweep) -> None:
        await sweep.run(lane=None)
        await sweep.run(lane=None)

        assert sweep.tasks.listings == 0
        assert sweep.redriven() == []
        assert sweep.filed('a') == []

    async def test_a_pass_without_a_lane_restarts_the_count(self, sweep: _Sweep) -> None:
        await sweep.run()
        await sweep.run(lane=None)
        await sweep.run()
        assert sweep.redriven() == []

        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]


@pytest.mark.asyncio
class TestEscalation:
    async def test_a_recovery_files_one_info_l0_receipt_naming_the_absent_owners(
        self, sweep: _Sweep,
    ) -> None:
        await sweep.run()
        await sweep.run()

        (esc,) = sweep.filed('a')
        assert (esc.level, esc.severity, esc.suggested_action) == (0, 'info', 'close_only')
        assert MemberRedriveOutcome.NOT_ON_MAIN in esc.summary
        for signal in ('custody', 'workflow', 'claimant', 'escalation', 'peer'):
            assert signal in esc.detail

    @pytest.mark.parametrize('outcome', [
        MemberRedriveOutcome.ERRORED,
        MemberRedriveOutcome.STALE_EVIDENCE,
        MemberRedriveOutcome.PROVENANCE_CONFLICT_MEMOIZED,
    ])
    async def test_a_failed_recovery_files_blocking_and_then_pins_the_member(
        self, sweep: _Sweep, outcome: MemberRedriveOutcome,
    ) -> None:
        sweep.lane.outcomes['a'] = outcome
        await sweep.run()
        await sweep.run()

        (esc,) = sweep.filed('a')
        assert (esc.level, esc.severity, esc.suggested_action) == (
            1, 'blocking', 'investigate_stranded_merge_deferred',
        )

        report = await sweep.run()
        await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == [(['a'], True)]

    @pytest.mark.parametrize('outcome', [
        MemberRedriveOutcome.NOT_PARKED, MemberRedriveOutcome.HELD_BY_LIVE_TRAIN,
    ])
    async def test_a_member_the_lane_did_not_act_on_files_nothing(
        self, sweep: _Sweep, outcome: MemberRedriveOutcome,
    ) -> None:
        sweep.lane.outcomes['a'] = outcome
        await sweep.run()
        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]
        assert sweep.filed('a') == []

    async def test_an_open_record_of_the_same_severity_suppresses_a_second_filing(
        self, sweep: _Sweep,
    ) -> None:
        assert sweep.queue is not None
        _file(
            sweep.queue, 'a', category=MERGE_DEFERRED_ABANDONED_CATEGORY,
            severity='info', level=0,
        )
        await sweep.run()
        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]
        assert [esc.summary for esc in sweep.filed('a')] == ['pre-existing']

    @pytest.mark.parametrize('receipt_level', [0, 1])
    async def test_an_open_receipt_never_suppresses_a_failure_which_then_pins(
        self, sweep: _Sweep, receipt_level: int,
    ) -> None:
        assert sweep.queue is not None
        _file(
            sweep.queue, 'a', category=MERGE_DEFERRED_ABANDONED_CATEGORY,
            severity='info', level=receipt_level,
        )
        sweep.lane.outcomes['a'] = MemberRedriveOutcome.ERRORED
        await sweep.run()
        await sweep.run()

        assert {(esc.level, esc.severity) for esc in sweep.filed('a')} == {
            (1, 'blocking'), (receipt_level, 'info'),
        }

        report = await sweep.run()
        await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == [(['a'], True)]

    async def test_a_lane_failure_on_one_target_does_not_stop_the_next(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [_row('a'), _row('b'), _row('c')]
        sweep.lane.raises_for.add('b')
        await sweep.run()
        report = await sweep.run()

        assert sorted(ids for ids, _ in sweep.redriven()) == [['a'], ['b'], ['c']]
        assert report.outcomes['b'] is MemberRedriveOutcome.ERRORED
        assert [esc.severity for esc in sweep.filed('b')] == ['blocking']
        assert [esc.severity for esc in sweep.filed('c')] == ['info']

    @pytest.mark.parametrize(('outcome', 'filed'), [
        (MemberRedriveOutcome.NOT_ON_MAIN, (0, 'info', 'close_only')),
        (MemberRedriveOutcome.ERRORED, (1, 'blocking', 'investigate_stranded_merge_deferred')),
    ])
    async def test_the_filing_is_written_off_the_event_loop_thread_unchanged(
        self, tmp_path: Path, outcome: MemberRedriveOutcome, filed: tuple[int, str, str],
    ) -> None:
        loop_thread = threading.get_ident()
        queue = _ThreadRecordingQueue(tmp_path / 'esc')
        sweep = _Sweep(
            lane=_FakeLane(outcomes={'a': outcome}), tasks=_FakeTasks(rows=[_row('a')]),
            queue=queue, config=OrchestratorConfig(project_root=tmp_path),
        )
        await sweep.run()
        await sweep.run()

        (esc,) = sweep.filed('a')
        assert (esc.level, esc.severity, esc.suggested_action) == filed
        assert (esc.category, esc.agent_role, esc.task_id) == (
            MERGE_DEFERRED_ABANDONED_CATEGORY, 'harness-merge-deferred-recovery', 'a',
        )
        assert len(queue.submit_threads) == 1
        assert queue.submit_threads[0] != loop_thread

    async def test_no_queue_still_recovers(self, sweep: _Sweep) -> None:
        sweep.queue = None
        await sweep.run()
        await sweep.run()

        assert sweep.redriven() == [(['a'], True)]


@pytest.mark.asyncio
class TestOwnership:
    async def test_a_pending_blocking_escalation_holds_the_member(self, sweep: _Sweep) -> None:
        assert sweep.queue is not None
        _file(sweep.queue, 'a', category='design_concern', severity='blocking')
        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == []

    async def test_an_unreadable_escalation_store_holds_the_member(self, tmp_path: Path) -> None:
        sweep = _Sweep(
            lane=_FakeLane(), tasks=_FakeTasks(rows=[_row('a')]),
            queue=_UnreadableQueue(tmp_path / 'esc'),
            config=OrchestratorConfig(project_root=tmp_path),
        )
        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == []

    async def test_a_live_claimant_holds_the_member(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [_row(
            'a', claimant_run_id='run-1', heartbeat_at=datetime.now(UTC).isoformat(),
        )]
        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == []

    async def test_an_abandoned_declared_train_is_redriven_through_its_tip(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [
            _row(f'd{order}', train={'id': 'T', 'order': order}) for order in (0, 1, 2)
        ]
        await sweep.run()
        await sweep.run()

        assert sweep.redriven() == [(['d2'], False)]
        (esc,) = sweep.filed('d2')
        for mid in ('d0', 'd1', 'd2'):
            assert mid in esc.detail
        assert sweep.filed('d0') == sweep.filed('d1') == []

    @pytest.mark.parametrize('landed', [
        MemberRedriveOutcome.ON_MAIN_ATTRIBUTED, MemberRedriveOutcome.ON_MAIN_UNATTRIBUTED,
    ])
    async def test_a_tip_found_on_main_carries_the_rest_of_its_train_in_one_pass(
        self, sweep: _Sweep, landed: MemberRedriveOutcome,
    ) -> None:
        sweep.tasks.rows = [
            _row(f'd{order}', train={'id': 'T', 'order': order}) for order in (0, 1, 2)
        ]
        sweep.lane.outcomes.update(d0=landed, d1=landed, d2=landed)
        await sweep.run()
        report = await sweep.run()

        assert sweep.redriven() == [(['d2'], False), (['d0', 'd1'], False)]
        assert report.outcomes == {'d0': landed, 'd1': landed, 'd2': landed}
        (esc,) = sweep.filed('d2')
        assert (esc.level, esc.severity) == (0, 'info')
        for mid in ('d0', 'd1', 'd2'):
            assert f'{mid} {landed}' in esc.detail
        assert sweep.filed('d0') == sweep.filed('d1') == []

    async def test_a_landed_tip_whose_peer_fails_files_one_blocking_record(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [
            _row(f'd{order}', train={'id': 'T', 'order': order}) for order in (0, 1)
        ]
        sweep.lane.outcomes.update(
            d0=MemberRedriveOutcome.ERRORED, d1=MemberRedriveOutcome.ON_MAIN_ATTRIBUTED,
        )
        await sweep.run()
        await sweep.run()

        assert sweep.redriven() == [(['d1'], False), (['d0'], False)]
        (esc,) = sweep.filed('d1')
        assert (esc.level, esc.severity) == (1, 'blocking')
        assert 'd0 errored' in esc.detail

    async def test_an_infra_held_peer_keeps_its_train_active(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [
            _row('d0', train={'id': 'T', 'order': 0}),
            _row('d1', train={'id': 'T', 'order': 1}),
            _row('d2', status='infra-hold', train={'id': 'T', 'order': 2}),
        ]
        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.TRAIN_PEER_ACTIVE] == 2
        assert sweep.redriven() == []


def _hold(since: datetime) -> dict[str, str]:
    return {
        'holder': 'prd-session x', 'since': since.isoformat(), 'reason': 'lands the x PRD family',
    }


def _held_row(hold: object, tid: str = 'h') -> dict:
    return _row(tid, metadata={'merge_carrier_hold': hold})


@pytest.mark.asyncio
class TestCarrierHold:
    """A carrier parked by hand under ``metadata.merge_carrier_hold`` (tasks 13019 and 15758)."""

    @pytest.fixture
    def sweep(self, sweep: _Sweep) -> _Sweep:
        sweep.sweep = AbandonedMemberSweep(clock=lambda: NOW)
        return sweep

    async def test_a_held_carrier_is_never_a_suspect_while_its_unheld_twin_is_redriven(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [
            _row('h', claimant_run_id='run-dead', metadata={'merge_carrier_hold': _hold(NOW)}),
            _row('a'),
        ]

        reports = [await sweep.run() for _ in range(3)]

        for report in reports:
            assert 'h' not in report.suspects
            assert 'h' not in report.outcomes
            assert report.owners[ParkedOwner.CARRIER_HOLD] == 1
        assert reports[1].outcomes == {'a': MemberRedriveOutcome.NOT_ON_MAIN}
        assert {tuple(members) for members, _strip in sweep.redriven()} == {('a',)}
        assert sweep.queue is not None
        assert sweep.queue.get_by_task('h', status='pending') == []
        assert [row['status'] for row in sweep.tasks.rows or () if row['id'] == 'h'] == [
            'merge-deferred',
        ]

    async def test_a_held_carrier_alone_is_left_parked_and_unfiled(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [_held_row(_hold(NOW))]

        reports = [await sweep.run() for _ in range(3)]

        assert [report.outcomes for report in reports] == [{}, {}, {}]
        assert [report.suspects for report in reports] == [frozenset()] * 3
        assert sweep.redriven() == []
        assert sweep.queue is not None
        assert sweep.queue.get_pending() == []

    @pytest.mark.parametrize('since', [
        NOW - timedelta(hours=24) + timedelta(seconds=1),
        NOW - timedelta(hours=24),
        NOW + timedelta(hours=1),
    ], ids=['just-inside', 'exactly-24h', 'slightly-ahead'])
    async def test_a_hold_within_the_bound_files_nothing(
        self, sweep: _Sweep, since: datetime,
    ) -> None:
        sweep.tasks.rows = [_held_row(_hold(since))]

        await sweep.run()

        assert sweep.queue is not None
        assert sweep.queue.get_pending() == []

    @pytest.mark.parametrize('since', [
        NOW - timedelta(hours=24, seconds=1), NOW + timedelta(days=365),
    ], ids=['just-past', 'a-year-ahead'])
    async def test_a_hold_past_the_bound_files_one_blocking_l1_across_passes(
        self, sweep: _Sweep, since: datetime,
    ) -> None:
        sweep.tasks.rows = [_held_row(_hold(since))]

        for _ in range(3):
            await sweep.run()

        (esc,) = sweep.overdue('h')
        assert (esc.level, esc.severity) == (1, 'blocking')
        for part in (
            'prd-session x', since.isoformat(), 'lands the x PRD family', 'OPERATIONS.md',
        ):
            assert part in esc.detail

    async def test_a_carrier_held_long_past_the_bound_is_still_never_redriven(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=72)))]

        reports = [await sweep.run() for _ in range(3)]

        assert [report.outcomes for report in reports] == [{}, {}, {}]
        assert [report.suspects for report in reports] == [frozenset()] * 3
        assert sweep.redriven() == []
        assert [row['status'] for row in sweep.tasks.rows] == ['merge-deferred']

    async def test_a_legacy_true_alarms_at_once_with_its_age_unknown(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [_held_row(True)]

        await sweep.run()

        (esc,) = sweep.overdue('h')
        assert (esc.level, esc.severity) == (1, 'blocking')
        assert 'unknown' in esc.summary
        assert 'unknown' in esc.detail
        assert CARRIER_HOLD_RECORD_SHAPE in esc.detail
        assert re.search(r'\d+ h', esc.summary) is None

    async def test_the_carrier_closers_open_record_does_not_suppress_the_alarm(
        self, sweep: _Sweep,
    ) -> None:
        assert sweep.queue is not None
        _file(sweep.queue, 'h', category=MERGE_DEFERRED_ABANDONED_CATEGORY, severity='info')
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=25)))]

        await sweep.run()

        assert len(sweep.overdue('h')) == 1

    @pytest.mark.parametrize('level', [1, 2])
    async def test_an_open_alarm_at_any_level_suppresses_another(
        self, sweep: _Sweep, level: int,
    ) -> None:
        assert sweep.queue is not None
        _file(
            sweep.queue, 'h', category='merge_carrier_hold_overdue', severity='blocking',
            level=level,
        )
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=25)))]

        await sweep.run()

        assert [esc.summary for esc in sweep.overdue('h')] == ['pre-existing']

    async def test_a_malformed_hold_files_no_alarm(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [_held_row({'holder': 'prd-session x', 'reason': 'lands x'})]

        await sweep.run()

        assert sweep.overdue('h') == []

    @pytest.mark.parametrize('broken', ['no-queue', 'submit-raises'])
    async def test_an_alarm_that_cannot_be_filed_does_not_stop_the_pass(
        self, sweep: _Sweep, tmp_path: Path, broken: str, caplog: pytest.LogCaptureFixture,
    ) -> None:
        sweep.queue = None if broken == 'no-queue' else _UnwritableQueue(tmp_path / 'unwritable')
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=25))), _row('a')]

        await sweep.run()
        report = await sweep.run()

        assert report.outcomes == {'a': MemberRedriveOutcome.NOT_ON_MAIN}
        assert sweep.redriven() == [(['a'], True)]
        assert any(
            rec.levelno == logging.WARNING and 'task h' in rec.getMessage()
            and 'carrier hold' in rec.getMessage()
            for rec in caplog.records
        )

    async def test_an_open_alarm_leaves_the_hold_as_the_owner(self, sweep: _Sweep) -> None:
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=25)))]
        await sweep.run()
        assert len(sweep.overdue('h')) == 1

        report = await sweep.run()

        assert report.owners[ParkedOwner.CARRIER_HOLD] == 1
        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 0

    async def test_a_carrier_released_under_an_open_alarm_is_redriven_as_any_unheld_member(
        self, sweep: _Sweep,
    ) -> None:
        sweep.tasks.rows = [_held_row(_hold(NOW - timedelta(hours=25)))]
        await sweep.run()
        sweep.tasks.rows = [_held_row(False)]

        first = await sweep.run()
        assert first.suspects == frozenset({'h'})
        assert sweep.redriven() == []

        await sweep.run()

        assert sweep.redriven() == [(['h'], True)]
        assert len(sweep.overdue('h')) == 1

    async def test_another_blocking_record_still_pins_a_released_carrier(
        self, sweep: _Sweep,
    ) -> None:
        assert sweep.queue is not None
        for category in ('merge_carrier_hold_overdue', 'design_concern'):
            _file(sweep.queue, 'h', category=category, severity='blocking')
        sweep.tasks.rows = [_held_row(False)]

        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == []

    async def test_an_unreadable_escalation_store_still_pins_a_released_carrier(
        self, sweep: _Sweep, tmp_path: Path,
    ) -> None:
        sweep.queue = _UnreadableQueue(tmp_path / 'unreadable')
        sweep.tasks.rows = [_held_row(False)]

        await sweep.run()
        report = await sweep.run()

        assert report.owners[ParkedOwner.EXTERNAL_HOLD] == 1
        assert sweep.redriven() == []

    async def test_a_malformed_hold_is_redriven_as_an_unheld_member_is(
        self, sweep: _Sweep, caplog: pytest.LogCaptureFixture,
    ) -> None:
        sweep.tasks.rows = [_row(
            'h', metadata={'merge_carrier_hold': {'holder': 'prd-session x', 'reason': 'lands x'}},
        )]

        first = await sweep.run()
        second = await sweep.run()

        assert first.suspects == frozenset({'h'})
        assert second.outcomes == {'h': MemberRedriveOutcome.NOT_ON_MAIN}
        assert any(
            'merge_carrier_hold' in text and "'since'" in text for text in _sweep_warnings(caplog)
        )


@pytest.mark.asyncio
class TestLiveSingleRequest:
    """A merge-deferred task whose single merge request is live (task 7022)."""

    @pytest.fixture
    def carry(self, sweep: _Sweep) -> _Sweep:
        sweep.tasks.rows = [_row('c', claimant_run_id='run-dead')]
        return sweep

    async def test_a_queued_single_holds_its_member_across_two_passes(
        self, carry: _Sweep,
    ) -> None:
        await submit_single(carry.requests, single_request(carry.config, 'c'))

        await carry.run()
        report = await carry.run()

        assert carry.redriven() == []
        assert carry.filed('c') == []
        assert report.owners[ParkedOwner.SINGLE_REQUEST] == 1
        assert 'c' not in report.suspects

    @pytest.mark.parametrize('resolve', ['blocked', 'merge_cancel'])
    async def test_a_resolved_single_releases_its_member(
        self, carry: _Sweep, resolve: str,
    ) -> None:
        req = single_request(carry.config, 'c')
        await submit_single(carry.requests, req)
        await carry.run()
        await carry.run()

        if resolve == 'blocked':
            req.result.set_result(MergeOutcome('blocked', reason='main is red'))
        else:
            req.result.cancel()
        await asyncio.sleep(0)
        await carry.run()
        report = await carry.run()

        assert carry.redriven() == [(['c'], True)]
        assert report.outcomes == {'c': MemberRedriveOutcome.NOT_ON_MAIN}
        assert [(esc.level, esc.severity) for esc in carry.filed('c')] == [(0, 'info')]

    async def test_a_single_submitted_mid_pass_is_not_redriven(self, carry: _Sweep) -> None:
        carry.tasks.rows = [_row('a'), _row('b')]

        async def submit_for_b() -> None:
            await submit_single(carry.requests, single_request(carry.config, 'b'))

        carry.lane.during_redrive['a'] = submit_for_b
        await carry.run()
        report = await carry.run()

        assert carry.redriven() == [(['a'], True)]
        assert set(report.outcomes) == {'a'}
        assert carry.filed('b') == []
        assert 'b' in report.suspects


# ---------------------------------------------------------------------------
# Part 3: members a restart left parked, against real collaborators
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def git_ops(tmp_path: Path) -> GitOps:
    root = tmp_path / 'repo'
    root.mkdir()
    await _init_repo(root)
    await _commit_files(root, {'shared.txt': 'v0\n'}, 'initial')
    return _make_git_ops(root)


@pytest.mark.asyncio
class TestRecoveryAfterARestart:
    async def test_abandoned_members_recover_and_owned_ones_stay_parked(
        self, git_ops: GitOps, tmp_path: Path,
    ) -> None:
        root = git_ops.project_root
        await land_attributed(git_ops, 'landed')
        for mid in ('unlanded', 'stacked', 'd0', 'd1'):
            await add_unlanded(git_ops, mid)
        stacked = await git_ops.stack_train_branches(['unlanded', 'stacked'])
        declared = await git_ops.stack_train_branches(['d0', 'd1'])
        assert (stacked.survivors, declared.survivors) == (['unlanded', 'stacked'], ['d0', 'd1'])
        unlanded_commit = await _rev_parse(root, 'task/unlanded')
        d1_tip = await _rev_parse(root, 'task/d1')

        sched = ParkedScheduler()
        await sched.park('landed', 'unlanded', 'stacked', 'live1', 'live2', 'carrier')
        await sched.park('d0', 'd1', train_id='train-d0-4737')
        queue = EscalationQueue(tmp_path / 'esc')
        intake: asyncio.Queue = asyncio.Queue()
        worker = SpeculativeMergeWorker(
            git_ops, intake, train_callback_factory=build_train_callback_factory(sched),
        )
        registry = InFlightMergeRegistry()
        sweep = AbandonedMemberSweep()

        async def run_pass():
            return await sweep.run_pass(
                lane=worker, requests=registry, tasks=sched, escalations=queue,
                claimant_ttl=TTL,
            )

        worker.halt_for_wip('test')
        await intake.put(held_train_request(git_ops, sched, 'train-live-4737', ['live1', 'live2']))
        config = lane_scene_config(root, git_ops.config)
        await submit_single(registry, single_request(config, 'carrier'), intake)
        parked = {tid: list(history) for tid, history in sched.statuses.items()}
        async with running_merge_worker(worker):
            await until_custody(worker, frozenset({'live1', 'live2'}))

            await run_pass()
            assert sched.statuses == parked
            assert queue.get_pending() == []

            await run_pass()

            latest = {tid: history[-1] for tid, history in sched.statuses.items()}
            assert latest == {
                'landed': 'done', 'unlanded': 'pending', 'stacked': 'pending',
                'live1': 'merge-deferred', 'live2': 'merge-deferred',
                'd0': 'merge-deferred', 'd1': 'pending', 'carrier': 'merge-deferred',
            }
            assert sched.provenance['landed']['kind'] == 'found_on_main'
            assert not await git_ops.is_ancestor(unlanded_commit, 'task/stacked')
            assert await _rev_parse(root, 'task/d1') == d1_tip
            for tid in ('live1', 'live2', 'd0', 'carrier'):
                assert sched.statuses[tid] == parked[tid]
            for tid in ('landed', 'unlanded', 'stacked', 'd1'):
                assert abandoned_records(queue, tid) == [(0, 'info')]
            for tid in ('d0', 'live1', 'live2', 'carrier'):
                assert queue.get_by_task(tid, status='pending') == []

            third = await run_pass()

        assert third.owners[ParkedOwner.TRAIN_PEER_ACTIVE] == 1
        assert third.owners[ParkedOwner.SINGLE_REQUEST] == 1
        assert third.outcomes == {}
        assert sched.statuses['d0'] == parked['d0']
