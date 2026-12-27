"""The merge lane's halt state (PRD ``plans/merge-lane-quality-prd.md`` task θ).

``HaltState`` is driven only through its public surface: which lanes are
halted, who owns each halt, whether the operator halt is up, and how often
it asks the worker to wake. The lane tuple and the resume callback are
injected, exactly as the worker's composition root hands them over.

Boundary row 7 then drives the same contract through a real ``MergeLane``
on a real repository: an operator halt aborts the in-flight verify and
requeues its merge, and un-halting lands it.
"""
from __future__ import annotations

import asyncio
import dataclasses
import logging
from pathlib import Path

import pytest
from _git import run as _run
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    hangs_until,
    lane_scene_config,
    lane_state,
    make_lane,
    passes,
    running_lane,
)
from _orch_helpers import wait_responsive
from shared.branch_names import QueuedBranch
from shared.testing_fake_clock import FakeClock

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane, MergeOutcome, MergeRequest
from orchestrator.merge_lane.durable_state import LaneDurableState
from orchestrator.merge_lane.halt import OPERATOR_TOOL_HOLDER, HaltKind, HaltState, OperatorHalt

pytestmark = pytest.mark.medium

LANES = ('high', 'normal')


class ResumeRecorder:
    """The ``on_resume`` callback, counting how often it was asked to wake."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self) -> None:
        self.calls += 1


@pytest.fixture
def resumes() -> ResumeRecorder:
    return ResumeRecorder()


@pytest.fixture
def halt(resumes: ResumeRecorder) -> HaltState:
    return HaltState(LANES, on_resume=resumes)


def halted_lanes(halt: HaltState) -> list[str]:
    return [lane for lane in LANES if halt.is_lane_halted(lane)]


def test_a_fresh_state_halts_nothing(halt: HaltState, resumes: ResumeRecorder) -> None:
    assert halted_lanes(halt) == []
    assert halt.is_wip_halted is False
    assert halt.halt_owner_esc_id is None
    assert halt.is_operator_halted is False
    assert resumes.calls == 0


def test_halting_one_lane_records_its_owner(halt: HaltState) -> None:
    halt.halt_lane('normal', 'wip conflict', owner_esc_id='e1')

    assert halted_lanes(halt) == ['normal']
    assert halt.is_wip_halted is True
    assert halt.lane_owned_by('e1') == 'normal'
    assert halt.is_halt_owner('e1') is True
    assert halt.halt_owner_esc_id == 'e1'
    assert halt.is_operator_halted is False


def test_unhalting_a_lane_clears_halt_and_owner_and_wakes_once(
    halt: HaltState, resumes: ResumeRecorder,
) -> None:
    halt.halt_lane('normal', 'wip conflict', owner_esc_id='e1')

    halt.unhalt_lane('normal', 'resolved')

    assert halted_lanes(halt) == []
    assert halt.lane_owned_by('e1') is None
    assert halt.is_halt_owner('e1') is False
    assert resumes.calls == 1


def test_a_lane_owner_is_never_overwritten_by_a_different_one(halt: HaltState) -> None:
    halt.halt_lane('normal', 'wip conflict')
    halt.set_lane_halt_owner('normal', 'e1')
    halt.set_lane_halt_owner('normal', 'e1')

    with pytest.raises(AssertionError) as refused:
        halt.set_lane_halt_owner('normal', 'e2')

    message = str(refused.value)
    assert "'normal'" in message
    assert "'e1'" in message
    assert "'e2'" in message
    assert halt.lane_owned_by('e1') == 'normal'


def test_the_wip_halt_stops_every_lane_and_takes_one_owner(halt: HaltState) -> None:
    halt.halt_for_wip('wip conflict')

    assert halted_lanes(halt) == list(LANES)
    assert halt.halt_owner_esc_id is None

    halt.set_halt_owner('e2')

    assert halt.halt_owner_esc_id == 'e2'
    assert halt.is_halt_owner('e2') is True
    with pytest.raises(AssertionError, match="already set to 'e2'"):
        halt.set_halt_owner('e2')
    assert halt.unhalt_lanes_owned_by('e2') == list(LANES)


def test_an_owner_needs_a_halt_to_own(halt: HaltState) -> None:
    with pytest.raises(AssertionError, match='no lane is halted'):
        halt.set_halt_owner('e2')


def test_only_the_operator_halt_raises_the_operator_signal(halt: HaltState) -> None:
    halt.halt_for_wip('wip conflict')
    assert halt.is_operator_halted is False

    halt.operator_halt('operator says stop')

    assert halt.is_operator_halted is True
    assert halted_lanes(halt) == list(LANES)
    assert halt.halt_owner_esc_id is None


def test_resume_all_clears_lanes_owners_and_the_operator_halt(
    halt: HaltState, resumes: ResumeRecorder,
) -> None:
    halt.halt_lane('high', 'wip conflict', owner_esc_id='e1')
    halt.operator_halt('operator says stop')

    halt.unhalt_all_lanes('operator resumed')

    assert halted_lanes(halt) == []
    assert halt.lane_owned_by('e1') is None
    assert halt.is_operator_halted is False
    assert halt.is_wip_halted is False
    assert resumes.calls == 1


def test_resuming_by_owner_reports_exactly_the_lanes_it_resumed(
    halt: HaltState, resumes: ResumeRecorder,
) -> None:
    halt.halt_lane('normal', 'wip conflict', owner_esc_id='e1')
    halt.halt_lane('high', 'other conflict', owner_esc_id='e9')

    assert halt.unhalt_lanes_owned_by('e1') == ['normal']
    assert halted_lanes(halt) == ['high']
    assert resumes.calls == 1

    assert halt.unhalt_lanes_owned_by('e1') == []
    assert resumes.calls == 1


def test_shutdown_release_runs_every_lane_but_keeps_owners_and_stays_quiet(
    halt: HaltState, resumes: ResumeRecorder,
) -> None:
    halt.halt_lane('normal', 'wip conflict', owner_esc_id='e1')
    halt.halt_for_wip('wip conflict')

    halt.release_lanes_for_shutdown()

    assert halted_lanes(halt) == []
    assert halt.is_wip_halted is False
    assert resumes.calls == 0


def test_shutdown_release_leaves_a_lane_owner_in_place(halt: HaltState) -> None:
    halt.halt_lane('normal', 'wip conflict', owner_esc_id='e1')

    halt.release_lanes_for_shutdown()

    assert halt.lane_owned_by('e1') == 'normal'


def test_halt_log_lines_are_unchanged(
    halt: HaltState, caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        halt.halt_lane('normal', 'wip conflict')
        halt.operator_halt('operator says stop')

    warnings = [
        record.getMessage() for record in caplog.records
        if record.name == 'orchestrator.merge_lane' and record.levelno == logging.WARNING
    ]
    assert warnings == [
        "Merge queue lane 'normal' halted: wip conflict",
        'Merge queue operator-halted: operator says stop',
    ]


# ---------------------------------------------------------------------------
# The lane-halt KIND (task 4838): a sanctioned operator halt is told apart
# from an orphaned, ownerless halt, mirroring task 6451's AdmissionHalt shape.
# ---------------------------------------------------------------------------


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(start=1000.0)


@pytest.fixture
def timed_halt(resumes: ResumeRecorder, clock: FakeClock) -> HaltState:
    return HaltState(LANES, on_resume=resumes, now=clock)


def test_a_fresh_state_has_no_lane_halt_kind(timed_halt: HaltState) -> None:
    assert timed_halt.lane_halt_kind is None
    assert timed_halt.operator_halt_record is None


def test_an_operator_halt_reports_its_kind_reason_holder_and_start(
    timed_halt: HaltState, clock: FakeClock,
) -> None:
    timed_halt.operator_halt('stop: csv outage; UNHALT when X', holder='halt_merge_queue')

    assert timed_halt.lane_halt_kind is HaltKind.OPERATOR
    assert timed_halt.halt_owner_esc_id is None
    assert timed_halt.operator_halt_record == OperatorHalt(
        'stop: csv outage; UNHALT when X', 'halt_merge_queue', since_ts=clock.now,
    )


def test_a_re_raised_operator_halt_keeps_its_start(
    timed_halt: HaltState, clock: FakeClock,
) -> None:
    timed_halt.operator_halt('first', holder='halt_merge_queue')
    started = clock.now
    clock.advance(60.0)

    timed_halt.operator_halt('second')

    assert timed_halt.operator_halt_record == OperatorHalt('second', None, since_ts=started)


def test_an_ownerless_wip_halt_is_the_unowned_kind(timed_halt: HaltState) -> None:
    timed_halt.halt_for_wip('w')

    assert timed_halt.lane_halt_kind is HaltKind.UNOWNED
    assert timed_halt.operator_halt_record is None


def test_an_owned_wip_halt_is_the_escalation_kind(timed_halt: HaltState) -> None:
    timed_halt.halt_for_wip('w')
    timed_halt.set_halt_owner('e1')

    assert timed_halt.lane_halt_kind is HaltKind.ESCALATION


def test_the_operator_record_outlives_a_later_wip_halt(timed_halt: HaltState) -> None:
    timed_halt.operator_halt('operator says stop', holder='halt_merge_queue')
    timed_halt.halt_for_wip('w')

    assert timed_halt.lane_halt_kind is HaltKind.OPERATOR
    assert timed_halt.operator_halt_record is not None


def test_resume_all_clears_the_kind_and_the_operator_record(timed_halt: HaltState) -> None:
    timed_halt.operator_halt('operator says stop', holder='halt_merge_queue')

    timed_halt.unhalt_all_lanes('done')

    assert timed_halt.lane_halt_kind is None
    assert timed_halt.operator_halt_record is None


def test_the_operator_halt_record_is_frozen_and_wires_its_three_fields() -> None:
    record = OperatorHalt('why', 'halt_merge_queue', since_ts=12.5)

    pytest.raises(dataclasses.FrozenInstanceError, setattr, record, 'reason', 'other')
    assert record.to_wire() == {'reason': 'why', 'holder': 'halt_merge_queue', 'since_ts': 12.5}


# ---------------------------------------------------------------------------
# Task 11061 (PRD plans/merge-pool-batches-prd.md L12): the operator halt is
# kept in an OperatorHaltStore, so a restarted lane starts operator-halted.
# ---------------------------------------------------------------------------


class RecordingHaltStore:
    """An ``OperatorHaltStore`` that starts out holding *kept* and records every save."""

    def __init__(self, kept: OperatorHalt | None = None) -> None:
        self.kept = kept
        self.saves: list[OperatorHalt | None] = []

    def load(self) -> OperatorHalt | None:
        return self.kept

    def save(self, halt: OperatorHalt | None) -> None:
        self.saves.append(halt)
        self.kept = halt


class TestOperatorHaltIsKept:
    KEPT = OperatorHalt('maint', OPERATOR_TOOL_HOLDER, 123.0)

    def test_a_kept_halt_is_in_force_from_the_start(
        self, resumes: ResumeRecorder, clock: FakeClock, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = RecordingHaltStore(self.KEPT)

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            halt = HaltState(LANES, on_resume=resumes, now=clock, operator_halt_store=store)

        assert halt.is_operator_halted is True
        assert halt.lane_halt_kind is HaltKind.OPERATOR
        assert halted_lanes(halt) == list(LANES)
        assert halt.halt_owner_esc_id is None
        assert halt.operator_halt_record == self.KEPT
        assert store.saves == []
        assert resumes.calls == 0
        assert any('restored' in r.getMessage() and 'maint' in r.getMessage()
                   for r in caplog.records)

    def test_raising_the_halt_keeps_it_and_a_re_raise_keeps_its_start(
        self, resumes: ResumeRecorder, clock: FakeClock,
    ) -> None:
        store = RecordingHaltStore()
        halt = HaltState(LANES, on_resume=resumes, now=clock, operator_halt_store=store)

        halt.operator_halt('first', holder=OPERATOR_TOOL_HOLDER)
        started = clock.now
        clock.advance(60.0)
        halt.operator_halt('second')

        assert store.saves == [
            OperatorHalt('first', OPERATOR_TOOL_HOLDER, started),
            OperatorHalt('second', None, started),
        ]

    def test_resume_all_clears_the_kept_halt(
        self, resumes: ResumeRecorder, clock: FakeClock,
    ) -> None:
        store = RecordingHaltStore(self.KEPT)
        halt = HaltState(LANES, on_resume=resumes, now=clock, operator_halt_store=store)

        halt.unhalt_all_lanes('lifted')

        assert store.saves == [None]
        assert halt.lane_halt_kind is None

    def test_shutdown_release_leaves_the_kept_halt_alone(
        self, resumes: ResumeRecorder, clock: FakeClock,
    ) -> None:
        store = RecordingHaltStore(self.KEPT)
        halt = HaltState(LANES, on_resume=resumes, now=clock, operator_halt_store=store)

        halt.release_lanes_for_shutdown()

        assert store.saves == []
        assert store.kept == self.KEPT

    def test_rehydrating_an_owner_over_a_kept_halt_reads_escalation(
        self, resumes: ResumeRecorder, clock: FakeClock,
    ) -> None:
        store = RecordingHaltStore(self.KEPT)
        halt = HaltState(LANES, on_resume=resumes, now=clock, operator_halt_store=store)

        halt.halt_for_wip('wip conflict')
        halt.set_halt_owner('esc-1')
        assert halt.lane_halt_kind is HaltKind.ESCALATION

        halt.unhalt_all_lanes('owner resolved')
        assert halt.lane_halt_kind is None
        assert halt.is_operator_halted is False
        assert store.kept is None

    def test_without_a_store_a_new_state_starts_unhalted(self, resumes: ResumeRecorder) -> None:
        HaltState(LANES, on_resume=resumes).operator_halt('maint', holder=OPERATOR_TOOL_HOLDER)

        fresh = HaltState(LANES, on_resume=resumes)

        assert halted_lanes(fresh) == []
        assert fresh.is_operator_halted is False

    def test_the_record_round_trips_its_wire_form(self) -> None:
        assert OperatorHalt.from_wire(self.KEPT.to_wire()) == self.KEPT
        assert OperatorHalt.from_wire({'reason': 'r', 'holder': None, 'since_ts': 2}) == (
            OperatorHalt('r', None, 2.0)
        )

    @pytest.mark.parametrize(
        ('field', 'row'),
        [
            ('reason', {'reason': 7, 'holder': None, 'since_ts': 1.0}),
            ('holder', {'reason': 'r', 'holder': ['x'], 'since_ts': 1.0}),
            ('since_ts', {'reason': 'r', 'holder': None, 'since_ts': 'noon'}),
            ('since_ts', {'reason': 'r', 'holder': None}),
        ],
    )
    def test_a_wrong_field_is_named(self, field: str, row: dict[str, object]) -> None:
        with pytest.raises(ValueError, match=field):
            OperatorHalt.from_wire(row)

    def test_a_restarted_state_over_the_lane_sidecar_is_still_halted(
        self, resumes: ResumeRecorder, clock: FakeClock, tmp_path: Path,
    ) -> None:
        first = HaltState(
            LANES, on_resume=resumes, now=clock,
            operator_halt_store=LaneDurableState(tmp_path).operator_halt,
        )
        first.operator_halt('maintenance window', holder=OPERATOR_TOOL_HOLDER)

        restarted = HaltState(
            LANES, on_resume=resumes, now=clock,
            operator_halt_store=LaneDurableState(tmp_path).operator_halt,
        )
        assert restarted.operator_halt_record == first.operator_halt_record
        assert restarted.lane_halt_kind is HaltKind.OPERATOR
        restarted.unhalt_all_lanes('lifted')

        again = HaltState(
            LANES, on_resume=resumes, now=clock,
            operator_halt_store=LaneDurableState(tmp_path).operator_halt,
        )
        assert again.lane_halt_kind is None


# ---------------------------------------------------------------------------
# Boundary row 7: the operator halt through a running lane
# ---------------------------------------------------------------------------


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, tmp_path: Path) -> GitOps:
    return GitOps(git_config, seed_repo(tmp_path / 'repo'))


@pytest.fixture
def config(git_ops: GitOps, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(git_ops.project_root, git_config)


async def branch_with_file(git_ops: GitOps, branch: str, filename: str) -> Path:
    worktree = (await git_ops.create_worktree(branch)).path
    (worktree / filename).write_text(f'{branch}\n')
    await git_ops.commit(worktree, f'Add {filename}')
    return worktree


def merge_request(task_id: str, worktree: Path, config: OrchestratorConfig) -> MergeRequest:
    future: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=future,
    )


async def main_tip(git_ops: GitOps) -> str:
    _, out, _ = await _run(['git', 'rev-parse', 'main'], cwd=git_ops.project_root)
    return out.strip()


async def left_verifying(lane: MergeLane, request_id: str) -> str | None:
    """Wait until the lane stops reporting *request_id* as verifying; return its state."""
    while lane_state(lane, request_id) == 'verifying':
        await asyncio.sleep(0.01)
    return lane_state(lane, request_id)


@pytest.mark.asyncio
async def test_an_operator_halt_requeues_the_verify_and_unhalting_lands_it(
    git_ops: GitOps, config: OrchestratorConfig,
) -> None:
    worktree = await branch_with_file(git_ops, 'row7', 'row7.py')
    first_verify = asyncio.Event()
    verifier = FakeVerifier(sequence=[hangs_until(first_verify), passes()])
    queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
    lane = make_lane(git_ops, queue, verifier=verifier)
    before = await main_tip(git_ops)

    async with running_lane(lane) as run:
        request = merge_request('row7', worktree, config)
        await queue.put(request)
        await wait_responsive(verifier.await_entry(1), label='first verify entered')
        assert lane_state(lane, request.request_id) == 'verifying'

        lane.operator_halt('row 7')

        assert lane.is_operator_halted is True
        assert lane.is_wip_halted is True
        assert lane.halt_owner_esc_id is None
        requeued = await wait_responsive(
            left_verifying(lane, request.request_id), label='verify aborted by the halt',
        )
        assert requeued == 'queued'
        assert not request.result.done()

        lane.unhalt_wip()

        outcome = await run.outcome(request)
        await wait_responsive(verifier.await_entry(2), label='second verify entered')

    assert outcome.status == 'done', outcome
    assert lane.is_operator_halted is False
    assert await main_tip(git_ops) == outcome.merge_sha != before
    assert verifier.verified == ['row7', 'row7']
