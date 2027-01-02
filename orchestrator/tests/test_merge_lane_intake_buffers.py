"""The merger-side intake: lane buffers, the redispatch park and the suffix state.

PRD ``plans/merge-lane-quality-prd.md`` task ι, partitioned by esc-5305-1.
``MergeIntake`` is built here through its public constructor with the ports the
worker's composition root hands it: a lifecycle registry, the lane ``HaltState``,
the admission-halt predicate and re-reading git/frozen-prefix callables. Every
case observes only what that surface reports back: the buffers, the park, the
registry the port recorded into, request futures and stored events.

Rows 19 and 46 of ``plans/start-on-queued-work-prd.md`` then drive the real
worker, on a real repository, to show which arrivals keep their place in line.
"""
from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import RecordingLifecycle
from _merge_lane_fakes import (
    FakeVerifier,
    RecordingEscalations,
    hangs_until,
    lane_scene_config,
    make_lane,
    pinned_batch_size,
    running_lane,
)
from _merge_pool_fixtures import PriorityTable, drain_picks
from _orch_helpers import wait_responsive
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.intake import MERGE_LANES, enqueue_merge_request
from orchestrator.merge_lane.intake_buffers import (
    MergeIntake,
    RelaneRefused,
)
from orchestrator.merge_lane.lane_assignment import LaneAssignment
from orchestrator.merge_lane.pipeline_items import DecidedItem
from orchestrator.merge_lane.pool_order import PoolEntry, PoolRanker, order_pool
from orchestrator.merge_lane.queue_store import MergeQueueStore
from orchestrator.merge_lane.types import (
    GroupMergeRequest,
    ItemLifecycleState,
    MergeLaneName,
    MergeOutcome,
    MergeRequest,
)
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.narrow_gate_class import MissReason
from orchestrator.suffix_graph import EMPTY_SUFFIX_CONFLICT_GRAPH
from orchestrator.task_priority import PINNED, TaskPriority

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
State = ItemLifecycleState


@dataclasses.dataclass
class Scene:
    intake: MergeIntake
    queue: asyncio.Queue[Any]
    lifecycle: RecordingLifecycle
    halt: HaltState
    events: EventStore
    config: OrchestratorConfig
    admission: list[bool]
    reserved: set[str]
    in_scan: set[str]


def any_writer(structure: str) -> None:
    """The owner port of a worker with no merger task yet: every writer may write."""


def refuse_writer(structure: str) -> None:
    """The owner port when the caller is not the running merger task."""
    raise AssertionError(f'{structure} mutated from non-owner coroutine')


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return build_scene(tmp_path, assert_merger_owns=any_writer)


def build_scene(
    tmp_path: Path, *, assert_merger_owns: Callable[[str], None], repo: Path | None = None,
    merge_store: MergeQueueStore | None = None,
    escalation_queue: Any = None,
    **pool: Any,
) -> Scene:
    """*pool* passes merge_pool, task_priority, now and note_pick through to the intake."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lifecycle = RecordingLifecycle()
    halt = HaltState(MERGE_LANES, on_resume=lambda: None)
    events = EventStore(db_path=tmp_path / 'events.db', run_id='intake-buffers')
    root = repo or tmp_path
    git_ops = GitOps(_GIT, root)
    admission = [False]
    reserved: set[str] = set()
    in_scan: set[str] = set()
    intake = MergeIntake(
        queue=queue,
        lanes=MERGE_LANES,
        lifecycle=lifecycle.port(),
        halt=halt,
        admission_halted=lambda: admission[0],
        merge_store=merge_store,
        event_store=events,
        escalation_queue=escalation_queue,
        git_ops=lambda: git_ops,
        frozen_requests=lambda: (),
        frozen_prefix_tip=lambda sha: sha,
        retire_item=lifecycle.retire,
        assert_merger_owns=assert_merger_owns,
        is_chain_reserved=lambda request_id: request_id in reserved,
        is_in_scan=lambda request_id: request_id in in_scan,
        **pool,
    )
    return Scene(
        intake, queue, lifecycle, halt, events,
        OrchestratorConfig(project_root=root), admission, reserved, in_scan,
    )


def request(scene: Scene, task_id: str, *, lane: MergeLaneName = 'normal', **identity: Any) -> MergeRequest:
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, _GIT.branch_prefix),
        worktree=scene.config.project_root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        lane=lane,
        **identity,
    )


DOCS_ONLY = LaneAssignment(submitted='normal', docs_only=True)


def parked(req: MergeRequest) -> DecidedItem:
    return DecidedItem(
        request=req, immediate_outcome=MergeOutcome('done'), base_sha='b' * 40,
        speculative=False,
    )


def deduplicated_sources(scene: Scene) -> list[str]:
    return [
        event['data']['source']
        for event in scene.events.fetch_events_by_type(EventType.merge_deduplicated)
    ]


def task_ids(requests: tuple[MergeRequest, ...]) -> list[str]:
    return [req.task_id for req in requests]


# ---------------------------------------------------------------------------
# (a)-(c) Buffering, the non-blocking drain and the pick
# ---------------------------------------------------------------------------


async def test_buffering_a_fresh_request_registers_it_and_parks_it_in_its_lane(
    scene: Scene,
) -> None:
    req = request(scene, '101')

    scene.intake.buffer_owned_request(req)

    assert scene.lifecycle.hops == [(req.request_id, State.QUEUED, State.LANE_BUFFERED)]
    assert scene.lifecycle.current(req.request_id) is State.LANE_BUFFERED
    assert scene.intake.buffered('normal') == (req,)
    assert scene.intake.buffered('high') == ()


async def test_the_drain_buffers_every_queued_request_and_reports_the_sentinel(
    scene: Scene,
) -> None:
    first, second = request(scene, '101'), request(scene, '102', lane='high')
    scene.queue.put_nowait(first)
    scene.queue.put_nowait(second)

    assert scene.intake.drain_into_lanes() is False
    assert scene.intake.buffered('normal') == (first,)
    assert scene.intake.buffered('high') == (second,)

    third, after = request(scene, '103'), request(scene, '104')
    for item in (third, None, after):
        scene.queue.put_nowait(item)

    assert scene.intake.drain_into_lanes() is True
    assert scene.intake.buffered('normal') == (first, third)
    assert scene.queue.get_nowait() is after


async def test_the_pick_prefers_high_and_moves_the_request_to_merging(scene: Scene) -> None:
    normal, high = request(scene, '101'), request(scene, '102', lane='high')
    scene.intake.buffer_owned_request(normal)
    scene.intake.buffer_owned_request(high)

    assert scene.intake.pop_next_pickable() is high
    assert scene.intake.pop_next_pickable() is normal
    assert scene.intake.pop_next_pickable() is None
    assert scene.lifecycle.hops[-2:] == [
        (high.request_id, State.LANE_BUFFERED, State.MERGING),
        (normal.request_id, State.LANE_BUFFERED, State.MERGING),
    ]


async def test_the_pick_skips_a_halted_lane(scene: Scene) -> None:
    normal, high = request(scene, '101'), request(scene, '102', lane='high')
    scene.intake.buffer_owned_request(normal)
    scene.intake.buffer_owned_request(high)
    scene.halt.halt_lane('high', 'test halt')

    assert scene.intake.pop_next_pickable() is normal
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('high') == (high,)


async def test_the_pick_holds_everything_while_admission_is_halted(scene: Scene) -> None:
    req = request(scene, '101')
    scene.intake.buffer_owned_request(req)
    scene.admission[0] = True

    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('normal') == (req,)

    scene.admission[0] = False
    assert scene.intake.pop_next_pickable() is req


# ---------------------------------------------------------------------------
# (c1b) The halted-lane waiter read (task 12013)
# ---------------------------------------------------------------------------


async def test_a_request_buffered_in_a_halted_lane_is_its_tasks_halted_lane_waiter(
    scene: Scene,
) -> None:
    req = request(scene, '101')
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(req)

    assert scene.intake.halted_lane_waiter('101') is req


async def test_a_train_is_each_members_halted_lane_waiter(scene: Scene) -> None:
    """A member holding locks is reported with the group's request (task 12013)."""
    tip = request(scene, '102')

    async def no_statuses(_ids: list[str]) -> dict[str, str]:
        return {}

    async def mark_none(_tid: str, _sha: str) -> None:
        return None

    group = GroupMergeRequest(
        **{f.name: getattr(tip, f.name) for f in dataclasses.fields(MergeRequest) if f.init},
        train_id='train-102', member_task_ids=['101', '102'], tip_branch=tip.branch,
        tip_task_id='102', status_check=no_statuses, mark_member_done=mark_none,
    )
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(group)

    assert scene.intake.halted_lane_waiter('101') is group
    assert scene.intake.halted_lane_waiter('102') is group
    assert scene.intake.halted_lane_waiter('999') is None


async def test_a_request_in_an_unhalted_lane_is_no_halted_lane_waiter(scene: Scene) -> None:
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(request(scene, '102', lane='high'))

    assert scene.intake.halted_lane_waiter('102') is None


async def test_an_unknown_task_has_no_halted_lane_waiter(scene: Scene) -> None:
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(request(scene, '101'))

    assert scene.intake.halted_lane_waiter('999') is None


async def test_a_decided_request_is_no_halted_lane_waiter(scene: Scene) -> None:
    req = request(scene, '101')
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(req)
    req.result.set_result(MergeOutcome('done'))

    assert scene.intake.halted_lane_waiter('101') is None


async def test_unhalting_the_lane_ends_the_halted_lane_wait(scene: Scene) -> None:
    scene.halt.halt_lane('normal', 'red main')
    scene.intake.buffer_owned_request(request(scene, '101'))
    scene.halt.unhalt_lane('normal')

    assert scene.intake.halted_lane_waiter('101') is None


# ---------------------------------------------------------------------------
# (c2) A deep chain's reserved links are invisible to the pick (task 7720)
# ---------------------------------------------------------------------------


async def test_the_pick_skips_a_reserved_head_and_leaves_it_buffered(scene: Scene) -> None:
    head, behind = request(scene, '101'), request(scene, '102')
    scene.intake.buffer_owned_request(head)
    scene.intake.buffer_owned_request(behind)
    scene.reserved.add(head.request_id)

    assert scene.intake.pop_next_pickable() is behind
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('normal') == (head,)
    assert scene.lifecycle.current(head.request_id) is State.LANE_BUFFERED
    assert (head.request_id, State.LANE_BUFFERED, State.MERGING) not in scene.lifecycle.hops


async def test_a_lane_of_only_reserved_requests_falls_through(scene: Scene) -> None:
    high, normal = request(scene, '101', lane='high'), request(scene, '102')
    scene.intake.buffer_owned_request(high)
    scene.intake.buffer_owned_request(normal)
    scene.reserved.add(high.request_id)

    assert scene.intake.pop_next_pickable() is normal
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('high') == (high,)


async def test_a_reserved_older_neighbour_does_not_block_the_item_behind_it(
    tmp_path: Path,
) -> None:
    repo = seed_repo(tmp_path / 'repo', README_SEED)
    scene = build_scene(tmp_path, assert_merger_owns=any_writer, repo=repo)
    git_ops = GitOps(_GIT, repo)
    younger = request(scene, '101', merge_first_enqueued_at=300.0)
    older = request(scene, '102', merge_first_enqueued_at=100.0)
    for req in (younger, older):
        worktree = (await git_ops.create_worktree(req.task_id)).path
        (worktree / 'clique.py').write_text(f'{req.task_id}\n')
        await git_ops.commit(worktree, f'{req.task_id}: clique')
        scene.intake.buffer_owned_request(req)
    await scene.intake.recompute_suffix_conflict_graph()
    graph = scene.intake.suffix_conflict_graph
    assert graph.footprint_neighbors(younger.request_id) == {older.request_id}

    scene.reserved.add(older.request_id)

    assert scene.intake.pop_next_pickable() is younger
    assert scene.intake.buffered('normal') == (older,)


# ---------------------------------------------------------------------------
# (c3) A request whose outcome is decided is never picked (task 13292)
# ---------------------------------------------------------------------------


def retired_unpicked(req: MergeRequest) -> list[tuple[str, State, State]]:
    """The hops of a request the intake buffered and then retired, never MERGING."""
    return [
        (req.request_id, State.QUEUED, State.LANE_BUFFERED),
        (req.request_id, State.LANE_BUFFERED, State.TERMINAL),
    ]


def hops_of(scene: Scene, req: MergeRequest) -> list[tuple[str, State, State]]:
    return [hop for hop in scene.lifecycle.hops if hop[0] == req.request_id]


@pytest.mark.parametrize('decide', [
    pytest.param(lambda req: req.result.cancel(), id='cancelled'),
    pytest.param(lambda req: req.result.set_result(MergeOutcome('done')), id='resolved'),
])
async def test_the_pick_retires_a_decided_request_and_takes_the_live_one_behind_it(
    scene: Scene, decide: Callable[[MergeRequest], object],
) -> None:
    dead, live = request(scene, '101'), request(scene, '102')
    scene.intake.buffer_owned_request(dead)
    scene.intake.buffer_owned_request(live)
    decide(dead)

    assert scene.intake.pop_next_pickable() is live
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('normal') == ()
    assert hops_of(scene, dead) == retired_unpicked(dead)


@pytest.mark.parametrize('hidden_by', [
    pytest.param(lambda scene: scene.reserved, id='chain-reservation'),
    pytest.param(lambda scene: scene.in_scan, id='culprit-scan'),
])
async def test_a_decided_request_another_round_holds_is_left_for_it_then_retired_once(
    scene: Scene, hidden_by: Callable[[Scene], set[str]],
) -> None:
    held, behind = request(scene, '101'), request(scene, '102')
    scene.intake.buffer_owned_request(held)
    scene.intake.buffer_owned_request(behind)
    hidden_by(scene).add(held.request_id)
    held.result.cancel()

    assert scene.intake.pop_next_pickable() is behind
    assert scene.intake.buffered('normal') == (held,)
    assert scene.lifecycle.current(held.request_id) is State.LANE_BUFFERED

    hidden_by(scene).discard(held.request_id)

    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('normal') == ()
    assert hops_of(scene, held) == retired_unpicked(held)


async def test_a_decided_request_in_a_halted_lane_is_retired_without_unhalting_it(
    scene: Scene,
) -> None:
    dead, live = request(scene, '101', lane='high'), request(scene, '102')
    scene.halt.halt_lane('high', 'test halt')
    scene.intake.buffer_owned_request(dead)
    scene.intake.buffer_owned_request(live)
    dead.result.cancel()

    assert scene.intake.pop_next_pickable() is live
    assert scene.intake.buffered('high') == ()
    assert hops_of(scene, dead) == retired_unpicked(dead)
    assert scene.halt.is_lane_halted('high')


# ---------------------------------------------------------------------------
# (d) A re-entrant drain of a request already past QUEUED
# ---------------------------------------------------------------------------


async def test_a_distinct_twin_of_a_live_request_is_coalesced_as_already_merged(
    scene: Scene,
) -> None:
    original = request(scene, '101')
    scene.lifecycle.register(original, State.VERIFYING)
    twin = request(scene, '101', request_id=original.request_id)

    scene.intake.buffer_owned_request(twin)

    assert twin.result.result().status == 'already_merged'
    assert not original.result.done()
    assert scene.intake.buffered('normal') == ()
    assert scene.lifecycle.current(original.request_id) is State.VERIFYING
    assert deduplicated_sources(scene) == ['duplicate_submission']


async def test_a_coalesced_twin_leaves_the_live_originals_journal_record(
    tmp_path: Path,
) -> None:
    store = MergeQueueStore(tmp_path / 'merge_queue.json')
    scene = build_scene(tmp_path, assert_merger_owns=any_writer, merge_store=store)
    original = request(scene, '101')
    store.admit(original)
    scene.lifecycle.register(original, State.VERIFYING)
    twin = request(scene, '101', request_id=original.request_id)
    store.admit(twin)

    scene.intake.buffer_owned_request(twin)
    await asyncio.sleep(0)

    assert [record.request_id for record in store.load()] == [original.request_id]
    original.result.set_result(MergeOutcome('done'))
    await asyncio.sleep(0)
    assert store.load() == []


async def test_a_redrain_of_the_live_original_leaves_its_future_pending(
    scene: Scene,
) -> None:
    original = request(scene, '101')
    scene.lifecycle.register(original, State.VERIFYING)

    scene.intake.buffer_owned_request(original)

    assert not original.result.done()
    assert scene.intake.buffered('normal') == ()
    assert scene.lifecycle.hops == []
    assert deduplicated_sources(scene) == ['live_original_redrain']


# The alarm dedupes on the sentinel task id it stores on the escalation, so
# open L1s filed before a rename keep matching only if the stored value stays.
LIVE_ORIGINAL_SENTINEL = '__merge_coalesce_live_original__'


async def test_a_redrain_of_the_live_original_files_one_escalation_under_its_sentinel(
    tmp_path: Path,
) -> None:
    escalations = RecordingEscalations(open_once_filed=True)
    scene = build_scene(tmp_path, assert_merger_owns=any_writer, escalation_queue=escalations)
    original = request(scene, '101')
    scene.lifecycle.register(original, State.VERIFYING)

    scene.intake.buffer_owned_request(original)
    scene.intake.buffer_owned_request(original)

    sentinel = LIVE_ORIGINAL_SENTINEL + original.request_id
    assert [(esc.task_id, esc.category) for esc in escalations.filed] == [
        (sentinel, 'merge_coalesce_live_original'),
    ]


async def test_a_redrain_of_the_live_original_files_nothing_while_its_sentinel_is_open(
    tmp_path: Path,
) -> None:
    escalations = RecordingEscalations(open_once_filed=True)
    scene = build_scene(tmp_path, assert_merger_owns=any_writer, escalation_queue=escalations)
    original = request(scene, '101')
    filed_before_the_rename = SimpleNamespace(
        task_id=LIVE_ORIGINAL_SENTINEL + original.request_id, level=1,
    )
    escalations.filed.append(filed_before_the_rename)
    scene.lifecycle.register(original, State.VERIFYING)

    scene.intake.buffer_owned_request(original)

    assert escalations.filed == [filed_before_the_rename]


# ---------------------------------------------------------------------------
# (e) The redispatch park
# ---------------------------------------------------------------------------


async def test_the_redispatch_park_pops_front_requests_first(scene: Scene) -> None:
    back, front = parked(request(scene, '101')), parked(request(scene, '102'))
    assert scene.intake.has_pending_redispatch is False

    scene.intake.request_redispatch(back)
    scene.intake.request_redispatch(front, front=True)

    assert scene.intake.has_pending_redispatch is True
    assert scene.intake.pending_redispatch() == (front, back)
    assert scene.intake.next_redispatch() is front
    assert scene.intake.next_redispatch() is back
    assert scene.intake.has_pending_redispatch is False


# ---------------------------------------------------------------------------
# (f) The lane-buffer requests the other concerns make
# ---------------------------------------------------------------------------


async def test_a_taken_request_is_restored_to_its_exact_position(scene: Scene) -> None:
    reqs = [request(scene, task_id) for task_id in ('101', '102', '103')]
    for req in reqs:
        scene.intake.buffer_owned_request(req)

    taken = scene.intake.take_buffered('102')

    assert taken == ('normal', 1, reqs[1])
    assert task_ids(scene.intake.buffered('normal')) == ['101', '103']
    assert scene.intake.take_buffered('102') is None

    assert taken is not None
    lane, index, req = taken
    scene.intake.restore_buffered(lane, index, req)
    assert scene.intake.buffered('normal') == tuple(reqs)


async def test_removing_buffered_requests_drops_exactly_those(scene: Scene) -> None:
    normal = [request(scene, task_id) for task_id in ('101', '102')]
    high = request(scene, '103', lane='high')
    for req in (*normal, high):
        scene.intake.buffer_owned_request(req)

    scene.intake.remove_buffered({normal[0].request_id, high.request_id})

    assert scene.intake.buffered('normal') == (normal[1],)
    assert scene.intake.buffered('high') == ()


async def test_replacing_a_lane_rebuilds_it_in_the_given_order(scene: Scene) -> None:
    first, second = request(scene, '101'), request(scene, '102')
    scene.intake.buffer_owned_request(first)

    scene.intake.replace_lane('normal', [second, first])

    assert scene.intake.buffered('normal') == (second, first)
    scene.intake.replace_lane('normal', [])
    assert scene.intake.buffered('normal') == ()


async def test_a_lane_replacement_off_the_merger_task_is_refused(tmp_path: Path) -> None:
    scene = build_scene(tmp_path, assert_merger_owns=refuse_writer)

    with pytest.raises(AssertionError, match='_lane_buffers'):
        scene.intake.replace_lane('normal', [request(scene, '101')])

    assert scene.intake.buffered('normal') == ()


async def test_the_shutdown_drain_empties_every_lane_in_pick_order(scene: Scene) -> None:
    normal, high = request(scene, '101'), request(scene, '102', lane='high')
    scene.intake.buffer_owned_request(normal)
    scene.intake.buffer_owned_request(high)

    assert scene.intake.drain_lanes_for_shutdown() == (high, normal)
    assert scene.intake.buffered('high') == scene.intake.buffered('normal') == ()


# ---------------------------------------------------------------------------
# (g) The suffix state
# ---------------------------------------------------------------------------


async def test_the_suffix_state_starts_empty_and_remembers_main(scene: Scene) -> None:
    assert scene.intake.suffix_conflict_graph is EMPTY_SUFFIX_CONFLICT_GRAPH
    assert scene.intake.last_known_main_sha is None

    scene.intake.note_main_sha('a' * 40)

    assert scene.intake.last_known_main_sha == 'a' * 40


# ---------------------------------------------------------------------------
# The docs lane (task 10996): picked after high and before normal
# ---------------------------------------------------------------------------


async def test_the_docs_lane_is_picked_after_high_and_before_normal(scene: Scene) -> None:
    normal = request(scene, '101', merge_first_enqueued_at=100.0)
    docs = request(scene, '102', lane='docs', lane_assignment=DOCS_ONLY, merge_first_enqueued_at=200.0)
    high = request(scene, '103', lane='high', merge_first_enqueued_at=300.0)
    for req in (normal, docs, high):
        scene.intake.buffer_owned_request(req)

    picks = [scene.intake.pop_next_pickable() for _ in range(3)]

    assert picks == [high, docs, normal]


@pytest.mark.parametrize(
    'assignment', [None, LaneAssignment(submitted='normal', docs_only=False)], ids=['unassigned', 'not-docs'],
)
async def test_a_request_that_is_not_docs_only_is_refused_the_docs_lane(
    scene: Scene, assignment: LaneAssignment | None,
) -> None:
    req = request(scene, '101', lane_assignment=assignment)
    scene.intake.buffer_owned_request(req)

    refused = scene.intake.relane_waiting('docs', req.request_id, None)

    assert refused == RelaneRefused(req, 'not_docs_only')
    assert req.lane == 'normal'
    assert scene.intake.buffered('normal') == (req,)


async def test_a_request_returned_from_the_docs_lane_is_refused_it_again(scene: Scene) -> None:
    returned = LaneAssignment(submitted='normal', docs_only=True, returned_from_docs=MissReason.CODE_CHANGED)
    req = request(scene, '101', lane_assignment=returned)
    scene.intake.buffer_owned_request(req)

    assert scene.intake.relane_waiting('docs', None, '101') == RelaneRefused(req, 'not_docs_only')


async def test_a_docs_request_moved_to_high_and_back_rejoins_the_docs_lane_by_age(scene: Scene) -> None:
    older = request(scene, '101', lane='docs', lane_assignment=DOCS_ONLY, merge_first_enqueued_at=100.0)
    younger = request(scene, '102', lane='docs', lane_assignment=DOCS_ONLY, merge_first_enqueued_at=200.0)
    for req in (older, younger):
        scene.intake.buffer_owned_request(req)
    for lane in MERGE_LANES:
        scene.halt.halt_lane(lane, 'hold every pick so only the re-bucketing runs')

    assert scene.intake.relane_waiting('high', older.request_id, None) == (older, 'docs')
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.buffered('high') == (older,)
    scene.intake.buffer_owned_request(
        request(scene, '103', lane='docs', lane_assignment=DOCS_ONLY, merge_first_enqueued_at=300.0),
    )
    assert scene.intake.relane_waiting('docs', older.request_id, None) == (older, 'high')
    assert scene.intake.pop_next_pickable() is None

    assert task_ids(scene.intake.buffered('docs')) == ['101', '102', '103']


@pytest.mark.parametrize(
    'keeper',
    [
        {'lane_assignment': LaneAssignment(
            submitted='normal', docs_only=True, returned_from_docs=MissReason.CODE_CHANGED,
        )},
        {'submitted_by_settle': True},
    ],
    ids=['returned-from-docs', 'submitted-by-settle'],
)
async def test_an_arrival_that_keeps_its_place_is_buffered_at_its_aging_position(
    scene: Scene, keeper: dict[str, Any],
) -> None:
    """A request the docs lane returned, and a settle's first submission, each
    join the lane ahead of the first younger request; the ordinary arrival
    after them joins at the back however old it is."""
    older_normal = request(scene, '101', merge_first_enqueued_at=100.0)
    younger_normal = request(scene, '102', merge_first_enqueued_at=300.0)
    for req in (older_normal, younger_normal):
        scene.intake.buffer_owned_request(req)
    kept = request(scene, '103', merge_first_enqueued_at=200.0, **keeper)
    arrival = request(scene, '104', merge_first_enqueued_at=50.0)

    scene.intake.buffer_owned_request(kept)
    scene.intake.buffer_owned_request(arrival)

    assert task_ids(scene.intake.buffered('normal')) == ['101', '103', '102', '104']


async def test_a_settled_request_already_at_queued_joins_at_the_back(scene: Scene) -> None:
    """A settled request back on the queue after a requeue site left it at
    QUEUED is not a first sighting, so it joins behind a younger request."""
    younger = request(scene, '101', merge_first_enqueued_at=300.0)
    settled = request(scene, '102', merge_first_enqueued_at=100.0, submitted_by_settle=True)
    scene.lifecycle.register(settled, State.QUEUED)

    scene.intake.buffer_owned_request(younger)
    scene.intake.buffer_owned_request(settled)

    assert task_ids(scene.intake.buffered('normal')) == ['101', '102']


async def test_a_halted_docs_lane_is_skipped_until_unhalted(scene: Scene) -> None:
    docs = request(scene, '101', lane='docs', lane_assignment=DOCS_ONLY)
    first_normal, second_normal = request(scene, '102'), request(scene, '103')
    for req in (docs, first_normal, second_normal):
        scene.intake.buffer_owned_request(req)
    scene.halt.halt_lane('docs', 'test halt')

    assert scene.intake.pop_next_pickable() is first_normal
    assert scene.intake.buffered('docs') == (docs,)

    scene.halt.unhalt_lane('docs')
    assert scene.intake.pop_next_pickable() is docs


# ---------------------------------------------------------------------------
# (h) The pool order: what the pick takes next follows merge_pool.order (task 9935)
# ---------------------------------------------------------------------------

POOL_NOW = 1_800_000_000.0


def pool_scene(tmp_path: Path, table: PriorityTable, settings: MergePoolConfig, **pool: Any) -> Scene:
    return build_scene(
        tmp_path, assert_merger_owns=any_writer,
        merge_pool=settings, task_priority=table, now=lambda: POOL_NOW, **pool,
    )


def aged(scene: Scene, task_id: str, first: float, *, lane: MergeLaneName = 'normal', **identity: Any) -> MergeRequest:
    return request(
        scene, task_id, lane=lane, enqueued_at=POOL_NOW - 5.0, merge_first_enqueued_at=first, **identity,
    )


def buffer_all(scene: Scene, *requests: MergeRequest) -> None:
    for req in requests:
        scene.intake.buffer_owned_request(req)


def pick(scene: Scene) -> MergeRequest:
    picked = scene.intake.pop_next_pickable()
    assert picked is not None
    return picked


LOW = TaskPriority(tier='low')
HIGH_TIER = TaskPriority(tier='high')


async def test_the_arrival_pool_order_is_every_buffer_lane_by_lane(scene: Scene) -> None:
    normal = request(scene, '101')
    docs = request(scene, '102', lane='docs', lane_assignment=DOCS_ONLY)
    high = request(scene, '103', lane='high')
    reserved = request(scene, '104')
    buffer_all(scene, normal, docs, high, reserved)
    scene.reserved.add(reserved.request_id)
    scene.halt.halt_lane('high', 'test halt')

    assert scene.intake.pool_order() == (
        PoolEntry('high', high), PoolEntry('docs', docs),
        PoolEntry('normal', normal), PoolEntry('normal', reserved),
    )


async def test_the_priority_pool_order_is_order_pools(tmp_path: Path) -> None:
    table = PriorityTable({'101': LOW, '102': HIGH_TIER, '104': TaskPriority(tier='critical')})
    scene = pool_scene(tmp_path, table, MergePoolConfig(order='priority'))
    reqs = [
        aged(scene, '101', 100.0), aged(scene, '102', 200.0),
        aged(scene, '103', 300.0, lane='high'), aged(scene, '104', 400.0),
    ]
    buffer_all(scene, *reqs)
    scene.reserved.add(reqs[1].request_id)
    scene.halt.halt_lane('high', 'test halt')

    expected = order_pool(
        {lane: scene.intake.buffered(lane) for lane in MERGE_LANES}, MERGE_LANES,
        order='priority', ranker=PoolRanker(lookup=table, promote_after_secs=None, now=POOL_NOW),
    )

    assert scene.intake.pool_order() == expected
    assert [e.request.task_id for e in expected] == ['103', '104', '102', '101']


async def test_a_high_tier_request_is_picked_ahead_of_older_low_ones(tmp_path: Path) -> None:
    """Row 1 at the pick."""
    table = PriorityTable({'101': LOW, '102': LOW, '103': LOW, '104': HIGH_TIER})
    scene = pool_scene(tmp_path, table, MergePoolConfig(order='priority'))
    reqs = [aged(scene, tid, first) for tid, first in (('101', 100.0), ('102', 200.0), ('103', 300.0), ('104', 400.0))]
    buffer_all(scene, *reqs)

    assert drain_picks(scene.intake) == ['104', '101', '102', '103']
    assert [hop for hop in scene.lifecycle.hops if hop[2] is State.MERGING] == [
        (reqs[i].request_id, State.LANE_BUFFERED, State.MERGING) for i in (3, 0, 1, 2)
    ]


async def test_under_priority_the_lane_still_leads_and_the_filter_still_holds(tmp_path: Path) -> None:
    """Row 4: a high-lane low-tier request precedes a pinned normal one; reserved and halted skip."""
    pin = TaskPriority(tier=PINNED, pin_order=0)
    table = PriorityTable({'101': LOW, '102': pin, '103': LOW, '104': LOW, '105': pin})
    scene = pool_scene(tmp_path, table, MergePoolConfig(order='priority'))
    high_low = aged(scene, '101', 300.0, lane='high')
    pinned = aged(scene, '102', 200.0)
    buffer_all(scene, pinned, high_low)

    assert drain_picks(scene.intake) == ['101', '102']

    reserved_head = aged(scene, '103', 100.0, lane='high')
    normal_low = aged(scene, '104', 400.0)
    halted_docs = aged(scene, '105', 50.0, lane='docs', lane_assignment=DOCS_ONLY)
    buffer_all(scene, reserved_head, normal_low, halted_docs)
    scene.reserved.add(reserved_head.request_id)
    scene.halt.halt_lane('docs', 'test halt')

    assert drain_picks(scene.intake) == ['104']
    assert scene.intake.buffered('high') == (reserved_head,)
    assert scene.intake.buffered('docs') == (halted_docs,)


async def test_a_pin_added_after_buffering_is_honoured_at_the_next_pick(tmp_path: Path) -> None:
    """Row 22 at the pool."""
    table = PriorityTable({'101': LOW, '102': LOW, '103': LOW})
    scene = pool_scene(tmp_path, table, MergePoolConfig(order='priority'))
    buffer_all(scene, *(aged(scene, tid, first) for tid, first in (('101', 100.0), ('102', 200.0), ('103', 300.0))))

    assert pick(scene).task_id == '101'

    table.rows['103'] = TaskPriority(tier=PINNED, pin_order=0)

    assert drain_picks(scene.intake) == ['103', '102']


async def test_flipping_the_order_on_the_held_config_changes_the_next_pick(tmp_path: Path) -> None:
    table = PriorityTable({'101': LOW, '102': LOW, '103': HIGH_TIER, '104': HIGH_TIER})
    settings = MergePoolConfig()
    scene = pool_scene(tmp_path, table, settings)
    buffer_all(scene, *(
        aged(scene, tid, first)
        for tid, first in (('101', 100.0), ('102', 200.0), ('103', 300.0), ('104', 400.0))
    ))

    assert pick(scene).task_id == '101'

    settings.order = 'priority'

    assert pick(scene).task_id == '103'


async def test_take_buffered_searches_pool_order_and_restores_exactly(tmp_path: Path) -> None:
    table = PriorityTable({'101': LOW, '102': HIGH_TIER})
    scene = pool_scene(tmp_path, table, MergePoolConfig(order='priority'))
    first_101 = aged(scene, '101', 100.0)
    tail = aged(scene, '103', 150.0)
    twin_102 = aged(scene, '102', 300.0)
    other_102 = aged(scene, '102', 200.0)
    buffer_all(scene, first_101, tail, twin_102, other_102)
    before = scene.intake.buffered('normal')

    taken = scene.intake.take_buffered('102')

    assert taken is not None
    assert taken == ('normal', 3, other_102)
    lane, index, req = taken
    scene.intake.restore_buffered(lane, index, req)
    assert scene.intake.buffered('normal') == before


async def test_take_buffered_takes_the_twin_the_chain_reserved_wherever_it_sorts(tmp_path: Path) -> None:
    scene = pool_scene(tmp_path, PriorityTable({'102': LOW}), MergePoolConfig(order='priority'))
    older_twin = aged(scene, '102', 200.0)
    chained_twin = aged(scene, '102', 300.0)
    buffer_all(scene, older_twin, chained_twin)
    scene.reserved.add(chained_twin.request_id)

    taken = scene.intake.take_buffered('102')

    assert [entry.request for entry in scene.intake.pool_order()] == [older_twin]
    assert taken == ('normal', 1, chained_twin)


async def test_a_request_in_a_culprit_scan_is_hidden_from_the_pick(tmp_path: Path) -> None:
    scene = pool_scene(tmp_path, PriorityTable({}), MergePoolConfig())
    scanned, chained, free = aged(scene, '101', 100.0), aged(scene, '102', 200.0), aged(scene, '103', 300.0)
    buffer_all(scene, scanned, chained, free)
    scene.in_scan.add(scanned.request_id)
    scene.reserved.add(chained.request_id)

    assert pick(scene) is free
    assert scene.intake.pop_next_pickable() is None
    assert scene.intake.is_hidden(scanned.request_id)
    assert scene.intake.is_hidden(chained.request_id)
    assert not scene.intake.is_hidden(free.request_id)


async def test_the_pick_record_tells_a_scan_member_from_a_chain_link(tmp_path: Path) -> None:
    scene = pool_scene(tmp_path, PriorityTable({}), MergePoolConfig())
    scanned, chained, free = aged(scene, '101', 100.0), aged(scene, '102', 200.0), aged(scene, '103', 300.0)
    buffer_all(scene, scanned, chained, free)
    scene.in_scan.add(scanned.request_id)
    scene.reserved.add(chained.request_id)

    picked = pick(scene)

    waiting = scene.intake.take_pick_record(picked.request_id)['waiting']
    assert isinstance(waiting, list)
    assert [(w['request_id'], w['reserved'], w['in_scan']) for w in waiting] == [
        (scanned.request_id, False, True), (chained.request_id, True, False),
    ]


async def test_take_buffered_takes_the_chained_twin_over_an_older_twin_in_scan(tmp_path: Path) -> None:
    scene = pool_scene(tmp_path, PriorityTable({'102': LOW}), MergePoolConfig(order='priority'))
    scanned_twin = aged(scene, '102', 200.0)
    chained_twin = aged(scene, '102', 300.0)
    buffer_all(scene, scanned_twin, chained_twin)
    scene.in_scan.add(scanned_twin.request_id)
    scene.reserved.add(chained_twin.request_id)

    taken = scene.intake.take_buffered('102')

    assert taken == ('normal', 1, chained_twin)
    assert [entry.request for entry in scene.intake.pool_order()] == [scanned_twin]


async def test_note_pick_hears_each_picked_requests_priority(tmp_path: Path) -> None:
    table = PriorityTable({'101': LOW, '102': HIGH_TIER})
    heard: list[TaskPriority] = []
    scene = pool_scene(tmp_path, table, MergePoolConfig(), note_pick=heard.append)
    buffer_all(scene, aged(scene, '101', 100.0), aged(scene, '102', 200.0))
    scene.halt.halt_lane('normal', 'test halt')

    assert scene.intake.pop_next_pickable() is None
    assert heard == []

    scene.halt.unhalt_lane('normal')
    drain_picks(scene.intake)

    assert heard == [LOW, HIGH_TIER]


# ---------------------------------------------------------------------------
# The place in line (PRD plans/start-on-queued-work-prd.md 5.7, rows 19 and 46)
# ---------------------------------------------------------------------------


class PlaceInLine:
    """A real merge worker over a real repository, under ``merge_pool.order``
    'arrival' with deep chains off: each request commits its own
    root-level file, so no two share a footprint and buffer position alone
    decides which is served first."""

    def __init__(self, root: Path, verifier: FakeVerifier | None = None) -> None:
        repo = seed_repo(root / 'repo', README_SEED)
        self.git_ops = GitOps(_GIT, repo)
        self.config = lane_scene_config(repo, _GIT, merge_deep=MergeDeepConfig(chain_cap=0))
        self.events = EventStore(db_path=root / 'lane-events.db', run_id='place-in-line')
        self.queue: asyncio.Queue[Any] = asyncio.Queue()
        self.lane = make_lane(
            self.git_ops, self.queue, verifier=verifier, event_store=self.events,
            merge_pool=MergePoolConfig(order='arrival'), merge_evidence=pinned_batch_size(1),
        )

    async def request(self, task_id: str, **identity: Any) -> MergeRequest:
        worktree = (await self.git_ops.create_worktree(task_id)).path
        (worktree / f'{task_id}.txt').write_text(f'{task_id}\n')
        await self.git_ops.commit(worktree, f'{task_id}: own work')
        return MergeRequest(
            task_id=task_id, branch=QueuedBranch.parse(task_id, _GIT.branch_prefix),
            worktree=worktree, pre_rebased=False, task_files=None, module_configs=[],
            config=self.config, result=asyncio.get_running_loop().create_future(),
            **identity,
        )

    async def submit(self, req: MergeRequest) -> None:
        await enqueue_merge_request(self.queue, req, self.events)

    def served(self) -> list[str]:
        """The task id of every ``merge_dequeued`` row, in the order the merger picked."""
        return [event['task_id'] for event in self.events.fetch_events_by_type(EventType.merge_dequeued)]


@pytest.mark.parametrize(
    ('submitted_by_settle', 'served'),
    [(True, ['n', 'r']), (False, ['r', 'n'])],
    ids=['settled-keeps-its-place', 'resubmission-joins-the-back'],
)
async def test_only_a_settled_submission_is_served_at_its_first_enqueue_age(
    tmp_path: Path, submitted_by_settle: bool, served: list[str],
) -> None:
    """Row 19: once S has landed, N (first enqueued at 2000, submitted after R)
    is served before R (first enqueued at 3000) when the settle submitted it.
    Row 46: the same N as an ordinary resubmission joins behind R."""
    place = PlaceInLine(tmp_path)
    s = await place.request('s')
    lane = place.lane

    async with running_lane(lane) as run:
        await place.submit(s)
        assert (await run.outcome(s)).status == 'done'
        # Cut on the main S landed on, so neither branch's footprint names s.txt.
        r = await place.request('r', merge_first_enqueued_at=3000.0)
        n = await place.request('n', merge_first_enqueued_at=2000.0, submitted_by_settle=submitted_by_settle)
        lane.halt_admission('task 12592: hold the pool until R and N both wait')
        await place.submit(r)
        await place.submit(n)
        await run.until(lambda: len(lane.unfrozen_suffix()) == 2, label='R and N buffered', unresolved=(r, n))
        buffered = lane.unfrozen_suffix()
        lane.resume_admission()
        outcomes = [await run.outcome(req) for req in (r, n)]

    by_id = {r.request_id: 'r', n.request_id: 'n'}
    assert [by_id[rid] for rid in buffered] == served
    assert [o.status for o in outcomes] == ['done', 'done'], outcomes
    assert place.served() == ['s', *served]


async def test_a_settled_request_the_worker_puts_back_joins_at_the_back(tmp_path: Path) -> None:
    """Row 46: P, submitted by a settle with an old first-enqueue time, is put
    back by an operator halt mid-verify and joins behind R, which arrived
    while P was verifying."""
    first_verify = asyncio.Event()
    verifier = FakeVerifier(sequence=[hangs_until(first_verify)])
    place = PlaceInLine(tmp_path, verifier)
    p = await place.request('p', merge_first_enqueued_at=1000.0, submitted_by_settle=True)
    r = await place.request('r', merge_first_enqueued_at=3000.0)
    lane = place.lane

    async with running_lane(lane) as run:
        try:
            await place.submit(p)
            await wait_responsive(verifier.await_entry(1), label='P verify entered')
            lane.halt_admission('task 12592: hold the pool while P is put back')
            await place.submit(r)
            await run.until(lambda: lane.unfrozen_suffix() == (r.request_id,), label='R buffered')
            lane.operator_halt('task 12592: put P back mid-verify')
            await run.until(
                lambda: set(lane.unfrozen_suffix()) == {r.request_id, p.request_id},
                label='P put back', unresolved=(p, r),
            )
            buffered = lane.unfrozen_suffix()
            lane.unhalt_wip()
            lane.resume_admission()
        finally:
            first_verify.set()
        outcomes = [await run.outcome(req) for req in (p, r)]

    assert buffered == (r.request_id, p.request_id)
    assert [o.status for o in outcomes] == ['done', 'done'], outcomes
    assert place.served() == ['p', 'r', 'p']
