"""The merge lane tells a finalized sink about every request it settles (task 5388).

``MergeIntake.buffer_owned_request`` is the merger's first sighting of every
request this process merges. There it registers one done-callback that hands
the request's terminal record to the intake's ``finalized_sink``: the shadow
coordinator in production, a no-op sink otherwise. The payload is built by the
same serializer as the ``merge_finalized`` event
(``merge_lane/types.py::TerminalOutcomeRecord.merge_finalized_data``).

Only public seams are driven: the intake's constructor and request methods,
request futures, the event store and the lane's own queue.
"""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_lane_fakes import branch_merge_request, lane_scene_config, make_lane, merge_through_lane
from test_merge_lane_intake_buffers import RecordingLifecycle

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.intake import MERGE_LANES, enqueue_merge_request
from orchestrator.merge_lane.intake_buffers import MergeIntake
from orchestrator.merge_lane.types import (
    ItemLifecycleState,
    MergeOutcome,
    MergeRequest,
    QueuedBranch,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
MERGE_SHA = 'a' * 40
PAYLOAD_KEYS = {
    'task_id', 'request_id', 'branch', 'state', 'merge_sha', 'snapshot_tip',
    'generation', 'superseded_by', 'reason', 'landed_via_chain', 'lane',
}


class RecordingSink:
    def __init__(self) -> None:
        self.payloads: list[dict[str, Any]] = []

    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None:
        self.payloads.append(dict(payload))


class RaisingSink:
    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None:
        raise RuntimeError('shadow sink exploded')


class RecordingJournal:
    """The durable merge journal's two writes, recorded."""

    def __init__(self) -> None:
        self.recorded: list[str] = []
        self.removed: list[str] = []

    def record(self, item: MergeRequest) -> None:
        self.recorded.append(item.request_id)

    def remove(self, request_id: str) -> None:
        self.removed.append(request_id)


def build_intake(
    tmp_path: Path, lifecycle: RecordingLifecycle, *,
    finalized_sink: Any = None, merge_store: Any = None,
) -> MergeIntake:
    git_ops = GitOps(_GIT, tmp_path)
    sink_kwarg = {} if finalized_sink is None else {'finalized_sink': finalized_sink}
    return MergeIntake(
        queue=asyncio.Queue(),
        lanes=MERGE_LANES,
        lifecycle=lifecycle.port(),
        halt=HaltState(MERGE_LANES, on_resume=lambda: None),
        admission_halted=lambda: False,
        merge_store=merge_store,
        event_store=EventStore(db_path=tmp_path / 'intake.db', run_id='finalized-sink'),
        escalation_queue=None,
        git_ops=lambda: git_ops,
        frozen_requests=lambda: (),
        frozen_prefix_tip=lambda sha: sha,
        retire_item=lifecycle.retire,
        assert_merger_owns=lambda structure: None,
        is_reserved=lambda request_id: False,
        **sink_kwarg,
    )


def fresh_request(root: Path, task_id: str) -> MergeRequest:
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, _GIT.branch_prefix),
        worktree=root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=OrchestratorConfig(project_root=root),
        result=asyncio.get_running_loop().create_future(),
        snapshot_tip='b' * 40,
    )


async def settled() -> None:
    """Let the loop run the done-callbacks a settled future scheduled."""
    for _ in range(3):
        await asyncio.sleep(0)


async def test_a_landed_request_reaches_the_sink_once_with_the_events_payload(tmp_path):
    sink = RecordingSink()
    intake = build_intake(tmp_path, RecordingLifecycle(), finalized_sink=sink)
    events = EventStore(db_path=tmp_path / 'events.db', run_id='enqueue')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    req = fresh_request(tmp_path, '101')
    await enqueue_merge_request(queue, req, events)

    intake.buffer_owned_request(queue.get_nowait())
    req.result.set_result(MergeOutcome('done', merge_sha=MERGE_SHA))
    await settled()

    [payload] = sink.payloads
    assert set(payload) >= PAYLOAD_KEYS
    assert payload['task_id'] == '101'
    assert payload['request_id'] == req.request_id
    assert payload['branch'] == req.branch.bare_id
    assert payload['state'] == 'done'
    assert payload['merge_sha'] == MERGE_SHA
    assert payload['snapshot_tip'] == 'b' * 40
    [event] = events.fetch_events_by_type(EventType.merge_finalized)
    shared = set(payload) & set(event['data'])
    assert shared >= PAYLOAD_KEYS - {'task_id'}
    assert {key: payload[key] for key in shared} == {key: event['data'][key] for key in shared}


async def test_a_cancelled_request_reaches_the_sink_as_abandoned(tmp_path):
    sink = RecordingSink()
    intake = build_intake(tmp_path, RecordingLifecycle(), finalized_sink=sink)
    req = fresh_request(tmp_path, '102')

    intake.buffer_owned_request(req)
    req.result.cancel()
    await settled()

    [payload] = sink.payloads
    assert payload['state'] == 'abandoned'
    assert payload['merge_sha'] is None


async def test_a_requeued_request_rebuffered_at_queued_is_reported_once(tmp_path):
    sink = RecordingSink()
    lifecycle = RecordingLifecycle()
    intake = build_intake(tmp_path, lifecycle, finalized_sink=sink)
    req = fresh_request(tmp_path, '103')

    intake.buffer_owned_request(req)
    assert intake.pop_next_pickable() is req
    lifecycle.note_transition(req.request_id, ItemLifecycleState.MERGING, ItemLifecycleState.QUEUED)
    intake.buffer_owned_request(req)
    req.result.set_result(MergeOutcome('done', merge_sha=MERGE_SHA))
    await settled()

    assert len(sink.payloads) == 1


async def test_a_raising_sink_does_not_stop_the_journal_cleanup(tmp_path):
    journal = RecordingJournal()
    intake = build_intake(
        tmp_path, RecordingLifecycle(), finalized_sink=RaisingSink(), merge_store=journal,
    )
    req = fresh_request(tmp_path, '104')

    intake.buffer_owned_request(req)
    req.result.set_result(MergeOutcome('done', merge_sha=MERGE_SHA))
    await settled()

    assert journal.recorded == [req.request_id]
    assert journal.removed == [req.request_id]


async def test_an_intake_without_a_sink_settles_as_before(tmp_path):
    journal = RecordingJournal()
    intake = build_intake(tmp_path, RecordingLifecycle(), merge_store=journal)
    req = fresh_request(tmp_path, '105')

    intake.buffer_owned_request(req)
    req.result.set_result(MergeOutcome('done', merge_sha=MERGE_SHA))
    await settled()

    assert intake.buffered('normal') == (req,)
    assert journal.removed == [req.request_id]


async def test_the_worker_routes_a_landing_to_its_shadow_coordinator(tmp_path):
    repo = seed_repo(tmp_path / 'repo', README_SEED)
    config = lane_scene_config(repo, _GIT, merge_verify_min_free_disk_bytes=0)
    git_ops = GitOps(_GIT, repo)
    request = await branch_merge_request(git_ops, config, '201', filename='shadow.txt')
    sink = RecordingSink()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, shadow_coordinator=sink)

    outcome = await merge_through_lane(lane, queue, request)
    await settled()

    assert outcome.status == 'done', outcome
    [payload] = sink.payloads
    assert payload['task_id'] == '201'
    assert payload['request_id'] == request.request_id
    assert payload['state'] == 'done'
    assert payload['merge_sha'] == outcome.merge_sha
