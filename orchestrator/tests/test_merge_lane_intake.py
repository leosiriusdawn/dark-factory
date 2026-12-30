"""The merge lane's request intake (PRD ``plans/merge-lane-quality-prd.md`` task ι).

``dedupe_merge_request`` is the ``merge_request`` MCP tool's
door: it dispatches a request, deduplicates it onto a live merge of the same
branch, or rejects it. Every case here drives that public function with a
real ``InFlightMergeRegistry`` and the
function's own injected seams (``git_ops``, ``classifier_git_ops``,
``live_snapshot``), and observes only what a caller can see: the returned
``MergeDispatchResult``, the queue, the registry, the futures, and the
events a recording store was handed.

The C3 rows already pinned with the same observations live in
``test_merge_queue_c3_submit_identity.py``: a newer tip while the old one is
in verify rejects (``TestC3SubmitGateInVerify``), and the queued SUBSET,
rebased-twin and force-push arms (``TestC3SubmitGateQueued``).
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import sqlite3
import time
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any, TypeGuard, get_args

import pytest
import pytest_asyncio
from _git import run as _run
from _git_fixtures import seed_repo
from escalation.merge_status_answer import map_terminal_state
from shared.branch_names import QueuedBranch
from shared.merge_state import SUBMIT_TERMINAL, MergeState, MergeSubmitStatus

import orchestrator.merge_lane as facade
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import intake
from orchestrator.merge_lane.intake import (
    dedupe_merge_request,
    register_and_enqueue_merge_request,
)
from orchestrator.merge_lane.outcome_facts import ConflictBase, ConflictEvidence
from orchestrator.merge_lane.queue_store import (
    JournaledMergeQueue,
    MergeQueueStore,
    reconstruct_merge_request,
)
from orchestrator.merge_lane.suspension import MERGE_WORKER_SHUTDOWN_REASON
from orchestrator.merge_lane.types import (
    HeldElsewhere,
    InFlightMergeRegistry,
    MergeDispatchResult,
    MergeHold,
    MergeOutcome,
    MergeOutcomeStatus,
    MergeRequest,
    MergeRoute,
    OperatorMergeCancel,
    WaiterRecord,
)
from orchestrator.merge_lane.vouching_verdict import LandingAttribution
from orchestrator.merge_verify_facts import BaseRelation
from orchestrator.task_priority import TaskPriority

pytestmark = pytest.mark.medium


class RecordingEvents(EventStore):
    """An event store that keeps every emission in memory instead of on disk."""

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(db_path=tmp_path / 'intake-events.db', run_id='intake')
        self.emitted: list[tuple[EventType, str | None, dict]] = []

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> None:
        self.emitted.append((event_type, task_id, dict(data or {})))

    def data_of(self, event_type: EventType) -> list[dict]:
        return [data for kind, _, data in self.emitted if kind is event_type]


class MergeWorktrees:
    """The disk-scan seam: one planted ``_merge-*`` worktree, or none.

    ``removes`` decides whether a reap actually takes the tree off disk, so
    a test can tell the reported ``removed`` flag from the reap's intent.
    """

    def __init__(self, worktree: Path | None, *, removes: bool = True) -> None:
        self.worktree = worktree
        self.removes = removes
        self.cleaned: list[Path] = []
        self.guarded_removals: list[tuple[Path, str]] = []

    async def find_inflight_merge_worktree(self, branch: str) -> Path | None:
        return self.worktree

    async def cleanup_merge_worktree(self, merge_wt: Path) -> None:
        self.cleaned.append(merge_wt)
        if self.removes:
            merge_wt.rmdir()

    async def remove_merge_worktree_guarded(self, path: Path, *, reason: str) -> str:
        self.guarded_removals.append((path, reason))
        path.rmdir()
        return 'removed'


class RivalWinsTheScan(MergeWorktrees):
    """A disk scan during which a rival submission claims the branch's slot."""

    def __init__(self, rival_submits: Callable[[], Awaitable[bool]]) -> None:
        super().__init__(None)
        self.rival_submits = rival_submits

    async def find_inflight_merge_worktree(self, branch: str) -> Path | None:
        await self.rival_submits()
        return None


class ClosedQueue(asyncio.Queue):
    """A queue that refuses every request, as a closed queue would."""

    async def put(self, item: Any) -> None:
        raise RuntimeError('queue closed')


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=tmp_path)


@pytest.fixture
def events(tmp_path: Path) -> RecordingEvents:
    return RecordingEvents(tmp_path)


@pytest.fixture
def registry() -> InFlightMergeRegistry:
    return InFlightMergeRegistry()


def merge_request(
    config: OrchestratorConfig,
    branch: str = '900',
    *,
    request_id: str | None = None,
    snapshot_tip: str | None = None,
    route: MergeRoute | None = None,
) -> MergeRequest:
    identity: dict[str, Any] = {}
    if request_id is not None:
        identity['request_id'] = request_id
    if route is not None:
        identity['route'] = route
    return MergeRequest(
        task_id=f'task-{branch}',
        branch=QueuedBranch.parse(branch, 'task/'),
        worktree=config.project_root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        snapshot_tip=snapshot_tip,
        **identity,
    )


def no_live_entries() -> dict:
    return {'entries': []}


def deduplicated_data(branch: str, source: str, eta: int | None) -> dict:
    data: dict = {'branch': branch, 'source': source}
    if eta is not None:
        data['eta_seconds'] = eta
    return data


async def settle() -> None:
    """Let the futures' done-callbacks run."""
    for _ in range(3):
        await asyncio.sleep(0)


# ---------------------------------------------------------------------------
# (A) The façade seam
# ---------------------------------------------------------------------------


def test_the_facade_resolves_the_request_entry_to_intake() -> None:
    assert facade.dedupe_merge_request is intake.dedupe_merge_request
    assert facade.enqueue_merge_request is intake.enqueue_merge_request


# ---------------------------------------------------------------------------
# (B) Boundary row 4a: request-level coalescing through the façade
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_second_request_for_a_branch_coalesces_onto_the_first(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    first = merge_request(config)
    second = merge_request(config)

    dispatched = await facade.dedupe_merge_request(
        queue, first, events, registry,
    )
    assert dispatched == MergeDispatchResult(dispatched=True, in_flight=False, branch='900')
    assert queue.get_nowait() is first

    deduplicated = await facade.dedupe_merge_request(
        queue, second, events, registry,
    )
    assert deduplicated.in_flight is True
    assert deduplicated.dispatched is False
    assert deduplicated.source == 'registry'
    assert deduplicated.inflight_request_id == first.request_id
    assert deduplicated.inflight_task_id == first.task_id
    assert queue.empty()
    assert events.data_of(EventType.merge_deduplicated) == [
        deduplicated_data('900', 'registry', deduplicated.eta_seconds),
    ]
    assert events.data_of(EventType.merge_coalesced) == []

    first.result.set_result(MergeOutcome('done', merge_sha='abc123'))
    await settle()

    [finalized] = events.data_of(EventType.merge_finalized)
    assert (finalized['request_id'], finalized['state']) == (first.request_id, 'done')
    assert finalized['absorbed_request_ids'] == [second.request_id]
    assert not registry.is_inflight('900')


@pytest.mark.asyncio
async def test_a_second_request_for_a_branch_logs_that_it_was_deduplicated(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    first = merge_request(config, request_id='mr-first')
    second = merge_request(config, request_id='mr-second')
    await facade.dedupe_merge_request(queue, first, events, registry)
    caplog.clear()

    with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
        await facade.dedupe_merge_request(queue, second, events, registry)

    [line] = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith('dedupe_merge_request:')
    ]
    assert 'mr-second' in line
    assert 'mr-first' in line


# ---------------------------------------------------------------------------
# (C) The decomposed gate, branch by branch
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_slot_whose_request_left_the_worker_is_reaped_and_dispatched_fresh(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    dead = merge_request(config, request_id='mr-dead')
    registry.acquire('900', dead.task_id, dead.result, request_id=dead.request_id)
    queue: asyncio.Queue = asyncio.Queue()
    fresh = merge_request(config, request_id='mr-fresh')

    result = await dedupe_merge_request(
        queue, fresh, events, registry, live_snapshot=no_live_entries,
    )

    assert result == MergeDispatchResult(dispatched=True, in_flight=False, branch='900')
    assert dead.result.cancelled()
    entry = registry.entry('900')
    assert entry is not None and entry.request_id == 'mr-fresh'
    assert queue.get_nowait() is fresh
    assert events.data_of(EventType.merge_deduplicated) == []


@pytest.mark.asyncio
async def test_a_live_merge_worktree_on_disk_dedupes_without_enqueueing(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    worktree = tmp_path / '_merge-live'
    worktree.mkdir()
    disk = MergeWorktrees(worktree)
    queue: asyncio.Queue = asyncio.Queue()

    with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
        result = await dedupe_merge_request(
            queue, merge_request(config, request_id='mr-resubmitted'), events, registry, disk,
        )

    assert result == MergeDispatchResult(
        dispatched=False, in_flight=True, branch='900', source='worktree',
    )
    assert queue.empty()
    assert not registry.is_inflight('900')
    assert disk.cleaned == []
    assert events.data_of(EventType.merge_deduplicated) == [deduplicated_data('900', 'worktree', None)]
    [line] = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith('dedupe_merge_request:')
    ]
    assert 'mr-resubmitted' in line
    assert 'source=worktree' in line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('owned', 'liveness_secs', 'removes', 'reason'),
    [
        (True, 10800, True, 'finalized_owner'),
        (False, -1, True, 'stale_inflight'),
        (True, 10800, False, 'finalized_owner'),
    ],
    ids=['owner-finalized', 'cold-mtime', 'reap-skipped'],
)
async def test_a_corpse_merge_worktree_is_reaped_then_dispatched(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    tmp_path: Path,
    owned: bool,
    liveness_secs: int,
    removes: bool,
    reason: str,
) -> None:
    worktree = tmp_path / '_merge-corpse'
    worktree.mkdir()
    disk = MergeWorktrees(worktree, removes=removes)
    ledger = [str(worktree)] if owned else []
    queue: asyncio.Queue = asyncio.Queue()
    req = merge_request(config)

    result = await dedupe_merge_request(
        queue, req, events, registry, disk,
        liveness_secs=liveness_secs,
        live_snapshot=lambda: {'entries': [], 'owned_merge_worktrees': ledger},
    )

    assert disk.cleaned == [worktree]
    assert events.data_of(EventType.worktree_reaped) == [{
        'branch': '900', 'path': str(worktree), 'reason': reason, 'removed': removes,
    }]
    assert result == MergeDispatchResult(dispatched=True, in_flight=False, branch='900')
    assert queue.get_nowait() is req


@pytest.mark.asyncio
async def test_a_rival_that_claims_the_slot_during_the_disk_scan_absorbs_the_request(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
) -> None:
    rival = merge_request(config, request_id='mr-rival')
    late = merge_request(config, request_id='mr-late')
    queue: asyncio.Queue = asyncio.Queue()
    disk = RivalWinsTheScan(
        lambda: register_and_enqueue_merge_request(
            queue, rival, events, registry,
        ),
    )

    result = await dedupe_merge_request(
        queue, late, events, registry, disk,
    )

    assert result.in_flight is True
    assert result.source == 'registry'
    assert result.inflight_request_id == 'mr-rival'
    assert queue.get_nowait() is rival
    assert queue.empty()
    assert events.data_of(EventType.merge_deduplicated) == [
        deduplicated_data('900', 'registry', result.eta_seconds),
    ]
    rival.result.set_result(MergeOutcome('done'))
    await settle()
    [finalized] = events.data_of(EventType.merge_finalized)
    assert finalized['request_id'] == 'mr-rival'
    assert 'mr-late' in finalized['absorbed_request_ids']


@pytest.mark.asyncio
async def test_a_dispatch_whose_enqueue_fails_frees_the_branch(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    with pytest.raises(RuntimeError, match='queue closed'):
        await dedupe_merge_request(
            ClosedQueue(), merge_request(config), events, registry,
        )
    assert not registry.is_inflight('900')


@pytest.mark.asyncio
async def test_a_workflow_enqueue_that_fails_frees_the_branch(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    with pytest.raises(RuntimeError, match='queue closed'):
        await register_and_enqueue_merge_request(
            ClosedQueue(), merge_request(config), events, registry,
        )
    assert not registry.is_inflight('900')


# ---------------------------------------------------------------------------
# (C, continued) The C3 submit gate, classified against a real repository
# ---------------------------------------------------------------------------


async def _commit(repo: Path, name: str) -> str:
    (repo / f'{name}.txt').write_text(f'{name}\n')
    await _run(['git', 'add', '-A'], cwd=repo)
    await _run(['git', 'commit', '-m', name], cwd=repo)
    _, out, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    return out.strip()


@pytest_asyncio.fixture
async def history(tmp_path: Path) -> tuple[GitOps, str, str]:
    """A real repository with two commits, the second descending from the first."""
    repo = seed_repo(tmp_path / 'repo')
    older = await _commit(repo, 'older')
    newer = await _commit(repo, 'newer')
    git_config = GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )
    return GitOps(git_config, repo), older, newer


@pytest.mark.asyncio
async def test_a_newer_tip_replaces_a_queued_merge_and_reaps_its_scratch(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    history: tuple[GitOps, str, str],
    tmp_path: Path,
) -> None:
    classifier, older, newer = history
    queued = merge_request(config, request_id='mr-queued', snapshot_tip=older)
    registry.acquire(
        '900', queued.task_id, queued.result,
        request_id=queued.request_id, snapshot_tip=older,
    )
    scratch = tmp_path / '_merge-scratch'
    scratch.mkdir()
    disk = MergeWorktrees(scratch)
    queue: asyncio.Queue = asyncio.Queue()
    newer_req = merge_request(config, request_id='mr-newer', snapshot_tip=newer)

    result = await dedupe_merge_request(
        queue, newer_req, events, registry, disk, classifier_git_ops=classifier,
    )

    assert result == MergeDispatchResult(dispatched=True, in_flight=False, branch='900')
    assert queued.result.cancelled()
    entry = registry.entry('900')
    assert entry is not None and entry.request_id == 'mr-newer'
    assert disk.guarded_removals == [(scratch, 'c3_replace_drop_queued')]
    assert events.data_of(EventType.worktree_reaped) == [{
        'branch': '900', 'path': str(scratch),
        'reason': 'c3_replace_drop_queued', 'outcome': 'removed',
    }]
    assert queue.get_nowait() is newer_req


@pytest.mark.asyncio
async def test_a_replacement_whose_enqueue_fails_frees_the_branch(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    history: tuple[GitOps, str, str],
) -> None:
    classifier, older, newer = history
    queued = merge_request(config, snapshot_tip=older)
    registry.acquire(
        '900', queued.task_id, queued.result,
        request_id=queued.request_id, snapshot_tip=older,
    )

    with pytest.raises(RuntimeError, match='queue closed'):
        await dedupe_merge_request(
            ClosedQueue(), merge_request(config, snapshot_tip=newer), events, registry,
            classifier_git_ops=classifier,
        )
    assert not registry.is_inflight('900')


@pytest.mark.asyncio
async def test_the_registry_verifying_flag_alone_rejects_a_newer_tip(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    history: tuple[GitOps, str, str],
) -> None:
    classifier, older, newer = history
    verifying = merge_request(config, request_id='mr-verifying', snapshot_tip=older)
    registry.acquire(
        '900', verifying.task_id, verifying.result,
        request_id=verifying.request_id, snapshot_tip=older,
    )
    registry.set_verifying('900')
    queue: asyncio.Queue = asyncio.Queue()

    result = await dedupe_merge_request(
        queue, merge_request(config, snapshot_tip=newer), events, registry,
        classifier_git_ops=classifier,
    )

    assert result == MergeDispatchResult(
        dispatched=False,
        in_flight=False,
        branch='900',
        rejected=True,
        reject_code='duplicate_in_verify',
        inflight_task_id=verifying.task_id,
        inflight_request_id='mr-verifying',
        existing_sha=older,
        verify_age_secs=None,
    )
    assert not verifying.result.done()
    assert queue.empty()


# ---------------------------------------------------------------------------
# (D) Queue-to-land: each merge_finalized row times its own request
# ---------------------------------------------------------------------------

# queue_to_land_secs is rounded to the millisecond, so it may sit up to half
# a millisecond above the span the test measured around it.
_MS_ROUNDING = 0.0005


def queue_to_land_of(events: RecordingEvents, request_id: str) -> float:
    [row] = [
        data for data in events.data_of(EventType.merge_finalized)
        if data['request_id'] == request_id
    ]
    value = row['queue_to_land_secs']
    assert isinstance(value, float)
    return value


@pytest.mark.asyncio
async def test_a_landed_request_reports_its_queue_to_land_time(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, request_id='mr-landed')
    before = time.monotonic()

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    await asyncio.sleep(0.02)
    req.result.set_result(MergeOutcome(status='done', merge_sha='abc123'))
    await settle()
    span = time.monotonic() - before

    assert 0 <= queue_to_land_of(events, 'mr-landed') <= span + _MS_ROUNDING


@pytest.mark.asyncio
async def test_an_abandoned_request_still_reports_its_queue_time(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, request_id='mr-abandoned')

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.cancel()
    await settle()

    assert [data['state'] for data in events.data_of(EventType.merge_finalized)] == ['abandoned']
    assert queue_to_land_of(events, 'mr-abandoned') >= 0


@pytest.mark.asyncio
async def test_a_re_enqueued_task_times_each_request_from_its_own_enqueue(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    first = merge_request(config, request_id='mr-first')
    await intake.enqueue_merge_request(queue, first, events)
    await asyncio.sleep(0.05)
    first.result.set_result(MergeOutcome(status='blocked', reason='verify failed'))
    await settle()

    second = merge_request(config, request_id='mr-second')
    await intake.enqueue_merge_request(queue, second, events)
    second.result.set_result(MergeOutcome(status='done', merge_sha='def456'))
    await settle()

    assert first.task_id == second.task_id
    assert queue_to_land_of(events, 'mr-second') < queue_to_land_of(events, 'mr-first')


# ---------------------------------------------------------------------------
# The route a request entered by tags its merge_queued event (task 10214)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_request_s_route_tags_its_merge_queued_source(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    await intake.enqueue_merge_request(
        asyncio.Queue(), merge_request(config, route=MergeRoute.MCP), events,
    )

    [queued] = events.data_of(EventType.merge_queued)
    assert queued['source'] == 'mcp'


@pytest.mark.asyncio
async def test_a_request_with_no_route_emits_no_source(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    await intake.enqueue_merge_request(asyncio.Queue(), merge_request(config), events)

    [queued] = events.data_of(EventType.merge_queued)
    assert 'source' not in queued


# ---------------------------------------------------------------------------
# The route a request entered by tags its merge_finalized source (task 7925)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_chain_landed_request_s_route_tags_its_merge_finalized_source(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, route=MergeRoute.MCP)

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.set_result(
        MergeOutcome('done', merge_sha='abc123').attributed(LandingAttribution(landed_via_chain=1)),
    )
    await settle()

    [finalized] = events.data_of(EventType.merge_finalized)
    assert (finalized['source'], finalized['landed_via_chain']) == ('mcp', 1)


@pytest.mark.asyncio
async def test_a_workflow_request_s_merge_finalized_source_is_null(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config)

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.set_result(MergeOutcome('done', merge_sha='abc123'))
    await settle()

    [finalized] = events.data_of(EventType.merge_finalized)
    assert 'source' in finalized
    assert finalized['source'] is None


@pytest.mark.asyncio
async def test_an_abandoned_request_s_merge_finalized_row_names_its_route(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, route=MergeRoute.STRANDED_REAPER)

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.cancel()
    await settle()

    [finalized] = events.data_of(EventType.merge_finalized)
    assert (finalized['state'], finalized['source']) == ('abandoned', 'stranded-reaper')


# ---------------------------------------------------------------------------
# (E) A worker stop suspends a request; it does not finalize it (task 6310)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_shut_down_request_is_suspended_not_finalized(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, request_id='mr-suspended')

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.set_result(MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON))
    await settle()

    assert events.data_of(EventType.merge_finalized) == []
    assert [e for e in events.emitted if e[0] is EventType.merge_suspended] == [
        (EventType.merge_suspended, req.task_id, {
            'request_id': req.request_id,
            'branch': req.branch.bare_id,
            'reason': MERGE_WORKER_SHUTDOWN_REASON,
            'absorbed_request_ids': [],
        }),
    ]


@pytest.mark.asyncio
async def test_a_suspended_request_names_the_ids_it_absorbed(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    req = merge_request(config, request_id='mr-suspended')
    await register_and_enqueue_merge_request(asyncio.Queue(), req, events, registry)
    assert registry.attach('900', WaiterRecord(
        request_id='mr-waiter',
        future=asyncio.get_running_loop().create_future(),
        source='workflow',
    ))

    req.result.set_result(MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON))
    await settle()

    [suspended] = events.data_of(EventType.merge_suspended)
    assert suspended['absorbed_request_ids'] == ['mr-waiter']


@pytest.mark.asyncio
async def test_an_unreadable_outcome_does_not_escape_the_callback(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    loop = asyncio.get_running_loop()
    escaped: list[dict] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: escaped.append(context))
    try:
        req = merge_request(config, request_id='mr-malformed')
        await intake.enqueue_merge_request(asyncio.Queue(), req, events)
        # An outcome whose fields were never set: reading .status raises.
        req.result.set_result(object.__new__(MergeOutcome))
        await settle()
    finally:
        loop.set_exception_handler(previous)

    assert escaped == []


@pytest.mark.asyncio
async def test_a_blocked_outcome_for_another_reason_still_finalizes(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    req = merge_request(config, request_id='mr-conflict')

    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.set_result(MergeOutcome('blocked', reason='merge conflict'))
    await settle()

    assert [data['state'] for data in events.data_of(EventType.merge_finalized)] == ['blocked']
    assert [e for e in events.emitted if e[0] is EventType.merge_suspended] == []


# ---------------------------------------------------------------------------
# (F) The intake hold seam: taken once per enqueue, before the journal record
# (task 10214)
# ---------------------------------------------------------------------------

RECEIPT = MergeHold(
    held=('a.py',),
    held_by_others=(HeldElsewhere(key='b.py', holder='7', kind='held'),),
)
RECEIPT_PAYLOAD = {
    'held_for_merge': ['a.py'],
    'held_by_others': [{'key': 'b.py', 'holders': [{'task_id': '7', 'kind': 'held'}]}],
}


class RecordingHold:
    """An ``IntakeHold`` that records every take and abandon.

    *receipt* is what each take answers; *raises*, when set, is raised instead.
    """

    def __init__(
        self, receipt: MergeHold | None = RECEIPT, *, raises: Exception | None = None,
    ) -> None:
        self.receipt = receipt
        self.raises = raises
        self.taken: list[MergeRequest] = []
        self.abandoned: list[MergeRequest] = []

    def take(self, req: MergeRequest) -> MergeHold | None:
        self.taken.append(req)
        if self.raises is not None:
            raise self.raises
        return self.receipt

    def abandon(self, req: MergeRequest) -> None:
        self.abandoned.append(req)


class RefusingPutQueue(asyncio.Queue):
    """A queue whose put refuses every request at the put itself."""

    def put_nowait(self, item: Any) -> None:
        raise RuntimeError('queue closed')


@pytest.mark.asyncio
async def test_a_dispatch_takes_its_hold_once_before_the_journal_records_it(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    tmp_path: Path,
) -> None:
    journal = tmp_path / 'j.json'
    queue = JournaledMergeQueue(MergeQueueStore(journal))
    hold = RecordingHold()
    req = merge_request(config, route=MergeRoute.MCP)

    result = await dedupe_merge_request(queue, req, events, registry, hold=hold)

    assert hold.taken == [req]
    [persisted] = MergeQueueStore(journal).load()
    assert persisted.held_lock_keys == ['a.py']
    rebuilt = reconstruct_merge_request(
        persisted, config, branch=QueuedBranch.parse(persisted.branch, 'task/'),
    )
    assert rebuilt.held_lock_keys == ('a.py',)
    [queued] = events.data_of(EventType.merge_queued)
    assert queued['held_for_merge'] == RECEIPT_PAYLOAD['held_for_merge']
    assert queued['held_by_others'] == RECEIPT_PAYLOAD['held_by_others']
    assert result.dispatched is True
    assert result.merge_hold == RECEIPT
    assert req.held_lock_keys == ('a.py',)


@pytest.mark.asyncio
async def test_a_request_coalesced_onto_a_live_slot_takes_no_hold(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    first = merge_request(config, request_id='mr-first')
    registry.acquire('900', first.task_id, first.result, request_id=first.request_id)
    hold = RecordingHold()

    result = await dedupe_merge_request(
        asyncio.Queue(), merge_request(config), events, registry, hold=hold,
    )

    assert result.in_flight is True
    assert result.merge_hold is None
    assert hold.taken == []


@pytest.mark.asyncio
async def test_a_request_rejected_while_its_branch_verifies_takes_no_hold(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    history: tuple[GitOps, str, str],
) -> None:
    classifier, older, newer = history
    verifying = merge_request(config, request_id='mr-verifying', snapshot_tip=older)
    registry.acquire(
        '900', verifying.task_id, verifying.result,
        request_id=verifying.request_id, snapshot_tip=older,
    )
    registry.set_verifying('900')
    hold = RecordingHold()

    result = await dedupe_merge_request(
        asyncio.Queue(), merge_request(config, snapshot_tip=newer), events, registry,
        classifier_git_ops=classifier, hold=hold,
    )

    assert result.reject_code == 'duplicate_in_verify'
    assert hold.taken == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'hold',
    [RecordingHold(raises=RuntimeError('lock table unreadable')), RecordingHold(None)],
    ids=['take-raises', 'take-answers-none'],
)
async def test_a_hold_that_takes_nothing_still_enqueues_without_the_hold_keys(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    hold: RecordingHold,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    req = merge_request(config)

    result = await dedupe_merge_request(queue, req, events, registry, hold=hold)

    assert result.dispatched is True
    assert result.merge_hold is None
    assert queue.get_nowait() is req
    assert req.held_lock_keys == ()
    [queued] = events.data_of(EventType.merge_queued)
    assert 'held_for_merge' not in queued
    assert 'held_by_others' not in queued


@pytest.mark.asyncio
async def test_a_put_that_raises_abandons_the_hold_and_emits_nothing(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    hold = RecordingHold()
    req = merge_request(config)

    with pytest.raises(RuntimeError, match='queue closed'):
        await intake.enqueue_merge_request(RefusingPutQueue(), req, events, hold=hold)

    assert hold.taken == [req]
    assert hold.abandoned == [req]
    assert events.data_of(EventType.merge_queued) == []


@pytest.mark.asyncio
async def test_a_direct_enqueue_takes_its_hold_once_and_returns_the_receipt(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    hold = RecordingHold()
    req = merge_request(config, route=MergeRoute.STRANDED_REAPER)

    receipt = await intake.enqueue_merge_request(asyncio.Queue(), req, events, hold=hold)

    assert receipt == RECEIPT
    assert hold.taken == [req]
    assert hold.abandoned == []


# ---------------------------------------------------------------------------
# (G) merge_queued records the merge pipeline's depth from the worker's
# accessor, read once after the put (task 5622)
# ---------------------------------------------------------------------------


@pytest.fixture
def stored(tmp_path: Path) -> EventStore:
    """A real event store: its rows are the serialized payloads."""
    return EventStore(db_path=tmp_path / 'depth-events.db', run_id='depth')


def queued_rows(store: EventStore) -> list[dict]:
    conn = sqlite3.connect(str(store.db_path))
    try:
        found = conn.execute(
            'SELECT data FROM events WHERE event_type = ? ORDER BY id',
            (EventType.merge_queued.value,),
        ).fetchall()
    finally:
        conn.close()
    return [json.loads(data) for (data,) in found]


def _raising_depth() -> int:
    raise RuntimeError('census broke')


@pytest.mark.asyncio
async def test_the_pipeline_depth_is_read_once_after_each_put(
    config: OrchestratorConfig, stored: EventStore,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    reads: list[int] = []

    def depth() -> int:
        reads.append(queue.qsize())
        return 40 + queue.qsize()

    for branch in ('901', '902', '903'):
        await intake.enqueue_merge_request(
            queue, merge_request(config, branch), stored, pipeline_depth=depth,
        )

    assert reads == [1, 2, 3], 'one read per enqueue, each after its put'
    assert [row['queue_depth'] for row in queued_rows(stored)] == [41, 42, 43]


@pytest.mark.asyncio
async def test_without_a_provider_the_row_omits_the_depth(
    config: OrchestratorConfig, stored: EventStore,
) -> None:
    await intake.enqueue_merge_request(asyncio.Queue(), merge_request(config), stored)

    [queued] = queued_rows(stored)
    assert 'queue_depth' not in queued


@pytest.mark.asyncio
async def test_a_raising_provider_does_not_fail_the_enqueue(
    config: OrchestratorConfig, stored: EventStore, caplog: pytest.LogCaptureFixture,
) -> None:
    queue: asyncio.Queue = asyncio.Queue()
    req = merge_request(config, request_id='mr-raising')

    with caplog.at_level(logging.WARNING):
        await intake.enqueue_merge_request(queue, req, stored, pipeline_depth=_raising_depth)

    assert queue.qsize() == 1
    [queued] = queued_rows(stored)
    assert 'queue_depth' not in queued
    assert any(
        r.levelno == logging.WARNING and 'mr-raising' in r.getMessage() for r in caplog.records
    )


@pytest.mark.parametrize('value', [object(), True, -1], ids=['non-int', 'bool', 'negative'])
def test_a_depth_that_is_not_a_count_is_unknown(
    caplog: pytest.LogCaptureFixture, value: object,
) -> None:
    with caplog.at_level(logging.WARNING):
        depth = intake.read_pipeline_depth(lambda: value, request_id='mr-odd')

    assert depth is None
    assert any(
        r.levelno == logging.WARNING and 'mr-odd' in r.getMessage() and repr(value) in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
async def test_the_workflow_door_forwards_the_provider(
    config: OrchestratorConfig, stored: EventStore, registry: InFlightMergeRegistry,
) -> None:
    await register_and_enqueue_merge_request(
        asyncio.Queue(), merge_request(config), stored, registry, pipeline_depth=lambda: 11,
    )

    [queued] = queued_rows(stored)
    assert queued['queue_depth'] == 11


@pytest.mark.asyncio
async def test_the_mcp_door_forwards_the_provider_on_dispatch(
    config: OrchestratorConfig, stored: EventStore, registry: InFlightMergeRegistry,
) -> None:
    result = await dedupe_merge_request(
        asyncio.Queue(), merge_request(config), stored, registry, pipeline_depth=lambda: 12,
    )

    assert result.dispatched is True
    [queued] = queued_rows(stored)
    assert queued['queue_depth'] == 12


@pytest.mark.asyncio
async def test_the_mcp_door_records_the_tasks_tier_on_dispatch(
    config: OrchestratorConfig, stored: EventStore, registry: InFlightMergeRegistry,
) -> None:
    result = await dedupe_merge_request(
        asyncio.Queue(), merge_request(config), stored, registry,
        task_priority=lambda task_id: TaskPriority(tier='high', pinned=True, base_tier='low'),
    )

    assert result.dispatched is True
    [queued] = queued_rows(stored)
    assert queued['tier'] == 'high'
    assert queued['base_tier'] == 'low'
    assert queued['pinned'] is True


# ---------------------------------------------------------------------------
# (H) A request enqueued beside a live holder is recorded as a twin
# (task 10116)
# ---------------------------------------------------------------------------

OLD_TIP = 'a' * 40
NEW_TIP = 'b' * 40


@pytest.mark.asyncio
async def test_a_workflow_enqueue_beside_a_live_holder_is_recorded_as_one_twin(
    config: OrchestratorConfig,
    stored: EventStore,
    registry: InFlightMergeRegistry,
    caplog: pytest.LogCaptureFixture,
) -> None:
    holder = merge_request(config, request_id='mr-holder')
    registry.acquire(
        '900', holder.task_id, holder.result,
        request_id='mr-holder', source='recovery', snapshot_tip=OLD_TIP,
    )
    twin = merge_request(config, request_id='mr-twin', snapshot_tip=NEW_TIP)
    queue: asyncio.Queue = asyncio.Queue()

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        acquired = await register_and_enqueue_merge_request(queue, twin, stored, registry)

    assert acquired is False
    assert queue.get_nowait() is twin
    entry = registry.entry('900')
    assert entry is not None and entry.request_id == 'mr-holder', 'the decision is unchanged'
    [row] = stored.fetch_events_after([EventType.merge_twin_enqueued], 0, 10)
    assert row['task_id'] == twin.task_id
    assert row['phase'] == 'merge'
    assert row['data'] == {
        'branch': '900',
        'request_id': 'mr-twin',
        'snapshot_tip': NEW_TIP,
        'holder_request_id': 'mr-holder',
        'holder_task_id': holder.task_id,
        'holder_source': 'recovery',
        'holder_snapshot_tip': OLD_TIP,
    }
    warnings = [
        r for r in caplog.records
        if r.levelno == logging.WARNING
        and 'mr-twin' in r.getMessage() and 'mr-holder' in r.getMessage()
    ]
    assert len(warnings) == 1
    holder.result.cancel()


class HolderLandsDuringPut(asyncio.Queue):
    """A queue whose put lets the slot's holder land, and release, before accepting."""

    def __init__(self, holder: MergeRequest) -> None:
        super().__init__()
        self.holder = holder

    async def put(self, item: Any) -> None:
        self.holder.result.set_result(MergeOutcome('done', merge_sha='abc123'))
        await asyncio.sleep(0)
        await super().put(item)


@pytest.mark.asyncio
async def test_a_holder_that_releases_during_the_enqueue_is_still_named_as_the_twin(
    config: OrchestratorConfig, stored: EventStore, registry: InFlightMergeRegistry,
) -> None:
    holder = merge_request(config, request_id='mr-holder')
    registry.acquire('900', holder.task_id, holder.result, request_id='mr-holder')
    twin = merge_request(config, request_id='mr-twin')

    await register_and_enqueue_merge_request(HolderLandsDuringPut(holder), twin, stored, registry)

    assert registry.entry('900') is None, 'the holder released while the enqueue awaited'
    [row] = stored.fetch_events_after([EventType.merge_twin_enqueued], 0, 10)
    assert row['data']['request_id'] == 'mr-twin'
    assert row['data']['holder_request_id'] == 'mr-holder'


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['free-slot', 'no-registry', 'same-request'])
async def test_no_twin_is_recorded_unless_another_request_holds_the_slot(
    config: OrchestratorConfig,
    events: RecordingEvents,
    registry: InFlightMergeRegistry,
    case: str,
) -> None:
    req = merge_request(config, request_id='mr-self')
    other = asyncio.get_running_loop().create_future()
    if case == 'same-request':
        registry.acquire('900', req.task_id, other, request_id='mr-self')
    queue: asyncio.Queue = asyncio.Queue()

    await register_and_enqueue_merge_request(
        queue, req, events, None if case == 'no-registry' else registry,
    )

    assert queue.qsize() == 1
    assert events.data_of(EventType.merge_twin_enqueued) == []
    other.cancel()


@pytest.mark.asyncio
async def test_a_twin_whose_enqueue_fails_is_not_recorded(
    config: OrchestratorConfig, events: RecordingEvents, registry: InFlightMergeRegistry,
) -> None:
    holder = merge_request(config, request_id='mr-holder')
    registry.acquire('900', holder.task_id, holder.result, request_id='mr-holder')
    twin = merge_request(config, request_id='mr-twin')

    with pytest.raises(RuntimeError, match='queue closed'):
        await register_and_enqueue_merge_request(ClosedQueue(), twin, events, registry)

    assert events.data_of(EventType.merge_twin_enqueued) == []
    entry = registry.entry('900')
    assert entry is not None and entry.request_id == 'mr-holder'
    holder.result.cancel()


# ---------------------------------------------------------------------------
# (I) A conflicted request's merge_finalized row names its paths (task 5733)
# ---------------------------------------------------------------------------

_CONFLICT_KEYS = {
    'conflicted_paths', 'conflicted_paths_total', 'counterpart_task_ids',
    'conflict_base_sha', 'conflict_base_relation', 'conflict_base_depth',
}


async def finalized_row(
    config: OrchestratorConfig,
    events: RecordingEvents,
    outcome: MergeOutcome,
    request_id: str,
) -> dict:
    req = merge_request(config, request_id=request_id)
    await intake.enqueue_merge_request(asyncio.Queue(), req, events)
    req.result.set_result(outcome)
    await settle()
    [row] = [
        data for data in events.data_of(EventType.merge_finalized)
        if data['request_id'] == request_id
    ]
    return row


@pytest.mark.asyncio
async def test_a_conflict_row_names_its_conflicted_paths(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    evidence = ConflictEvidence(conflicted_paths=('a.py', 'b.py'))

    row = await finalized_row(
        config, events,
        MergeOutcome('conflict', conflict_evidence=evidence), 'mr-conflict',
    )

    assert row['conflicted_paths'] == ['a.py', 'b.py']
    assert row['conflicted_paths_total'] == 2
    assert 'counterpart_task_ids' not in row


@pytest.mark.asyncio
async def test_a_needs_rebase_bounce_names_its_paths_and_counterparts(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    evidence = ConflictEvidence(('c.py',), counterpart_task_ids=('41',))

    row = await finalized_row(
        config, events,
        MergeOutcome('blocked', reason='needs rebase', conflict_evidence=evidence),
        'mr-bounce',
    )

    assert row['conflicted_paths'] == ['c.py']
    assert row['counterpart_task_ids'] == ['41']


@pytest.mark.asyncio
async def test_a_row_without_evidence_carries_no_conflict_keys(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    row = await finalized_row(
        config, events,
        MergeOutcome('done', merge_sha='abc123'), 'mr-landed-clean',
    )

    assert _CONFLICT_KEYS.isdisjoint(row), row


@pytest.mark.asyncio
async def test_a_conflict_row_records_its_base(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    outcome = MergeOutcome.conflicted(
        details='d',
        evidence=ConflictEvidence(conflicted_paths=('a.py', 'b.py')),
        base=ConflictBase('c' * 40, BaseRelation.STACKED, 2),
    )

    row = await finalized_row(config, events, outcome, 'mr-conflict-base')

    assert row['conflict_base_sha'] == 'c' * 40
    assert row['conflict_base_relation'] == 'stacked'
    assert row['conflict_base_depth'] == 2
    assert row['conflicted_paths'] == ['a.py', 'b.py']
    assert row['reason'] == outcome.reason


@pytest.mark.asyncio
async def test_a_conflict_base_of_unknown_relation_records_it_null(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    outcome = MergeOutcome.conflicted(
        details='d', evidence=None, base=ConflictBase('d' * 40, None, 0),
    )

    row = await finalized_row(config, events, outcome, 'mr-conflict-unrelated')

    assert 'conflict_base_relation' in row, row
    assert row['conflict_base_relation'] is None


# ---------------------------------------------------------------------------
# (J) Every non-landed terminal record states its reason (task 10719)
# ---------------------------------------------------------------------------


class RecordingFinalizedSink:
    """A finalized sink that keeps every payload it is handed."""

    def __init__(self) -> None:
        self.payloads: list[Mapping[str, Any]] = []

    def notify_merge_finalized(self, payload: Mapping[str, Any]) -> None:
        self.payloads.append(payload)


Resolution = Callable[[MergeRequest, InFlightMergeRegistry], object]
"""A way to settle a request the registry holds: resolve, cancel, raise or detach it."""


def resolved_with(outcome: MergeOutcome) -> Resolution:
    return lambda req, _registry: req.result.set_result(outcome)


def cancelled_with(message: object = None) -> Resolution:
    return lambda req, _registry: req.result.cancel(message)


def raised(error: BaseException) -> Resolution:
    return lambda req, _registry: req.result.set_exception(error)


def last_waiter_detached(req: MergeRequest, registry: InFlightMergeRegistry) -> object:
    return registry.detach(req.branch.bare_id, req.request_id)


@dataclasses.dataclass(frozen=True)
class Finalized:
    """One settled request, its merge_finalized row and its finalized-sink payload."""

    request: MergeRequest
    row: dict
    payload: Mapping[str, Any]


async def finalized_and_sunk(
    config: OrchestratorConfig, events: RecordingEvents, resolve_with: Resolution,
) -> Finalized:
    """A workflow request registered and enqueued, then settled by *resolve_with*."""
    registry = InFlightMergeRegistry()
    req = merge_request(config, request_id='mr-settled')
    await register_and_enqueue_merge_request(asyncio.Queue(), req, events, registry)
    resolve_with(req, registry)
    await settle()
    sink = RecordingFinalizedSink()
    intake.notify_merge_finalized(sink, req, req.result)
    [row] = events.data_of(EventType.merge_finalized)
    [payload] = sink.payloads
    return Finalized(req, row, payload)


@pytest.mark.asyncio
async def test_an_operator_cancel_records_it_as_the_cause(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    finalized = await finalized_and_sunk(
        config, events, cancelled_with(OperatorMergeCancel('mr-operator')),
    )

    assert finalized.row['state'] == 'abandoned'
    assert 'merge_cancel' in finalized.row['reason']
    assert 'mr-operator' in finalized.row['reason']


@pytest.mark.asyncio
async def test_a_request_whose_last_waiter_detached_records_the_detach(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    finalized = await finalized_and_sunk(config, events, last_waiter_detached)

    assert finalized.request.result.cancelled()
    assert finalized.row['state'] == 'abandoned'
    assert finalized.request.request_id in finalized.row['reason']
    assert 'detach' in finalized.row['reason']


@pytest.mark.asyncio
async def test_a_bare_cancel_records_that_no_cause_was_stated(
    config: OrchestratorConfig, tmp_path: Path,
) -> None:
    async def reason_of(name: str, resolve_with: Resolution) -> str:
        finalized = await finalized_and_sunk(config, RecordingEvents(tmp_path / name), resolve_with)
        assert finalized.row['state'] == 'abandoned'
        return finalized.row['reason']

    bare = await reason_of('bare', cancelled_with())
    operator = await reason_of('operator', cancelled_with(OperatorMergeCancel('mr-operator')))
    detached = await reason_of('detached', last_waiter_detached)

    assert bare
    assert bare not in (operator, detached)


@pytest.mark.asyncio
async def test_a_raised_request_records_the_exception_text(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    finalized = await finalized_and_sunk(config, events, raised(RuntimeError('worker exploded')))

    assert finalized.row['state'] == 'error'
    assert 'RuntimeError' in finalized.row['reason']
    assert 'worker exploded' in finalized.row['reason']


@pytest.mark.asyncio
async def test_an_exception_with_no_text_records_its_type(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    finalized = await finalized_and_sunk(config, events, raised(RuntimeError()))

    assert finalized.row['reason'] == 'RuntimeError'


def is_outcome_status(value: str) -> TypeGuard[MergeOutcomeStatus]:
    return value in get_args(MergeOutcomeStatus)


def bare_outcome(status: MergeSubmitStatus) -> MergeOutcome:
    """An outcome of *status* that states nothing else: no reason, no superseding id."""
    value = status.value
    assert is_outcome_status(value), f'{value!r} is terminal but no MergeOutcome status'
    return MergeOutcome(value)


def terminal_statuses(*, landed: bool) -> list[MergeSubmitStatus]:
    """The terminal submit statuses merge_status shows as done (*landed*) or as not done."""
    return sorted(
        status for status in SUBMIT_TERMINAL
        if (map_terminal_state(status) is MergeState.done) is landed
    )


NON_LANDED_RESOLUTIONS: dict[str, Resolution] = {
    **{status.value: resolved_with(bare_outcome(status)) for status in terminal_statuses(landed=False)},
    'cancelled': cancelled_with(),
    'detached': last_waiter_detached,
    'raised': raised(RuntimeError('x')),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('resolution', sorted(NON_LANDED_RESOLUTIONS))
async def test_no_non_landed_terminal_record_has_a_null_reason(
    config: OrchestratorConfig, events: RecordingEvents, resolution: str,
) -> None:
    finalized = await finalized_and_sunk(config, events, NON_LANDED_RESOLUTIONS[resolution])

    assert isinstance(finalized.row['reason'], str) and finalized.row['reason'], finalized.row
    assert finalized.payload['reason'] == finalized.row['reason']


@pytest.mark.asyncio
async def test_a_record_that_states_no_reason_is_logged_as_an_invariant_gap(
    config: OrchestratorConfig, events: RecordingEvents, caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        finalized = await finalized_and_sunk(config, events, resolved_with(MergeOutcome('blocked')))

    gaps = [r.getMessage() for r in caplog.records if 'terminal record invariant' in r.getMessage()]
    assert gaps, caplog.text
    assert all(finalized.request.request_id in gap for gap in gaps), gaps


@pytest.mark.asyncio
async def test_a_superseded_record_names_what_superseded_it(
    config: OrchestratorConfig, events: RecordingEvents,
) -> None:
    finalized = await finalized_and_sunk(
        config, events, resolved_with(MergeOutcome('superseded', superseded_by='mr-next')),
    )

    assert 'mr-next' in finalized.row['reason']


@pytest.mark.asyncio
@pytest.mark.parametrize('status', terminal_statuses(landed=True))
async def test_a_landed_record_without_a_stated_reason_keeps_it_null(
    config: OrchestratorConfig, events: RecordingEvents, status: MergeSubmitStatus,
) -> None:
    finalized = await finalized_and_sunk(config, events, resolved_with(bare_outcome(status)))

    assert finalized.row['reason'] is None
