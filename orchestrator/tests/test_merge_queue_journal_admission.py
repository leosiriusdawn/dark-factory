"""The durable merge journal's admission lifecycle (task 4839).

A request is admitted to ``MergeQueueStore`` the moment the lane accepts it, and
the store itself removes the record when the request settles through a terminal
that does not survive a restart. Every case observes the journal only through
``MergeQueueStore.load()``, the view the next start recovers from.
"""
from __future__ import annotations

import asyncio
import dataclasses
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import FakeVerifier, branch_merge_request, lane_scene_config

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.intake import (
    coalesce_or_enqueue_merge_request,
    enqueue_merge_request,
    register_and_enqueue_merge_request,
)
from orchestrator.merge_lane.queue_store import (
    MERGE_WORKER_SHUTDOWN_REASON,
    JournaledMergeQueue,
    MergeQueueStore,
    recover_pending_merges,
    resolved_with_shutdown,
    survives_restart,
)
from orchestrator.merge_lane.tip_relation import select_recovery_winner
from orchestrator.merge_lane.types import (
    GroupMergeRequest,
    InFlightMergeRegistry,
    MergeLaneName,
    MergeOutcome,
    MergeRequest,
    OperatorMergeCancel,
    QueuedBranch,
)
from orchestrator.merge_lane.worker import SpeculativeMergeWorker

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
    push_after_advance=False,
)

SettleFuture = Callable[[asyncio.Future[MergeOutcome]], object]


@pytest.fixture
def store(tmp_path: Path) -> MergeQueueStore:
    return MergeQueueStore(tmp_path / 'data' / 'merge_queue.json')


def make_request(
    tmp_path: Path, task_id: str, *, lane: MergeLaneName = 'normal', module_configs: list[Any] | None = None,
) -> MergeRequest:
    config = OrchestratorConfig(project_root=tmp_path)
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, config.git.branch_prefix),
        worktree=tmp_path,
        pre_rebased=False,
        task_files=None,
        module_configs=module_configs if module_configs is not None else [],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        snapshot_tip='a' * 40,
        lane=lane,
    )


def journaled(store: MergeQueueStore) -> dict[str, tuple[str, str | None]]:
    return {record.request_id: (record.lane, record.snapshot_tip) for record in store.load()}


async def settle_and_yield(req: MergeRequest, settle: SettleFuture) -> None:
    settle(req.result)
    await asyncio.sleep(0)


def shut_down(fut: asyncio.Future[MergeOutcome]) -> None:
    fut.set_result(MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON))


# ---------------------------------------------------------------------------
# Admission records the request, and the store removes it at a final terminal
# ---------------------------------------------------------------------------


async def test_an_admitted_request_is_journaled_with_its_lane_and_tip(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    req = make_request(tmp_path, '101', lane='high')

    store.admit(req)

    assert journaled(store) == {req.request_id: ('high', 'a' * 40)}


@pytest.mark.parametrize('settle', [
    pytest.param(lambda fut: fut.set_result(MergeOutcome('done')), id='done'),
    pytest.param(lambda fut: fut.set_result(MergeOutcome('superseded')), id='superseded'),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('blocked', reason='merge conflict')),
        id='other-blocked',
    ),
    pytest.param(lambda fut: fut.set_exception(RuntimeError('merger error')), id='exception'),
])
async def test_a_final_terminal_removes_the_admitted_record(
    tmp_path: Path, store: MergeQueueStore, settle: SettleFuture,
) -> None:
    req = make_request(tmp_path, '102')
    store.admit(req)

    await settle_and_yield(req, settle)

    assert journaled(store) == {}


@pytest.mark.parametrize('settle', [
    pytest.param(shut_down, id='shutdown-outcome'),
    pytest.param(lambda fut: fut.cancel(), id='bare-cancel'),
])
async def test_a_terminal_that_survives_a_restart_keeps_the_admitted_record(
    tmp_path: Path, store: MergeQueueStore, settle: SettleFuture,
) -> None:
    req = make_request(tmp_path, '103')
    store.admit(req)

    await settle_and_yield(req, settle)

    assert list(journaled(store)) == [req.request_id]


async def test_a_second_admit_rerecords_without_a_second_removal(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    req = make_request(tmp_path, '104')
    store.admit(req)
    req.lane = 'high'

    store.admit(req)

    assert journaled(store) == {req.request_id: ('high', 'a' * 40)}
    await settle_and_yield(req, lambda fut: fut.set_result(MergeOutcome('done')))
    assert journaled(store) == {}


def resubmission_of(req: MergeRequest) -> MergeRequest:
    """*req* under its own request_id with a fresh Future, as recovery rebuilds it."""
    return dataclasses.replace(req, result=asyncio.get_running_loop().create_future())


async def test_a_resubmission_with_a_fresh_future_owns_the_record(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    crashed = make_request(tmp_path, '110')
    store.admit(crashed)
    resubmitted = resubmission_of(crashed)
    store.admit(resubmitted)

    await settle_and_yield(resubmitted, lambda fut: fut.set_result(MergeOutcome('done')))

    assert journaled(store) == {}


async def test_a_displaced_future_settling_leaves_the_record(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    crashed = make_request(tmp_path, '111')
    store.admit(crashed)
    resubmitted = resubmission_of(crashed)
    store.admit(resubmitted)

    await settle_and_yield(crashed, lambda fut: fut.set_result(MergeOutcome('done')))

    assert list(journaled(store)) == [crashed.request_id]


# ---------------------------------------------------------------------------
# Admission never fails the enqueue
# ---------------------------------------------------------------------------


async def test_admitting_a_request_the_journal_cannot_serialize_does_not_raise(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    req = make_request(tmp_path, '105', module_configs=[object()])

    store.admit(req)

    assert journaled(store) == {}


async def test_an_unwritable_journal_still_admits_and_removes_at_the_terminal(
    tmp_path: Path,
) -> None:
    journal_dir = tmp_path / 'data'
    store = MergeQueueStore(journal_dir / 'merge_queue.json')
    journal_dir.write_text('a regular file where the journal directory should be')
    req = make_request(tmp_path, '106')

    store.admit(req)
    assert journaled(store) == {req.request_id: ('normal', 'a' * 40)}

    await settle_and_yield(req, lambda fut: fut.set_result(MergeOutcome('done')))
    assert journaled(store) == {}


async def test_a_train_is_not_journaled(tmp_path: Path, store: MergeQueueStore) -> None:
    single = make_request(tmp_path, '107')

    async def no_statuses(task_ids: list[str]) -> dict[str, str]:
        return {}

    async def no_mark(task_id: str, sha: str) -> None:
        return None

    train = GroupMergeRequest(
        single.task_id, single.branch, single.worktree, single.pre_rebased,
        single.task_files, single.module_configs, single.config, single.result,
        train_id='train-1', member_task_ids=['107'], tip_branch=single.branch,
        tip_task_id='107', status_check=no_statuses, mark_member_done=no_mark,
    )

    store.admit(train)

    assert journaled(store) == {}


# ---------------------------------------------------------------------------
# A relane re-records only what was admitted
# ---------------------------------------------------------------------------


async def test_rerecording_an_admitted_request_persists_its_new_lane(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    req = make_request(tmp_path, '108')
    store.admit(req)
    req.lane = 'docs'

    store.rerecord_admitted(req)

    assert journaled(store) == {req.request_id: ('docs', 'a' * 40)}


async def test_rerecording_a_request_never_admitted_writes_nothing(
    tmp_path: Path, store: MergeQueueStore,
) -> None:
    req = make_request(tmp_path, '109')

    store.rerecord_admitted(req)

    assert journaled(store) == {}


# ---------------------------------------------------------------------------
# The harness's queue journals a request at acceptance, before any buffering
# ---------------------------------------------------------------------------


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_ops(git_repo: Path) -> GitOps:
    return GitOps(GIT, git_repo)


@pytest.fixture
def lane_config(git_repo: Path) -> OrchestratorConfig:
    return lane_scene_config(git_repo, GIT)


async def accepted_request(
    git_ops: GitOps, config: OrchestratorConfig, queue: JournaledMergeQueue, task_id: str,
) -> MergeRequest:
    """A request for a real branch, enqueued and never drained: no merger ever runs."""
    req = await branch_merge_request(git_ops, config, task_id, filename=f'{task_id}.txt')
    req.snapshot_tip = await git_ops.resolve_branch_sha(req.branch.full_name)
    await enqueue_merge_request(queue, req, None)
    return req


async def recover_from_a_fresh_process(
    store_path: Path, git_ops: GitOps, config: OrchestratorConfig,
) -> dict[str, Any]:
    return await recover_pending_merges(
        MergeQueueStore(store_path), asyncio.Queue(), git_ops, config,
        main_branch='main', branch_prefix='task/',
        enqueue_merge_request=enqueue_merge_request,
        select_recovery_winner=select_recovery_winner,
    )


async def test_an_enqueued_request_is_journaled_before_the_merger_drains_it(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    store = MergeQueueStore(tmp_path / 'data' / 'merge_queue.json')
    queue = JournaledMergeQueue(store)

    req = await accepted_request(git_ops, lane_config, queue, '201')

    assert [record.request_id for record in store.load()] == [req.request_id]


@pytest.mark.parametrize('graceful_stop', [
    pytest.param(True, id='graceful-stop'),
    pytest.param(False, id='hard-kill'),
])
async def test_a_request_accepted_but_never_buffered_comes_back_after_a_restart(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig, graceful_stop: bool,
) -> None:
    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    req = await accepted_request(git_ops, lane_config, queue, '202')

    if graceful_stop:
        await SpeculativeMergeWorker(git_ops, queue, merge_store=store, verifier=FakeVerifier()).stop()
        assert req.result.result() == MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON)
        await asyncio.sleep(0)

    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)

    assert report['recovered'] == 1, report
    [recovered] = report['requests']
    assert (recovered.request_id, recovered.snapshot_tip, recovered.task_id) == (
        req.request_id, req.snapshot_tip, req.task_id,
    )


async def test_a_terminal_before_buffering_removes_the_accepted_record(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    store = MergeQueueStore(tmp_path / 'data' / 'merge_queue.json')
    queue = JournaledMergeQueue(store)
    req = await accepted_request(git_ops, lane_config, queue, '203')

    await settle_and_yield(req, lambda fut: fut.set_result(MergeOutcome('superseded')))

    assert store.load() == []


async def test_an_operator_cancel_before_buffering_abandons_the_journaled_request(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    req = await accepted_request(git_ops, lane_config, queue, '204')
    lane = SpeculativeMergeWorker(git_ops, queue, merge_store=store, verifier=FakeVerifier())

    verdict = lane.cancel_request(req.request_id)
    await asyncio.sleep(0)

    assert verdict.cancelled
    assert store.load() == []
    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)
    assert report['recovered'] == 0, report


async def test_an_operator_merge_cancel_of_an_mcp_submitted_request_abandons_the_journaled_request(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """merge_cancel's pending-waiter path is an operator cancel too (task 7494).

    A request submitted through the merge_request tool has a server-side
    waiter, so merge_cancel cancels its future directly rather than through
    the lane. That cancel must still drop the durable journal record, or the
    next boot's recovery re-enqueues a merge the operator cancelled.
    """
    from escalation.queue import EscalationQueue
    from escalation.server import create_server
    from fastmcp.tools.function_tool import FunctionTool

    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    worktree = (await git_ops.create_worktree('206')).path
    (worktree / '206.txt').write_text('# 206\n')
    await git_ops.commit(worktree, 'Add 206.txt')
    server = create_server(
        EscalationQueue(tmp_path / 'esc'), merge_queue=queue, orch_config=lane_config,
        harness=types.SimpleNamespace(git_ops=git_ops),
    )

    async def call_tool(name: str, **kwargs: Any) -> Any:
        tool = await server.get_tool(name)
        assert isinstance(tool, FunctionTool), tool
        return await tool.fn(**kwargs)

    submitted = await call_tool(
        'merge_request', task_id='206', branch='206', worktree=str(worktree), wait_secs=0,
    )

    assert submitted['status'] == 'queued', submitted
    request_id = submitted['request_id']
    assert [record.request_id for record in store.load()] == [request_id]

    cancelled = await call_tool('merge_cancel', request_id=request_id)
    await asyncio.sleep(0)

    assert cancelled['cancelled'] is True, cancelled
    assert store.load() == []
    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)
    assert report['recovered'] == 0, report


async def test_a_shutdown_cancel_before_buffering_keeps_the_request_for_recovery(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    req = await accepted_request(git_ops, lane_config, queue, '205')

    await settle_and_yield(req, lambda fut: fut.cancel())

    assert [record.request_id for record in store.load()] == [req.request_id]
    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)
    assert report['recovered'] == 1, report


async def test_a_request_replaced_by_a_newer_tip_leaves_the_journal(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """The C3 REPLACE arm drops the queued request it replaces, for good.

    Once the replacement settles through a deterministic terminal, the next
    boot must not re-verify the old tip.
    """
    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    registry = InFlightMergeRegistry()
    first = await branch_merge_request(git_ops, lane_config, '301', filename='301.txt')
    first.snapshot_tip = await git_ops.resolve_branch_sha(first.branch.full_name)
    assert registry.acquire(
        first.branch.bare_id, first.task_id, first.result,
        request_id=first.request_id, snapshot_tip=first.snapshot_tip,
    )
    await enqueue_merge_request(queue, first, None)
    (first.worktree / '301-more.txt').write_text('# 301 more\n')
    await git_ops.commit(first.worktree, 'Add 301-more.txt')
    second = dataclasses.replace(
        first,
        result=asyncio.get_running_loop().create_future(),
        request_id='mr-301-newer',
        snapshot_tip=await git_ops.resolve_branch_sha(first.branch.full_name),
    )

    result = await coalesce_or_enqueue_merge_request(
        queue, second, None, registry, classifier_git_ops=git_ops,
    )
    await asyncio.sleep(0)

    assert result.dispatched, result
    assert first.result.cancelled()
    assert [record.request_id for record in store.load()] == [second.request_id]

    await settle_and_yield(
        second, lambda fut: fut.set_result(MergeOutcome('blocked', reason='merge conflict')),
    )

    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)
    assert report['recovered'] == 0, report


async def test_the_last_waiter_detaching_leaves_the_journal(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
) -> None:
    """A workflow's soft cancel detaches its waiter, abandoning the merge."""
    store_path = tmp_path / 'data' / 'merge_queue.json'
    store = MergeQueueStore(store_path)
    queue = JournaledMergeQueue(store)
    registry = InFlightMergeRegistry()
    req = await branch_merge_request(git_ops, lane_config, '302', filename='302.txt')
    await register_and_enqueue_merge_request(queue, req, None, registry)

    assert registry.detach(req.branch.bare_id, req.request_id) == 0
    await asyncio.sleep(0)

    assert req.result.cancelled()
    assert store.load() == []
    report = await recover_from_a_fresh_process(store_path, git_ops, lane_config)
    assert report['recovered'] == 0, report


def put_shutdown_sentinel(queue: asyncio.Queue[Any]) -> None:
    """Put the ``None`` that the worker's stop() puts to wake its merger."""
    queue.put_nowait(None)


async def test_the_shutdown_sentinel_is_not_journaled(tmp_path: Path) -> None:
    store = MergeQueueStore(tmp_path / 'data' / 'merge_queue.json')
    queue = JournaledMergeQueue(store)

    put_shutdown_sentinel(queue)

    assert store.load() == []
    assert queue.get_nowait() is None


# ---------------------------------------------------------------------------
# Which requests come back on the next start
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('settle', 'shut_down', 'survives'), [
    pytest.param(lambda fut: None, False, False, id='still-pending'),
    pytest.param(lambda fut: fut.cancel(), False, True, id='bare-cancel'),
    pytest.param(
        lambda fut: fut.cancel(OperatorMergeCancel('mr-x')), False, False,
        id='operator-cancelled',
    ),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('blocked', reason=MERGE_WORKER_SHUTDOWN_REASON)),
        True, True, id='shutdown-outcome',
    ),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('blocked', reason='merge conflict')),
        False, False, id='other-blocked-outcome',
    ),
    pytest.param(
        lambda fut: fut.set_result(MergeOutcome('done')), False, False, id='done-outcome',
    ),
    pytest.param(
        lambda fut: fut.set_exception(RuntimeError('merger error')), False, False,
        id='exception-set',
    ),
])
async def test_only_a_bare_cancel_or_a_shutdown_survives_a_restart(
    settle: SettleFuture, shut_down: bool, survives: bool,
) -> None:
    result: asyncio.Future[MergeOutcome] = asyncio.get_running_loop().create_future()
    settle(result)

    assert resolved_with_shutdown(result) is shut_down
    assert survives_restart(result) is survives
