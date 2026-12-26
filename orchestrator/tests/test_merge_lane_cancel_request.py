"""``MergeLane.cancel_request``: an operator's cancel of a live request by id (task 5248).

An operator holding only a request id from ``get_merge_queue``/``merge_status``
must be able to cancel it whether it is queued, verifying or re-verifying a
rebased tree, with no caller blocked on its future.  A declared merge train is
cancellable as a whole too (task 7309).  A request mid-CAS, a declared train
whose CAS is in progress or whose outcome is decided, a coalesce train, and a
single being stacked into one are refused.
Every scene runs a real lane over a tmp repo, and reads the outcome back off
the lane's public census, the request's own future, and main.
"""
from __future__ import annotations

import asyncio
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    delegates_to,
    hangs_until,
    lane_scene_config,
    lane_state,
    make_lane,
    passes,
    real_paced_verify_clock,
    running_lane,
)
from _orch_helpers import wait_responsive
from _recording_event_store import _RecordingEventStore
from escalation.queue import EscalationQueue
from escalation.server import create_server
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.merge_lane import (
    GroupMergeRequest,
    InFlightMergeRegistry,
    MergeCancelRefusal,
    MergeRequest,
    OperatorMergeCancel,
    WaiterRecord,
)
from orchestrator.merge_lane.queue_store import MergeQueueStore
from orchestrator.merge_lane.types import TrainCallbacks
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_SCENE_TIMEOUT = 30.0


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, git_repo: Path) -> GitOps:
    return GitOps(git_config, git_repo)


@pytest.fixture
def config(git_repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(git_repo, git_config)


def _request(
    task_id: str, worktree: Path, config: OrchestratorConfig, *,
    awaited_by_workflow: bool = False,
) -> MergeRequest:
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        awaited_by_workflow=awaited_by_workflow,
    )


async def _branch(git_ops: GitOps, task_id: str, filename: str | None = None) -> Path:
    worktree = (await git_ops.create_worktree(task_id)).path
    (worktree / (filename or f'{task_id}.py')).write_text(f'{task_id} = 1\n')
    await git_ops.commit(worktree, f'Add {task_id}')
    return worktree


async def _declared_train(
    git_ops: GitOps, config: OrchestratorConfig, *,
    members: tuple[str, ...] = ('root', 'tip'),
    mark_member_done: AsyncMock | None = None,
    train_id: str = 'train-1',
) -> GroupMergeRequest:
    """A declared train over *members*, root to tip.

    Only the tip has a branch: it already carries every member, and the lane
    merges only the tip branch.
    """
    tip = members[-1]
    return GroupMergeRequest(
        task_id=tip,
        branch=QueuedBranch.parse(tip, config.git.branch_prefix),
        worktree=await _branch(git_ops, tip),
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        train_id=train_id,
        member_task_ids=list(members),
        tip_branch=QueuedBranch.parse(tip, config.git.branch_prefix),
        tip_task_id=tip,
        status_check=AsyncMock(return_value=dict.fromkeys(members, 'merge-deferred')),
        mark_member_done=mark_member_done or AsyncMock(),
    )


def _coalescing_lane(git_ops: GitOps, queue: asyncio.Queue[Any], **kwargs: Any) -> Any:
    return make_lane(git_ops, queue, train_callback_factory=lambda _train_id: (
        TrainCallbacks(
            status_check=AsyncMock(return_value={}), mark_member_done=AsyncMock(),
            redrive_member=AsyncMock(),
        )
    ), **kwargs)


async def _merge_cancel(server, request_id: str) -> dict[str, Any]:
    tool = await server.get_tool('merge_cancel')
    return await tool.fn(request_id=request_id)


def _main_moved_under_it(advances: list[Any], main: str) -> Any:
    """A CAS that rebases onto *main*, as main moving under the request does.

    The rebased commit is *main* itself, a real commit, so the rebased head's
    dispatch can build its worktree (task 8525); the unreal ``rebased_from``
    fails the overlap probe closed, so the gate fully re-verifies.
    """
    async def _advance(*args: Any, **kwargs: Any) -> AdvanceOutcome:
        advances.append(args)
        return AdvanceOutcome(
            'rebased_pending_reverify',
            advanced_sha=main, rebased_from='ba' * 20, rebased_onto=main,
        )

    return _advance


async def _until(predicate: Any, what: str) -> None:
    async def _poll() -> None:
        while not predicate():
            await asyncio.sleep(0.01)

    try:
        await asyncio.wait_for(_poll(), _SCENE_TIMEOUT)
    except TimeoutError:
        raise AssertionError(f'timed out waiting for {what}') from None


def _operator_cancel_on(request: MergeRequest) -> OperatorMergeCancel | None:
    assert request.result.cancelled(), 'the request future must be cancelled'
    try:
        request.result.result()
    except asyncio.CancelledError as cancelled:
        return OperatorMergeCancel.carried_by(cancelled)
    raise AssertionError('a cancelled future must raise CancelledError')


class _CancelRecordingVerifier(FakeVerifier):
    """A ``FakeVerifier`` that also records each verify torn down mid-run."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.torn_down: list[str | None] = []

    async def run_scoped(self, worktree: Path, config: Any, module_configs: list[Any],
                         task_files: list[str] | None = None, **options: Any) -> VerifyResult:
        try:
            return await super().run_scoped(
                worktree, config, module_configs, task_files, **options,
            )
        except asyncio.CancelledError:
            self.torn_down.append(options.get('task_id'))
            raise


class TestCancellable:
    async def test_a_queued_request_is_cancelled_and_never_merged(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = FakeVerifier()
        lane = make_lane(git_ops, queue, verifier=verifier)
        cancelled = _request('cq', await _branch(git_ops, 'cq'), config)
        survivor = _request('sv', await _branch(git_ops, 'sv'), config)
        await queue.put(cancelled)

        verdict = lane.cancel_request(cancelled.request_id)

        assert verdict.cancelled
        assert (verdict.task_id, verdict.branch) == ('cq', 'cq')
        assert _operator_cancel_on(cancelled) == OperatorMergeCancel(cancelled.request_id)
        assert lane_state(lane, cancelled.request_id) is None
        async with running_lane(lane) as run:
            await queue.put(survivor)
            assert (await run.outcome(survivor)).status == 'done'
        assert verifier.verified == ['sv']
        assert not (Path(config.project_root) / 'cq.py').exists()

    async def test_a_verifying_request_is_cancelled_and_its_verify_torn_down(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = _CancelRecordingVerifier(default=hangs_until(asyncio.Event()))
        lane = make_lane(git_ops, queue, verifier=verifier)
        request = _request('cv', await _branch(git_ops, 'cv'), config)
        main_before = await git_ops.get_main_sha()

        async with running_lane(lane):
            await queue.put(request)
            await asyncio.wait_for(verifier.await_entry(), _SCENE_TIMEOUT)
            assert lane_state(lane, request.request_id) == 'verifying'

            verdict = lane.cancel_request(request.request_id)

            assert verdict.cancelled
            await _until(lambda: verifier.torn_down == ['cv'], 'the verify teardown')
            await _until(
                lambda: not lane.snapshot()['owned_merge_worktrees'],
                'the merge worktree reap',
            )
        assert _operator_cancel_on(request) == OperatorMergeCancel(request.request_id)
        assert lane_state(lane, request.request_id) is None
        assert await git_ops.get_main_sha() == main_before


    async def test_a_request_cancelled_while_its_rebased_tree_reverifies_is_dropped(
        self, git_ops: GitOps, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        reverifying, release = asyncio.Event(), asyncio.Event()
        lane = make_lane(git_ops, queue, verifier=FakeVerifier(
            sequence=[passes(), hangs_until(release, entered=reverifying)],
        ))
        request = _request('gr', await _branch(git_ops, 'gr'), config)
        main_before = await git_ops.get_main_sha()
        advances: list[Any] = []
        monkeypatch.setattr(git_ops, 'advance_main', _main_moved_under_it(advances, main_before))
        async with running_lane(lane):
            await queue.put(request)
            await wait_responsive(
                reverifying.wait(), timeout=_SCENE_TIMEOUT, label='the gate re-verify to start holding'
            )
            # The gate's re-verify is the rebased head's own dispatch (task 8525).
            assert lane_state(lane, request.request_id) == 'verifying'

            verdict = lane.cancel_request(request.request_id)
            release.set()

            assert verdict.cancelled
            await _until(
                lambda: lane_state(lane, request.request_id) is None, 'the drop',
            )
        assert _operator_cancel_on(request) == OperatorMergeCancel(request.request_id)
        assert len(advances) == 1, 'a cancelled request must not CAS again'
        assert await git_ops.get_main_sha() == main_before

    async def test_a_parked_gate_cancel_leaves_the_merge_worktree_to_the_lane(
        self, git_ops: GitOps, git_repo: Path, git_config: GitConfig, tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Since task 8525 only a history leg runs inside a parked gate, in the
        candidate's own merge worktree, so that is the cancel the lane cleans up after."""
        entered, released = tmp_path / 'leg-entered', tmp_path / 'leg-released'
        config = lane_scene_config(
            git_repo, git_config, merge_gate_history_pure=True,
            merge_gate_history_test_command=(
                f'touch {entered}; while [ ! -e {released} ]; do sleep 0.05; done'
            ),
        )
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue, verifier=FakeVerifier())
        request = _request('gk', await _branch(git_ops, 'gk'), config)
        main = await git_ops.get_main_sha()

        async def _rebased_onto_the_verified_tree(sha: str, *args: Any, **kwargs: Any) -> Any:
            return AdvanceOutcome(
                'rebased_pending_reverify',
                advanced_sha=sha, rebased_from='ba' * 20, rebased_onto=main,
            )

        monkeypatch.setattr(git_ops, 'advance_main', _rebased_onto_the_verified_tree)
        server = create_server(
            EscalationQueue(tmp_path / 'esc'),
            orch_config=config,
            harness=types.SimpleNamespace(
                _merge_worker=lane, _merge_store=MergeQueueStore(tmp_path / 'mq.json'),
                git_ops=git_ops,
            ),
        )
        async with running_lane(lane):
            try:
                await queue.put(request)
                await _until(entered.exists, 'the gate history leg to start holding')
                assert lane_state(lane, request.request_id) == 'gate_reverify'
                [entry] = [
                    e for e in lane.snapshot()['entries']
                    if e['request_id'] == request.request_id
                ]
                tree = Path(entry['worktree'])

                response = await _merge_cancel(server, request.request_id)

                assert response['cancelled'] is True
                assert tree.exists(), 'the history leg still runs in this tree'
            finally:
                released.touch()
            await _until(lambda: lane_state(lane, request.request_id) is None, 'the drop')
            await _until(lambda: not tree.exists(), 'the lane disposing of its tree')


class TestTrainCancel:
    """A declared train is cancelled as a whole, by its own request id (task 7309)."""

    async def test_a_queued_train_is_cancelled_and_its_worktree_left_to_the_lane(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue)
        train = await _declared_train(git_ops, config)
        await queue.put(train)

        verdict = lane.cancel_request(train.request_id)

        assert verdict.cancelled
        assert (verdict.task_id, verdict.branch) == ('tip', 'tip')
        assert verdict.lane_disposes_worktree is True
        assert _operator_cancel_on(train) == OperatorMergeCancel(train.request_id)
        assert lane_state(lane, train.request_id) is None

    async def test_a_cancelled_queued_train_is_dropped_and_never_merged(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = FakeVerifier()
        lane = make_lane(git_ops, queue, verifier=verifier)
        train = await _declared_train(git_ops, config)
        single = _request('sv', await _branch(git_ops, 'sv'), config)
        await queue.put(train)
        assert lane.cancel_request(train.request_id).cancelled

        async with running_lane(lane) as run:
            await queue.put(single)
            assert (await run.outcome(single)).status == 'done'

        assert verifier.verified == ['sv']
        assert not (Path(config.project_root) / 'tip.py').exists()
        train.mark_member_done.assert_not_awaited()

    async def test_a_train_cancelled_mid_verify_is_torn_down_and_dropped(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = _CancelRecordingVerifier(scripts={'tip': hangs_until(asyncio.Event())})
        store = _RecordingEventStore()
        lane = make_lane(git_ops, queue, verifier=verifier, event_store=store)
        train = await _declared_train(git_ops, config)
        single = _request('after', await _branch(git_ops, 'after'), config)
        main_before = await git_ops.get_main_sha()

        async with running_lane(lane) as run:
            await queue.put(train)
            await asyncio.wait_for(verifier.await_entry(), _SCENE_TIMEOUT)
            assert lane_state(lane, train.request_id) == 'merging', 'a train verifies inline'

            assert lane.cancel_request(train.request_id).cancelled

            await _until(lambda: verifier.torn_down == ['tip'], 'the verify teardown')
            await _until(
                lambda: not lane.snapshot()['owned_merge_worktrees'],
                'the merge worktree reap',
            )
            await _until(lambda: lane_state(lane, train.request_id) is None, 'the drop')
            assert await git_ops.get_main_sha() == main_before
            train.mark_member_done.assert_not_awaited()
            assert _operator_cancel_on(train) == OperatorMergeCancel(train.request_id)
            cancels = [
                event['data'] for name, event in store.events
                if name == str(EventType.merge_verify_cancelled)
            ]
            assert [row['cause'] for row in cancels] == ['abandoned']

            await queue.put(single)
            assert (await run.outcome(single)).status == 'done', 'the merger is not wedged'

    async def test_a_train_whose_future_is_cancelled_by_its_waiter_mid_verify_is_dropped(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        """A plain ``Future.cancel``, as the tip workflow's own soft-cancel
        makes, abandons an in-flight train just as an operator's cancel does."""
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = _CancelRecordingVerifier(scripts={'tip': hangs_until(asyncio.Event())})
        lane = make_lane(git_ops, queue, verifier=verifier)
        train = await _declared_train(git_ops, config)
        main_before = await git_ops.get_main_sha()

        async with running_lane(lane):
            await queue.put(train)
            await wait_responsive(
                verifier.await_entry(), timeout=_SCENE_TIMEOUT, label="the train's verify",
            )

            train.result.cancel()

            await _until(lambda: verifier.torn_down == ['tip'], 'the verify teardown')
            await _until(lambda: lane_state(lane, train.request_id) is None, 'the drop')
        assert await git_ops.get_main_sha() == main_before
        train.mark_member_done.assert_not_awaited()
        assert _operator_cancel_on(train) is None

    async def test_a_train_cancelled_while_its_rebased_tree_reverifies_never_cases_again(
        self, git_ops: GitOps, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        reverifying, release = asyncio.Event(), asyncio.Event()
        verifier = _CancelRecordingVerifier(
            sequence=[passes(), hangs_until(release, entered=reverifying)],
        )
        store = _RecordingEventStore()
        lane = make_lane(git_ops, queue, verifier=verifier, event_store=store)
        train = await _declared_train(git_ops, config)
        main_before = await git_ops.get_main_sha()
        advances: list[Any] = []
        monkeypatch.setattr(git_ops, 'advance_main', _main_moved_under_it(advances, main_before))

        async with running_lane(lane):
            await queue.put(train)
            await wait_responsive(
                reverifying.wait(), timeout=_SCENE_TIMEOUT,
                label="the train's gate re-verify to start holding",
            )

            try:
                assert lane.cancel_request(train.request_id).cancelled

                await _until(lambda: verifier.torn_down == ['tip'], 'the re-verify teardown')
            finally:
                release.set()
            await _until(lambda: lane_state(lane, train.request_id) is None, 'the drop')
        cancels = [
            event['data'] for name, event in store.events
            if name == str(EventType.merge_verify_cancelled)
        ]
        assert [row['cause'] for row in cancels] == ['abandoned']
        assert len(advances) == 1, 'a cancelled train must not CAS again'
        assert await git_ops.get_main_sha() == main_before
        train.mark_member_done.assert_not_awaited()

    async def test_a_train_cancelled_after_its_verify_never_cases(
        self, git_ops: GitOps, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verdicts: list[Any] = []
        train_box: list[GroupMergeRequest] = []

        async def _cancel_then_pass(*args: Any, **kwargs: Any) -> VerifyResult:
            verdicts.append(lane.cancel_request(train_box[0].request_id))
            return passes().result

        lane = make_lane(git_ops, queue, verifier=FakeVerifier(
            scripts={'tip': delegates_to(_cancel_then_pass)},
        ))
        train = await _declared_train(git_ops, config)
        train_box.append(train)
        main_before = await git_ops.get_main_sha()
        advances: list[Any] = []
        advance_main = git_ops.advance_main

        async def _recorded_advance(*args: Any, **kwargs: Any) -> Any:
            advances.append(args)
            return await advance_main(*args, **kwargs)

        monkeypatch.setattr(git_ops, 'advance_main', _recorded_advance)
        async with running_lane(lane):
            await queue.put(train)
            await _until(lambda: verdicts, 'the cancel from inside the verify')
            await _until(lambda: lane_state(lane, train.request_id) is None, 'the drop')
            await _until(
                lambda: not lane.snapshot()['owned_merge_worktrees'],
                'the merge worktree reap',
            )

        assert [verdict.cancelled for verdict in verdicts] == [True]
        assert advances == [], 'a cancelled train must never CAS'
        assert await git_ops.get_main_sha() == main_before
        train.mark_member_done.assert_not_awaited()

    async def test_a_landing_train_is_refused_and_still_lands(
        self, git_ops: GitOps, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue)
        train = await _declared_train(git_ops, config)
        advancing, release = asyncio.Event(), asyncio.Event()
        advance_main = git_ops.advance_main

        async def _held_advance(*args: Any, **kwargs: Any) -> Any:
            advancing.set()
            await release.wait()
            return await advance_main(*args, **kwargs)

        monkeypatch.setattr(git_ops, 'advance_main', _held_advance)
        async with running_lane(lane) as run:
            try:
                await queue.put(train)
                await wait_responsive(
                    advancing.wait(), timeout=_SCENE_TIMEOUT, label="the train's CAS advance",
                )

                verdict = lane.cancel_request(train.request_id)

                assert verdict.refusal is MergeCancelRefusal.FINALIZE_WINDOW
                assert not train.result.done()
            finally:
                release.set()
            assert (await run.outcome(train)).status == 'done'
        assert [c.args[0] for c in train.mark_member_done.await_args_list] == ['root', 'tip']


    async def test_a_train_parked_behind_a_predecessor_is_dropped_without_waiting(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        """The park's bound is the predecessor's verify timeout plus slack on the
        lane clock.  A real-paced clock keeps that bound far beyond the scene's
        timeout, so only the park's own cancel exit lets the train go."""
        queue: asyncio.Queue[Any] = asyncio.Queue()
        pre_verifying, release_pre = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(scripts={'pre': hangs_until(release_pre, entered=pre_verifying)})
        lane = make_lane(git_ops, queue, verifier=verifier, clock=real_paced_verify_clock())
        pre = _request('pre', await _branch(git_ops, 'pre'), config)
        train = await _declared_train(git_ops, config)

        async with running_lane(lane) as run:
            try:
                await queue.put(pre)
                await wait_responsive(
                    pre_verifying.wait(), timeout=_SCENE_TIMEOUT, label="the predecessor's verify",
                )
                await queue.put(train)
                await _until(
                    lambda: lane_state(lane, train.request_id) == 'merging',
                    'the train parked behind its predecessor',
                )

                assert lane.cancel_request(train.request_id).cancelled

                await _until(
                    lambda: lane_state(lane, train.request_id) is None,
                    'the drop, while the predecessor still verifies',
                )
                assert lane_state(lane, pre.request_id) == 'verifying'
                assert 'tip' not in verifier.verified
                train.mark_member_done.assert_not_awaited()
            finally:
                release_pre.set()
            assert (await run.outcome(pre)).status == 'done'


class TestRefused:
    async def test_a_landing_request_is_refused_and_still_lands(
        self, git_ops: GitOps, config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue)
        request = _request('fw', await _branch(git_ops, 'fw'), config)
        advancing, release = asyncio.Event(), asyncio.Event()
        advance_main = git_ops.advance_main

        async def _held_advance(*args: Any, **kwargs: Any) -> Any:
            advancing.set()
            await release.wait()
            return await advance_main(*args, **kwargs)

        monkeypatch.setattr(git_ops, 'advance_main', _held_advance)
        async with running_lane(lane) as run:
            await queue.put(request)
            await wait_responsive(
                advancing.wait(), timeout=_SCENE_TIMEOUT, label='the chain walk to reach its CAS advance'
            )
            assert lane_state(lane, request.request_id) == 'finalizing'

            verdict = lane.cancel_request(request.request_id)

            assert verdict.refusal is MergeCancelRefusal.FINALIZE_WINDOW
            assert not request.result.done()
            release.set()
            assert (await run.outcome(request)).status == 'done'

    async def test_a_coalesce_train_is_refused(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue)
        train = await _declared_train(git_ops, config, train_id='coalesce-x')
        await queue.put(train)

        verdict = lane.cancel_request(train.request_id)

        assert verdict.refusal is MergeCancelRefusal.TRAIN_CANCEL_UNSUPPORTED
        assert not train.result.done()

    async def test_an_unknown_or_decided_request_is_not_live(
        self, git_ops: GitOps, config: OrchestratorConfig,
    ) -> None:
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue)
        request = _request('dc', await _branch(git_ops, 'dc'), config)
        await queue.put(request)
        assert lane.cancel_request(request.request_id).cancelled

        again = lane.cancel_request(request.request_id)
        unknown = lane.cancel_request('mr-unknown')

        assert again.refusal is MergeCancelRefusal.NOT_LIVE
        assert unknown.refusal is MergeCancelRefusal.NOT_LIVE
        assert (unknown.task_id, unknown.branch) == (None, None)

    async def test_a_single_being_stacked_into_a_train_is_refused(
        self, git_ops: GitOps, git_repo: Path, git_config: GitConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        config = lane_scene_config(git_repo, git_config, merge_train_coalesce_enabled=True)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(git_ops, queue, train_callback_factory=lambda _train_id: (
            TrainCallbacks(
                status_check=AsyncMock(return_value={}), mark_member_done=AsyncMock(),
                redrive_member=AsyncMock(),
            )
        ))
        first, second = [
            _request(name, await _branch(git_ops, name), config, awaited_by_workflow=True)
            for name in ('st-a', 'st-b')
        ]
        stacking, release = asyncio.Event(), asyncio.Event()
        line_ranges = git_ops.get_changed_line_ranges

        async def _held_line_ranges(task_id: str) -> Any:
            stacking.set()
            await release.wait()
            return await line_ranges(task_id)

        monkeypatch.setattr(git_ops, 'get_changed_line_ranges', _held_line_ranges)
        for request in (first, second):
            queue.put_nowait(request)
        async with running_lane(lane) as run:
            await wait_responsive(
                stacking.wait(), timeout=_SCENE_TIMEOUT, label='the coalesce stack to start'
            )

            verdict = lane.cancel_request(first.request_id)
            release.set()

            assert verdict.refusal is MergeCancelRefusal.TRAIN_CANCEL_UNSUPPORTED
            assert (await run.outcome(first)).status == 'superseded'


class TestAttachedWaiters:
    """An operator's cancel reaches every waiter attached to the request's slot."""

    def _slot_with_a_workflow_peer(self) -> tuple[Any, Any, InFlightMergeRegistry]:
        loop = asyncio.get_running_loop()
        primary, peer = loop.create_future(), loop.create_future()
        registry = InFlightMergeRegistry()
        registry.acquire('br', 't1', primary, request_id='mr-primary')
        registry.attach('br', WaiterRecord(request_id='mr-peer', future=peer, source='workflow'))
        return primary, peer, registry

    def _carried(self, future: Any) -> OperatorMergeCancel | None:
        with pytest.raises(asyncio.CancelledError) as cancelled:
            future.result()
        return OperatorMergeCancel.carried_by(cancelled.value)

    async def test_the_mirror_forwards_the_operator_cancel(self) -> None:
        primary, peer, _registry = self._slot_with_a_workflow_peer()

        primary.cancel(OperatorMergeCancel('mr-primary'))
        await asyncio.sleep(0)

        assert self._carried(peer) == OperatorMergeCancel('mr-primary')

    async def test_releasing_the_slot_forwards_the_operator_cancel(self) -> None:
        primary, peer, registry = self._slot_with_a_workflow_peer()

        primary.cancel(OperatorMergeCancel('mr-primary'))
        registry.release('br', detach_waiters=True)

        assert self._carried(peer) == OperatorMergeCancel('mr-primary')


class TestCoalescingReleasesItsSingles:
    """A single the coalescing pass did not absorb is cancellable again after it."""

    async def test_a_single_left_unselected_is_cancellable(
        self, git_ops: GitOps, git_repo: Path, git_config: GitConfig,
    ) -> None:
        config = lane_scene_config(git_repo, git_config, merge_train_coalesce_enabled=True)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        verifier = FakeVerifier(default=hangs_until(asyncio.Event()))
        lane = _coalescing_lane(git_ops, queue, verifier=verifier)
        first, second = [
            _request(name, await _branch(git_ops, name, 'same.py'), config,
                     awaited_by_workflow=True)
            for name in ('un-a', 'un-b')
        ]
        for request in (first, second):
            queue.put_nowait(request)
        async with running_lane(lane):
            await asyncio.wait_for(verifier.await_entry(), _SCENE_TIMEOUT)

            verdict = lane.cancel_request(second.request_id)

        assert verdict.cancelled, verdict

    async def test_a_single_is_cancellable_after_a_pass_that_raised(
        self, git_ops: GitOps, git_repo: Path, git_config: GitConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Driven by the pass itself: an exception out of it ends the merger, so a
        running lane cannot host this scene."""
        config = lane_scene_config(git_repo, git_config, merge_train_coalesce_enabled=True)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = _coalescing_lane(git_ops, queue)
        first, second = [
            _request(name, await _branch(git_ops, name), config, awaited_by_workflow=True)
            for name in ('rs-a', 'rs-b')
        ]
        for request in (first, second):
            queue.put_nowait(request)
        monkeypatch.setattr(
            git_ops, 'stack_train_branches', AsyncMock(side_effect=RuntimeError('stack')),
        )

        with pytest.raises(RuntimeError):
            await lane._maybe_coalesce_waiting_singles()

        assert lane.cancel_request(first.request_id).cancelled
