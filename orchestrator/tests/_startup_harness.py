"""Shared fixtures for driving the real ``Harness.run`` startup table in a test.

Imported by bare module name (``from _startup_harness import ...``), matching
the flat-test-helper convention of ``_orch_helpers.py`` (orchestrator/tests/ has
no ``__init__.py``).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Callable, Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Protocol
from unittest.mock import AsyncMock, MagicMock, patch

from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _merge_lane_fakes import FakeVerifier, branch_merge_request, lane_scene_config
from _orch_helpers import wait_responsive
from _task_store_session import AppliedWritesTaskStoreSession
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared.project_layout import scheduler_state_json
from shared.scheduler_overrides import OverrideStore
from shared.scheduler_state import SchedulerStateSnapshot

from orchestrator.config import GitConfig, PsiAdmissionConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import Scheduler

#: The stubbed table steps in run() order, as (step name, Harness attribute).
STUBBED_STEPS: tuple[tuple[str, str], ...] = (
    ('1c', '_dismiss_stale_escalations'),
    ('1c-settle-alarms', '_close_settle_alarms'),
    ('1c0-dirty', '_file_dirty_tree_escalation'),
    ('1c0-config-keys', '_file_config_unknown_keys_escalation'),
    ('1c0-reserve-tiers', '_file_reserve_tier_names_escalation'),
    ('1c0', '_rehydrate_merge_halt'),
    ('1c0a', '_recover_pending_merges'),
    ('1c0a1', '_reconcile_claimant_lease_at_startup'),
    ('1c0a2', '_reap_orphaned_merge_worktrees'),
    ('1c0a3', '_reconcile_landed_outbox'),
    ('1c0b', '_file_restored_pause_escalation'),
    ('1c1g', '_run_interactive_worktree_reaper_pass'),
    ('1c1h', '_run_leftover_verify_scope_reaper_pass'),
    ('1c1h-t3-sweep', '_sweep_t3_sessions'),
    ('1c1h-archive-root', '_ensure_transcript_archive_root'),
    ('1c1i', '_ensure_project_slice_weight'),
    ('1c1j-agent-cgroups', '_prepare_agent_cgroups'),
    ('2b-agent-workers', '_start_agent_workers'),
    ('2c', '_recover_crashed_tasks'),
    ('2c2', '_reconcile_lane_checkouts'),
    ('2c3-streak-alarms', '_inherit_pending_streak_alarms'),
    ('2d', '_reconcile_stranded_in_progress'),
    ('2e', '_reap_orphan_worktrees'),
    ('diff7', '_reconcile_terminal_lanes'),
    ('2g', '_run_scheduled_deploy_settle_pass'),
)
SYNC_STEPS = frozenset({
    '_close_settle_alarms', '_ensure_transcript_archive_root', '_file_restored_pause_escalation',
    '_inherit_pending_streak_alarms',
})
#: Table steps the fixtures run for real against their mocked services.
UNSTUBBED_STEPS = frozenset({'1b', '1b-crash-loop', '2c0-first-eligible-seed', '2f'})

_SCENE_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)
#: The startup-table steps the merge-lane harness runs for real: the merge
#: worker's construction and the recovery that journals into its queue.
_REAL_STARTUP_STEPS = UNSTUBBED_STEPS | {'1c0a'}


class HarnessMaker(Protocol):
    def __call__(self, *, real_steps: frozenset[str] | None = None) -> Harness: ...


def _kept_real(real_steps: frozenset[str]) -> frozenset[str]:
    unknown = real_steps - {step for step, _attr in STUBBED_STEPS}
    if unknown:
        raise ValueError(f'not stubbed startup steps: {sorted(unknown)}')
    return _REAL_STARTUP_STEPS | real_steps


def merge_lane_harness_factory(
    tmp_path: Path, *, real_steps: frozenset[str] = frozenset(),
    merge_verifier: FakeVerifier | None = None,
) -> HarnessMaker:
    """Build Harnesses over ONE seeded repo, each running the real 1b and 1c0a.

    *real_steps* names further ``STUBBED_STEPS`` steps each Harness keeps real;
    one call may name its own instead. A later Harness sees the journal and
    runs.db an earlier one left. *merge_verifier* is the verifier each
    Harness's merge lane is built on; by default each Harness gets a fresh
    passing ``FakeVerifier``, so no lane here runs the real verify.
    """
    factory_kept_real = _kept_real(real_steps)
    repo = seed_repo(tmp_path / 'repo')

    def make(*, real_steps: frozenset[str] | None = None) -> Harness:
        kept_real = factory_kept_real if real_steps is None else _kept_real(real_steps)
        with patch('orchestrator.harness.McpLifecycle') as mock_mcp_cls, \
             patch('orchestrator.harness.Scheduler'), \
             patch('orchestrator.harness.BriefingAssembler'):
            h = Harness(
                lane_scene_config(repo, _SCENE_GIT),
                merge_verifier=FakeVerifier() if merge_verifier is None else merge_verifier,
            )
        mock_mcp_cls.return_value.start = AsyncMock()
        mock_mcp_cls.return_value.stop = AsyncMock()

        async def start_escalation_server() -> None:
            h._escalation_queue = EscalationQueue(tmp_path / 'escalations')

        h._start_escalation_server = AsyncMock(side_effect=start_escalation_server)
        h._stop_escalation_server = AsyncMock()
        for step, attr in STUBBED_STEPS:
            if step not in kept_real:
                setattr(h, attr, MagicMock() if attr in SYNC_STEPS else AsyncMock())
        h._tag_prd_metadata = AsyncMock()

        h.scheduler = MagicMock()
        h.scheduler.get_statuses = AsyncMock(return_value=({'1': 'pending'}, None))
        h.scheduler.set_task_status = AsyncMock()
        return h

    return make


async def harness_with_real_merge_worker(
    make: Callable[[], Harness], scheduler: Scheduler,
) -> Harness:
    """A Harness over the factory's shared escalation dir, holding a real merge worker."""
    return await start_real_merge_worker(make(), scheduler)


async def start_real_merge_worker(h: Harness, scheduler: Scheduler) -> Harness:
    """Start *h*'s escalation server and a real merge worker over *scheduler*; *h*."""
    await h._start_escalation_server()
    h.scheduler = scheduler
    await h._start_merge_worker()
    return h


async def journal_merge_request(
    h: Harness, task_id: str, *, task_files: list[str] | None = None,
    held_lock_keys: tuple[str, ...] | None = None,
) -> str:
    """Journal a real merge of task *task_id*'s new branch, as the live enqueue does; its id.

    *task_files* are the files the journalled request records for the task;
    *held_lock_keys* the lock keys it records as taken for the task at intake.
    """
    request = await branch_merge_request(h.git_ops, h.config, task_id, filename=f'{task_id}.txt')
    if task_files is not None:
        request = dataclasses.replace(request, task_files=task_files)
    if held_lock_keys is not None:
        request = dataclasses.replace(request, held_lock_keys=held_lock_keys)
    h._merge_store.record(request)
    return request.request_id


#: The merge worker's shutdown outcome. Spelled out: importing the lane's
#: constant would make this file, and so every file importing it, lane-importing.
MERGE_WORKER_SHUTDOWN_OUTCOME = SimpleNamespace(
    status='blocked', reason='Merge worker shutting down',
    block_category=SimpleNamespace(value='merge_error'),
    failure_category=None, failure_cause_hint=None,
)


#: A content conflict and a merge-screen block, spelled out for the same reason.
#: ``EscalationCategory`` values equal the lane's ``MergeBlockCategory`` members.
CONTENT_CONFLICT_OUTCOME = SimpleNamespace(
    status='conflict', reason='rebase conflict with main',
    block_category=EscalationCategory.MERGE_ERROR,
    failure_category=None, failure_cause_hint=None, merge_sha=None,
)
MERGE_SCREEN_OUTCOME = SimpleNamespace(
    status='blocked', reason='merge screen refused the branch',
    block_category=EscalationCategory.MERGE_SCREEN,
    failure_category=None, failure_cause_hint=None, merge_sha=None,
)


def recovered_request(
    task_id: str, *, task_files: list[str] | None = None,
    route: str = 'restart-recovery', held_lock_keys: tuple[str, ...] = (),
) -> SimpleNamespace:
    """A merge request of task *task_id* as step 1c0a recovers it, its outcome unset.

    *route* is the door it entered by and *held_lock_keys* the lock keys it
    recorded as taken for the task at intake.
    """
    return SimpleNamespace(
        task_id=task_id, request_id=f'mr-recovered-{task_id}',
        branch=SimpleNamespace(bare_id=task_id), task_files=task_files,
        route=route, held_lock_keys=held_lock_keys,
        result=asyncio.get_running_loop().create_future(),
    )


def lock_keys(h: Harness, files: list[str], task_id: str) -> tuple[str, ...]:
    """The sorted lock keys *h*'s config derives for task *task_id* declaring *files*."""
    return tuple(sorted(derive_modules(files, h.config.lock_depth, task_id=task_id)))


def event_data(store: EventStore, name: str, task_id: str) -> list[dict]:
    """The ``data`` of every *name* event *store* holds for task *task_id*, in order."""
    return [e['data'] for e in store.fetch_events_by_type(name) if e['task_id'] == task_id]


def held_by_task(scheduler: Scheduler) -> Mapping[str, tuple[str, ...]]:
    """``held_by_task`` of *scheduler*'s live state snapshot."""
    return scheduler.get_state_snapshot().held_by_task


def held_by_task_on_disk(h: Harness) -> Mapping[str, tuple[str, ...]]:
    """``held_by_task`` of the snapshot file ``get_scheduler_state`` reads."""
    path = scheduler_state_json(h.config.project_root)
    return SchedulerStateSnapshot.from_json(json.loads(path.read_text())).held_by_task


def escalation_queue(h: Harness) -> EscalationQueue:
    """*h*'s escalation queue, which its escalation server's start built."""
    assert h._escalation_queue is not None
    return h._escalation_queue


class QueuedRequest(Protocol):
    """What a test settles of a queued ``MergeRequest``: its outcome future.

    A Protocol, because naming ``MergeRequest`` would make this file lane-importing.
    """

    @property
    def result(self) -> asyncio.Future[Any]: ...


def take_queued_request(h: Harness) -> QueuedRequest:
    """Take the next request off *h*'s merge queue, whose loop is not running; the request."""
    return h._merge_queue.get_nowait()


async def dispatch_all(scheduler: Scheduler) -> list[str]:
    """Dispatch from *scheduler* until it offers nothing (at most three); the task ids."""
    dispatched: list[str] = []
    for _ in range(3):
        assignment = await scheduler.acquire_next()
        if assignment is None:
            break
        dispatched.append(assignment.task_id)
    return dispatched


async def recover_requests(h: Harness, *requests: SimpleNamespace) -> dict:
    """Run step 1c0a with the journal recovering exactly *requests*; its report."""
    report = {
        'recovered': len(requests), 'dropped': 0, 'coalesced': 0,
        'requests': list(requests), 'journal_corrupt': False,
    }
    with patch('orchestrator.harness.recover_pending_merges', AsyncMock(return_value=report)):
        return await h._recover_pending_merges()


async def recovered_from_journal(h: Harness) -> list[QueuedRequest]:
    """Run step 1c0a for real over *h*'s merge journal; the requests it queued."""
    return (await h._recover_pending_merges())['requests']


async def run_startup_steps(h: Harness, *steps: str) -> None:
    """Await *h*'s startup-table steps named *steps* (``STUBBED_STEPS`` names), in that order."""
    attrs = dict(STUBBED_STEPS)
    unknown = [step for step in steps if step not in attrs]
    if unknown:
        raise ValueError(f'not startup-table steps: {unknown}')
    for step in steps:
        result = getattr(h, attrs[step])()
        if attrs[step] not in SYNC_STEPS:
            await result


async def drain_background_tasks(h: Harness) -> None:
    """Await the background work *h* has scheduled, such as a recovered outcome's settle."""
    await asyncio.sleep(0)
    await asyncio.gather(*h._background_tasks)


async def drain_until_settled(h: Harness, *, rounds: int = 10) -> None:
    """Await *h*'s background work until a round schedules nothing new.

    A settle may schedule more work, such as a snapshot flush, so one drain is
    not always enough. Fails the test when work is still pending after *rounds*.
    """
    for _ in range(rounds):
        await drain_background_tasks(h)
        await asyncio.sleep(0)
        if all(task.done() for task in h._background_tasks):
            return
    pending = [task for task in h._background_tasks if not task.done()]
    raise AssertionError(f'background work still pending after {rounds} drains: {pending}')


async def merged_outcome(h: Harness, future: asyncio.Future[Any], *, label: str) -> Any:
    """Run *h*'s real merge worker until *future* resolves, then settle; the outcome.

    *future* is a queued request's outcome future, and *label* names the wait
    in the message a give-up fails the test with. The background work the
    outcome scheduled is settled both while the worker runs and after it stops.
    """
    worker = h._merge_worker
    assert worker is not None
    async with running_merge_worker(worker):
        outcome = await wait_responsive(
            asyncio.shield(future), timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=label,
        )
        await drain_until_settled(h)
    await drain_until_settled(h)
    return outcome


@dataclasses.dataclass(frozen=True)
class RejoinScene:
    """One start of the merge-lane harness over a real Scheduler whose task store applies its writes.

    The task store, event store and override store outlive a :meth:`restarted` scene,
    as the fused-memory server and runs.db outlive an orchestrator restart. Each
    start's Harness has its own run id, ``run-rejoin-<start>``, so a restart
    carries a new claimant-lease identity.
    """

    make: HarnessMaker
    harness: Harness
    scheduler: Scheduler
    session: AppliedWritesTaskStoreSession
    store: EventStore
    overrides: OverrideStore
    start: int

    async def restarted(self, *, real_steps: frozenset[str] = frozenset()) -> RejoinScene:
        """The next start: a fresh Harness and Scheduler over the same stores, the journal kept.

        *real_steps* names the ``STUBBED_STEPS`` steps the new Harness keeps real.
        """
        return await _start(
            self.make, self.session, self.store, self.overrides,
            start=self.start + 1, real_steps=real_steps,
        )


async def rejoin_scene(
    tmp_path: Path, rows: list[dict], *, pinned: tuple[str, ...] = (),
    real_steps: frozenset[str] = frozenset(), merge_verifier: FakeVerifier | None = None,
) -> RejoinScene:
    """A harness with a real merge worker over a task store holding *rows*; *pinned* are pinned.

    *real_steps* names the ``STUBBED_STEPS`` steps the Harness keeps real;
    *merge_verifier* is ``merge_lane_harness_factory``'s.
    """
    make = merge_lane_harness_factory(tmp_path, merge_verifier=merge_verifier)
    overrides = OverrideStore(tmp_path / 'overrides.db')
    session = AppliedWritesTaskStoreSession(rows)
    store = EventStore(tmp_path / 'runs.db', 'run-rejoin')
    scene = await _start(make, session, store, overrides, start=1, real_steps=real_steps)
    for task_id in pinned:
        overrides.set_override(str(scene.harness.config.project_root), task_id, pinned=True)
    return scene


async def _start(
    make: HarnessMaker, session: AppliedWritesTaskStoreSession,
    store: EventStore, overrides: OverrideStore, *, start: int, real_steps: frozenset[str],
) -> RejoinScene:
    h = make(real_steps=real_steps)
    h._run_id = f'run-rejoin-{start}'
    h.config.psi_admission = PsiAdmissionConfig(enabled=False)
    h.event_store = store
    scheduler = Scheduler(
        h.config, event_store=store, override_store=overrides, mcp_session=session,
    )
    await start_real_merge_worker(h, scheduler)
    return RejoinScene(make, h, scheduler, session, store, overrides, start)
