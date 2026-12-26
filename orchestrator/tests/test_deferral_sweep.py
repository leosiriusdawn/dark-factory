"""The deferral sweep: its pure decision table, and its passes against a real fused-memory."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from collections.abc import AsyncIterator, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _live_fused_memory import FakeClock, LiveFusedMemory
from escalation.queue import EscalationQueue
from shared.mcp_envelope import parse_tool_result
from shared.process_identity import Liveness, ProcessIdentity
from shared.task_deferral import (
    CarriedByDeferral,
    DeferralKind,
    HeldBySessionDeferral,
    InvalidRecord,
    LapseCause,
    LegacyUnknownDeferral,
    PlanningDeferral,
    UntilConditionDeferral,
    UntilEscalationDeferral,
    needs_human,
    parse_record,
    parse_utc_timestamp,
)
from shared.task_statuses import TaskStatus

from orchestrator.config import FusedMemoryConfig, OrchestratorConfig, PsiAdmissionConfig
from orchestrator.deferral_sweep import (
    DeferralTaskStore,
    Flip,
    Hold,
    Notify,
    PassReport,
    SurfaceReason,
    SweepContext,
    SweepMemory,
    decide,
    run_deferral_sweep_pass,
)
from orchestrator.event_store import EventStore, EventType
from orchestrator.pause_policy import PauseClass
from orchestrator.scheduler import Scheduler, SetTaskStatusRejected

NOW = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
STAMPED = NOW - timedelta(hours=1)
HOLDER = ProcessIdentity(pid=4242, start_ticks=7, boot_id='0f1e2d3c-boot', host='fixture-host')
GRACE_SECS = 600


def _until(expires_at: datetime | None) -> UntilConditionDeferral:
    return UntilConditionDeferral(
        condition='the carrier lands', expires_at=expires_at, deferred_at=STAMPED, stamped_at=STAMPED,
    )


def _held() -> HeldBySessionDeferral:
    return HeldBySessionDeferral(
        holder=HOLDER, grace_secs=GRACE_SECS, deferred_at=STAMPED, stamped_at=STAMPED,
    )


_ONE_RECORD_PER_KIND = {
    DeferralKind.CARRIED_BY: CarriedByDeferral(carrier_task_id=7, deferred_at=STAMPED, stamped_at=STAMPED),
    DeferralKind.UNTIL_CONDITION: _until(None),
    DeferralKind.HELD_BY_SESSION: _held(),
    DeferralKind.PLANNING: PlanningDeferral(deferred_at=STAMPED, stamped_at=STAMPED),
    DeferralKind.LEGACY_UNKNOWN: LegacyUnknownDeferral(deferred_at=None, stamped_at=STAMPED),
    DeferralKind.UNTIL_ESCALATION: UntilEscalationDeferral(
        escalation_id='esc-1-1', deferred_at=STAMPED, stamped_at=STAMPED,
    ),
}


def _decide(record, *, liveness=None, dead_since=None, merge_in_flight=False):
    return decide(record, NOW, liveness, dead_since, merge_in_flight)


class TestDecide:
    """plans/deferral-flip-condition-prd.md decision 7, as one pure table."""

    @pytest.mark.parametrize('kind', list(DeferralKind), ids=lambda k: k.value)
    def test_decide_is_total_over_every_kind(self, kind):
        assert isinstance(_decide(_ONE_RECORD_PER_KIND[kind]), Hold | Notify | Flip)

    @pytest.mark.parametrize(
        'expires_at', [NOW, NOW - timedelta(seconds=1)], ids=['at-now', 'past'],
    )
    def test_an_expired_until_condition_flips(self, expires_at):
        assert _decide(_until(expires_at)) == Flip(LapseCause.EXPIRED)

    @pytest.mark.parametrize(
        'expires_at', [NOW + timedelta(seconds=1), None], ids=['future', 'absent'],
    )
    def test_an_unexpired_until_condition_holds_quietly(self, expires_at):
        assert _decide(_until(expires_at)) == Hold()

    def test_a_holder_first_seen_dead_is_notified_with_its_release_time(self):
        decision = _decide(_held(), liveness=Liveness.DEAD, dead_since=None)
        assert decision == Notify(release_at=NOW + timedelta(seconds=GRACE_SECS))

    def test_a_holder_dead_within_its_grace_is_notified(self):
        dead_since = NOW - timedelta(seconds=GRACE_SECS - 1)
        decision = _decide(_held(), liveness=Liveness.DEAD, dead_since=dead_since)
        assert decision == Notify(release_at=dead_since + timedelta(seconds=GRACE_SECS))

    @pytest.mark.parametrize(
        ('merge_in_flight', 'expected'),
        [
            (False, Flip(LapseCause.HOLDER_LOST)),
            (True, Hold(surface=SurfaceReason.MERGE_IN_FLIGHT)),
            (None, Hold(surface=SurfaceReason.MERGE_UNREADABLE)),
        ],
        ids=['no-merge', 'merge-in-flight', 'merge-unreadable'],
    )
    def test_a_holder_dead_past_its_grace_flips_unless_the_merge_lane_holds_it(
        self, merge_in_flight, expected,
    ):
        dead_since = NOW - timedelta(seconds=GRACE_SECS)
        decision = _decide(
            _held(), liveness=Liveness.DEAD, dead_since=dead_since, merge_in_flight=merge_in_flight,
        )
        assert decision == expected

    def test_a_live_holder_holds_quietly_however_old_the_hold(self):
        record = _held().model_copy(update={'stamped_at': NOW - timedelta(days=7)})
        assert _decide(record, liveness=Liveness.ALIVE) == Hold()

    @pytest.mark.parametrize(
        ('liveness', 'surface'),
        [(None, SurfaceReason.LIVENESS_UNKNOWN), (Liveness.OTHER_HOST, SurfaceReason.OTHER_HOST)],
        ids=['unreadable', 'other-host'],
    )
    def test_a_holder_the_sweep_cannot_judge_is_surfaced(self, liveness, surface):
        assert _decide(_held(), liveness=liveness) == Hold(surface=surface)

    @pytest.mark.parametrize(
        'record', [None, InvalidRecord('kind: unknown')], ids=['unrecorded', 'invalid'],
    )
    def test_an_unrecorded_or_invalid_hold_is_surfaced(self, record):
        assert _decide(record) == Hold(surface=SurfaceReason.INVALID_RECORD)

    @pytest.mark.parametrize(
        'kind',
        [
            DeferralKind.CARRIED_BY,
            DeferralKind.PLANNING,
            DeferralKind.LEGACY_UNKNOWN,
            DeferralKind.UNTIL_ESCALATION,
        ],
        ids=lambda k: k.value,
    )
    def test_a_hold_the_sweep_never_ends_holds_quietly(self, kind):
        assert _decide(_ONE_RECORD_PER_KIND[kind]) == Hold()

    def test_an_escalation_hold_still_holds_quietly_two_months_on(self):
        record = _ONE_RECORD_PER_KIND[DeferralKind.UNTIL_ESCALATION]
        later = NOW + timedelta(days=60)
        assert decide(record, later, None, None, False) == Hold()


# --- The live rig --------------------------------------------------------------

PROJECT_ID = 'deferral_sweep_fixture'
SWEEP_AGENT = 'orchestrator-deferral-sweep'
_TOOL_TIMEOUT_S = 30.0
_SCHEDULER_CLOSE_TIMEOUT_S = 5.0


@dataclass
class SweepRig:
    """A real Scheduler over a live fused-memory, a real queue and event store, and a fake clock.

    tasks is the port the pass reads and writes through: the Scheduler unless a
    test wraps it. held is what merge_held answers; merge_raises makes it raise.
    """

    root: Path
    server: LiveFusedMemory
    scheduler: Scheduler
    queue: EscalationQueue
    events: EventStore
    clock: FakeClock
    worktree_base: Path
    session_root: Path
    memory: SweepMemory = field(default_factory=SweepMemory)
    tasks: DeferralTaskStore | None = None
    held: frozenset[str] = frozenset()
    merge_raises: bool = False
    with_queue: bool = True

    def merge_held(self) -> frozenset[str]:
        if self.merge_raises:
            raise RuntimeError('the merge lane could not be read')
        return self.held

    def context(self) -> SweepContext:
        return SweepContext(
            tasks=self.scheduler if self.tasks is None else self.tasks,
            queue=self.queue if self.with_queue else None,
            events=self.events,
            merge_held=self.merge_held,
            project_id=PROJECT_ID,
            claimant_ttl=timedelta(seconds=self.scheduler.config.claimant_liveness_ttl_secs),
            flip_failure_streak=self.scheduler.config.deferral_flip_failure_streak,
            worktree_base=self.worktree_base,
            branch_prefix='task/',
            session_root=self.session_root,
            filing_claimant_run_id=None,
        )

    async def sweep(self) -> PassReport:
        return await run_deferral_sweep_pass(self.memory, self.context(), now=self.clock())

    async def call(self, tool: str, **arguments: Any) -> dict[str, Any]:
        reply = await self.scheduler.dispatch_tool(tool, arguments, timeout=_TOOL_TIMEOUT_S)
        payload, err = parse_tool_result(reply, None, dict)
        if not isinstance(payload, dict):
            raise AssertionError(f'{tool} returned no payload: {err}')
        return payload

    async def call_ok(self, tool: str, **arguments: Any) -> dict[str, Any]:
        reply = await self.call(tool, **arguments)
        if 'error' in reply or reply.get('success') is False:
            raise AssertionError(f'{tool} refused: {reply}')
        return reply

    async def task(self, task_id: str) -> dict[str, Any]:
        return await self.call_ok('get_task', id=task_id, project_root=str(self.root))

    async def new_task(self, title: str, *, status: str = 'pending') -> str:
        added = await self.server.run(self.server.backend.add_task(
            project_root=str(self.root), title=title, priority='medium',
            metadata=json.dumps({}), status=status,
        ))
        return str(added['id'])

    async def defer(self, task_id: str, deferral: dict[str, Any]) -> dict[str, Any]:
        """Enter (or re-stamp) a deferral through the real gate; the stored record."""
        reply = await self.call_ok(
            'set_task_status', id=task_id, status='deferred', project_root=str(self.root),
            deferral=deferral,
        )
        return reply['deferral']

    async def until_condition(self, title: str, *, expires_in: timedelta) -> tuple[str, dict[str, Any]]:
        task_id = await self.new_task(title)
        record = await self.defer(task_id, until_condition_request(datetime.now(UTC) + expires_in))
        return task_id, record

    async def held_by(self, title: str, holder_pid: int) -> tuple[str, dict[str, Any]]:
        task_id = await self.new_task(title)
        record = await self.defer(task_id, {
            'kind': 'held_by_session', 'holder_pid': holder_pid, 'grace_secs': GRACE_SECS,
        })
        return task_id, record

    def pass_expiry(self, *records: dict[str, Any]) -> None:
        """Set the clock one second past the latest of *records*' expires_at."""
        latest = max(parse_utc_timestamp(record['expires_at']) for record in records)
        self.clock.set(latest + timedelta(seconds=1))

    def expired_events(self) -> list[dict]:
        return self.events.fetch_events_by_type(EventType.deferral_expired)

    def pass_events(self) -> list[dict]:
        return self.events.fetch_events_by_type(EventType.deferral_sweep_pass)


def until_condition_request(expires_at: datetime, condition: str = 'the carrier lands') -> dict[str, Any]:
    return {'kind': 'until_condition', 'condition': condition, 'expires_at': expires_at.isoformat()}


def _scheduler(root: Path, url: str, clock: FakeClock, state_dir: Path) -> Scheduler:
    config = OrchestratorConfig(
        project_root=root,
        fused_memory=FusedMemoryConfig(url=url, project_id=PROJECT_ID),
        max_per_module=1,
        psi_admission=PsiAdmissionConfig(enabled=False),
    )
    scheduler = Scheduler(
        config,
        event_store=EventStore(state_dir / 'scheduler-events.db', run_id='deferral-sweep-scheduler'),
        wall_time_source=clock,
        time_source=clock.timestamp,
    )
    scheduler.finish_startup()
    return scheduler


@pytest_asyncio.fixture
async def rig(tmp_path: Path) -> AsyncIterator[SweepRig]:
    root = seed_repo(tmp_path / PROJECT_ID).resolve()
    state_dir = tmp_path / 'fused-memory-state'
    state_dir.mkdir()
    server = LiveFusedMemory(root, state_dir)
    clock = FakeClock(datetime.now(UTC).replace(microsecond=0))
    worktree_base = tmp_path / 'worktrees'
    worktree_base.mkdir()
    session_root = tmp_path / 'sessions'
    session_root.mkdir()
    opened = SweepRig(
        root=root,
        server=server,
        scheduler=_scheduler(root, server.url, clock, state_dir),
        queue=EscalationQueue(tmp_path / 'escalations'),
        events=EventStore(tmp_path / 'events.db', run_id='deferral-sweep'),
        clock=clock,
        worktree_base=worktree_base,
        session_root=session_root,
    )
    try:
        await server.start(lambda: opened.call('get_tasks', project_root=str(root)))
        yield opened
    finally:
        try:
            await asyncio.wait_for(opened.scheduler.aclose(), timeout=_SCHEDULER_CLOSE_TIMEOUT_S)
        finally:
            server.stop()


class RecordingTasks:
    """The rig's Scheduler as the pass's port, recording every status write the pass makes."""

    def __init__(self, inner: Scheduler) -> None:
        self.inner = inner
        self.writes: list[dict[str, Any]] = []

    @property
    def is_paused(self) -> bool:
        return self.inner.is_paused

    async def get_tasks(
        self, *, statuses: Iterable[str] | None, distinguish_failure: Literal[True],
    ) -> list[dict] | None:
        return await self.inner.get_tasks(statuses=statuses, distinguish_failure=distinguish_failure)

    async def set_task_status(
        self, task_id: str, status: TaskStatus, *,
        agent_id: str | None, client_op_id: str | None, expected_stamped_at: str | None,
    ) -> dict | None:
        self.writes.append({
            'task_id': task_id, 'status': status, 'agent_id': agent_id,
            'client_op_id': client_op_id, 'expected_stamped_at': expected_stamped_at,
        })
        return await self.inner.set_task_status(
            task_id, status, agent_id=agent_id, client_op_id=client_op_id,
            expected_stamped_at=expected_stamped_at,
        )


class RestampingAfterRead(RecordingTasks):
    """Reads the real rows, then re-stamps one of them through the live server before returning."""

    def __init__(self, rig: SweepRig, task_id: str, restamp: dict[str, Any]) -> None:
        super().__init__(rig.scheduler)
        self._rig = rig
        self._task_id = task_id
        self._restamp = restamp

    async def get_tasks(
        self, *, statuses: Iterable[str] | None, distinguish_failure: Literal[True],
    ) -> list[dict] | None:
        rows = await super().get_tasks(statuses=statuses, distinguish_failure=distinguish_failure)
        await self._rig.defer(self._task_id, self._restamp)
        return rows


class UnreadableTasks(RecordingTasks):
    async def get_tasks(
        self, *, statuses: Iterable[str] | None, distinguish_failure: Literal[True],
    ) -> list[dict] | None:
        return None


class PreDeferralServer(RecordingTasks):
    """A server that predates the deferral gate: a landed write echoes no deferral_cleared."""

    async def set_task_status(
        self, task_id: str, status: TaskStatus, *,
        agent_id: str | None, client_op_id: str | None, expected_stamped_at: str | None,
    ) -> dict | None:
        self.writes.append({'task_id': task_id, 'status': status})
        return {'success': True}


def _streak_of(memory: SweepMemory, task_id: str) -> int:
    streak = memory.streaks.get(task_id)
    return 0 if streak is None else streak.failures


@pytest.mark.asyncio
@pytest.mark.medium
@pytest.mark.real_mcp_session
@pytest.mark.usefixtures('code_default_config')
class TestExpiry:
    """Rows 15 and 17, the claimant skip, a failed read and a pre-gate server."""

    async def test_an_expired_condition_is_released_to_pending_with_one_event(self, rig: SweepRig):
        task_id, record = await rig.until_condition('expires', expires_in=timedelta(hours=1))
        rig.tasks = recording = RecordingTasks(rig.scheduler)
        rig.pass_expiry(record)

        report = await rig.sweep()

        task = await rig.task(task_id)
        assert task['status'] == 'pending'
        assert 'deferral' not in (task.get('metadata') or {})
        assert rig.queue.get_pending() == []
        [event] = rig.expired_events()
        assert event['task_id'] == task_id
        assert event['data'] == {
            'task_id': task_id, 'kind': 'until_condition', 'cause': 'expired', 'record': record,
        }
        assert report.flipped == 1
        [write] = recording.writes
        assert write['agent_id'] == SWEEP_AGENT
        assert write['client_op_id'] == f'deferral-flip:{PROJECT_ID}:{task_id}:{record["stamped_at"]}'
        assert write['expected_stamped_at'] == record['stamped_at']

    async def test_a_restamp_racing_the_flip_wins_and_is_a_benign_skip(self, rig: SweepRig):
        task_id, record = await rig.until_condition('races', expires_in=timedelta(hours=1))
        restamp = until_condition_request(datetime.now(UTC) + timedelta(days=2), 'a new condition')
        rig.tasks = racing = RestampingAfterRead(rig, task_id, restamp)
        rig.pass_expiry(record)

        report = await rig.sweep()

        assert [write['expected_stamped_at'] for write in racing.writes] == [record['stamped_at']]
        task = await rig.task(task_id)
        assert task['status'] == 'deferred'
        assert task['metadata']['deferral']['condition'] == 'a new condition'
        assert report.failed == 0
        assert report.flipped == 0
        assert _streak_of(rig.memory, task_id) == 0

    async def test_a_row_with_a_live_claimant_is_held(self, rig: SweepRig):
        task_id, record = await rig.until_condition('claimed', expires_in=timedelta(hours=1))
        rig.pass_expiry(record)
        await rig.scheduler.set_task_claimant(
            task_id, claimant_run_id='run-live', heartbeat_at=rig.clock().isoformat(),
        )

        report = await rig.sweep()

        assert (await rig.task(task_id))['status'] == 'deferred'
        assert report.flipped == 0

    async def test_a_row_whose_claimant_heartbeat_is_stale_is_released(self, rig: SweepRig):
        task_id, record = await rig.until_condition('stale claim', expires_in=timedelta(hours=1))
        rig.pass_expiry(record)
        ttl = timedelta(seconds=rig.scheduler.config.claimant_liveness_ttl_secs)
        await rig.scheduler.set_task_claimant(
            task_id, claimant_run_id='run-dead',
            heartbeat_at=(rig.clock() - ttl - timedelta(seconds=1)).isoformat(),
        )

        report = await rig.sweep()

        assert (await rig.task(task_id))['status'] == 'pending'
        assert report.flipped == 1

    async def test_a_failed_read_counts_failed_and_writes_nothing(self, rig: SweepRig):
        task_id, record = await rig.until_condition('unread', expires_in=timedelta(hours=1))
        rig.tasks = unreadable = UnreadableTasks(rig.scheduler)
        rig.pass_expiry(record)

        report = await rig.sweep()

        assert (report.failed, report.evaluated) == (1, 0)
        assert unreadable.writes == []
        assert (await rig.task(task_id))['status'] == 'deferred'

    async def test_a_server_without_the_echo_stops_the_passs_flips(self, rig: SweepRig):
        first, first_record = await rig.until_condition('first', expires_in=timedelta(hours=1))
        second, second_record = await rig.until_condition('second', expires_in=timedelta(hours=1))
        rig.tasks = stale = PreDeferralServer(rig.scheduler)
        rig.pass_expiry(first_record, second_record)

        report = await rig.sweep()

        assert [write['task_id'] for write in stale.writes] == [first]
        assert dict(report.surfaced) == {first: SurfaceReason.ECHO_MISSING}
        assert (await rig.task(second))['status'] == 'deferred'


# --- Holders, with real processes -------------------------------------------------


class ClaudeHolder:
    """A real process whose /proc/<pid>/comm reads 'claude'; kill() makes it DEAD."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir()
        binary = directory / 'claude'
        sleep = shutil.which('sleep')
        assert sleep is not None, 'the holder fixtures need a sleep binary on PATH'
        shutil.copy(sleep, binary)
        binary.chmod(0o755)
        self._process = subprocess.Popen(
            [str(binary), '600'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    @property
    def pid(self) -> int:
        return self._process.pid

    def kill(self) -> None:
        if self._process.poll() is None:
            self._process.kill()
        self._process.wait()


@pytest.fixture
def claude_holder(tmp_path: Path) -> Iterator[ClaudeHolder]:
    holder = ClaudeHolder(tmp_path / 'holder')
    try:
        yield holder
    finally:
        holder.kill()


def _sentinel(record: dict[str, Any]) -> str:
    holder = record['holder']
    return (
        f"deferral-holder:{holder['host']}:{holder['boot_id'][:8]}:"
        f"{holder['pid']}:{holder['start_ticks']}"
    )


def _holder_lost_events(rig: SweepRig) -> list[dict]:
    return [event for event in rig.expired_events() if event['data']['cause'] == 'holder_lost']


@pytest.mark.asyncio
@pytest.mark.medium
@pytest.mark.real_mcp_session
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.spawns_agent_cli
class TestHolders:
    """Rows 13, 14 and 20, and the notice filed before any holder_lost flip."""

    async def _two_rows_of_a_dead_holder(
        self, rig: SweepRig, holder: ClaudeHolder,
    ) -> tuple[str, str, dict[str, Any]]:
        with_worktree, record = await rig.held_by('has a worktree', holder.pid)
        without_worktree, _ = await rig.held_by('has none', holder.pid)
        (rig.worktree_base / with_worktree).mkdir()
        holder.kill()
        return with_worktree, without_worktree, record

    async def test_a_dead_holder_is_noticed_once_and_its_rows_released_after_grace(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        with_worktree, without_worktree, record = await self._two_rows_of_a_dead_holder(
            rig, claude_holder,
        )
        first_seen_dead = rig.clock()

        report = await rig.sweep()

        [notice] = rig.queue.get_pending()
        assert notice.level == 2
        assert notice.severity == 'info'
        assert notice.category == 'deferral_holder_lost'
        assert notice.agent_role == SWEEP_AGENT
        assert notice.task_id == _sentinel(record)
        assert notice.id.startswith('esc-deferral-holder-')
        assert 'informational' in notice.summary.lower()
        release_at = first_seen_dead + timedelta(seconds=GRACE_SECS)
        assert f'pid {claude_holder.pid}' in notice.detail
        assert f'task {with_worktree}' in notice.detail
        assert f'task {without_worktree}' in notice.detail
        assert release_at.isoformat() in notice.detail
        assert str(rig.worktree_base / with_worktree) in notice.detail
        assert f'task/{with_worktree}' in notice.detail
        assert str(rig.worktree_base / without_worktree) not in notice.detail
        assert f'task/{without_worktree}' not in notice.detail
        assert report.notified == 1
        for task_id in (with_worktree, without_worktree):
            assert (await rig.task(task_id))['status'] == 'deferred'

        rig.clock.set(first_seen_dead + timedelta(seconds=GRACE_SECS - 1))
        report = await rig.sweep()

        assert (report.flipped, report.notified) == (0, 0)
        assert len(rig.queue.get_by_task(_sentinel(record))) == 1
        for task_id in (with_worktree, without_worktree):
            assert (await rig.task(task_id))['status'] == 'deferred'

        rig.clock.set(first_seen_dead + timedelta(seconds=GRACE_SECS + 1))
        report = await rig.sweep()

        assert report.flipped == 2
        for task_id in (with_worktree, without_worktree):
            assert (await rig.task(task_id))['status'] == 'pending'
        assert sorted(event['task_id'] for event in _holder_lost_events(rig)) == sorted(
            [with_worktree, without_worktree],
        )
        assert len(rig.queue.get_by_task(_sentinel(record))) == 1

    async def test_a_live_holder_is_never_noticed_released_or_surfaced(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        task_id, record = await rig.held_by('held for a week', claude_holder.pid)
        other_id, _ = await rig.held_by('also held', claude_holder.pid)

        for _ in range(7):
            rig.clock.advance(timedelta(days=1).total_seconds())
            report = await rig.sweep()
            assert (report.flipped, report.notified, report.failed) == (0, 0, 0)
            assert dict(report.surfaced) == {}

        for held in (task_id, other_id):
            assert (await rig.task(held))['status'] == 'deferred'
        assert rig.queue.get_pending() == []
        assert rig.queue.get_by_task(_sentinel(record)) == []
        assert needs_human(
            parse_record(record), rig.clock(), None, Liveness.ALIVE, escalation=None,
        ) is None

    async def test_a_restarted_sweep_files_no_second_notice_and_restarts_the_grace(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        with_worktree, without_worktree, record = await self._two_rows_of_a_dead_holder(
            rig, claude_holder,
        )
        await rig.sweep()
        [notice] = rig.queue.get_pending()
        rig.queue.resolve(
            notice.id, 'read', resolved_by='test', resolution_class='benign',
            resolution_action='close_only',
        )
        assert rig.queue.get_pending() == []

        rig.queue = EscalationQueue(rig.queue.queue_dir)
        rig.memory = SweepMemory()
        rig.clock.advance(GRACE_SECS / 2)
        restarted_at = rig.clock()
        report = await rig.sweep()

        assert report.notified == 0
        assert rig.queue.get_pending() == []
        assert [esc.id for esc in rig.queue.get_by_task(_sentinel(record))] == [notice.id]

        rig.clock.set(restarted_at + timedelta(seconds=GRACE_SECS - 1))
        report = await rig.sweep()

        assert report.flipped == 0
        for task_id in (with_worktree, without_worktree):
            assert (await rig.task(task_id))['status'] == 'deferred'

        rig.clock.set(restarted_at + timedelta(seconds=GRACE_SECS + 1))
        report = await rig.sweep()

        assert report.flipped == 2
        for task_id in (with_worktree, without_worktree):
            assert (await rig.task(task_id))['status'] == 'pending'
        assert rig.queue.get_pending() == []

    async def test_no_queue_withholds_a_holder_lost_flip_but_not_an_expiry(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        held_id, _ = await rig.held_by('held', claude_holder.pid)
        expiring_id, expiring = await rig.until_condition('expires', expires_in=timedelta(hours=1))
        claude_holder.kill()
        rig.with_queue = False
        await rig.sweep()

        rig.pass_expiry(expiring)
        report = await rig.sweep()

        assert (await rig.task(held_id))['status'] == 'deferred'
        assert (await rig.task(expiring_id))['status'] == 'pending'
        assert report.failed == 1
        assert report.flipped == 1
        assert _holder_lost_events(rig) == []


class RefusingOneFlip(RecordingTasks):
    """The rig's Scheduler, except that one task's status write is refused by a gate."""

    def __init__(self, inner: Scheduler, refused_task_id: str) -> None:
        super().__init__(inner)
        self._refused = refused_task_id

    async def set_task_status(
        self, task_id: str, status: TaskStatus, *,
        agent_id: str | None, client_op_id: str | None, expected_stamped_at: str | None,
    ) -> dict | None:
        if task_id != self._refused:
            return await super().set_task_status(
                task_id, status, agent_id=agent_id, client_op_id=client_op_id,
                expected_stamped_at=expected_stamped_at,
            )
        self.writes.append({'task_id': task_id, 'status': status})
        raise SetTaskStatusRejected(task_id, 'some_gate', 'refused by the fixture gate')

    def writes_for(self, task_id: str) -> int:
        return sum(1 for write in self.writes if write['task_id'] == task_id)


@pytest.mark.asyncio
@pytest.mark.medium
@pytest.mark.real_mcp_session
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.spawns_agent_cli
class TestGuards:
    """Rows 16 and 18: a paused scheduler, and the merge lane's custody."""

    async def _past_grace(self, rig: SweepRig, holder: ClaudeHolder, *titles: str) -> list[str]:
        task_ids = [(await rig.held_by(title, holder.pid))[0] for title in titles]
        holder.kill()
        first_seen_dead = rig.clock()
        await rig.sweep()
        rig.clock.set(first_seen_dead + timedelta(seconds=GRACE_SECS + 1))
        return task_ids

    async def test_a_paused_scheduler_is_noticed_and_released_only_after_resume(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        task_id, _ = await rig.held_by('paused', claude_holder.pid)
        claude_holder.kill()
        rig.scheduler.pause('test', PauseClass.OPERATOR)
        first_seen_dead = rig.clock()

        await rig.sweep()

        [notice] = rig.queue.get_pending()
        assert 'will be released when the scheduler resumes' in notice.detail

        rig.clock.set(first_seen_dead + timedelta(seconds=GRACE_SECS + 1))
        report = await rig.sweep()

        assert (report.would_flip, report.flipped) == (1, 0)
        assert (await rig.task(task_id))['status'] == 'deferred'

        rig.scheduler.resume(PauseClass.OPERATOR)
        report = await rig.sweep()

        assert (report.would_flip, report.flipped) == (0, 1)
        assert (await rig.task(task_id))['status'] == 'pending'

    async def test_a_row_the_merge_lane_holds_is_kept_and_its_neighbour_released(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        in_merge, free = await self._past_grace(rig, claude_holder, 'in merge', 'free')
        rig.held = frozenset({in_merge})

        report = await rig.sweep()

        assert dict(report.surfaced) == {in_merge: SurfaceReason.MERGE_IN_FLIGHT}
        assert (await rig.task(in_merge))['status'] == 'deferred'
        assert (await rig.task(free))['status'] == 'pending'

    async def test_an_unreadable_merge_lane_holds_a_lapsing_row_for_one_pass(
        self, rig: SweepRig, claude_holder: ClaudeHolder,
    ):
        [task_id] = await self._past_grace(rig, claude_holder, 'lapsing')
        rig.merge_raises = True

        report = await rig.sweep()

        assert dict(report.surfaced) == {task_id: SurfaceReason.MERGE_UNREADABLE}
        assert (await rig.task(task_id))['status'] == 'deferred'

        rig.merge_raises = False
        report = await rig.sweep()

        assert report.flipped == 1
        assert dict(report.surfaced) == {}
        assert (await rig.task(task_id))['status'] == 'pending'


@pytest.mark.asyncio
@pytest.mark.medium
@pytest.mark.real_mcp_session
@pytest.mark.usefixtures('code_default_config')
class TestStormAndEvents:
    """Rows 19 and 28: the failure-streak alarm and the edge-triggered pass event."""

    async def test_a_flip_refused_five_times_files_one_alarm_and_stops_until_restamped(
        self, rig: SweepRig,
    ):
        task_id, record = await rig.until_condition('refused', expires_in=timedelta(hours=1))
        rig.tasks = refusing = RefusingOneFlip(rig.scheduler, task_id)
        rig.pass_expiry(record)
        streak = rig.scheduler.config.deferral_flip_failure_streak

        for _ in range(streak - 1):
            report = await rig.sweep()
            assert report.failed == 1
            assert rig.queue.get_pending() == []

        report = await rig.sweep()

        [alarm] = rig.queue.get_pending()
        assert alarm.level == 2
        assert alarm.severity == 'urgent'
        assert alarm.agent_role == SWEEP_AGENT
        assert alarm.category == 'deferral_flip_stuck'
        assert f'task {task_id}' in alarm.summary
        assert refusing.writes_for(task_id) == streak

        for _ in range(3):
            report = await rig.sweep()
            assert (report.evaluated, report.failed) == (1, 0)
        assert refusing.writes_for(task_id) == streak
        assert len(rig.queue.get_pending()) == 1

        restamped = await rig.defer(
            task_id, until_condition_request(datetime.now(UTC) + timedelta(hours=1)),
        )
        assert restamped['stamped_at'] != record['stamped_at']
        rig.pass_expiry(restamped)

        report = await rig.sweep()

        assert refusing.writes_for(task_id) == streak + 1
        assert report.failed == 1
        assert len(rig.queue.get_pending()) == 1

    async def test_an_alarm_not_on_file_keeps_the_release_and_the_alarm_retried(
        self, rig: SweepRig,
    ):
        task_id, record = await rig.until_condition('refused', expires_in=timedelta(hours=1))
        rig.tasks = refusing = RefusingOneFlip(rig.scheduler, task_id)
        rig.pass_expiry(record)
        streak = rig.scheduler.config.deferral_flip_failure_streak
        rig.with_queue = False

        for _ in range(streak + 1):
            report = await rig.sweep()
            assert report.failed == 1
        assert refusing.writes_for(task_id) == streak + 1

        rig.with_queue = True
        report = await rig.sweep()

        [alarm] = rig.queue.get_pending()
        assert alarm.category == 'deferral_flip_stuck'
        assert refusing.writes_for(task_id) == streak + 2

        report = await rig.sweep()

        assert (report.evaluated, report.failed) == (1, 0)
        assert refusing.writes_for(task_id) == streak + 2
        assert len(rig.queue.get_pending()) == 1

    async def test_the_pass_event_fires_only_when_something_changed(self, rig: SweepRig):
        for n in range(5):
            await rig.new_task(f'unrecorded {n}', status='deferred')

        for _ in range(3):
            await rig.sweep()

        [event] = rig.pass_events()
        assert event['data'] == {
            'evaluated': 5, 'flipped': 0, 'would_flip': 0, 'notified': 0, 'surfaced': 5,
            'failed': 0,
        }

        await rig.new_task('unrecorded 5', status='deferred')
        await rig.sweep()

        events = rig.pass_events()
        assert len(events) == 2
        assert (events[-1]['data']['evaluated'], events[-1]['data']['surfaced']) == (6, 6)

        _, record = await rig.until_condition('expires', expires_in=timedelta(hours=1))
        await rig.sweep()

        assert len(rig.pass_events()) == 2

        rig.pass_expiry(record)
        await rig.sweep()

        events = rig.pass_events()
        assert len(events) == 3
        assert (events[-1]['data']['flipped'], events[-1]['data']['surfaced']) == (1, 6)
