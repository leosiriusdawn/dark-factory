"""A carried rider from its accept to its end, across the wire: the dispatch side of the riders gate.

plans/followup-riders-prd.md §4.6 rows 7b, 8, 9, 10, 10r and 10c. A real ``TaskWorkflow`` with a real
plan.json, git worktree and ``Scheduler`` drives a real fused-memory server over HTTP
(``_live_fused_memory.py``). Only the agents are scripted: each session answers through the real
plan-tools functions, and VERIFY and the reviewers pass at once. The rows a store alone can show are in
fused-memory/tests/integration/test_followup_riders.py.

A landing closes every rider stamped deliverable, so the branch must not reach the merge queue while the
store has not confirmed what the plan says of its carries. :class:`Outage` makes chosen rider tools
unreachable for the host, to show that it then waits in the pool instead.

:meth:`HostRun.agreed` is the invariant every row but the landing ends on: the store, the plan, the
host's text and the workflow's own copy of the host name the same carried riders, and the plan is
written for the text the store holds, so merge entry finds no drift.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

pytest.importorskip('fused_memory')

from _git import run
from _git_fixtures import RepoSeed, seed_repo
from _live_fused_memory import LiveFusedMemory
from _rider_plan_scene import CLEAN_REVIEW, PACKAGE_DEPTH, A, B, C
from _workflow_helpers import _make_git_ops
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY
from shared.mcp_envelope import parse_tool_result
from shared.rider_ledger import RIDER_OF_METADATA_KEY, RiderMode
from shared.session_trigger import SessionTrigger, SpawnSite
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.roles import IMPLEMENTER, AgentRole
from orchestrator.artifacts import ReviewAggregation, TaskArtifacts
from orchestrator.config import (
    FusedMemoryConfig,
    GitConfig,
    OrchestratorConfig,
    PsiAdmissionConfig,
    RidersConfig,
)
from orchestrator.event_store import EventStore, EventType
from orchestrator.mcp import plan_tools
from orchestrator.module_charter import derive_modules
from orchestrator.plan_riders import RIDERS_KEY, rider_verdicts
from orchestrator.requeue_cause import RequeueCause
from orchestrator.riders import RiderCarriesUnsettled
from orchestrator.scheduler import Scheduler, TaskAssignment
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

#: ``real_mcp_session``: every call goes to the fixture's own server, on a loopback port it picked.
pytestmark = [
    pytest.mark.medium, pytest.mark.asyncio, pytest.mark.real_mcp_session,
    pytest.mark.usefixtures('code_default_config'),
]

PROJECT_ID = 'rider_fixture'
HOST_DETAILS = 'Host details'
#: The one file each held rider is about: the first brings the host a file, the second does not.
RIDER_FILES = (C, A)
_HELD_AT = '2026-12-20T10:00:00+00:00'
_TOOL_TIMEOUT_S = 30.0
_CLOSE_TIMEOUT_S = 5.0
BLOCKING_REVIEW = ReviewAggregation(
    has_blocking_issues=True, suggestions=[], reviews={},
    blocking_issues=[{
        'reviewer': 'reviewer_comprehensive', 'severity': 'blocking', 'location': f'{A}:1',
        'category': 'missing_edge_case', 'description': 'needs a fix',
    }],
)


def _ok(answer: dict[str, Any]) -> None:
    assert answer.get('status') == 'ok', answer


@dataclass
class HostRun:
    """One dispatched host over the live server, and the two held riders in its reach.

    ``sessions`` scripts each architect session by its spawn site, and ``implement`` every implementer one.
    """

    root: Path
    worktree: Path
    server: LiveFusedMemory
    scheduler: Scheduler
    events: EventStore
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    host: int
    riders: tuple[int, int]
    sessions: dict[SpawnSite, Callable[[], None]] = field(default_factory=dict)
    implement: Callable[[], None] = lambda: None

    async def call(self, tool: str, **arguments: Any) -> dict[str, Any]:
        reply = await self.scheduler.dispatch_tool(
            tool, {'project_root': str(self.root), **arguments}, timeout=_TOOL_TIMEOUT_S,
        )
        payload, error = parse_tool_result(reply, None, dict)
        assert payload is not None and 'error' not in payload, (tool, payload, error)
        return payload

    async def row(self, task_id: int) -> dict[str, Any]:
        return await self.call('get_task', id=str(task_id))

    def plan(self) -> dict[str, Any]:
        return self.artifacts.read_plan()

    def step_ids(self) -> list[str]:
        return [step['id'] for step in self.plan()['steps']]

    async def invoke(self, role: AgentRole, *_args: Any, trigger: SessionTrigger, **_kwargs: Any) -> AgentResult:
        session = self.implement if role is IMPLEMENTER else self.sessions[trigger.site]
        session()
        return AgentResult(success=True, output='done', cost_usd=0.1, duration_ms=100, turns=2)

    def plan_steps(self, *step_ids: str, riders: dict[int, str] | None = None) -> None:
        """An architect's whole plan over A and B: *step_ids* for the host, then one step per entry of *riders*."""
        _ok(plan_tools._create_plan(self.artifacts, str(self.host), 'Host', 'analysis', [A, B]))
        for step_id in step_ids:
            _ok(plan_tools._add_plan_step(self.artifacts, step_id, 'impl', 'host work'))
        for rider, step_id in (riders or {}).items():
            _ok(plan_tools._add_plan_step(self.artifacts, step_id, 'impl', 'rider work', rider_id=str(rider)))
        _ok(plan_tools._confirm_plan(self.artifacts))

    def accept(self, *riders: int) -> None:
        for rider in riders:
            step_id = f'rider-{rider}'
            _ok(plan_tools._add_plan_step(self.artifacts, step_id, 'impl', 'rider work', rider_id=str(rider)))
            _ok(plan_tools._accept_rider(self.artifacts, str(rider), step_id))
        _ok(plan_tools._confirm_plan(self.artifacts))

    async def dispatch(self, *accepted: int) -> None:
        """PLAN: the host plans one step of its own, then accepts *accepted* of the riders it is offered."""
        self.sessions[SpawnSite.ARCHITECT_PLAN] = lambda: self.plan_steps('host-1')
        self.sessions[SpawnSite.ARCHITECT_RIDER_PASS] = lambda: self.accept(*accepted)
        assert await self.wf._plan() is WorkflowOutcome.PLANNED
        assert await self.agreed() == set(accepted)

    async def review(self, *reviews: ReviewAggregation) -> None:
        """EXECUTE to the last of *reviews*, which must pass."""
        self.wf._review = AsyncMock(side_effect=reviews or (CLEAN_REVIEW,))
        assert await self.wf._execute_verify_review_loop() is WorkflowOutcome.DONE

    async def commit(self, *files: str) -> str:
        """Commit a change to each of *files* on the host's branch; its sha."""
        for path in files:
            with (self.worktree / path).open('a') as handle:
                handle.write('# changed\n')
        await _git(self.worktree, 'add', *files)
        await _git(self.worktree, 'commit', '-q', '-m', f'work on {len(files)} file(s)')
        return await _git(self.worktree, 'rev-parse', 'HEAD')

    def finish(self, sha: str, *, leave: tuple[int, ...] = ()) -> None:
        """An implementer session that marks every pending step done at *sha*, except those of the riders in *leave*."""
        for step in self.artifacts.get_pending_steps():
            if step.get('rider_id') not in leave:
                _ok(plan_tools._mark_step_done(self.artifacts, step['id'], sha))

    async def merge(self) -> WorkflowOutcome | None:
        """MERGE: the merge phase's outcome, or None once it has queued the branch, which ends the phase here."""
        self.wf._base_commit = self.artifacts.read_base_commit()
        self.wf.merge_queue = asyncio.Queue()
        phase = asyncio.create_task(self.wf._merge_and_finalise(str(self.host)))
        queued = asyncio.create_task(self.wf.merge_queue.get())
        try:
            await asyncio.wait({phase, queued}, return_when=asyncio.FIRST_COMPLETED)
            return None if queued.done() else phase.result()
        finally:
            for task in (phase, queued):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

    async def submit(self) -> None:
        assert await self.merge() is None, 'the merge phase did not queue the branch'

    async def assert_held(self) -> None:
        """The merge phase queues nothing and sends the host back to the pool, its carries unconfirmed."""
        await self.assert_sent_back(await self.merge())

    async def assert_sent_back(self, outcome: WorkflowOutcome | None) -> None:
        assert outcome is WorkflowOutcome.REQUEUED
        report = self.wf._terminal_report
        assert report is not None
        assert report.requeue_cause == RequeueCause.RIDER_CARRIES_UNSETTLED
        assert (await self.row(self.host))['status'] == 'pending'

    async def land(self) -> str:
        """Merge the branch to main and mark the host done as the merge phase does; the merge's sha."""
        await _git(self.root, 'merge', '-q', '--no-ff', '-m', 'Merge the host', f'task/{self.host}')
        sha = await _git(self.root, 'rev-parse', 'HEAD')
        await self.scheduler.mark_done(str(self.host), kind='merged', sha=sha)
        return sha

    def land_by_another_hand(self, commit: str) -> str:
        """Put *commit* on main under a sha of its own, and answer it. Synchronous, for a scripted session."""
        subprocess.run(['git', 'cherry-pick', commit], cwd=self.root, check=True, capture_output=True)
        return subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=self.root, check=True, capture_output=True, text=True,
        ).stdout.strip()

    def report_already_done(self, sha: str) -> None:
        _ok(plan_tools._report_task_already_done(self.artifacts, sha, 'the work is on main'))

    async def dispatch_reporting_already_done(self, sha: str) -> WorkflowOutcome:
        """The next dispatch's PLAN, whose architect reports the host's work on main at *sha*."""
        self.wf.config.revalidation_skip_enabled = False
        for site in (SpawnSite.ARCHITECT_PLAN, SpawnSite.ARCHITECT_PLAN_REVISION):
            self.sessions[site] = lambda: self.report_already_done(sha)
        return await self.wf._plan()

    def rule_a_replan(self) -> None:
        """A human's ruling that retires the host's plan, so its next dispatch plans from nothing."""
        queue = self.wf.escalation_queue
        assert queue is not None
        ruling = Escalation(
            id=queue.make_id(str(self.host)), task_id=str(self.host), agent_role='implementer',
            severity='blocking', category='design_concern', summary='is this the right approach?',
        )
        queue.submit(ruling)
        queue.resolve(
            ruling.id, 'plan it again', resolved_by='interactive', resolution_class='actionable',
            resolution_action='restart', replan=True,
        )

    async def assert_done_without(self, rider: int) -> None:
        """The host is done, and *rider* is back in the pool rather than closed with it."""
        host_row, rider_row = await self.row(self.host), await self.row(rider)
        assert (host_row['status'], rider_row['status']) == ('done', 'pending')
        assert RIDER_OF_METADATA_KEY not in rider_row['metadata']

    async def agreed(self) -> set[int]:
        """The riders the host carries, which its rows, its plan, its text and the workflow's copy must all name alike."""
        rows = [await self.row(rider) for rider in self.riders]
        carried = {int(row['id']) for row in rows if row['metadata'].get(RIDER_OF_METADATA_KEY) == self.host}
        assert {int(row['id']) for row in rows if str(self.host) in map(str, row['dependencies'])} == carried
        assert {verdict.rider_id for verdict in rider_verdicts(self.plan()) if verdict.accepted} == carried
        host = await self.row(self.host)
        assert {rider for rider in self.riders if f'rider {rider}:' in host['details']} == carried
        items = host['metadata'].get(FOLLOWUP_ITEMS_METADATA_KEY)
        assert {item['key'] for item in items or []} == {
            f'k{path}' for rider, path in zip(self.riders, RIDER_FILES, strict=True) if rider in carried
        }
        assert self.plan()['_task_text_fp'] == task_text_fingerprint(host['description'], host['details'])
        task = self.wf.task
        assert (task['details'], task['metadata'].get(FOLLOWUP_ITEMS_METADATA_KEY)) == (host['details'], items)
        return carried

    def released(self) -> list[tuple[int, str]]:
        return [
            (row['data']['rider'], row['data']['reason'])
            for row in self.events.fetch_events_by_type(EventType.rider_released)
        ]


async def _git(cwd: Path, *args: str) -> str:
    rc, out, err = await run(['git', *args], cwd=cwd)
    assert rc == 0, err
    return out.strip()


async def _seed(server: LiveFusedMemory, root: Path, title: str, *, metadata: dict[str, Any], **fields: str) -> int:
    added = await server.run(server.backend.add_task(
        project_root=str(root), title=title, metadata=json.dumps(metadata), **fields,
    ))
    return int(added['id'])


async def _seed_rider(server: LiveFusedMemory, root: Path, holder: int, path: str) -> int:
    """A held follow-up of one item, about *path* alone."""
    return await _seed(
        server, root, f'Tidy {path}', description='one observation', priority='low', dependencies=str(holder),
        metadata={
            'files': [path], 'followup_hold': {'holder': holder, 'held_at': _HELD_AT},
            FOLLOWUP_ITEMS_METADATA_KEY: [
                {'key': f'k{path}', 'summary': f'Tidy {path}', 'files': [path], 'origin_task': '101'},
            ],
        },
    )


def _config(root: Path, url: str) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=root,
        fused_memory=FusedMemoryConfig(url=url, project_id=PROJECT_ID),
        git=GitConfig(main_branch='main', branch_prefix='task/'),
        lock_depth=PACKAGE_DEPTH,
        psi_admission=PsiAdmissionConfig(enabled=False),
        riders=RidersConfig(enabled=True, mode=RiderMode.OFFER),
        max_execute_iterations=3,
        judge_after_each_iteration=False,
        inter_iteration_rebase=False,
        plan_growth_revalidation_commits=0,
        review_blocker_severity_check=False,
    )


@pytest_asyncio.fixture
async def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[HostRun]:
    """A pending host over files A and B, dispatched on its own branch, with a rider about C and one about A."""
    root = seed_repo(
        tmp_path / PROJECT_ID, RepoSeed(files=tuple((path, '# on main\n') for path in (A, B, C)), message='Initial'),
    ).resolve()
    state_dir = tmp_path / 'fused-memory-state'
    state_dir.mkdir()
    server = LiveFusedMemory(root, state_dir)
    config = _config(root, server.url)
    scheduler = Scheduler(config, event_store=EventStore(tmp_path / 'scheduler-events.db', run_id='riders'))
    scheduler.finish_startup()

    async def answers() -> None:
        reply = await scheduler.dispatch_tool('get_tasks', {'project_root': str(root)}, timeout=_TOOL_TIMEOUT_S)
        payload, error = parse_tool_result(reply, None, dict)
        assert payload is not None, error

    try:
        await server.start(answers)
        holder = await _seed(
            server, root, 'Follow-up holder', priority='low',
            metadata={'followup_holder': {'project_id': PROJECT_ID, 'minted_at': _HELD_AT}},
        )
        first, second = [await _seed_rider(server, root, holder, path) for path in RIDER_FILES]
        host_id = await _seed(
            server, root, 'Host', description='d', details=HOST_DETAILS, priority='high', status='in-progress',
            metadata={'files': [A, B]},
        )
        worktree = root / '.worktrees' / str(host_id)
        await _git(root, 'worktree', 'add', '-q', '-b', f'task/{host_id}', str(worktree), 'main')
        artifacts = TaskArtifacts(worktree)
        artifacts.init(str(host_id), 'Host', 'd', base_commit=await _git(root, 'rev-parse', 'main'))
        task = await scheduler.get_task(str(host_id))
        assert task is not None
        events = EventStore(tmp_path / 'events.db', 'riders')
        wf = TaskWorkflow(
            assignment=TaskAssignment(
                task_id=str(host_id), task=task, modules=derive_modules([A, B], PACKAGE_DEPTH),
            ),
            config=config, git_ops=_make_git_ops(root), scheduler=scheduler,
            briefing=MagicMock(spec=BriefingAssembler), mcp=MagicMock(),
            escalation_queue=EscalationQueue(tmp_path / 'escalations'), event_store=events, run_id='riders',
        )
        wf.worktree, wf.artifacts = worktree, artifacts
        opened = HostRun(
            root=root, worktree=worktree, server=server, scheduler=scheduler, events=events, wf=wf,
            artifacts=artifacts, host=host_id, riders=(first, second),
        )
        monkeypatch.setattr(wf, '_invoke', opened.invoke)
        monkeypatch.setattr(wf, '_verify_debugfix_loop', AsyncMock(return_value=WorkflowOutcome.DONE))
        monkeypatch.setattr(wf, '_write_suggestions_to_memory', AsyncMock())
        yield opened
    finally:
        try:
            await asyncio.wait_for(scheduler.aclose(), timeout=_CLOSE_TIMEOUT_S)
        finally:
            server.stop()


class Outage:
    """The fused-memory tools the host cannot reach: none until :meth:`begin` names them."""

    def __init__(self, dispatch_tool: Callable[..., Awaitable[dict[str, Any]]]) -> None:
        self._dispatch_tool = dispatch_tool
        self._failures_left: dict[str, float] = {}

    def begin(self, *tools: str, calls: float = math.inf) -> None:
        """Fail the next *calls* calls of each of *tools*."""
        self._failures_left = dict.fromkeys(tools, calls)

    def end(self) -> None:
        self._failures_left = {}

    async def dispatch_tool(self, name: str, arguments: dict[str, Any], *, timeout: float) -> dict[str, Any]:
        left = self._failures_left.get(name, 0)
        if left > 0:
            self._failures_left[name] = left - 1
            raise ConnectionError(f'{name} is unreachable')
        return await self._dispatch_tool(name, arguments, timeout=timeout)


@pytest.fixture
def outage(host: HostRun, monkeypatch: pytest.MonkeyPatch) -> Outage:
    opened = Outage(host.scheduler.dispatch_tool)
    monkeypatch.setattr(host.scheduler, 'dispatch_tool', opened.dispatch_tool)
    return opened


@pytest.fixture(autouse=True)
def every_reply_is_read(request: pytest.FixtureRequest, caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """No reply the real server sent about a rider may be one the orchestrator could not read; an outage sends none."""
    with caplog.at_level(logging.WARNING, logger='orchestrator.workflow'):
        yield
    if 'outage' in request.fixturenames:
        return
    unread = [
        record.getMessage() for record in caplog.get_records('call')
        if any(text in record.getMessage() for text in (
            'rider offers not recorded', 'rider carries were not reconciled', 'release_rider failed',
            'stamp_rider_deliverability failed', 'find_tasks_by_metadata failed',
        ))
    ]
    assert unread == []


async def test_row_8_a_rider_lands_with_its_host(host: HostRun) -> None:
    rider, _other = host.riders
    await host.dispatch(rider)
    assert host.plan()['files'] == [A, B, C]
    sha = await host.commit(A, B, C)
    host.implement = lambda: host.finish(sha)

    await host.review()

    carried = await host.row(rider)
    assert carried['status'] == 'pending'
    assert datetime.fromisoformat(carried['metadata']['rider_ledger']['deliverable_at']) <= datetime.now(UTC)
    assert await host.agreed() == {rider}
    await host.submit()
    landed = await host.land()
    provenance = {'kind': 'merged', 'commit': landed}
    host_row, rider_row = await host.row(host.host), await host.row(rider)
    assert (host_row['status'], rider_row['status']) == ('done', 'done')
    assert host_row['metadata']['done_provenance'].items() >= provenance.items()
    assert rider_row['metadata']['done_provenance'] == provenance
    assert rider_row['metadata']['followup_hold']['promoted']['by'] == 'rider'
    assert host.released() == []


async def test_row_9_a_rider_left_undone_leaves_every_record_before_the_gate(host: HostRun) -> None:
    rider, _other = host.riders
    modules, files = list(host.wf.modules), (await host.row(host.host))['metadata']['files']
    await host.dispatch(rider)
    sha = await host.commit(A, B)
    host.implement = lambda: host.finish(sha, leave=(rider,))

    await host.review()

    assert host.released() == [(rider, 'steps_undone')]
    assert await host.agreed() == set()
    assert host.step_ids() == ['host-1']
    assert host.plan()['files'] == [A, B]
    assert (await host.row(host.host))['details'] == HOST_DETAILS
    await host.submit()
    row_7b = list(host.wf.modules), (await host.row(host.host))['metadata']['files']
    assert row_7b == (modules, files)


async def test_row_10_a_narrowing_that_drops_a_riders_only_file_releases_it(host: HostRun) -> None:
    rider, other = host.riders
    await _stage_a_narrowing(host, during=lambda: None)
    assert await host.agreed() == {rider, other}

    await host.submit()

    assert host.released() == [(rider, 'file_dropped')]
    assert await host.agreed() == {other}


async def _stage_a_narrowing(host: HostRun, *, during: Callable[[], None]) -> None:
    """Row 10's host: both riders stamped deliverable, and a narrowing pass that drops the first one's file, then runs *during*."""
    rider, other = host.riders
    await host.dispatch(rider, other)
    sha = await host.commit(A, B)
    host.implement = lambda: host.finish(sha)
    await host.review()

    def narrow() -> None:
        _ok(plan_tools._drop_plan_file(host.artifacts, C, 'the rider needed no change there'))
        during()

    host.sessions[SpawnSite.ARCHITECT_PLAN_NARROWING] = narrow


RELEASE_TOOLS = pytest.mark.parametrize('tool', ['release_rider', 'find_tasks_by_metadata'])


@pytest.mark.defect('review:8440:e6b48dbdb260')
@RELEASE_TOOLS
async def test_a_host_whose_narrowing_could_not_release_a_rider_is_not_queued(
    host: HostRun, outage: Outage, tool: str,
) -> None:
    rider, other = host.riders
    await _stage_a_narrowing(host, during=lambda: outage.begin(tool))

    await host.assert_held()

    assert host.released() == []
    undelivered = await host.row(rider)
    assert undelivered['status'] == 'pending'
    assert undelivered['metadata'][RIDER_OF_METADATA_KEY] == host.host

    outage.end()
    assert await host.wf._plan() is WorkflowOutcome.PLANNED
    assert host.released() == [(rider, 'file_dropped')]
    assert await host.agreed() == {other}


@pytest.mark.defect('review:8440:e6b48dbdb260')
@RELEASE_TOOLS
async def test_a_release_that_failed_once_in_a_narrowing_is_made_before_the_branch_is_queued(
    host: HostRun, outage: Outage, tool: str,
) -> None:
    rider, other = host.riders
    await _stage_a_narrowing(host, during=lambda: outage.begin(tool, calls=1))

    await host.submit()

    assert host.released() == [(rider, 'file_dropped')]
    assert await host.agreed() == {other}


async def test_row_10r_a_review_replan_that_drops_a_riders_step_releases_it(host: HostRun) -> None:
    rider, other = host.riders
    await host.dispatch(rider, other)
    sha = await host.commit(A, B, C)
    released_before_execute: list[list[tuple[int, str]]] = []

    def implement() -> None:
        released_before_execute.append(host.released())
        host.finish(sha)

    host.implement = implement
    host.sessions[SpawnSite.ARCHITECT_REPLAN] = lambda: host.plan_steps('fix-1', riders={other: 'again'})

    await host.review(BLOCKING_REVIEW, CLEAN_REVIEW)

    assert released_before_execute == [[], [(rider, 'step_removed')]]
    assert host.released() == [(rider, 'step_removed')]
    assert await host.agreed() == {other}
    assert 'deliverable_at' in (await host.row(other))['metadata']['rider_ledger']


async def test_row_10c_a_plan_that_lost_its_rider_records_releases_the_rider(host: HostRun) -> None:
    rider, _other = host.riders
    await host.dispatch(rider)
    host.artifacts.write_plan({key: value for key, value in host.plan().items() if key != RIDERS_KEY})
    sha = await host.commit(A, B, C)
    host.implement = lambda: host.finish(sha)

    await host.review()

    assert host.released() == [(rider, 'records_lost')]
    assert await host.agreed() == set()


async def _stage_a_stale_stamp(host: HostRun, outage: Outage) -> None:
    """A review stamps the second rider; the replan after it gives that rider a step no session does, and the store can no longer be told."""
    _about_c, rider = host.riders
    await host.dispatch(rider)
    sha = await host.commit(A, B)
    host.implement = lambda: host.finish(sha)

    def replan() -> None:
        host.plan_steps('fix-1', riders={rider: 'again'})
        host.implement = lambda: host.finish(sha, leave=(rider,))
        outage.begin('release_rider', 'stamp_rider_deliverability')

    host.sessions[SpawnSite.ARCHITECT_REPLAN] = replan
    await host.review(BLOCKING_REVIEW, CLEAN_REVIEW)
    assert 'deliverable_at' in (await host.row(rider))['metadata']['rider_ledger']


@pytest.mark.defect('review:8440:e6b48dbdb260')
async def test_a_rider_left_stamped_by_an_earlier_review_is_released_before_the_branch_is_queued(
    host: HostRun, outage: Outage,
) -> None:
    _about_c, rider = host.riders
    await _stage_a_stale_stamp(host, outage)
    outage.end()

    await host.submit()

    assert host.released() == [(rider, 'steps_undone')]
    assert await host.agreed() == set()
    await host.land()
    assert (await host.row(rider))['status'] == 'pending'


@pytest.mark.defect('review:8440:e6b48dbdb260')
async def test_a_host_with_a_rider_left_stamped_is_not_queued_while_the_store_fails(
    host: HostRun, outage: Outage,
) -> None:
    await _stage_a_stale_stamp(host, outage)

    await host.assert_held()

    assert host.released() == []


async def test_a_train_member_is_not_parked_on_unconfirmed_carries(host: HostRun, outage: Outage) -> None:
    """A parked member lands with its train, and crosses no merge phase of its own again."""
    _about_c, rider = host.riders
    await host.dispatch(rider)
    sha = await host.commit(A, B)
    host.implement = lambda: host.finish(sha)
    await host.review()
    host.wf.task['metadata']['train'] = {'id': 'train-1', 'order': 1, 'members': [str(host.host), '999']}
    outage.begin('find_tasks_by_metadata')

    await host.assert_held()


async def test_a_host_that_carries_nothing_merges_through_a_failed_lookup(host: HostRun, outage: Outage) -> None:
    await host.dispatch()
    sha = await host.commit(A, B)
    host.implement = lambda: host.finish(sha)
    await host.review()
    outage.begin('find_tasks_by_metadata')

    await host.submit()


@pytest.mark.defect('review:8440:4bde430fa768')
@RELEASE_TOOLS
async def test_a_narrowing_that_also_reports_already_done_waits_for_the_release(
    host: HostRun, outage: Outage, tool: str,
) -> None:
    rider, _other = host.riders

    def report_the_branch_on_main() -> None:
        host.report_already_done(host.land_by_another_hand(f'task/{host.host}'))
        outage.begin(tool)

    await _stage_a_narrowing(host, during=report_the_branch_on_main)

    await host.assert_held()

    assert host.released() == []
    outage.end()
    landed = await _git(host.root, 'rev-parse', 'HEAD')
    assert await host.dispatch_reporting_already_done(landed) is WorkflowOutcome.DONE
    assert host.released() == [(rider, 'file_dropped')]
    await host.assert_done_without(rider)


@pytest.mark.defect('review:8440:4bde430fa768')
async def test_a_held_host_later_reported_already_done_releases_the_rider_left_stamped(
    host: HostRun, outage: Outage,
) -> None:
    _about_c, rider = host.riders
    await _stage_a_stale_stamp(host, outage)
    await host.assert_held()
    landed = host.land_by_another_hand(f'task/{host.host}')

    with pytest.raises(RiderCarriesUnsettled):
        await host.dispatch_reporting_already_done(landed)
    outage.end()
    assert await host.dispatch_reporting_already_done(landed) is WorkflowOutcome.DONE

    assert host.released() == [(rider, 'steps_undone')]
    await host.assert_done_without(rider)


@pytest.mark.defect('review:8440:4bde430fa768')
@pytest.mark.parametrize('rider_lands', [True, False])
async def test_an_already_done_host_closes_a_rider_only_when_its_branch_is_on_main(
    host: HostRun, rider_lands: bool,
) -> None:
    rider, _other = host.riders
    await host.dispatch(rider)
    host_sha = await host.commit(A, B)
    rider_sha = await host.commit(C)
    host.implement = lambda: host.finish(rider_sha)
    await host.review()
    landed = host.land_by_another_hand(host_sha)
    if rider_lands:
        host.land_by_another_hand(rider_sha)

    assert await host.dispatch_reporting_already_done(landed) is WorkflowOutcome.DONE

    if rider_lands:
        assert (await host.row(rider))['status'] == 'done'
    else:
        await host.assert_done_without(rider)
        assert (await host.row(rider))['metadata']['rider_ledger']['last_release_reason'] == 'not_deliverable'


async def _stage_a_retired_plan(host: HostRun) -> str:
    """A review stamps the first rider, then a ruling retires the plan that names it; the sha of the host's own commit."""
    rider, _other = host.riders
    await host.dispatch(rider)
    host_sha = await host.commit(A, B)
    rider_sha = await host.commit(C)
    host.implement = lambda: host.finish(rider_sha)
    await host.review()
    host.rule_a_replan()
    return host_sha


@pytest.mark.defect('review:8440:4bde430fa768')
async def test_an_already_done_host_whose_plan_was_retired_waits_for_a_failed_lookup(
    host: HostRun, outage: Outage,
) -> None:
    rider, _other = host.riders
    landed = host.land_by_another_hand(await _stage_a_retired_plan(host))
    outage.begin('find_tasks_by_metadata', calls=1)

    with pytest.raises(RiderCarriesUnsettled):
        await host.dispatch_reporting_already_done(landed)
    assert host.released() == []
    assert await host.dispatch_reporting_already_done(landed) is WorkflowOutcome.DONE

    assert host.released() == [(rider, 'records_lost')]
    await host.assert_done_without(rider)


@pytest.mark.defect('review:8440:e6b48dbdb260')
async def test_a_host_planned_again_is_not_queued_while_its_carries_cannot_be_looked_up(
    host: HostRun, outage: Outage,
) -> None:
    rider, _other = host.riders
    await _stage_a_retired_plan(host)
    outage.begin('find_tasks_by_metadata')
    host.sessions[SpawnSite.ARCHITECT_PLAN] = lambda: host.plan_steps('again-1')
    host.sessions[SpawnSite.ARCHITECT_RIDER_PASS] = host.accept
    assert await host.wf._plan() is WorkflowOutcome.PLANNED
    await host.review()

    await host.assert_held()

    assert host.released() == []
    outage.end()
    assert await host.wf._plan() is WorkflowOutcome.PLANNED
    assert host.released() == [(rider, 'records_lost')]
    assert await host.agreed() == set()


@pytest.mark.defect('review:8440:e6b48dbdb260')
async def test_a_host_found_merged_at_dispatch_is_not_done_before_its_riders_are_settled(
    host: HostRun, outage: Outage, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _about_c, rider = host.riders
    await _stage_a_stale_stamp(host, outage)
    await host.assert_held()
    await _git(host.root, 'merge', '-q', '--no-ff', '-m', f'Merge task/{host.host} into main', f'task/{host.host}')
    monkeypatch.setattr(host.wf, '_setup_worktree_and_artifacts', AsyncMock())

    await host.assert_sent_back(await host.wf._drive())
    outage.end()
    assert await host.wf._drive() is WorkflowOutcome.DONE

    assert host.released() == [(rider, 'steps_undone')]
    await host.assert_done_without(rider)
