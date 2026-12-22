"""ReviewTrigger starts the review a merge landing makes due, one at a time, beside dispatch.

The production-shape test lands task branches through a real
SpeculativeMergeWorker, enqueued by the real enqueue_merge_request, so the
merge_finalized rows the trigger counts come from the production finalize
path, and the worker's own on_merge_landed hook calls the trigger.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _merge_lane_fakes import FakeVerifier, branch_merge_request, lane_scene_config
from _orch_helpers import wait_responsive
from _review_checkpoint_root import review_scratch_root
from _review_landings import record_landing
from shared.cli_result import AgentResult

from orchestrator.config import GitConfig, OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.merge_lane.worker import MergeRequest, SpeculativeMergeWorker
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewReport
from orchestrator.review_trigger import ReviewTrigger
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)


class _Reviewer:
    """The deep reviewer: waits on *release* when given, raises *error* when given, else answers."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release: asyncio.Event | None = None
        self.error: Exception | None = None
        self.calls = 0

    async def __call__(self, **kwargs: object) -> AgentResult:
        self.calls += 1
        self.entered.set()
        if self.release is not None:
            await self.release.wait()
        if self.error is not None:
            raise self.error
        return AgentResult(
            success=True, output='', subtype='success',
            structured_output={'findings': [], 'summary': 'ok'},
        )


@dataclass
class _Reports:
    """The on_report sink: every (report, label) the trigger handed over."""

    received: list[tuple[ReviewReport, str]] = field(default_factory=list)
    arrived: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, report: ReviewReport, label: str) -> None:
        self.received.append((report, label))
        self.arrived.set()

    async def next(self, label: str) -> tuple[ReviewReport, str]:
        await wait_responsive(self.arrived.wait(), timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=label)
        self.arrived.clear()
        return self.received[-1]


@pytest.fixture
def reviewer(monkeypatch: pytest.MonkeyPatch) -> _Reviewer:
    reviewer = _Reviewer()
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, summary='OK', test_output='', lint_output='', type_output='',
        )),
    )
    return reviewer


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-A')


@pytest.fixture
def root() -> Iterator[Path]:
    with review_scratch_root('df-review-trigger-') as root:
        yield root


def _checkpoint(config: OrchestratorConfig, store: EventStore) -> ReviewCheckpoint:
    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}
    checkpoint = ReviewCheckpoint(config, mcp=mcp, usage_gate=None)
    checkpoint.event_store = store
    return checkpoint


def _review(tmp_path: Path, *, interval: int = 2, full: bool = False) -> ReviewConfig:
    return ReviewConfig(
        interval=interval,
        full_review_on_complete=full,
        full_review_min_interval_secs=86400.0,
        full_review_min_tasks=2,
        reports_dir=str(tmp_path / 'reports'),
    )


def _finalized_row_id(store: EventStore, req: MergeRequest) -> int:
    rows = store.fetch_events_by_type_all_runs(EventType.merge_finalized, fire_safe=False)
    return next(row['id'] for row in rows if row['data']['request_id'] == req.request_id)


async def test_landings_through_the_real_merge_lane_fire_one_review_per_interval(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    repo = seed_repo(root)
    git_ops = GitOps(_GIT, repo)
    config = lane_scene_config(repo, _GIT, review=_review(tmp_path, interval=3))
    checkpoint = _checkpoint(config, store)
    reports = _Reports()
    trigger = ReviewTrigger(reports)
    checks: list[asyncio.Task[None]] = []

    async def on_merge_landed(task_id: str, base_sha: str, head_sha: str) -> None:
        check = trigger.note_landing(checkpoint)
        if check is not None:
            checks.append(check)

    queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
    worker = SpeculativeMergeWorker(
        git_ops, queue, verifier=FakeVerifier(), on_merge_landed=on_merge_landed,
    )

    async def land(task_id: str) -> tuple[MergeRequest, str]:
        req = await branch_merge_request(git_ops, config, task_id, filename=f'{task_id}.txt')
        await enqueue_merge_request(queue, req, store)
        outcome = await wait_responsive(
            req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{task_id} landing',
        )
        assert outcome.status == 'done', outcome
        assert outcome.merge_sha is not None
        return req, outcome.merge_sha

    try:
        async with running_merge_worker(worker):
            first = [await land(f'a{n}') for n in range(3)]
            report, label = await reports.next('the first review')

            assert len(reports.received) == 1
            assert (report.mode, label) == ('focused', 'Review checkpoint')
            assert report.scope is not None
            assert report.scope.merges == tuple(sha for _, sha in first)
            [run] = store.fetch_events_by_type_all_runs(EventType.review_checkpoint_run, fire_safe=False)
            assert run['data']['reviewed_through'] == _finalized_row_id(store, first[-1][0])

            second = [await land(f'b{n}') for n in range(3)]
            report, _ = await reports.next('the second review')

            assert len(reports.received) == 2
            assert report.scope is not None
            assert report.scope.merges == tuple(sha for _, sha in second)
    finally:
        await asyncio.gather(*checks, return_exceptions=True)


async def test_a_landing_while_a_review_runs_starts_nothing(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    trigger = ReviewTrigger(_Reports())
    reviewer.release = asyncio.Event()
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    running = trigger.note_landing(checkpoint)
    assert running is not None
    await wait_responsive(reviewer.entered.wait(), label='the review to start')

    record_landing(store, '3', None)
    assert trigger.note_landing(checkpoint) is None

    reviewer.release.set()
    await running
    assert reviewer.calls == 1


async def test_a_landing_with_nothing_due_runs_no_review(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    reports = _Reports()
    record_landing(store, '1', None)

    check = ReviewTrigger(reports).note_landing(checkpoint)
    assert check is not None
    await check

    assert reviewer.calls == 0
    assert reports.received == []


async def test_a_due_full_review_runs_the_full_review(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(
        OrchestratorConfig(project_root=root, review=_review(tmp_path, full=True)), store,
    )
    reports = _Reports()
    record_landing(store, '1', None)
    record_landing(store, '2', None)

    check = ReviewTrigger(reports).note_landing(checkpoint)
    assert check is not None
    await check

    [(report, label)] = reports.received
    assert (report.mode, label) == ('full', 'Full review')


async def test_a_failed_check_is_logged_and_the_next_landing_checks_again(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    trigger = ReviewTrigger(_Reports())
    record_landing(store, '1', None)
    store.db_path.write_bytes(b'not a database' * 64)
    for sidecar in ('-wal', '-shm'):
        Path(f'{store.db_path}{sidecar}').unlink(missing_ok=True)
    caplog.set_level(logging.ERROR, logger='orchestrator.review_trigger')

    failed = trigger.note_landing(checkpoint)
    assert failed is not None
    await asyncio.wait({failed})

    assert any(record.levelno == logging.ERROR for record in caplog.records)
    again = trigger.note_landing(checkpoint)
    assert again is not None
    await asyncio.wait({again})


async def test_a_review_that_raises_is_logged_and_never_propagates(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    reports = _Reports()
    reviewer.error = RuntimeError('reviewer exploded')
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    caplog.set_level(logging.ERROR, logger='orchestrator.review_trigger')

    check = ReviewTrigger(reports).note_landing(checkpoint)
    assert check is not None
    await asyncio.wait({check})

    assert reviewer.calls == 1
    assert reports.received == []
    assert any(
        record.levelno == logging.ERROR and record.exc_info is not None
        and 'reviewer exploded' in str(record.exc_info[1])
        for record in caplog.records
    )


async def test_a_later_landing_starts_a_fresh_check_once_the_last_is_done(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    reports = _Reports()
    trigger = ReviewTrigger(reports)
    record_landing(store, '1', None)
    first = trigger.note_landing(checkpoint)
    assert first is not None
    await first

    record_landing(store, '2', None)
    second = trigger.note_landing(checkpoint)

    assert second is not None and second is not first
    await second
    assert [report.mode for report, _ in reports.received] == ['focused']


async def test_the_due_check_reads_the_backlog_off_the_event_loop(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    checkpoint = _checkpoint(OrchestratorConfig(project_root=root, review=_review(tmp_path)), store)
    read_on: list[int] = []
    due_review = checkpoint.due_review

    def recording_due_review(now: datetime) -> ReviewMode | None:
        read_on.append(threading.get_ident())
        return due_review(now)

    monkeypatch.setattr(checkpoint, 'due_review', recording_due_review)
    record_landing(store, '1', None)

    check = ReviewTrigger(_Reports()).note_landing(checkpoint)
    assert check is not None
    await check

    assert read_on and threading.get_ident() not in read_on
