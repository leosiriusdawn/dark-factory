"""Harness._note_merge_all spawns the delivered-check flip report for every landing.

The harness is the lightweight one test_harness_pipeline_tripwire.py builds; the landing is
real git (a branch tip carrying the marker file, then a commit moving it away) and the
escalation queue is a real one on tmp_path.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _delivered_check_fixtures import MARKER_PATH, MARKER_TOKEN, MarkerRepo
from escalation.queue import EscalationQueue

from orchestrator.config import DeliveredChecksConfig
from orchestrator.harness import Harness

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

BRANCH = 'task/P'
CATEGORY = 'delivered_check_flipped'

_OPEN_TASKS = [
    {'id': 20, 'status': 'pending', 'dependencies': [8810]},
    {'id': 21, 'status': 'pending', 'dependencies': [8810]},
]
_OWNER_ROWS = [
    {
        'id': 8810,
        'status': 'done',
        'metadata': {'delivered_checks': [{
            'name': 'tree-check-variant', 'kind': 'grep', 'pattern': MARKER_TOKEN,
            'paths': [MARKER_PATH], 'expect': 'present',
        }]},
    },
]


async def _answer_projected_reads(
    *,
    statuses: Iterable[str] | None = None,
    ids: Iterable[str] | None = None,
    fields: Iterable[str] | None = None,
    distinguish_failure: bool = False,
) -> list[dict]:
    if ids is None:
        return list(_OPEN_TASKS)
    wanted = set(ids)
    return [row for row in _OWNER_ROWS if str(row['id']) in wanted]


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    return MarkerRepo(tmp_path / 'repo', branch=BRANCH)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def get_tasks() -> AsyncMock:
    return AsyncMock(side_effect=_answer_projected_reads)


@pytest.fixture
def harness(repo: MarkerRepo, queue: EscalationQueue, get_tasks: AsyncMock, mock_orch_config) -> Harness:
    mock_orch_config.project_root = repo.root
    mock_orch_config.delivered_checks = DeliveredChecksConfig()
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        h = Harness(mock_orch_config)
    h.scheduler = MagicMock()
    h.scheduler._dispatched = set()
    h.scheduler.get_tasks = get_tasks
    h.event_store = MagicMock()
    h.git_ops.get_merge_diff_files = AsyncMock(return_value=([], None))
    h._escalation_queue = queue
    return h


async def _land(harness: Harness, repo: MarkerRepo) -> None:
    base = repo.tip_sha
    head = repo.move_on(BRANCH, MARKER_PATH, 'src/elsewhere.py')
    await harness._note_merge_all('12463', base, head)
    await asyncio.gather(*harness._background_tasks)


async def test_a_flipping_landing_files_one_owner_record(
    harness: Harness, repo: MarkerRepo, queue: EscalationQueue,
) -> None:
    await _land(harness, repo)

    records = [r for r in queue.get_by_task('8810', status='pending') if r.category == CATEGORY]
    assert len(records) == 1
    assert '12463' in records[0].summary


async def test_disabled_delivered_checks_read_and_file_nothing(
    harness: Harness, repo: MarkerRepo, queue: EscalationQueue, get_tasks: AsyncMock,
) -> None:
    harness.config.delivered_checks.enabled = False

    await _land(harness, repo)

    get_tasks.assert_not_called()
    assert queue.get_pending() == []


async def test_a_diff_fetch_error_does_not_stop_the_report(
    harness: Harness, repo: MarkerRepo, queue: EscalationQueue,
) -> None:
    harness.git_ops.get_merge_diff_files = AsyncMock(return_value=([], 'git diff failed'))

    await _land(harness, repo)

    assert [r.category for r in queue.get_by_task('8810', status='pending')] == [CATEGORY]


async def test_a_failing_store_still_notifies_the_restart_coordinators(
    harness: Harness, repo: MarkerRepo, queue: EscalationQueue, get_tasks: AsyncMock,
) -> None:
    get_tasks.side_effect = RuntimeError('store down')
    note_merge = AsyncMock()
    coordinator = MagicMock()
    coordinator.note_merge = note_merge
    harness._service_restart_coordinators = [coordinator]

    await _land(harness, repo)

    note_merge.assert_awaited_once()
    assert queue.get_pending() == []



async def test_the_landing_returns_before_the_report_reads_the_store(
    harness: Harness, repo: MarkerRepo, queue: EscalationQueue, get_tasks: AsyncMock,
) -> None:
    """The merge lane awaits on_merge_landed inline, so the report must not hold it.

    The store read blocks until released. An inline report would hang _note_merge_all,
    and the test would fail at pytest's own timeout.
    """
    read_started = asyncio.Event()
    release_read = asyncio.Event()

    async def blocked_read(
        *,
        statuses: Iterable[str] | None = None,
        ids: Iterable[str] | None = None,
        fields: Iterable[str] | None = None,
        distinguish_failure: bool = False,
    ) -> list[dict]:
        read_started.set()
        await release_read.wait()
        return await _answer_projected_reads(statuses=statuses, ids=ids, fields=fields)

    get_tasks.side_effect = blocked_read
    note_merge = AsyncMock()
    coordinator = MagicMock()
    coordinator.note_merge = note_merge
    harness._service_restart_coordinators = [coordinator]
    base = repo.tip_sha
    head = repo.move_on(BRANCH, MARKER_PATH, 'src/elsewhere.py')

    await harness._note_merge_all('12463', base, head)
    await read_started.wait()

    note_merge.assert_awaited_once()
    assert queue.get_pending() == []

    release_read.set()
    await asyncio.gather(*harness._background_tasks)

    assert [r.category for r in queue.get_by_task('8810', status='pending')] == [CATEGORY]
