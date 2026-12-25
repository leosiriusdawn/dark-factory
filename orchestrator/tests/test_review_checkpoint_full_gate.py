"""The full review's two gates, read off run events through ReviewCheckpoint.due_review.

A full review is due only when BOTH gates are open: at least
``full_review_min_interval_secs`` since the last full review that ran (the
first full review is unconstrained on time) AND at least
``full_review_min_tasks`` landings since it.  A full review that ran closes
both gates again, and also covers the focused backlog.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _review_checkpoint_root import review_scratch_root
from _review_landings import record_landing
from shared.cli_result import AgentResult

from orchestrator.config import OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_MIN_INTERVAL = timedelta(seconds=86400)


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-A')


@pytest.fixture
def checkpoint(store: EventStore, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[ReviewCheckpoint]:
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.invoke_with_cap_retry',
        AsyncMock(return_value=AgentResult(
            success=True, output='', subtype='success',
            structured_output={'findings': [], 'summary': 'ok'},
        )),
    )
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, summary='OK', test_output='', lint_output='', type_output='',
        )),
    )
    with review_scratch_root('df-review-full-gate-') as root:
        config = OrchestratorConfig(
            project_root=root,
            review=ReviewConfig(
                interval=5,
                full_review_on_complete=True,
                full_review_min_interval_secs=_MIN_INTERVAL.total_seconds(),
                full_review_min_tasks=20,
                reports_dir=str(tmp_path / 'reports'),
            ),
        )
        mcp = MagicMock()
        mcp.mcp_config_json.return_value = {'mcpServers': {}}
        checkpoint = ReviewCheckpoint(config, mcp=mcp, usage_gate=None)
        checkpoint.event_store = store
        yield checkpoint


def _land(store: EventStore, count: int) -> None:
    for n in range(count):
        record_landing(store, f't{n}', None)


async def _full_review_that_ran(checkpoint: ReviewCheckpoint) -> datetime:
    """Run a full review and return a time no earlier than its review_checkpoint_run row."""
    assert (await checkpoint.run_full()).ran
    return datetime.now(UTC)


async def test_the_first_full_review_waits_only_for_enough_landings(
    store: EventStore, checkpoint: ReviewCheckpoint,
) -> None:
    checkpoint.config.review.interval = 100
    _land(store, 19)
    assert checkpoint.due_review(datetime.now(UTC)) is None

    _land(store, 1)

    assert checkpoint.due_review(datetime.now(UTC)) is ReviewMode.FULL


async def test_the_time_gate_is_closed_after_a_full_review_until_the_interval_passes(
    store: EventStore, checkpoint: ReviewCheckpoint,
) -> None:
    _land(store, 20)
    finished = await _full_review_that_ran(checkpoint)
    _land(store, 25)

    assert checkpoint.due_review(finished) is ReviewMode.FOCUSED
    assert checkpoint.due_review(finished + _MIN_INTERVAL) is ReviewMode.FULL


async def test_the_task_gate_stays_closed_with_too_few_landings_since_the_full_review(
    store: EventStore, checkpoint: ReviewCheckpoint,
) -> None:
    checkpoint.config.review.interval = 100
    _land(store, 20)
    finished = await _full_review_that_ran(checkpoint)
    _land(store, 10)

    assert checkpoint.due_review(finished + 3 * _MIN_INTERVAL) is None


async def test_a_full_review_closes_the_full_gate_and_the_focused_trigger(
    store: EventStore, checkpoint: ReviewCheckpoint,
) -> None:
    _land(store, 25)
    assert checkpoint.due_review(datetime.now(UTC)) is ReviewMode.FULL

    finished = await _full_review_that_ran(checkpoint)

    assert checkpoint.due_review(finished) is None
    assert checkpoint.due_review(finished + 10 * _MIN_INTERVAL) is None
