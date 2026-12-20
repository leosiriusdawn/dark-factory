"""A review checkpoint that ran records itself as one review_checkpoint_run row.

The row is the durable half of the event-derived trigger: its reviewed_through
watermark is what the next backlog counts landings after.  A review whose row
could not be written must still count, or every following landing would start
another deep review.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _review_checkpoint_root import review_scratch_root
from _review_landings import record_landing
from shared.cli_invoke import AllAccountsCappedException
from shared.cli_result import AgentResult

from orchestrator.config import OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import MAX_FILINGS_PER_REVIEW, ReviewCheckpoint, ReviewOutcome
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_FINDINGS = [
    {'triage': 'create_task', 'task_id': '901'},
    {'triage': 'escalate'},
    {'triage': 'create_task', 'task_id': '902'},
    {'triage': 'amend_task', 'task_id': '777'},
]


class _RunRowLostStore(EventStore):
    """An EventStore whose review_checkpoint_run writes fail, as emit reports a failure: None."""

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
    ) -> int | None:
        if event_type is EventType.review_checkpoint_run:
            return None
        return super().emit(
            event_type, task_id=task_id, phase=phase, role=role, data=data,
            cost_usd=cost_usd, duration_ms=duration_ms,
        )


class _Reviewer:
    """The deep reviewer: lands what a test queued as landing mid-review, then answers or caps."""

    def __init__(self, store: EventStore) -> None:
        self.store = store
        self.lands_mid_review = 0
        self.caps = False
        self.findings: list[dict] = _FINDINGS
        self.prompts: list[str] = []

    async def __call__(self, **kwargs: object) -> AgentResult:
        self.prompts.append(str(kwargs['prompt']))
        for n in range(self.lands_mid_review):
            record_landing(self.store, f'late-{n}', f'{n:040d}')
        if self.caps:
            raise AllAccountsCappedException(retries=1, elapsed_secs=1.0, label='Review checkpoint [x]')
        return AgentResult(
            success=True, output='', subtype='success', cost_usd=3.5,
            structured_output={'findings': self.findings, 'summary': 'ok'},
        )


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-A')


def _checkpoint(root: Path, tmp_path: Path, store: EventStore, *, full: bool = False) -> ReviewCheckpoint:
    config = OrchestratorConfig(
        project_root=root,
        review=ReviewConfig(
            interval=2,
            full_review_on_complete=full,
            full_review_min_interval_secs=86400.0,
            full_review_min_tasks=2,
            reports_dir=str(tmp_path / 'reports'),
        ),
    )
    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}
    checkpoint = ReviewCheckpoint(config, mcp=mcp, usage_gate=None)
    checkpoint.event_store = store
    return checkpoint


@pytest.fixture
def root() -> Iterator[Path]:
    with review_scratch_root('df-review-run-event-') as root:
        yield root


@pytest.fixture
def reviewer(store: EventStore, monkeypatch: pytest.MonkeyPatch) -> _Reviewer:
    reviewer = _Reviewer(store)
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification',
        AsyncMock(return_value=VerifyResult(
            passed=True, summary='OK', test_output='', lint_output='', type_output='',
        )),
    )
    return reviewer


def _run_rows(store: EventStore) -> list[dict]:
    return store.fetch_events_by_type_all_runs(EventType.review_checkpoint_run, fire_safe=False)


async def test_a_focused_review_that_ran_writes_one_row_describing_it(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)
    record_landing(store, '1', None)
    newest_at_start = record_landing(store, '2', None)
    reviewer.lands_mid_review = 1

    report = await checkpoint.run_focused()

    assert report.ran
    assert [row['data'] for row in _run_rows(store)] == [{
        'review_id': report.review_id,
        'mode': 'focused',
        'findings_count': 4,
        'tasks_filed': 2,
        'tasks_amended': 1,
        'cost_usd': 3.5,
        'reviewed_through': newest_at_start,
        'landings_covered': 2,
    }]


async def test_a_full_review_covers_every_landing_since_the_last_full_review(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store, full=True)
    for n in range(3):
        newest_at_start = record_landing(store, str(n), None)

    report = await checkpoint.run_full()

    [row] = _run_rows(store)
    assert row['data']['mode'] == 'full'
    assert row['data']['review_id'] == report.review_id
    assert row['data']['landings_covered'] == 3
    assert row['data']['reviewed_through'] == newest_at_start


async def test_a_capped_review_writes_no_row(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    reviewer.caps = True

    report = await checkpoint.run_focused()

    assert report.outcome is ReviewOutcome.SKIPPED_CAPPED
    assert _run_rows(store) == []
    assert checkpoint.due_review(datetime.now(UTC)) is ReviewMode.FOCUSED


async def test_a_review_whose_row_was_lost_still_counts_and_says_so(
    root: Path, tmp_path: Path, reviewer: _Reviewer, caplog: pytest.LogCaptureFixture,
) -> None:
    store = _RunRowLostStore(tmp_path / 'lossy.db', 'run-A')
    reviewer.store = store
    checkpoint = _checkpoint(root, tmp_path, store)
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    caplog.set_level(logging.ERROR, logger='orchestrator.review_checkpoint')

    report = await checkpoint.run_focused()

    assert report.ran
    assert _run_rows(store) == []
    assert checkpoint.due_review(datetime.now(UTC)) is None
    assert any(
        record.levelno == logging.ERROR and report.review_id in record.getMessage()
        for record in caplog.records
    )


async def test_the_reviewer_is_asked_to_report_an_amendment_as_amend_task(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)

    await checkpoint.run_focused()

    [prompt] = reviewer.prompts
    assert '"triage": "create_task|amend_task|escalate|dismiss"' in prompt
    assert 'report the finding with `"triage": "amend_task"`' in prompt


async def test_amended_tasks_count_apart_from_filed_ones_and_never_toward_the_cap(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)
    reviewer.findings = [
        *({'triage': 'create_task', 'task_id': f'90{n}'} for n in range(MAX_FILINGS_PER_REVIEW)),
        {'triage': 'amend_task', 'task_id': '777'},
        {'triage': 'amend_task', 'task_id': '778'},
    ]
    caplog.set_level(logging.WARNING, logger='orchestrator.review_checkpoint')

    report = await checkpoint.run_focused()

    assert report.tasks_created == ['900', '901', '902']
    assert report.tasks_amended == ['777', '778']
    [row] = _run_rows(store)
    assert (row['data']['tasks_filed'], row['data']['tasks_amended']) == (3, 2)
    assert not any('over the cap' in record.getMessage() for record in caplog.records)


async def test_a_review_whose_report_cannot_be_saved_still_records_its_run(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)
    (tmp_path / 'reports').write_text('a file where the reports directory belongs')
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    caplog.set_level(logging.ERROR, logger='orchestrator.review_checkpoint')

    report = await checkpoint.run_focused()

    assert report.ran
    [row] = _run_rows(store)
    assert row['data']['review_id'] == report.review_id
    assert checkpoint.due_review(datetime.now(UTC)) is None
    assert any(
        record.levelno == logging.ERROR and report.review_id in record.getMessage()
        for record in caplog.records
    )


async def test_a_review_whose_escalation_promotion_fails_still_records_its_run(
    root: Path, tmp_path: Path, store: EventStore, reviewer: _Reviewer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    checkpoint = _checkpoint(root, tmp_path, store)
    queue = MagicMock()
    queue.get_by_task.side_effect = OSError('escalation queue unreadable')
    checkpoint.escalation_queue = queue
    record_landing(store, '1', None)
    record_landing(store, '2', None)
    caplog.set_level(logging.ERROR, logger='orchestrator.review_checkpoint')

    report = await checkpoint.run_focused()

    assert report.ran
    assert len(_run_rows(store)) == 1
    assert checkpoint.due_review(datetime.now(UTC)) is None
    assert any(
        record.levelno == logging.ERROR and report.review_id in record.getMessage()
        for record in caplog.records
    )
