"""The digest's '## Task spend by outcome' section and its window reader (task 8265)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from _task_result_rows import result_row
from shared.task_statuses import TaskStatus

import orchestrator.digest as digest
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore
from orchestrator.task_spend import SpendClass, TaskSpend, classify_task_spend
from orchestrator.workflow import WorkflowOutcome
from orchestrator.workflow_types import SHUTDOWN_DRAIN_CANCEL_REASON

pytestmark = pytest.mark.medium

WINDOW_START = '2026-09-25T05:30:00+00:00'
WINDOW_END = '2026-09-26T05:30:00+00:00'
IN_WINDOW = '2026-09-25T18:00:00+00:00'
BEFORE_WINDOW = '2026-09-20T18:00:00+00:00'
AFTER_WINDOW = '2026-09-27T18:00:00+00:00'

SECTION = '## Task spend by outcome'


class _StatusReader:
    """A fake Scheduler.get_statuses that records every id list it is asked for."""

    def __init__(self, statuses: dict[str, str], error: Exception | None = None):
        self._statuses = statuses
        self._error = error
        self.calls: list[list[str]] = []

    async def __call__(self, task_ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        self.calls.append(list(task_ids))
        return dict(self._statuses), self._error


async def _raising_reader(task_ids: list[str]) -> tuple[dict[str, str], Exception | None]:
    raise RuntimeError('task store unreachable')


def _runs_db(tmp_path: Path, *reports: TaskReport) -> Path:
    db = tmp_path / 'runs.db'
    store = RunStore(db)
    store.start_run('run-1', 'dark_factory', WINDOW_START)
    for report in reports:
        store.save_task_result('run-1', report, 'dark_factory')
    return db


def _report(
    task_id: str,
    outcome: WorkflowOutcome,
    *,
    cost: float = 1.0,
    completed_at: str = IN_WINDOW,
    block_reason: str = '',
) -> TaskReport:
    return TaskReport(
        task_id=task_id,
        title=f'task {task_id}',
        outcome=outcome,
        cost_usd=cost,
        completed_at=completed_at,
        block_reason=block_reason,
    )


async def _spend(db: Path, reader) -> TaskSpend | None:
    return await digest.task_spend_in_window(
        db, WINDOW_START, WINDOW_END, read_statuses=reader,
    )


@pytest.mark.asyncio
class TestTaskSpendInWindow:
    async def test_only_rows_completed_inside_the_window_are_classified(self, tmp_path: Path):
        db = _runs_db(
            tmp_path,
            _report('early', WorkflowOutcome.DONE, cost=5.0, completed_at=BEFORE_WINDOW),
            _report('in', WorkflowOutcome.DONE, cost=2.0),
            _report('edge', WorkflowOutcome.DONE, cost=1.0, completed_at=WINDOW_END),
            _report('late', WorkflowOutcome.DONE, cost=7.0, completed_at=AFTER_WINDOW),
        )

        spend = await _spend(db, _StatusReader({}))

        assert spend is not None
        assert spend.row_count == 2
        assert spend.total_usd == pytest.approx(3.0)

    async def test_statuses_are_read_once_for_the_rows_that_need_one(self, tmp_path: Path):
        db = _runs_db(
            tmp_path,
            _report('d1', WorkflowOutcome.DONE),
            _report('r1', WorkflowOutcome.CANCELLED, block_reason=SHUTDOWN_DRAIN_CANCEL_REASON),
            _report('rq', WorkflowOutcome.REQUEUED),
            _report('md', WorkflowOutcome.MERGE_DEFERRED),
        )
        reader = _StatusReader({'md': 'done', 'rq': 'in-progress'})

        await _spend(db, reader)

        assert reader.calls == [['md', 'rq']]

    async def test_no_status_read_when_no_row_needs_one(self, tmp_path: Path):
        db = _runs_db(
            tmp_path,
            _report('d1', WorkflowOutcome.DONE),
            _report('r1', WorkflowOutcome.CANCELLED, block_reason=SHUTDOWN_DRAIN_CANCEL_REASON),
        )
        reader = _StatusReader({})

        spend = await _spend(db, reader)

        assert spend is not None
        assert reader.calls == []

    async def test_status_strings_decide_whether_the_task_landed(self, tmp_path: Path):
        db = _runs_db(tmp_path, _report('md', WorkflowOutcome.MERGE_DEFERRED, cost=3.0))

        spend = await _spend(db, _StatusReader({'md': 'done'}))

        assert spend is not None
        assert spend.spend(SpendClass.MERGE_DEFERRED_THEN_LANDED) == pytest.approx(3.0)

    async def test_a_status_read_error_makes_the_spend_unavailable(self, tmp_path: Path):
        db = _runs_db(tmp_path, _report('md', WorkflowOutcome.MERGE_DEFERRED))

        spend = await _spend(db, _StatusReader({}, RuntimeError('mcp down')))

        assert spend is None

    async def test_a_raising_status_reader_makes_the_spend_unavailable(self, tmp_path: Path):
        db = _runs_db(tmp_path, _report('md', WorkflowOutcome.MERGE_DEFERRED))

        assert await _spend(db, _raising_reader) is None

    async def test_an_unknown_status_makes_the_spend_unavailable(self, tmp_path: Path):
        db = _runs_db(tmp_path, _report('md', WorkflowOutcome.MERGE_DEFERRED))

        assert await _spend(db, _StatusReader({'md': 'landed-ish'})) is None

    async def test_a_missing_db_makes_the_spend_unavailable(self, tmp_path: Path):
        assert await _spend(tmp_path / 'absent.db', _StatusReader({})) is None

    async def test_a_db_without_task_results_makes_the_spend_unavailable(self, tmp_path: Path):
        db = tmp_path / 'events-only.db'
        conn = sqlite3.connect(db)
        conn.execute('CREATE TABLE events (id INTEGER PRIMARY KEY)')
        conn.close()

        assert await _spend(db, _StatusReader({})) is None


def _inputs(task_spend: TaskSpend | None) -> digest.DigestInputs:
    return digest.DigestInputs(
        window_start_iso=WINDOW_START,
        window_end_iso=WINDOW_END,
        escalation_stats=digest.EscalationStats(),
        done_count=0,
        cost_stats=digest.CostStats(),
        parked_live=0,
        parked_window_churn=0,
        ewa_value=0.0,
        ewa_threshold=1.0,
        tripped=False,
        anomaly_flags={},
        watcher_clusters=[],
        dry_run_proposals=[],
        task_spend=task_spend,
    )


def _section(markdown: str) -> str:
    start = markdown.index(SECTION)
    end = markdown.find('\n## ', start + len(SECTION))
    return markdown[start:] if end == -1 else markdown[start:end]


def _breakdown() -> TaskSpend:
    """$10 of task spend: $4 done on its attempt and $1-$2 in each other class."""
    return classify_task_spend(
        [
            result_row('d1', WorkflowOutcome.DONE, cost=4.0),
            result_row(
                'r1', WorkflowOutcome.CANCELLED, cost=2.0, block_reason=SHUTDOWN_DRAIN_CANCEL_REASON
            ),
            result_row('md', WorkflowOutcome.MERGE_DEFERRED),
            result_row('rq', WorkflowOutcome.REQUEUED),
            result_row('live', WorkflowOutcome.REQUEUED),
            result_row('gone', WorkflowOutcome.BLOCKED),
        ],
        {'md': TaskStatus.DONE, 'rq': TaskStatus.DONE, 'live': TaskStatus.PENDING},
    )


class TestTaskSpendSection:
    def test_the_section_follows_the_cost_section(self):
        markdown = digest.render_digest_markdown(_inputs(_breakdown()))

        assert markdown.index('## Cost') < markdown.index(SECTION)
        assert markdown.index(SECTION) < markdown.index('## Parked tasks')

    def test_a_breakdown_renders_total_landed_and_the_done_non_done_split(self):
        section = _section(digest.render_digest_markdown(_inputs(_breakdown())))

        assert '$10.00' in section
        assert (
            '- Landed overall (done on this attempt + merge-deferred-then-landed + '
            'earlier attempts of tasks that landed): $6.00 (60.0%)'
        ) in section
        assert '- Done on this attempt: $4.00 (40.0%)' in section
        assert '- Non-done share: $6.00 (60.0%)' in section
        assert '  - discarded: $1.00 (10.0%)' in section
        assert '  - restart overhead: $2.00 (20.0%)' in section
        assert '  - merge-deferred-then-landed: $1.00 (10.0%)' in section
        assert '  - earlier attempts of tasks that landed: $1.00 (10.0%)' in section
        assert '  - not landed yet: $1.00 (10.0%)' in section

    def test_every_non_done_class_gets_one_sub_line(self):
        section = _section(digest.render_digest_markdown(_inputs(_breakdown())))

        for cls in SpendClass:
            if cls is SpendClass.DONE:
                continue
            assert section.count(f'  - {cls.value}: ') == 1

    def test_the_unrecorded_in_flight_invocation_is_named(self):
        section = _section(digest.render_digest_markdown(_inputs(_breakdown())))

        assert 'restart overhead excludes the agent invocation in flight at each drain' in (
            section.lower()
        )
        assert 'not recorded' in section

    def test_the_section_says_it_is_a_lower_bound_beside_the_cost_section(self):
        section = _section(digest.render_digest_markdown(_inputs(_breakdown())))

        assert '- A lower bound, not reconcilable with ## Cost' in section
        assert "replaces its earlier attempt's row" in section
        assert 'records $0' in section

    def test_unavailable_spend_says_so(self):
        section = _section(digest.render_digest_markdown(_inputs(None)))

        assert '_unavailable' in section

    def test_a_window_with_no_spend_renders_none(self):
        section = _section(digest.render_digest_markdown(_inputs(classify_task_spend([], {}))))

        assert '_none_' in section
