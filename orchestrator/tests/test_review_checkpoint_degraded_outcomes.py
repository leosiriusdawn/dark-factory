"""A degraded review checkpoint says so: a cap skip keeps its trigger, a missing briefing is announced.

Drives ``ReviewCheckpoint`` only through its public trigger and run seams
(``due_review``, ``run_focused``, ``run_full``) against a real scratch
directory and a real EventStore the landings are written to, with Phase 1 and
the deep reviewer replaced by fakes.
"""

from __future__ import annotations

import json
import logging
import tempfile
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NoReturn
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import pydantic_spec, stamp_stock_routing_config
from _review_landings import record_landing
from _review_phase1 import RED_TEST, RED_VERIFY, phase1_result, phase1_runner
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cli_invoke import AllAccountsCappedException
from shared.cli_result import AgentResult

from orchestrator.config import OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import (
    NO_BRIEFING_NOTICE,
    ReviewCheckpoint,
    ReviewOutcome,
)
from orchestrator.reviewer_failure import ReviewerFailureKind

pytestmark = pytest.mark.medium

_BRIEFING_PATH = 'review/briefing.yaml'
_YAML_FENCE = '```yaml'
_PHASE1_LOGS = Path('/srv/logs/review-phase1/stamp-cccccccccccc')


@pytest.fixture
def review_root() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix='df-review-degraded-') as scratch:
        root = Path(scratch) / 'project'
        root.mkdir()
        assert '/tmp/pytest' not in str(root), (
            f'{root} contains "/tmp/pytest", which ReviewCheckpoint._run_review refuses '
            'as a project_root; this fixture must live outside pytest basetemp'
        )
        yield root


def _make_checkpoint(
    review_root: Path, tmp_path: Path, *,
    full_review_on_complete: bool = True, phase1: AsyncMock | None = None,
) -> ReviewCheckpoint:
    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.project_root = review_root
    config.module_configs_or_empty = {}
    config.review = ReviewConfig(
        interval=2,
        full_review_on_complete=full_review_on_complete,
        full_review_min_interval_secs=86400.0,
        full_review_min_tasks=2,
        briefing_path=_BRIEFING_PATH,
        reports_dir=str(tmp_path / 'reports'),
    )
    config.models.deep_reviewer = 'opus'
    config.max_turns.deep_reviewer = 50
    config.budgets.deep_reviewer = 10.0
    config.effort.deep_reviewer = 'max'
    config.backends.deep_reviewer = 'claude'
    config.fused_memory.project_id = 'test-project'
    config.escalation.host = 'localhost'
    config.escalation.port = 9999
    stamp_stock_routing_config(config)

    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}

    cp = ReviewCheckpoint(config, mcp=mcp, usage_gate=None, phase1=phase1 or phase1_runner())
    cp.event_store = EventStore(tmp_path / 'runs.db', 'run-A')
    return cp


@pytest.fixture
def checkpoint(review_root: Path, tmp_path: Path) -> ReviewCheckpoint:
    return _make_checkpoint(review_root, tmp_path)


@pytest.fixture
def reviewer(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    reviewer = AsyncMock(return_value=AgentResult(
        success=True, output='', subtype='success',
        structured_output={'findings': [], 'summary': 'ok'},
    ))
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    return reviewer


def _cap(reviewer: AsyncMock) -> None:
    reviewer.side_effect = AllAccountsCappedException(
        retries=1, elapsed_secs=1.0, label='Review checkpoint [x]',
    )


def _uncap(reviewer: AsyncMock) -> None:
    reviewer.side_effect = None


def _land_two(checkpoint: ReviewCheckpoint) -> None:
    assert checkpoint.event_store is not None
    record_landing(checkpoint.event_store, '1', None)
    record_landing(checkpoint.event_store, '2', None)


def _turn_capped(**overrides: Any) -> AgentResult:
    return AgentResult(**{
        'success': False, 'output': '', 'subtype': 'error_max_turns', 'turns': 50, **overrides,
    })


def _run_rows(checkpoint: ReviewCheckpoint) -> list[dict]:
    assert checkpoint.event_store is not None
    rows = checkpoint.event_store.fetch_events_by_type_all_runs(
        EventType.review_checkpoint_run, fire_safe=False,
    )
    return [row['data'] for row in rows]


def _due(checkpoint: ReviewCheckpoint) -> ReviewMode | None:
    return checkpoint.due_review(datetime.now(UTC))


def _prompt(reviewer: AsyncMock) -> str:
    assert reviewer.await_args is not None, 'the deep reviewer was never invoked'
    return reviewer.await_args.kwargs['prompt']


def _saved_report(tmp_path: Path, review_id: str) -> dict:
    return json.loads((tmp_path / 'reports' / f'review-{review_id}.json').read_text())


def _write_briefing(review_root: Path, content: str) -> None:
    path = review_root / _BRIEFING_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


@pytest.mark.asyncio
class TestCapSkippedCheckpointIsDeferred:
    async def test_capped_focused_review_is_skipped_and_keeps_its_trigger(
        self, review_root: Path, tmp_path: Path, reviewer: AsyncMock,
    ) -> None:
        checkpoint = _make_checkpoint(review_root, tmp_path, full_review_on_complete=False)
        _land_two(checkpoint)
        assert _due(checkpoint) is ReviewMode.FOCUSED
        _cap(reviewer)

        report = await checkpoint.run_focused()

        assert report.outcome is ReviewOutcome.SKIPPED_CAPPED
        assert _due(checkpoint) is ReviewMode.FOCUSED

    async def test_capped_full_review_keeps_the_full_review_due(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock,
    ) -> None:
        _land_two(checkpoint)
        assert _due(checkpoint) is ReviewMode.FULL
        _cap(reviewer)

        skipped = await checkpoint.run_full()

        assert skipped.outcome is ReviewOutcome.SKIPPED_CAPPED
        assert _due(checkpoint) is ReviewMode.FULL

        _uncap(reviewer)
        ran = await checkpoint.run_full()

        assert ran.outcome is ReviewOutcome.RAN
        assert _due(checkpoint) is None

    async def test_a_review_that_ran_persists_its_outcome(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        report = await checkpoint.run_focused()

        assert _saved_report(tmp_path, report.review_id)['outcome'] == 'ran'


@pytest.mark.asyncio
async def test_a_review_without_a_verdict_uses_up_its_trigger_but_not_its_landings(
    review_root: Path, tmp_path: Path, reviewer: AsyncMock,
) -> None:
    checkpoint = _make_checkpoint(review_root, tmp_path, full_review_on_complete=False)
    reported = reviewer.return_value
    _land_two(checkpoint)
    reviewer.return_value = _turn_capped()

    cut_off = await checkpoint.run_focused()

    assert cut_off.outcome is ReviewOutcome.RAN
    assert _due(checkpoint) is None

    _land_two(checkpoint)
    assert _due(checkpoint) is ReviewMode.FOCUSED
    reviewer.return_value = reported

    await checkpoint.run_focused()

    assert [(row['conclusive'], row['landings_covered']) for row in _run_rows(checkpoint)] == [
        (False, 2), (True, 4),
    ]
    assert _due(checkpoint) is None


@pytest.mark.asyncio
class TestAReviewWithoutAVerdictSaysWhy:
    async def test_a_turn_capped_reviewer_is_named_with_its_session(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        reviewer.return_value = _turn_capped(session_id='rv-1')

        report = await checkpoint.run_focused()

        assert report.reviewer_failure is not None
        assert report.reviewer_failure.kind is ReviewerFailureKind.TURN_CAP
        saved = _saved_report(tmp_path, report.review_id)
        assert saved['reviewer_failure']['kind'] == 'turn_cap'
        assert saved['reviewer_session_id'] == 'rv-1'
        assert saved['parse_failed'] is True

    @pytest.mark.parametrize('output', [
        'this is not json at all',
        '{"summary": "looked fine"}',
        '{"findings": "none"}',
        '{"findings": ["a finding in prose"]}',
    ])
    async def test_a_reviewer_that_finished_without_a_findings_list_left_no_verdict(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, output: str,
    ) -> None:
        reviewer.return_value = AgentResult(success=True, output=output, subtype='success')

        report = await checkpoint.run_focused()

        assert report.reviewer_failure is not None
        assert report.reviewer_failure.kind is ReviewerFailureKind.NO_VERDICT

    @pytest.mark.parametrize('description', ['missing } in x', 'missing { in x', 'an example: {"a": 1}'])
    @pytest.mark.parametrize('template', [
        '{verdict}', 'Traced f(){{...}}:\n\n```json\n{verdict}\n```\nThe {{}} case is minor.',
    ])
    async def test_braces_in_the_findings_or_around_them_do_not_hide_the_verdict(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, description: str, template: str,
    ) -> None:
        verdict = json.dumps({'findings': [{'description': description}, {'description': 'plain'}]}, indent=2)
        reviewer.return_value = AgentResult(
            success=True, output=template.format(verdict=verdict), subtype='success',
        )

        report = await checkpoint.run_focused()

        assert report.reviewer_failure is None
        assert report.findings_count == 2

    async def test_a_reviewer_that_reported_leaves_no_failure(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        report = await checkpoint.run_focused()

        assert report.reviewer_failure is None
        saved = _saved_report(tmp_path, report.review_id)
        assert saved['reviewer_failure'] is None
        assert saved['parse_failed'] is False

    async def test_a_review_skipped_for_capped_accounts_names_the_cap(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock,
    ) -> None:
        _cap(reviewer)

        report = await checkpoint.run_focused()

        assert report.outcome is ReviewOutcome.SKIPPED_CAPPED
        assert report.reviewer_failure is not None
        assert 'AllAccountsCappedException' in report.reviewer_failure.describe()


@pytest.mark.asyncio
class TestTheSavedReportKeepsARedPhase1:
    @pytest.mark.parametrize('reported', [True, False])
    async def test_a_red_phase1_is_saved_with_its_failing_output_and_logs(
        self, review_root: Path, tmp_path: Path, reviewer: AsyncMock, reported: bool,
    ) -> None:
        checkpoint = _make_checkpoint(
            review_root, tmp_path, phase1=phase1_runner(phase1_result(RED_VERIFY, log_dir=_PHASE1_LOGS)),
        )
        if not reported:
            reviewer.return_value = _turn_capped()

        report = await checkpoint.run_focused()

        saved = _saved_report(tmp_path, report.review_id)
        assert RED_TEST in saved['phase1_failure_report']
        assert saved['phase1_log_dir'] == str(_PHASE1_LOGS)

    async def test_a_green_phase1_has_no_failure_report(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        report = await checkpoint.run_focused()

        assert 'phase1_failure_report' not in _saved_report(tmp_path, report.review_id)


class _QueueThatCannotFile(EscalationQueue):
    """A real queue whose lookup and write both raise, so every filing into it fails."""

    def find_open(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError('queue unavailable')

    def submit(self, *_args: Any, **_kwargs: Any) -> NoReturn:
        raise RuntimeError('queue unavailable')


def _finish_without_json(reviewer: AsyncMock) -> None:
    reviewer.return_value = AgentResult(success=True, output='not json', subtype='success')


def _hit_the_turn_cap(reviewer: AsyncMock) -> None:
    reviewer.return_value = _turn_capped()


def _fail_before_the_reviewer_starts(checkpoint: ReviewCheckpoint, reviewer: AsyncMock) -> None:
    mcp = MagicMock()
    mcp.mcp_config_json.side_effect = RuntimeError('boom')
    checkpoint.mcp = mcp


def _fail_in_the_reviewer(checkpoint: ReviewCheckpoint, reviewer: AsyncMock) -> None:
    reviewer.side_effect = RuntimeError('boom')


@pytest.mark.asyncio
class TestARedPhase1WithoutAVerdictIsEscalated:
    @pytest.fixture
    def red_checkpoint(self, review_root: Path, tmp_path: Path) -> ReviewCheckpoint:
        checkpoint = _make_checkpoint(review_root, tmp_path, phase1=phase1_runner(phase1_result(RED_VERIFY)))
        checkpoint.escalation_queue = EscalationQueue(tmp_path / 'esc')
        return checkpoint

    @staticmethod
    def _filed(checkpoint: ReviewCheckpoint) -> list[Escalation]:
        assert checkpoint.escalation_queue is not None
        return checkpoint.escalation_queue.get_pending()

    @pytest.mark.parametrize('go_silent', [_hit_the_turn_cap, _finish_without_json, _cap])
    async def test_a_red_phase1_no_verdict_carries_files_one_record(
        self, red_checkpoint: ReviewCheckpoint, reviewer: AsyncMock, go_silent: Callable[[AsyncMock], None],
    ) -> None:
        go_silent(reviewer)

        report = await red_checkpoint.run_focused()

        [filed] = self._filed(red_checkpoint)
        assert filed.task_id == 'review-phase1'
        assert report.review_id in filed.detail
        assert RED_TEST in filed.detail

    @pytest.mark.parametrize('break_review', [_fail_before_the_reviewer_starts, _fail_in_the_reviewer])
    async def test_a_review_that_raises_after_a_red_phase1_files_it_and_still_raises(
        self, red_checkpoint: ReviewCheckpoint, reviewer: AsyncMock,
        break_review: Callable[[ReviewCheckpoint, AsyncMock], None],
    ) -> None:
        break_review(red_checkpoint, reviewer)

        with pytest.raises(RuntimeError, match='boom'):
            await red_checkpoint.run_focused()

        [filed] = self._filed(red_checkpoint)
        assert filed.task_id == 'review-phase1'
        assert 'RuntimeError: boom' in filed.detail
        assert RED_TEST in filed.detail
        assert _run_rows(red_checkpoint) == []

    async def test_a_review_that_raises_after_a_green_phase1_files_nothing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        checkpoint.escalation_queue = EscalationQueue(tmp_path / 'esc')
        _fail_in_the_reviewer(checkpoint, reviewer)

        with pytest.raises(RuntimeError, match='boom'):
            await checkpoint.run_focused()

        assert self._filed(checkpoint) == []

    async def test_a_red_phase1_the_reviewer_reported_on_files_nothing(
        self, red_checkpoint: ReviewCheckpoint, reviewer: AsyncMock,
    ) -> None:
        await red_checkpoint.run_focused()

        assert self._filed(red_checkpoint) == []

    async def test_a_green_phase1_without_a_verdict_files_nothing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        checkpoint.escalation_queue = EscalationQueue(tmp_path / 'esc')
        reviewer.return_value = _turn_capped()

        await checkpoint.run_focused()

        assert self._filed(checkpoint) == []

    @pytest.mark.parametrize('queue_type', [_QueueThatCannotFile, None])
    async def test_a_red_phase1_that_cannot_be_filed_is_logged_and_the_run_still_recorded(
        self, red_checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
        caplog: pytest.LogCaptureFixture, queue_type: type[EscalationQueue] | None,
    ) -> None:
        red_checkpoint.escalation_queue = None if queue_type is None else queue_type(tmp_path / 'broken')
        reviewer.return_value = _turn_capped()
        caplog.set_level(logging.ERROR, logger='orchestrator.review_checkpoint')

        report = await red_checkpoint.run_focused()

        assert [row['review_id'] for row in _run_rows(red_checkpoint)] == [report.review_id]
        assert any(
            record.levelno == logging.ERROR and report.review_id in record.getMessage()
            for record in caplog.records
        )


@pytest.mark.asyncio
class TestMissingBriefingIsAnnounced:
    async def _assert_announced_as_missing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        report = await checkpoint.run_focused()

        prompt = _prompt(reviewer)
        assert '## Review Briefing' in prompt
        assert NO_BRIEFING_NOTICE in prompt
        assert _YAML_FENCE not in prompt
        assert report.briefing_missing is True
        assert _saved_report(tmp_path, report.review_id)['briefing_missing'] is True

    async def test_absent_briefing_is_announced_outside_any_fence(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, tmp_path: Path,
    ) -> None:
        await self._assert_announced_as_missing(checkpoint, reviewer, tmp_path)

    async def test_present_briefing_is_fenced_as_yaml(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, review_root: Path,
        tmp_path: Path,
    ) -> None:
        _write_briefing(review_root, 'conventions: [x]\n')

        report = await checkpoint.run_focused()

        prompt = _prompt(reviewer)
        assert f'{_YAML_FENCE}\nconventions: [x]' in prompt
        assert NO_BRIEFING_NOTICE not in prompt
        assert report.briefing_missing is False
        assert _saved_report(tmp_path, report.review_id)['briefing_missing'] is False

    async def test_unreadable_briefing_is_treated_as_missing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, review_root: Path,
        tmp_path: Path,
    ) -> None:
        (review_root / _BRIEFING_PATH).mkdir(parents=True)

        await self._assert_announced_as_missing(checkpoint, reviewer, tmp_path)

    async def test_whitespace_only_briefing_is_treated_as_missing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock, review_root: Path,
        tmp_path: Path,
    ) -> None:
        _write_briefing(review_root, '  \n\t\n')

        await self._assert_announced_as_missing(checkpoint, reviewer, tmp_path)

    async def test_capped_review_without_a_briefing_still_flags_it_missing(
        self, checkpoint: ReviewCheckpoint, reviewer: AsyncMock,
    ) -> None:
        _cap(reviewer)

        report = await checkpoint.run_focused()

        assert report.outcome is ReviewOutcome.SKIPPED_CAPPED
        assert report.briefing_missing is True
