"""A review checkpoint and its Phase 1: which commit it asks for, where the result goes, and what a failure costs.

The first test runs the harness's own checkpoint over a real repo, with only
the deep reviewer's LLM call replaced. The others drive a ``ReviewCheckpoint``
over an injected Phase 1 runner.
"""

from __future__ import annotations

import json
import shlex
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _review_landings import record_landing
from _review_merge_repo import commit_on_main, git_out, land_task_merge, scratch_review_repo
from _review_phase1 import phase1_result, phase1_runner
from shared.cli_invoke import AllAccountsCappedException
from shared.cli_result import AgentResult

from orchestrator.config import OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewOutcome, ReviewReport
from orchestrator.review_phase1 import KilledLeg, render_phase1
from orchestrator.review_pre_test import PreTestCommandResult
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_FAILING = phase1_result(
    VerifyResult(
        passed=False, summary='seven-smokes-red', test_output='stale bundle',
        lint_output='', type_output='',
    ),
    commit='e' * 40,
    provisioned=False,
)
_BROKEN_SETUP = PreTestCommandResult(
    command='npm run build', returncode=7, timed_out=False, duration_secs=1.0,
    output_tail='setup-broke-tail',
)

_KILLED = KilledLeg(
    unit='module:alpha:test', reason='ran out of its budget', output_tail='smoke-phase-tail',
    log=Path('/srv/logs/alpha/test.run-1.log'), run_again=True,
)


@pytest.fixture
def repo() -> Iterator[Path]:
    with scratch_review_repo('df-review-phase1-') as root:
        yield root


@pytest.fixture
def reviewer(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    reviewer = AsyncMock(return_value=AgentResult(
        success=True, output='', subtype='success',
        structured_output={'findings': [], 'summary': 'ok'},
    ))
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    return reviewer


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-A')


def _review_config(tmp_path: Path) -> ReviewConfig:
    return ReviewConfig(
        interval=2, full_review_on_complete=False, reports_dir=str(tmp_path / 'reports'),
    )


def _checkpoint(
    repo: Path, tmp_path: Path, store: EventStore, phase1: AsyncMock,
) -> ReviewCheckpoint:
    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}
    checkpoint = ReviewCheckpoint(
        OrchestratorConfig(project_root=repo, review=_review_config(tmp_path)),
        mcp=mcp, usage_gate=None, phase1=phase1,
    )
    checkpoint.event_store = store
    return checkpoint


def _land(repo: Path, store: EventStore, *task_ids: str) -> None:
    for task_id in task_ids:
        record_landing(store, task_id, land_task_merge(repo, task_id, {f'{task_id}.txt': task_id}))


def _saved(tmp_path: Path, report: ReviewReport) -> dict[str, Any]:
    return json.loads((tmp_path / 'reports' / f'review-{report.review_id}.json').read_text())


def _prompt(reviewer: AsyncMock) -> str:
    assert reviewer.await_args is not None, 'the deep reviewer was never invoked'
    return reviewer.await_args.kwargs['prompt']


async def test_a_landing_during_phase1_does_not_reach_the_tree_it_measures(
    repo: Path, tmp_path: Path, reviewer: AsyncMock,
) -> None:
    reviewed = commit_on_main(repo, {'app.txt': 'before'}, 'app')
    lands_then_reads_its_own_tree = tmp_path / 'checks.sh'
    lands_then_reads_its_own_tree.write_text(
        'set -e\n'
        f'cd {shlex.quote(str(repo))}\n'
        'printf after > app.txt\n'
        'git commit -q -m landed -- app.txt\n'
        'cd "$OLDPWD"\n'
        'echo "app.txt in $PWD reads $(cat app.txt)"\n'
        'test "$(cat app.txt)" = before\n'
    )
    config = OrchestratorConfig(
        project_root=repo,
        review=_review_config(tmp_path),
        test_command=f'bash {shlex.quote(str(lands_then_reads_its_own_tree))}',
        lint_command='true',
        type_check_command='true',
        concurrent_verify=False,
        verify_use_cgroup_scope=False,
    )
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        checkpoint = Harness(config).review_checkpoint
    assert checkpoint is not None

    report = await checkpoint.run_full()

    assert git_out(repo, 'rev-parse', 'main') != reviewed
    assert git_out(repo, 'show', 'main:app.txt') == 'after'
    assert _saved(tmp_path, report)['phase1_passed'] is True, _prompt(reviewer)


async def test_a_focused_review_measures_its_window_tip_on_the_checkpoints_event_store(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    phase1 = phase1_runner()
    checkpoint = _checkpoint(repo, tmp_path, store, phase1)
    _land(repo, store, '1', '2')

    report = await checkpoint.run_focused()

    assert report.scope is not None
    assert report.scope.tip == git_out(repo, 'rev-parse', 'main')
    phase1.assert_awaited_once_with(report.scope.tip, store)


async def test_a_full_review_names_no_commit(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    phase1 = phase1_runner()
    _land(repo, store, '1')

    await _checkpoint(repo, tmp_path, store, phase1).run_full()

    phase1.assert_awaited_once_with(None, store)


async def test_the_prompt_and_the_saved_report_carry_the_result(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    report = await _checkpoint(repo, tmp_path, store, phase1_runner(_FAILING)).run_focused()

    assert render_phase1(_FAILING, checkout=repo) in _prompt(reviewer)
    saved = _saved(tmp_path, report)
    assert (
        saved['phase1_commit'], saved['phase1_provisioned'],
        saved['phase1_passed'], saved['phase1_summary'],
    ) == ('e' * 40, False, False, 'seven-smokes-red')
    assert 'pre_test_commands' not in saved
    assert 'phase1_killed_legs' not in saved


async def test_a_failed_pre_test_command_reaches_the_prompt_and_the_saved_report(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    phase1 = phase1_runner(phase1_result(pre_test=(_BROKEN_SETUP,)))

    report = await _checkpoint(repo, tmp_path, store, phase1).run_focused()

    prompt = _prompt(reviewer)
    assert (
        prompt.index('## Phase 1 Results')
        < prompt.index(_BROKEN_SETUP.output_tail)
        < prompt.index('## Review Briefing')
    )
    [saved] = _saved(tmp_path, report)['pre_test_commands']
    assert (saved['command'], saved['returncode'], saved['timed_out'], saved['output_tail']) == (
        'npm run build', 7, False, 'setup-broke-tail',
    )


async def test_a_killed_leg_reaches_the_prompt_and_the_saved_report(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    phase1 = phase1_runner(replace(_FAILING, killed_legs=(_KILLED,)))

    report = await _checkpoint(repo, tmp_path, store, phase1).run_focused()

    prompt = _prompt(reviewer)
    assert (
        prompt.index('## Phase 1 Results')
        < prompt.index(_KILLED.output_tail)
        < prompt.index('## Review Briefing')
    )
    assert _saved(tmp_path, report)['phase1_killed_legs'] == [{
        'unit': 'module:alpha:test',
        'reason': 'ran out of its budget',
        'output_tail': 'smoke-phase-tail',
        'log': '/srv/logs/alpha/test.run-1.log',
        'run_again': True,
    }]


async def test_a_capped_review_still_reports_the_result(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    reviewer.side_effect = AllAccountsCappedException(retries=1, elapsed_secs=1.0, label='x')

    report = await _checkpoint(repo, tmp_path, store, phase1_runner(_FAILING)).run_focused()

    assert report.outcome is ReviewOutcome.SKIPPED_CAPPED
    assert report.phase1 == _FAILING


async def test_a_phase1_that_cannot_run_fails_the_review_before_the_reviewer_is_paid_for(
    repo: Path, tmp_path: Path, store: EventStore, reviewer: AsyncMock,
) -> None:
    phase1 = AsyncMock(side_effect=RuntimeError('no worktree'))
    checkpoint = _checkpoint(repo, tmp_path, store, phase1)
    _land(repo, store, '1', '2')

    with pytest.raises(RuntimeError, match='no worktree'):
        await checkpoint.run_focused()

    reviewer.assert_not_awaited()
    assert store.fetch_events_by_type_all_runs(
        EventType.review_checkpoint_run, fire_safe=False,
    ) == []
    assert checkpoint.due_review(datetime.now(UTC)) is ReviewMode.FOCUSED
