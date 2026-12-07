"""The harness's wiring of ``orchestrator.auto_eval_pair.AutoEvalPairGate``.

The gate's rule is tested in test_auto_eval_pair.py over fake ports; this file
checks that the harness hands the scheduler a callback whose ports reach the
harness's own task reads, git reads, escalation store and found_on_main stamp.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _landing_git_scenarios import LandingRepo
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.harness import Harness
from orchestrator.scheduler import SchedulerCallbacks

_ORIGINAL_ROW: dict[str, Any] = {
    'id': '2667', 'status': 'pending',
    'metadata': {'auto_eval_pair': '2700', 'optimistic_path': 'simple_task'},
}
_LANDED_REDO_ROW: dict[str, Any] = {
    'id': '2700', 'status': 'done',
    'metadata': {
        'auto_eval_redo': True, 'auto_eval_pair': '2667',
        'done_provenance': {'kind': 'merged', 'commit': '190e90693'},
    },
}


@dataclass(frozen=True)
class _WiredPairGate:
    harness: Harness
    callbacks: SchedulerCallbacks
    scheduler: MagicMock
    git: MagicMock


def _wired_pair_gate(mock_orch_config) -> _WiredPairGate:
    """A Harness whose redo 2700 has merged and whose task/2667 branch is absent."""
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.Scheduler') as scheduler_cls,
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        h = Harness(mock_orch_config)
    callbacks = scheduler_cls.call_args.kwargs['callbacks']
    assert isinstance(callbacks, SchedulerCallbacks)
    assert callbacks.auto_eval_pair_gate is not None

    scheduler = MagicMock()
    scheduler.get_task = AsyncMock(return_value=_LANDED_REDO_ROW)
    scheduler.mark_done = AsyncMock()
    scheduler.set_task_status = AsyncMock()
    h.scheduler = scheduler
    git = MagicMock()
    git.config.branch_prefix = 'task/'
    git.config.main_branch = 'main'
    git.resolve_branch_sha = AsyncMock(return_value=None)
    git.release_lane_for_terminal_task = AsyncMock()
    h.git_ops = git
    return _WiredPairGate(harness=h, callbacks=callbacks, scheduler=scheduler, git=git)


def _pending_escalation(*, level: int, severity: str) -> Escalation:
    return Escalation(
        id=f'esc-2667-{level}',
        task_id='2667',
        agent_role='workflow',
        severity=severity,
        category='design_concern',
        summary='x',
        level=level,
    )


@pytest.mark.asyncio
async def test_pair_gate_closes_the_original_found_on_main_once_its_redo_merged(
    mock_orch_config, tmp_path: Path,
) -> None:
    wired = _wired_pair_gate(mock_orch_config)
    wired.harness._escalation_queue = EscalationQueue(tmp_path / 'esc')
    assert wired.callbacks.auto_eval_pair_gate is not None

    withheld = await wired.callbacks.auto_eval_pair_gate(_ORIGINAL_ROW, {})

    assert withheld is True
    wired.scheduler.get_task.assert_awaited_with('2700')
    wired.scheduler.mark_done.assert_awaited_once()
    call = wired.scheduler.mark_done.await_args
    assert call.args == ('2667',)
    assert call.kwargs['kind'] == 'found_on_main'
    assert call.kwargs['sha'] == '190e90693'
    assert '2700' in call.kwargs['note']
    wired.git.resolve_branch_sha.assert_any_await('task/2667')


@pytest.mark.asyncio
@pytest.mark.parametrize('level', [0, 1, 2])
async def test_pair_gate_does_not_close_an_original_with_an_open_escalation(
    mock_orch_config, tmp_path: Path, level: int,
) -> None:
    wired = _wired_pair_gate(mock_orch_config)
    queue = EscalationQueue(tmp_path / 'esc')
    queue.submit(_pending_escalation(level=level, severity='blocking'))
    wired.harness._escalation_queue = queue
    assert wired.callbacks.auto_eval_pair_gate is not None

    assert await wired.callbacks.auto_eval_pair_gate(_ORIGINAL_ROW, {}) is False
    wired.scheduler.mark_done.assert_not_awaited()
    wired.scheduler.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_pair_gate_closes_past_an_info_only_escalation(
    mock_orch_config, tmp_path: Path,
) -> None:
    wired = _wired_pair_gate(mock_orch_config)
    queue = EscalationQueue(tmp_path / 'esc')
    queue.submit(_pending_escalation(level=0, severity='info'))
    wired.harness._escalation_queue = queue
    assert wired.callbacks.auto_eval_pair_gate is not None

    assert await wired.callbacks.auto_eval_pair_gate(_ORIGINAL_ROW, {}) is True
    wired.scheduler.mark_done.assert_awaited_once()
    call = wired.scheduler.mark_done.await_args
    assert call.args == ('2667',)
    assert call.kwargs['kind'] == 'found_on_main'


@pytest.mark.asyncio
async def test_pair_gate_does_not_close_without_an_escalation_store(mock_orch_config) -> None:
    wired = _wired_pair_gate(mock_orch_config)
    assert wired.harness._escalation_queue is None
    assert wired.callbacks.auto_eval_pair_gate is not None

    assert await wired.callbacks.auto_eval_pair_gate(_ORIGINAL_ROW, {}) is False
    wired.scheduler.mark_done.assert_not_awaited()


@pytest.mark.medium
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('reopen_at', 'closed'),
    [('2026-12-03T09:00:00+00:00', True), ('2026-12-03T11:00:00+00:00', False)],
    ids=['reopened-before-the-landing-commit', 'reopened-after-the-landing-commit'],
)
async def test_pair_gate_judges_a_reopen_by_the_landing_commits_committer_date(
    mock_orch_config, tmp_path: Path, reopen_at: str, closed: bool,
) -> None:
    (tmp_path / 'repo').mkdir()
    repo = LandingRepo.init(tmp_path / 'repo')
    repo.git('config', 'user.email', 'test@test.com')
    repo.git('config', 'user.name', 'Test')
    repo.env['GIT_COMMITTER_DATE'] = '2026-12-03T10:00:00+00:00'
    landing = repo.commit_empty('redo 2700 lands')
    wired = _wired_pair_gate(mock_orch_config)
    wired.harness._escalation_queue = EscalationQueue(tmp_path / 'esc')
    wired.git.project_root = repo.root
    wired.scheduler.get_task = AsyncMock(return_value={
        **_LANDED_REDO_ROW,
        'metadata': {
            **_LANDED_REDO_ROW['metadata'],
            'done_provenance': {'kind': 'merged', 'commit': landing},
        },
    })
    reopened = {**_ORIGINAL_ROW, 'metadata': {**_ORIGINAL_ROW['metadata'], 'reopen_at': reopen_at}}
    assert wired.callbacks.auto_eval_pair_gate is not None

    assert await wired.callbacks.auto_eval_pair_gate(reopened, {}) is closed
    assert wired.scheduler.mark_done.await_count == int(closed)
