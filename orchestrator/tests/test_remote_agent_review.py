"""A task's review on another machine, as its workflow sees it (plans/remote-agent-workers-prd.md proof B2-B6, task 15642).

Few and slow: the matrix of cases is in ``test_agent_dispatch.py``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from _agent_host_scene import HOST_NAME
from _fake_review_cli import SUMMARY
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _poll_responsive import poll_responsive
from _remote_review_scene import CREDENTIALS, RemoteReviews, remote_reviews
from _scene_git import git
from shared.config_dir import CONFIG_DIR_PREFIX
from shared.cost_store import CostStore
from shared.run_events import EventType
from shared.transcript import transcript_exists

from orchestrator.agent_attempt_state import AttemptState
from orchestrator.agent_placement_view import AgentPlacement
from orchestrator.agent_review import ReviewPublisher
from orchestrator.config import TimeoutsConfig
from orchestrator.mcp_lifecycle import escalation_mcp_url

__all__ = ['remote_reviews']

pytestmark = [
    pytest.mark.medium,
    pytest.mark.asyncio,
    pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON),
]

ROLE = 'reviewer_comprehensive'


async def test_the_workers_verdict_is_the_review(remote_reviews: Any) -> None:
    scene: RemoteReviews = await remote_reviews()
    scene.install_cli(leaks_markup=True)

    review = await scene.review()

    assert (review['verdict'], review['summary']) == ('PASS', SUMMARY)
    assert scene.runs_here() == [], scene.told(EventType.agent_attempt_placed)
    [attempt] = await scene.attempts()
    assert attempt.state is AttemptState.SETTLED
    request_id, session_id = str(attempt.ref.request_id), str(attempt.session_id)

    [ended] = scene.told(EventType.invocation_end)
    assert ended['remote_attempt'] == {'request_id': request_id, 'host': HOST_NAME}
    [row] = scene.rows()
    assert (row['attempt_request_id'], row['account_name'], row['returned']) == (request_id, 'max-a', 1)
    assert (row['cost_usd'], row['cost_known'], row['session_id']) == (0.25, 1, session_id)
    assert scene.archived(session_id) is not None
    assert len(scene.leaked()) == 1

    [run] = scene.runs_there()
    assert set(json.loads(run['mcp_config'])['mcpServers']) == {'verdict-tools'}
    for central in (scene.config.fused_memory.url, escalation_mcp_url(scene.config.escalation)):
        address = central.removeprefix('http://').removesuffix('/mcp')
        for what in ('argv', 'mcp_config', 'environment'):
            assert address not in str(run[what]), what


@pytest.mark.defect('review:15642:a85d541aabc5')
async def test_a_review_that_arrives_after_archival_was_switched_off_is_not_archived(
    remote_reviews: Any, tmp_path: Path,
) -> None:
    scene: RemoteReviews = await remote_reviews()
    scene.install_cli(waits_for=tmp_path / 'go on')

    reviewing = asyncio.create_task(scene.review())
    await poll_responsive(scene.runs_there, label='the reviewer to start there')
    scene.config.transcript_archive.enabled = False
    (tmp_path / 'go on').touch()
    review = await reviewing

    assert review['verdict'] == 'PASS'
    [attempt] = await scene.attempts()
    assert attempt.state is AttemptState.SETTLED
    session_id = str(attempt.session_id)
    assert transcript_exists(scene.lane / '.task' / f'{CONFIG_DIR_PREFIX}42', session_id)
    assert scene.archived(session_id) is None


async def test_uncommitted_work_keeps_the_review_here(remote_reviews: Any) -> None:
    scene: RemoteReviews = await remote_reviews()
    (scene.lane / 'notes.py').write_text('todo = 1\n')

    review = await scene.review()

    assert review['verdict'] == 'PASS'
    assert len(scene.runs_here()) == 1
    [placed] = scene.told(EventType.agent_attempt_placed)
    assert (placed['host'], placed['reason']) == (None, 'dirty'), placed['detail']
    assert scene.host.ssh_calls() == []
    assert git(scene.project, '--git-dir', str(scene.host.project), 'count-objects').startswith('0 ')
    [row] = scene.rows()
    assert row['attempt_request_id'] is None


async def test_a_review_that_is_capped_there_is_resumed_here_on_the_next_account(remote_reviews: Any) -> None:
    scene: RemoteReviews = await remote_reviews()
    scene.install_cli(caps=1)

    review = await scene.review()

    assert review['verdict'] == 'PASS'
    [attempt] = await scene.attempts()
    assert attempt.state is AttemptState.SETTLED
    [resumed] = scene.runs_here()
    assert resumed['argv'][resumed['argv'].index('--resume') + 1] == attempt.session_id
    assert attempt.charge is not None
    assert attempt.charge.account_name == 'max-a'
    [row] = scene.rows()
    assert (row['attempt_request_id'], row['account_name'], row['session_id']) == (None, 'max-b', attempt.session_id)
    assert row['cost_usd'] == pytest.approx(0.25), 'the resumed run was charged the whole session'
    there, here = scene.told(EventType.agent_attempt_placed)
    assert (there['host'], here['host'], here['reason']) == (HOST_NAME, None, 'unsupported')
    assert 'resume_session_id' in here['detail']
    assert set(CREDENTIALS) == {'max-a', 'max-b'}


@pytest.mark.parametrize(('behaviour', 'limits', 'verdict'), [
    pytest.param(
        'lingers', {'timeouts': TimeoutsConfig(reviewer=12.0, working_idle_secs=12.0)}, 'ERROR',
        marks=pytest.mark.timing(reason='the reviewer timeout is the behaviour under test')),
    ('fails', {}, 'PASS'),
], ids=['lingers', 'fails'])
async def test_the_reviewer_gate_judges_a_run_there_as_one_here(
    remote_reviews: Any, behaviour: str, limits: dict[str, Any], verdict: str,
) -> None:
    """A timed-out reviewer's verdict may be of a partial pass; one that failed after it submitted is salvaged."""
    scene: RemoteReviews = await remote_reviews(**limits)
    scene.install_cli(**{behaviour: True})

    review = await scene.review()

    assert review['verdict'] == verdict
    assert scene.artifacts.read_verdict(ROLE) is not None
    [attempt] = await scene.attempts()
    assert attempt.state is AttemptState.SETTLED
    [row] = scene.rows()
    assert row['attempt_request_id'] == str(attempt.ref.request_id)


async def test_a_review_whose_cost_cannot_be_written_stands_and_is_left_to_recovery(
    remote_reviews: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    scene: RemoteReviews = await remote_reviews()

    async def fail(store: CostStore, **row: Any) -> None:
        raise OSError('the disk is full')
    monkeypatch.setattr(CostStore, 'save_invocation', fail)

    review = await scene.review()

    assert review['verdict'] == 'PASS'
    [attempt] = await scene.attempts()
    assert attempt.state is AttemptState.PUBLISHING
    assert 'recovery' in caplog.text


class TestUnderAHarness:
    async def test_it_is_seen_where_it_runs_and_outlives_a_disabled_grant(
        self, remote_reviews: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        scene: RemoteReviews = await remote_reviews()
        scene.install_cli(waits_for=tmp_path / 'go on')
        h = await scene.harness(monkeypatch)
        await h.git_ops.create_worktree('43')

        reviewing = asyncio.create_task(scene.review())
        await poll_responsive(scene.runs_there, label='the reviewer to start there')
        attempt = await poll_responsive(
            lambda: next((a for a in scene.ledger.snapshot_now().attempts if a.state is AttemptState.RUNNING), None),
            label='the journal to say that it runs')
        assert attempt is not None
        seen, sibling = h.task_runtime_snapshot()
        scene.host.grant_fields['enabled'] = False
        scene.host.write_roster()
        await h.agent_pool.reload(scene.host.environ)
        (tmp_path / 'go on').touch()
        review = await reviewing

        placement = seen.agent_placement
        assert isinstance(placement, AgentPlacement)
        assert (placement.host, placement.role, placement.state, placement.request_id) == (
            HOST_NAME, ROLE, AttemptState.RUNNING, str(attempt.ref.request_id))
        assert (sibling.task_id, sibling.agent_placement) == (43, None)
        assert review['verdict'] == 'PASS'
        assert (await scene.ledger.attempt(attempt.ref)).state is AttemptState.SETTLED
        assert h.task_runtime_snapshot()[0].agent_placement is None

        assert (await scene.review())['verdict'] == 'PASS'
        assert len(scene.runs_here()) == 1
        assert scene.told(EventType.agent_attempt_placed)[-1]['reason'] == 'disabled'

    async def test_one_that_dies_between_the_cost_and_the_settlement_leaves_one_row(
        self, remote_reviews: Any, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene: RemoteReviews = await remote_reviews()
        await scene.harness(monkeypatch)

        async def dies(publisher: ReviewPublisher, *settled: Any, **by: Any) -> None:
            raise RuntimeError('this process would have ended here')
        with monkeypatch.context() as first_life:
            first_life.setattr(ReviewPublisher, 'settle', dies)
            await scene.review()
        [left] = await scene.attempts()
        assert left.state is AttemptState.PUBLISHING
        [charged] = scene.rows()

        second = await scene.harness(monkeypatch)
        second._slot_workflow_registry().clear()
        await second.agent_recovery.take_over()
        assert (await second.agent_recovery.fences()).on('42') is not None
        await second.agent_recovery.reconcile()

        assert (await scene.ledger.attempt(left.ref)).state is AttemptState.SETTLED
        assert scene.rows() == [charged]
        assert (await second.agent_recovery.fences()).on('42') is None
