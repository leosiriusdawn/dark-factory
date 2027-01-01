"""A task's review on another machine, as its workflow sees it (plans/remote-agent-workers-prd.md proof B2-B6, task 15642).

Few and slow: the matrix of cases is in ``test_agent_dispatch.py``.
"""

from __future__ import annotations

from typing import Any

import pytest
from _agent_host_scene import HOST_NAME
from _fake_review_cli import SUMMARY
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _remote_review_scene import CREDENTIALS, RemoteReviews, remote_reviews
from _scene_git import git
from shared.cost_store import CostStore
from shared.run_events import EventType

from orchestrator.agent_attempt_state import AttemptState
from orchestrator.config import TimeoutsConfig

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
    assert scene.runs_here() == []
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
    assert set(_servers(run)) == {'verdict-tools'}
    for central in ('/mcp', 'fused', 'ESCALATION'):
        for text in (str(run['argv'][1:]), run['mcp_config'], *_settings(run)):
            assert central not in text, text


def _servers(run: dict[str, Any]) -> list[str]:
    import json
    return list(json.loads(run['mcp_config'])['mcpServers'])


def _settings(run: dict[str, Any]) -> list[str]:
    """The environment of a run, without the paths of this test."""
    return [f'{name}={value}' for name, value in run['environment'].items() if '/' not in value]


async def test_uncommitted_work_keeps_the_review_here(remote_reviews: Any) -> None:
    scene: RemoteReviews = await remote_reviews()
    (scene.lane / 'notes.py').write_text('todo = 1\n')

    review = await scene.review()

    assert review['verdict'] == 'PASS'
    assert len(scene.runs_here()) == 1
    [placed] = scene.told(EventType.agent_attempt_placed)
    assert (placed['host'], placed['reason']) == (None, 'dirty')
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


@pytest.mark.parametrize(('behaviour', 'verdict'), [('lingers', 'ERROR'), ('fails', 'PASS')])
async def test_the_reviewer_gate_judges_a_run_there_as_one_here(
    remote_reviews: Any, behaviour: str, verdict: str,
) -> None:
    """A timed-out reviewer's verdict may be of a partial pass; one that failed after it submitted is salvaged."""
    scene: RemoteReviews = await remote_reviews(
        timeouts=TimeoutsConfig(reviewer=12.0, working_idle_secs=12.0))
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
