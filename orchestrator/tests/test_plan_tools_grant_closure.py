"""The implementer's exit from a grant step whose files a done step already confirmed unchanged (task 13175)."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _plan_model_helpers import read_model
from fastmcp import Client

from orchestrator.artifacts import PlanState, TaskArtifacts
from orchestrator.grant_edits import CLOSE_UNCHANGED_TOOL, UnmadeGrantEdit, append_grant_steps
from orchestrator.mcp import plan_tools
from orchestrator.mcp.markup_sink import MarkupChannels
from orchestrator.mcp.plan_tools import _close_grant_step_unchanged

pytestmark = pytest.mark.medium

_GRANT = UnmadeGrantEdit(escalation_id='esc-42-4', files=('lib.py',), resolution='edit lib.py only if the census says so')
_REASON = 'step-15 ran the census and found lib.py needs no change'


def _commit(repo: Path, message: str) -> str:
    subprocess.run(['git', 'commit', '-q', '--allow-empty', '-m', message], cwd=repo, check=True)
    return subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


def _artifacts(tmp_path: Path, files: list[str]) -> tuple[TaskArtifacts, str]:
    repo = seed_repo(tmp_path / 'repo')
    census = _commit(repo, 'census')
    artifacts = TaskArtifacts(repo)
    artifacts.init('42', 'title', 'description')
    artifacts.write_plan({
        'task_id': '42',
        'title': 'title',
        'files': files,
        'steps': [
            {'id': 'step-15', 'type': 'impl', 'description': 'census', 'status': 'done', 'commit': census},
            {'id': 'step-16', 'type': 'impl', 'description': 'later', 'status': 'pending', 'commit': None},
        ],
        '_finalized_at': '2026-12-09T10:00:00+00:00',
        '_confirmed_by': 'architect',
    })
    artifacts.stamp_plan_provenance('sess')
    artifacts.update_step_status('step-16', 'done', census)
    append_grant_steps(artifacts, [_GRANT])
    return artifacts, census


def _plan_bytes(artifacts: TaskArtifacts) -> bytes:
    return artifacts.artifact_path('plan.json').read_bytes()


def _step(artifacts: TaskArtifacts, step_id: str) -> dict:
    return next(step for step in artifacts.read_plan()['steps'] if step['id'] == step_id)


def test_closing_drops_the_grant_files_and_marks_the_grant_step_done_at_the_census_commit(tmp_path):
    artifacts, census = _artifacts(tmp_path, ['a.py', 'lib.py'])
    session = artifacts.read_plan()['_session_id']

    result = _close_grant_step_unchanged(artifacts, 'grant-esc-42-4', 'step-15', _REASON)

    assert result == {'status': 'ok', 'step_id': 'grant-esc-42-4', 'commit': census, 'dropped': ['lib.py']}
    plan = artifacts.read_plan()
    assert plan['files'] == ['a.py']
    assert plan['dropped_files'] == [
        {'path': 'lib.py', 'reason': _REASON, 'grant_step': 'grant-esc-42-4', 'confirmed_by_step': 'step-15'},
    ]
    assert _step(artifacts, 'grant-esc-42-4')['status'] == 'done'
    assert _step(artifacts, 'grant-esc-42-4')['commit'] == census
    assert artifacts.get_pending_steps() == []
    assert read_model(artifacts).state is PlanState.STAMPED
    assert plan['_session_id'] == session


@pytest.mark.parametrize(
    ('step_id', 'confirmed_by_step', 'reason', 'named'),
    [
        pytest.param('grant-esc-42-4', 'step-15', '  ', 'reason', id='blank-reason'),
        pytest.param('step-16', 'step-15', _REASON, 'grant step', id='not-a-grant-step'),
        pytest.param('grant-esc-42-4', 'step-99', _REASON, 'step-99', id='unknown-confirming-step'),
    ],
)
def test_a_refused_closure_reports_the_rule_and_writes_nothing(tmp_path, step_id, confirmed_by_step, reason, named):
    artifacts, _census = _artifacts(tmp_path, ['a.py', 'lib.py'])
    before = _plan_bytes(artifacts)

    result = _close_grant_step_unchanged(artifacts, step_id, confirmed_by_step, reason)

    assert result['status'] == 'error'
    assert named in result['message']
    assert _plan_bytes(artifacts) == before


def test_a_grant_on_the_last_declared_file_is_refused_with_the_drop_rule_and_writes_nothing(tmp_path):
    artifacts, _census = _artifacts(tmp_path, ['lib.py'])
    before = _plan_bytes(artifacts)

    result = _close_grant_step_unchanged(artifacts, 'grant-esc-42-4', 'step-15', _REASON)

    assert result['status'] == 'error'
    assert 'last file in the plan' in result['message']
    assert _plan_bytes(artifacts) == before
    assert _step(artifacts, 'grant-esc-42-4')['status'] == 'pending'


def test_a_multi_file_grant_refused_after_its_first_drop_writes_nothing(tmp_path):
    artifacts, _census = _artifacts(tmp_path, ['a.py', 'lib.py'])
    grant = UnmadeGrantEdit(escalation_id='esc-42-5', files=('a.py', 'lib.py'), resolution='edit both if needed')
    append_grant_steps(artifacts, [grant])
    before = _plan_bytes(artifacts)

    result = _close_grant_step_unchanged(artifacts, grant.step_id, 'step-15', _REASON)

    assert result['status'] == 'error'
    assert 'last file in the plan' in result['message']
    assert _plan_bytes(artifacts) == before
    assert _step(artifacts, grant.step_id)['status'] == 'pending'


@pytest.mark.asyncio
async def test_the_registered_tool_closes_the_grant(tmp_path):
    artifacts, census = _artifacts(tmp_path, ['a.py', 'lib.py'])

    server = plan_tools.create_server(artifacts, channels=MarkupChannels.production())
    async with Client(server) as client:
        result = await client.call_tool(CLOSE_UNCHANGED_TOOL, {
            'step_id': 'grant-esc-42-4', 'confirmed_by_step': 'step-15', 'reason': _REASON,
        })

    assert result.data['status'] == 'ok'
    assert artifacts.read_plan()['files'] == ['a.py']
    assert _step(artifacts, 'grant-esc-42-4')['commit'] == census
