"""A trial proves one host for reviews and touches nothing else (plans/remote-agent-workers-prd.md §2, task 15642)."""

from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _agent_frame_relay import Fate, FrameFault
from _agent_host_scene import HOST_NAME, PROJECT_ID
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _remote_review_scene import CREDENTIALS, RemoteReviews, remote_reviews
from _scene_git import git
from shared.account_state import AccountPhase
from shared.testing import drive_to
from shared.transcript_archive import resolve_archive_root

from orchestrator.agent_host_health import HostFailed
from orchestrator.agent_ledger import AgentLedger, LedgerSnapshot, LedgerUnavailable
from orchestrator.agent_protocol import Side
from orchestrator.agent_qualification import qualified_by, workstation_runtime
from orchestrator.agent_review_trial import ReviewTrial, TrialRefused, TrialReport
from orchestrator.agent_trial_receipt import TrialReceipt
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE
from orchestrator.config import TimeoutsConfig, TranscriptArchiveConfig

__all__ = ['remote_reviews']

pytestmark = [
    pytest.mark.medium,
    pytest.mark.asyncio,
    pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON),
]

ROLE = REVIEWER_COMPREHENSIVE.name


def _trial(scene: RemoteReviews, ledger: type[AgentLedger] = AgentLedger) -> ReviewTrial:
    gate = scene.workflow.usage_gate
    assert gate is not None
    return ReviewTrial(
        ledger=ledger(scene.ledger.db_path, policy=scene.ledger.policy), usage_gate=gate, cost_store=scene.store, config=scene.config,
        deployed_sha=scene.host.deployed, code_checkout=scene.host.factory, env=scene.host.environ)


@pytest.fixture
def untried(remote_reviews: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Any]:
    """Builds a host that was never tried and whose grant is disabled."""
    scratch = tmp_path / 'scratch'
    scratch.mkdir()
    monkeypatch.setattr('tempfile.tempdir', str(scratch))

    async def build(**config: Any) -> RemoteReviews:
        scene: RemoteReviews = await remote_reviews(qualified=False, **config)
        scene.host.grant_fields['enabled'] = False
        scene.host.write_roster()
        return scene
    return build


def _project_state(project: Path) -> dict[str, str]:
    return {
        'refs': git(project, 'for-each-ref'), 'HEAD': git(project, 'rev-parse', 'HEAD'),
        'changes': git(project, 'status', '--porcelain'), 'worktrees': git(project, 'worktree', 'list'),
    }


async def test_a_disabled_host_that_passes_is_qualified_and_nothing_is_left(
    untried: Any, tmp_path: Path,
) -> None:
    scene: RemoteReviews = await untried()
    scene.install_cli()
    before = _project_state(scene.project)

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert report.qualified, report.detail
    [receipt] = (await scene.ledger.snapshot()).trials
    target = scene.host.target()
    assert (report.host, report.machine_id, report.profile) == (HOST_NAME, target.host.machine_id, 'reviewer')
    assert (report.request_id, report.session_id, report.account) == (
        str(receipt.request_id), receipt.session_id, 'max-a')
    assert (report.verdict, report.cost_usd) == ('PASS', 0.25)
    assert report.transcript is not None
    assert Path(report.transcript).exists()
    assert receipt.runtime == workstation_runtime(scene.host.approved, scene.host.environ)
    assert qualified_by([receipt], environ=scene.host.environ)(target, ROLE)
    assert str(receipt.request_id) in report.render()
    assert report.to_dict()['qualified'] is True

    assert _project_state(scene.project) == before
    assert list((tmp_path / 'scratch').glob('agent-host-trial-*')) == []
    assert scene.host_refs() == []
    assert scene.runs_there() == []
    assert await scene.attempts() == []
    [row] = scene.rows()
    assert (row['role'], row['task_id'], row['attempt_request_id']) == (
        'agent_trial', None, str(receipt.request_id))
    assert row['run_id'] not in ('', 'run-1')

    scene.host.grant_fields['enabled'] = True
    scene.host.write_roster()
    scene.workflow._agent_dispatch = scene.dispatch()
    assert (await scene.review())['verdict'] == 'PASS'
    assert scene.runs_here() == []


@pytest.mark.defect('review:15642:a85d541aabc5')
async def test_while_archival_is_off_it_qualifies_and_names_no_transcript(untried: Any) -> None:
    scene: RemoteReviews = await untried(transcript_archive=TranscriptArchiveConfig(enabled=False))

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert report.qualified, report.detail
    assert report.transcript is None
    assert 'transcript' not in report.render()
    archive = resolve_archive_root(scene.project, scene.config.transcript_archive.root)
    assert list(archive.rglob('*.jsonl')) == []


async def test_it_is_given_a_change_like_a_tasks_and_a_cap_is_tried_again_there(
    untried: Any, tmp_path: Path,
) -> None:
    scene: RemoteReviews = await untried()
    log = tmp_path / 'kept'
    scene.install_cli(caps=1, state=log)

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert report.qualified, report.detail
    assert report.account == 'max-b'
    assert (report.cost_usd, report.attempts, report.spent_usd) == (0.25, 2, 0.5)
    first, second = scene.runs_in(log)
    assert '--resume' not in second['argv']
    assert first['argv'] != second['argv']
    assert scene.runs_here() == []
    for part in ('# Task Under Review', 'bounded', 'test_bounded.py', '+++ b/'):
        assert part in second['prompt']
    assert [row['returned'] for row in scene.rows()] == [0, 1]
    assert {row['role'] for row in scene.rows()} == {'agent_trial'}


@pytest.mark.defect('review:15642:2801566b0497')
async def test_when_every_account_is_capped_by_the_run_it_reports_what_that_spent(untried: Any) -> None:
    scene: RemoteReviews = await untried()
    scene.install_cli(caps=len(CREDENTIALS))

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert not report.qualified
    for named in ('2 attempt(s)', '0.50 USD', 'max-a', 'max-b'):
        assert named in report.detail
    rows = scene.rows()
    assert [(row['role'], row['cost_usd']) for row in rows] == [('agent_trial', 0.25)] * 2
    assert (report.request_id, report.account, report.cost_usd) == (
        rows[-1]['attempt_request_id'], rows[-1]['account_name'], 0.25)
    assert (report.attempts, report.spent_usd) == (2, 0.5)
    assert report.verdict is None
    assert report.transcript is not None
    assert Path(report.transcript).name == f'{report.session_id}.jsonl'
    assert (await scene.ledger.snapshot()).trials == ()
    assert scene.runs_here() == []


async def test_the_spend_of_a_capped_attempt_is_in_the_report_when_the_next_one_is_lost(untried: Any) -> None:
    scene: RemoteReviews = await untried()
    scene.install_cli(caps=1)
    scene.host.workers.plan([], *[[FrameFault(Side.WORKER, 'seal', Fate.CUT_BEFORE)]] * 3)

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert not report.qualified
    assert 'unresolved' in report.detail
    assert (report.request_id, report.cost_usd) == (None, None)
    assert (report.attempts, report.spent_usd) == (1, 0.25)
    assert 'spent: 0.25 USD in 1 attempt(s)' in report.render()


class _CannotKeepAReceipt(AgentLedger):
    async def record_trial(self, receipt: TrialReceipt) -> None:
        raise LedgerUnavailable(self.db_path, 'the disk is full')


class _CannotBeReadAfterTheRun(AgentLedger):
    async def snapshot(self) -> LedgerSnapshot:
        snapshot = await super().snapshot()
        if any(not attempt.is_active for attempt in snapshot.attempts):
            raise LedgerUnavailable(self.db_path, 'the disk is full')
        return snapshot


@pytest.mark.parametrize('ledger', [_CannotKeepAReceipt, _CannotBeReadAfterTheRun])
async def test_a_journal_that_fails_after_the_run_costs_the_receipt_and_not_the_report(
    untried: Any, ledger: type[AgentLedger],
) -> None:
    scene: RemoteReviews = await untried()

    report = await _trial(scene, ledger).run(HOST_NAME, ROLE)

    assert not report.qualified
    for named in ('passed', 'journal', 'the disk is full'):
        assert named in report.detail
    [row] = scene.rows()
    assert (report.request_id, report.account, report.verdict) == (row['attempt_request_id'], 'max-a', 'PASS')
    assert (report.cost_usd, report.attempts, report.spent_usd) == (0.25, 1, 0.25)
    assert (await scene.ledger.snapshot()).trials == ()


def _removes_a_tool(scene: RemoteReviews) -> None:
    (scene.host.sysbin / 'sometool').unlink()


def _cuts_the_line(scene: RemoteReviews) -> None:
    scene.host.workers.plan([FrameFault(Side.WORKER, 'seal', Fate.CUT_BEFORE)] * 3)


@pytest.mark.parametrize(('behaviour', 'limits', 'mishap', 'named'), [
    ({'submits': False}, {}, None, 'verdict'),
    pytest.param(
        {'lingers': True}, {'timeouts': TimeoutsConfig(reviewer=12.0, working_idle_secs=12.0)}, None, 'timed out',
        marks=pytest.mark.timing(reason='the reviewer timeout is the behaviour under test')),
    ({}, {}, _removes_a_tool, 'sometool'),
    ({}, {}, _cuts_the_line, 'unresolved'),
], ids=['no verdict', 'timed out', 'not ready', 'connection lost'])
async def test_one_that_fails_says_why_and_qualifies_nothing(
    untried: Any, behaviour: dict[str, Any], limits: dict[str, Any],
    mishap: Callable[[RemoteReviews], None] | None, named: str,
) -> None:
    scene: RemoteReviews = await untried(**limits)
    scene.install_cli(**behaviour)
    if mishap is not None:
        mishap(scene)

    report = await _trial(scene).run(HOST_NAME, ROLE)

    assert isinstance(report, TrialReport)
    assert not report.qualified
    assert named in report.detail
    assert report.detail in report.render()
    assert (await scene.ledger.snapshot()).trials == ()
    assert scene.runs_here() == []


async def _bench(scene: RemoteReviews) -> None:
    for _ in range(3):
        await scene.ledger.record_host(HOST_NAME, HostFailed(reason='no route'))


async def _distrust(scene: RemoteReviews) -> None:
    scene.host.grant_fields['trust'] = {}


async def _grant_another_role(scene: RemoteReviews) -> None:
    scene.host.grant_fields['roles'] = ['judge']


async def _cap_every_account(scene: RemoteReviews) -> None:

    gate = scene.workflow.usage_gate
    assert gate is not None
    for name in gate.account_names:
        drive_to(gate, name, AccountPhase.CAPPED)


async def _nothing(scene: RemoteReviews) -> None:
    pass


@pytest.mark.parametrize(('prepare', 'host', 'role', 'named'), [
    (_nothing, 'nobox', ROLE, 'nobox'),
    (_grant_another_role, HOST_NAME, ROLE, ROLE),
    (_distrust, HOST_NAME, ROLE, 'trust'),
    (_nothing, HOST_NAME, 'implementer', 'implementer'),
    (_bench, HOST_NAME, ROLE, 'no route'),
    (_cap_every_account, HOST_NAME, ROLE, 'account'),
], ids=['unknown host', 'role not granted', 'no trust', 'role of no worker', 'benched', 'no account'])
async def test_what_cannot_succeed_is_refused_before_any_contact(
    untried: Any, prepare: Callable[[RemoteReviews], Any], host: str, role: str, named: str,
) -> None:
    scene: RemoteReviews = await untried()
    await prepare(scene)
    scene.host.write_roster()
    with pytest.raises(TrialRefused, match=named):
        await _trial(scene).run(host, role)
    assert scene.host.ssh_calls() == []
    assert scene.rows() == []


async def test_a_receipt_is_for_the_runtime_the_trial_ran_under(untried: Any) -> None:
    scene: RemoteReviews = await untried()
    before = workstation_runtime(scene.host.approved, scene.host.environ)

    class Ledger(AgentLedger):
        async def record_trial(self, receipt: TrialReceipt) -> None:
            # The record of the receipt is the last thing a trial does, so this change comes after the run.
            (scene.host.approved / 'CLAUDE.md').write_text('be better\n')
            await super().record_trial(receipt)

    assert (await _trial(scene, Ledger).run(HOST_NAME, ROLE)).qualified

    [receipt] = (await scene.ledger.snapshot()).trials
    assert receipt.runtime == before
    assert receipt.project_id == PROJECT_ID
    assert not qualified_by([receipt], environ=scene.host.environ)(scene.host.target(), ROLE)
    assert os.environ['CLAUDE_BINARY'] == scene.host.environ['CLAUDE_BINARY']
