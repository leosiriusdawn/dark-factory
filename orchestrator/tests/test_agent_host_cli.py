"""``orchestrator agent-host check`` over a host that is this machine (orchestrator/agent_host_cli.py)."""

from __future__ import annotations

import asyncio
import getpass
import json
import uuid
from pathlib import Path

import pytest
import yaml
from _agent_attempt_fakes import WORKER, attempt_spec, workspace_ready
from _agent_host_scene import HOST_NAME, PROJECT_ID, AgentHostScene, build_agent_host_scene
from _import_probe import orchestrator_modules_loaded_by
from click.testing import CliRunner, Result
from shared.project_layout import agent_attempts_db

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    EffectOutcome,
    Owner,
    StartConfirmed,
    StartIntended,
)
from orchestrator.agent_host_health import HostFailed, HostHealth
from orchestrator.agent_host_readiness import Requirement
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_recovery import RecoveryReport
from orchestrator.agent_recovery_control import RecoverRequest
from orchestrator.agent_review_trial import ReviewTrial, TrialReport
from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig

pytestmark = pytest.mark.medium


class _Operator:
    """The scene, and an orchestrator config per project the operator might name."""

    def __init__(self, scene: AgentHostScene, monkeypatch: pytest.MonkeyPatch) -> None:
        self.scene = scene
        for name, value in scene.environ.items():
            monkeypatch.setenv(name, value)
        # The suite pins it for every test, and it outranks the config file's own project_root.
        monkeypatch.delenv('ORCH_PROJECT_ROOT', raising=False)
        monkeypatch.setattr('orchestrator.deployed_sha.resolve_code_checkout', lambda: scene.factory)

    def config(self, project: str) -> Path:
        project_root = self.scene.root / 'projects' / project
        project_root.mkdir(parents=True, exist_ok=True)
        path = self.scene.root / f'{project}.yaml'
        path.write_text(yaml.safe_dump({'project_root': str(project_root)}))
        return path

    @property
    def journal(self) -> Path:
        return agent_attempts_db(self.scene.root / 'projects' / PROJECT_ID)

    def ledger(self) -> AgentLedger:
        return AgentLedger(self.journal)

    def run(self, command: str, *options: str) -> Result:
        return CliRunner().invoke(
            main, ['agent-host', command, '--config', str(self.config(PROJECT_ID)), *options])

    def check(self, *options: str, host: str = HOST_NAME, project: str = PROJECT_ID) -> Result:
        return CliRunner().invoke(
            main, ['agent-host', 'check', '--host', host, '--config', str(self.config(project)), *options],
        )


@pytest.fixture
def operator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Operator:
    return _Operator(build_agent_host_scene(tmp_path, monkeypatch), monkeypatch)


def _rows(output: str) -> list[str]:
    return [words[1] for line in output.splitlines() if (words := line.split())[:1] in (['ok'], ['UNMET'])]


def test_a_ready_host_exits_0_with_a_row_per_requirement(operator: _Operator):
    result = operator.check()

    assert result.exit_code == 0, result.output
    assert _rows(result.stdout) == [str(requirement) for requirement in Requirement]
    assert 'READY' in result.stdout


def test_json_is_the_report_as_one_document(operator: _Operator):
    result = operator.check('--json')

    report = json.loads(result.stdout)
    assert result.exit_code == 0
    assert report['ready'] is True
    assert (report['host'], report['project']) == (HOST_NAME, PROJECT_ID)
    assert len(report['deployed']['sha']) == 40
    assert [row['requirement'] for row in report['requirements']] == [str(r) for r in Requirement]


def test_an_unmet_requirement_exits_1_and_is_named(operator: _Operator):
    (operator.scene.sysbin / 'sometool').unlink()

    result = operator.check()

    assert result.exit_code == 1
    [unmet] = [line for line in result.stdout.splitlines() if line.startswith('UNMET')]
    assert 'toolchain' in unmet and 'sometool' in unmet


def test_a_disabled_grant_can_be_checked_and_is_shown_disabled(operator: _Operator):
    operator.scene.grant_fields['enabled'] = False
    operator.scene.write_roster()

    result = operator.check()

    assert result.exit_code == 0
    assert 'grant: disabled' in result.stdout


def test_the_config_chooses_the_project(operator: _Operator):
    result = operator.check(project='other_project')

    assert result.exit_code == 2
    assert "grants project 'other_project' nothing" in result.stderr
    assert operator.scene.ssh_calls() == []


def test_an_unknown_host_is_refused_before_contact(operator: _Operator):
    result = operator.check(host='nobox')

    assert result.exit_code == 2
    assert "no agent host 'nobox'" in result.stderr
    assert operator.scene.ssh_calls() == []


def test_a_verify_host_is_refused_before_contact(operator: _Operator):
    Path(operator.scene.environ['ORCH_VERIFY_HOSTS_FILE']).write_text(yaml.safe_dump({'hosts': {'gatebox': {
        'ssh_host': 'gatebox', 'df_checkout_path': '/srv/df',
        'projects': {PROJECT_ID: {'git_remote': 'gatebox', 'trust': 'trusted'}},
    }}}))

    result = operator.check(host='gatebox')

    assert result.exit_code == 2
    assert 'verify host' in result.stderr
    assert operator.scene.ssh_calls() == []


def test_a_malformed_roster_is_refused_before_contact(operator: _Operator):
    operator.scene.roster.write_text('hosts: {}\nhosts: {}\n')

    result = operator.check()

    assert result.exit_code == 2
    assert 'duplicate key' in result.stderr
    assert operator.scene.ssh_calls() == []


def test_without_a_readable_factory_checkout_nothing_is_deployed(
    operator: _Operator, monkeypatch: pytest.MonkeyPatch,
):
    monkeypatch.setattr('orchestrator.deployed_sha.resolve_code_checkout', lambda: None)

    result = operator.check()

    assert result.exit_code == 2
    assert 'commit' in result.stderr
    assert operator.scene.ssh_calls() == []


async def _lost(operator: _Operator) -> AttemptRecord:
    """An attempt a finished process left running on the host."""
    target = operator.scene.target()
    ledger = operator.ledger()
    record = await ledger.acquire(attempt_spec(task='42', project=PROJECT_ID), host_binding(target), slots=1)
    worker = WORKER.model_copy(update={
        'machine_id': target.host.machine_id, 'principal': target.host.principal})
    for event in (workspace_ready(record, worker=worker), StartIntended(), StartConfirmed()):
        record = (await ledger.apply(record.ref, event, by=Owner.WORKFLOW)).record
    return record


class TestStatus:
    def test_names_the_unresolved_attempt_without_asking_the_host(self, operator: _Operator):
        record = asyncio.run(_lost(operator))

        result = operator.run('status')

        assert result.exit_code == 0, result.output
        for fact in ('42', str(record.ref.request_id), HOST_NAME, 'running', 'fenced'):
            assert fact in result.stdout
        document = json.loads(operator.run('status', '--json').stdout)
        assert [attempt['request_id'] for attempt in document['attempts']] == [str(record.ref.request_id)]
        assert [host['name'] for host in document['hosts']] == [HOST_NAME]
        assert operator.scene.ssh_calls() == []

    def test_without_a_roster_and_a_journal_there_is_nothing(self, operator: _Operator):
        operator.scene.roster.write_text('hosts: {}\n')
        result = operator.run('status')
        assert (result.exit_code, 'no agent hosts' in result.stdout) == (0, True)
        assert not operator.journal.exists()
        assert not operator.journal.parent.exists()

    def test_an_unreadable_journal_exits_1_and_is_named(self, operator: _Operator):
        operator.journal.parent.mkdir(parents=True)
        operator.journal.write_bytes(b'half a download' * 1000)
        result = operator.run('status')
        assert result.exit_code == 1
        assert str(operator.journal) in result.stderr

    def test_an_unusable_roster_exits_1_and_still_shows_the_attempts(self, operator: _Operator):
        record = asyncio.run(_lost(operator))
        operator.scene.roster.write_text('hosts: {}\nhosts: {}\n')
        result = operator.run('status')
        assert result.exit_code == 1
        assert 'duplicate key' in result.stderr
        assert str(record.ref.request_id) in result.stdout


class TestARecheck:
    def _bench(self, operator: _Operator) -> None:
        for _ in range(3):
            asyncio.run(operator.ledger().record_host(HOST_NAME, HostFailed(reason='no route')))

    def _health(self, operator: _Operator) -> HostHealth:
        [health] = asyncio.run(operator.ledger().snapshot()).hosts
        return health

    def test_that_passes_readmits_a_benched_host(self, operator: _Operator):
        self._bench(operator)
        result = operator.check()
        assert result.exit_code == 0
        assert 'readmitted' in result.stdout
        assert not self._health(operator).is_benched
        self._bench(operator)
        assert json.loads(operator.check('--json').stdout)['readmitted'] is True

    def test_that_fails_keeps_it_benched_for_the_new_reason(self, operator: _Operator):
        self._bench(operator)
        (operator.scene.sysbin / 'sometool').unlink()
        result = operator.check()
        assert result.exit_code == 1
        assert 'stays benched' in result.stdout
        health = self._health(operator)
        assert health.is_benched
        assert 'sometool' in str(health.last_failure)

    def test_of_a_host_that_is_not_benched_writes_nothing(self, operator: _Operator):
        (operator.scene.sysbin / 'sometool').unlink()
        assert operator.check().exit_code == 1
        assert not operator.journal.exists()


_PROOF = ('--terminated', 'host_isolated', '--evidence', 'powered off and wiped')
_GIVEN_UP = ('--reason', 'the disk died', '--loss', 'one review')


class TestRecoverAndAbandon:
    def _named(self, record: AttemptRecord) -> tuple[str, ...]:
        return ('--request', str(record.ref.request_id), '--generation', str(record.ref.generation))

    def _now(self, operator: _Operator, record: AttemptRecord) -> AttemptRecord:
        return asyncio.run(operator.ledger().attempt(record.ref))

    def test_a_worker_that_is_gone_leaves_it_unresolved(self, operator: _Operator):
        record = asyncio.run(_lost(operator))
        (operator.scene.root / 'unreachable').touch()

        result = operator.run('recover', *self._named(record))

        assert result.exit_code == 1, result.output
        assert 'unresolved' in result.stdout
        assert self._now(operator, record).is_active
        answer = json.loads(operator.run('recover', *self._named(record), '--reason', 'again', '--json').stdout)
        assert (answer['task_id'], answer['resolved']) == ('42', False)

    def test_an_abandonment_needs_proof_and_is_signed_with_the_login(self, operator: _Operator):
        record = asyncio.run(_lost(operator))

        refused = operator.run('abandon', *self._named(record), *_GIVEN_UP)
        assert refused.exit_code == 2
        assert 'unproven' in refused.stderr
        assert self._now(operator, record).is_active

        result = operator.run('abandon', *self._named(record), *_GIVEN_UP, *_PROOF)
        assert result.exit_code == 0, result.output
        given_up = self._now(operator, record).abandonment
        assert given_up is not None
        assert (given_up.event.operator, given_up.event.reason, given_up.event.loss) == (
            getpass.getuser(), 'the disk died', 'one review')

        again = operator.run('recover', *self._named(record))
        assert again.exit_code == 0
        assert 'the disk died' in again.stdout

    def test_recover_carries_what_each_open_call_did(
        self, operator: _Operator, monkeypatch: pytest.MonkeyPatch,
    ):
        asked: list[RecoverRequest] = []

        def carry_out(request: RecoverRequest, config: OrchestratorConfig) -> RecoveryReport:
            asked.append(request)
            return RecoveryReport(
                request_id='r', generation=1, project_id='p', task_id='42', host='box', state='settled', resolved=True,
                detail='settled')

        monkeypatch.setattr('orchestrator.agent_recovery_control.carry_out', carry_out)
        request = ('--request', str(uuid.uuid4()), '--generation', '1')

        told = operator.run('recover', *request, '--effect', 'call-1=applied', '--effect', 'a=b=not_applied')
        untold = operator.run('recover', *request)

        assert (told.exit_code, untold.exit_code) == (0, 0)
        assert [request.effects for request in asked] == [
            {'call-1': EffectOutcome.APPLIED, 'a=b': EffectOutcome.NOT_APPLIED}, {}]

    @pytest.mark.parametrize('options', [
        ('recover', '--request', str(uuid.uuid4()), '--generation', '1', '--effect', 'call-1'),
        ('recover', '--request', str(uuid.uuid4()), '--generation', '1', '--effect', 'call-1=unknown'),
        ('recover', '--request', str(uuid.uuid4()), '--generation', '1'),
        ('recover', '--request', 'half-an-id', '--generation', '1'),
        ('abandon', '--request', str(uuid.uuid4()), '--generation', '1', *_GIVEN_UP, '--effect', 'call-1'),
        ('abandon', '--request', str(uuid.uuid4()), '--generation', '1', *_GIVEN_UP, '--effect', 'call-1=maybe'),
        ('abandon', '--request', str(uuid.uuid4()), '--generation', '1', *_GIVEN_UP, '--evidence', 'alone'),
    ], ids=['no outcome to recover with', 'not known either', 'unknown', 'not an id', 'no outcome', 'no such outcome', 'no kind'])
    def test_what_cannot_be_asked_exits_2_and_writes_nothing(self, operator: _Operator, options: tuple[str, ...]):
        result = operator.run(*options)
        assert result.exit_code == 2
        assert result.stderr
        assert not operator.journal.exists()


class TestTrial:
    @pytest.fixture
    def tried(self, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
        """The trials that were run, each of which qualifies a host called after one that does."""
        ran: list[tuple[str, str]] = []

        async def run(trial: ReviewTrial, host_name: str, role: str) -> TrialReport:
            assert trial.usage_gate.account_names is not None
            ran.append((host_name, role))
            return TrialReport(
                host=host_name, machine_id='m-1', role=role, profile='reviewer', qualified=host_name == HOST_NAME,
                detail='what it showed', request_id='r-1')
        monkeypatch.setattr(ReviewTrial, 'run', run)
        return ran

    def test_exits_by_what_it_showed(self, operator: _Operator, tried: list[tuple[str, str]]):
        passed = operator.run('trial', '--host', HOST_NAME, '--role', 'reviewer_comprehensive')
        assert passed.exit_code == 0, passed.output
        assert 'QUALIFIED' in passed.stdout and 'r-1' in passed.stdout
        failed = operator.run('trial', '--host', 'other', '--role', 'reviewer_comprehensive', '--json')
        assert failed.exit_code == 1, failed.output
        assert json.loads(failed.stdout)['qualified'] is False
        assert tried == [(HOST_NAME, 'reviewer_comprehensive'), ('other', 'reviewer_comprehensive')]

    def test_that_is_refused_exits_2_before_contact(self, operator: _Operator):
        refused = operator.run('trial', '--host', 'nobox', '--role', 'reviewer_comprehensive')
        assert refused.exit_code == 2
        assert "no agent host 'nobox'" in refused.stderr
        assert operator.scene.ssh_calls() == []
        assert not operator.journal.exists()


def test_the_group_lists_check():
    result = CliRunner().invoke(main, ['agent-host', '--help'])
    assert result.exit_code == 0
    assert 'check' in result.stdout


def test_the_cli_does_not_load_the_bootstrap_until_it_is_asked(tmp_path: Path):
    loaded = orchestrator_modules_loaded_by('orchestrator.cli', tmp_path)
    assert 'orchestrator.cli' in loaded
    for module in ('agent_bootstrap', 'agent_transport', 'harness'):
        assert f'orchestrator.{module}' not in loaded
