"""What an agent host must provide, and the verdict on one reading of it (orchestrator/agent_host_readiness.py)."""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from orchestrator.agent_execution import ProtocolIdentity
from orchestrator.agent_host_probe import (
    ApprovedFile,
    ContainmentFacts,
    DirectoryFacts,
    HostFacts,
    InstalledFiles,
    LoginIdentity,
    RepositoryFacts,
    SandboxFacts,
    Unread,
)
from orchestrator.agent_host_readiness import (
    MAX_OBSERVED_CHARS,
    AgentHostReport,
    Finding,
    Requirement,
    WorkstationReference,
    completed,
    deployment_finding,
    fact_findings,
    login_findings,
    protocol_finding,
    trust_finding,
)
from orchestrator.agent_hosts import AgentHost, AgentHostTarget
from orchestrator.agent_protocol import WorkerIdentity
from orchestrator.deployed_sha import DeployedSha

_GIB = 2**30
_MACHINE = '0123456789abcdef' * 2
_SHA = 'd' * 40
_OWN = ProtocolIdentity(version=1, fingerprint='e' * 64)
_FILES = {
    'CLAUDE.md': ApprovedFile(sha256='a' * 64, executable=False),
    'hooks/guard.sh': ApprovedFile(sha256='b' * 64, executable=True),
}


def _target(**grant: Any) -> AgentHostTarget:
    host = AgentHost.model_validate({
        'ssh_host': 'box-alias', 'host_key': 'ssh-ed25519 AAAA', 'machine_id': _MACHINE, 'principal': 'agent',
        'worker_root': '/srv/work', 'gate_root': '/srv/gate', 'min_free_disk_gib': 20,
        'approved_files': '/home/op/approved',
        'projects': {'dark_factory': {
            'git_target': '/srv/df.git', 'roles': ['reviewer_comprehensive'], 'slots': 2,
            'required_tools': ['git', 'uv'],
            'trust': {'source': True, 'prompts': True, 'provider_credential': True}, **grant,
        }},
    })
    return AgentHostTarget('box', host, 'dark_factory', host.projects['dark_factory'])


_REFERENCE = WorkstationReference(cli_version='2.1.302', approved_files=_FILES)
_LOGIN = LoginIdentity(machine_id=_MACHINE, principal='agent', uid=1001)
_FACTS = HostFacts(
    worker=WorkerIdentity(machine_id=_MACHINE, principal='agent', boot_id='boot', factory_sha=_SHA),
    checkout_modified=False,
    worker_root=DirectoryFacts(owner='agent', mode=0o700, writable=True),
    free_disk_bytes=20 * _GIB,
    cli_version='2.1.302',
    approved_files=InstalledFiles(files=_FILES),
    stored_logins=(),
    sandbox=SandboxFacts(available=True, confines=True),
    containment=ContainmentFacts(user_scope=True, linger=True),
    tools={'git': '/usr/bin/git', 'uv': '/home/agent/.local/bin/uv'},
    repository=RepositoryFacts(is_repository=True, writable=True),
)


def _facts(**changes: Any) -> HostFacts:
    return _FACTS.model_copy(update=changes)


def _findings(
    *, target: AgentHostTarget | None = None, reference: WorkstationReference = _REFERENCE,
    login: LoginIdentity = _LOGIN, answered_sha: str = _SHA, protocol: ProtocolIdentity = _OWN,
    facts: HostFacts = _FACTS,
) -> tuple[Finding, ...]:
    target = target or _target()
    return completed([
        trust_finding(target),
        Finding(Requirement.HOST_KEY, met=True, observed='accepted', required='the pinned key'),
        *login_findings(target, login),
        deployment_finding(_SHA, answered_sha),
        protocol_finding(_OWN, protocol),
        *fact_findings(target, reference, _SHA, facts),
    ], reason='nothing stopped')


def _report(findings: tuple[Finding, ...], *, target: AgentHostTarget | None = None) -> AgentHostReport:
    return AgentHostReport(
        target=target or _target(enabled=True),
        deployed=DeployedSha(_SHA, indeterminate=False, dirty_wire_path=True),
        gate_checkout=f'/srv/gate/{_SHA}', gate_built=True, own_protocol=_OWN, host_protocol=_OWN,
        observed_at=datetime(2026, 12, 30, 12, tzinfo=UTC), findings=findings,
    )


def test_a_host_meeting_every_requirement_is_ready():
    findings = _findings()

    assert [finding.requirement for finding in findings] == list(Requirement)
    assert all(finding.met for finding in findings), findings
    report = _report(findings)
    assert report.ready
    assert report.refusals == ()


_FAULTS: list[tuple[Requirement, dict[str, Any], tuple[str, ...]]] = [
    (Requirement.TRUST, {'target': _target(trust={'source': True})}, ('prompts', 'provider_credential')),
    (Requirement.MACHINE, {'login': dataclasses.replace(_LOGIN, machine_id='f' * 32)}, ('f' * 32, _MACHINE)),
    (Requirement.MACHINE,
     {'facts': _facts(worker=_FACTS.worker.model_copy(update={'machine_id': 'f' * 32}))}, ('f' * 32, _MACHINE)),
    (Requirement.PRINCIPAL, {'login': dataclasses.replace(_LOGIN, principal='leo')}, ('leo', 'agent')),
    (Requirement.PRINCIPAL, {'login': dataclasses.replace(_LOGIN, uid=0)}, ('uid 0',)),
    (Requirement.PRINCIPAL,
     {'facts': _facts(worker=_FACTS.worker.model_copy(update={'principal': 'leo'}))}, ('leo', 'agent')),
    (Requirement.TOOLCHAIN, {'facts': _facts(tools={'git': '/usr/bin/git', 'uv': None})}, ('missing uv',)),
    (Requirement.TOOLCHAIN, {'facts': _facts(tools={})}, ('missing git, uv',)),
    (Requirement.WORKER_ROOT, {'facts': _facts(worker_root=Unread(reason='Permission denied'))},
     ('Permission denied', '/srv/work')),
    (Requirement.WORKER_ROOT,
     {'facts': _facts(worker_root=DirectoryFacts(owner='leo', mode=0o700, writable=True))}, ('leo',)),
    (Requirement.WORKER_ROOT,
     {'facts': _facts(worker_root=DirectoryFacts(owner='agent', mode=0o750, writable=True))}, ('0750', '0700')),
    (Requirement.WORKER_ROOT,
     {'facts': _facts(worker_root=DirectoryFacts(owner='agent', mode=0o701, writable=True))}, ('0701',)),
    (Requirement.WORKER_ROOT,
     {'facts': _facts(worker_root=DirectoryFacts(owner='agent', mode=0o500, writable=False))}, ('not writable',)),
    (Requirement.DISK, {'facts': _facts(free_disk_bytes=20 * _GIB - 1)}, (str(20 * _GIB - 1), '20 GiB')),
    (Requirement.DISK, {'facts': _facts(free_disk_bytes=Unread(reason='Permission denied'))}, ('Permission denied', '20 GiB')),
    (Requirement.DEPLOYMENT, {'answered_sha': '0' * 40}, ('0' * 40, _SHA)),
    (Requirement.DEPLOYMENT,
     {'facts': _facts(worker=_FACTS.worker.model_copy(update={'factory_sha': '0' * 40}))}, ('0' * 40, _SHA)),
    (Requirement.DEPLOYMENT, {'facts': _facts(checkout_modified=True)}, ('modified',)),
    (Requirement.PROTOCOL, {'protocol': ProtocolIdentity(version=2, fingerprint='e' * 64)}, ('version 2',)),
    (Requirement.PROTOCOL, {'protocol': ProtocolIdentity(version=1, fingerprint='0' * 64)}, ('0' * 64, 'e' * 64)),
    (Requirement.PROVIDER_CLI, {'facts': _facts(cli_version='2.1.303')}, ('2.1.303', '2.1.302')),
    (Requirement.PROVIDER_CLI, {'facts': _facts(cli_version=Unread(reason='no answer in time'))}, ('no answer in time', '2.1.302')),
    (Requirement.PROVIDER_CLI,
     {'reference': dataclasses.replace(_REFERENCE, cli_version=Unread(reason='cannot run agent-cli'))},
     ('this workstation', 'cannot run agent-cli')),
    (Requirement.APPROVED_FILES,
     {'facts': _facts(approved_files=InstalledFiles(files={
         'CLAUDE.md': ApprovedFile(sha256='c' * 64, executable=False),
         'hooks/extra.sh': ApprovedFile(sha256='d' * 64, executable=True),
     }))}, ('changed CLAUDE.md', 'missing hooks/guard.sh', 'unapproved hooks/extra.sh')),
    (Requirement.APPROVED_FILES,
     {'facts': _facts(approved_files=InstalledFiles(files={
         **_FILES, 'hooks/guard.sh': ApprovedFile(sha256='b' * 64, executable=False),
     }))}, ('changed hooks/guard.sh',)),
    (Requirement.APPROVED_FILES,
     {'facts': _facts(approved_files=InstalledFiles(files=None, detail='hooks/x is not a plain file'))},
     ('hooks/x is not a plain file',)),
    (Requirement.APPROVED_FILES,
     {'reference': WorkstationReference(cli_version='2.1.302', approved_files=None, problem='cannot read /a')},
     ('cannot read /a',)),
    (Requirement.STORED_LOGIN,
     {'facts': _facts(stored_logins=('/home/agent/.claude/.credentials.json',))}, ('.credentials.json',)),
    (Requirement.SANDBOX,
     {'facts': _facts(sandbox=SandboxFacts(available=False, confines=False, detail='no Landlock'))}, ('no Landlock',)),
    (Requirement.SANDBOX,
     {'facts': _facts(sandbox=SandboxFacts(available=True, confines=False, detail='wrote outside'))},
     ('wrote outside',)),
    (Requirement.CONTAINMENT,
     {'facts': _facts(containment=ContainmentFacts(user_scope=False, linger=True, detail='no bus'))}, ('no bus',)),
    (Requirement.CONTAINMENT,
     {'facts': _facts(containment=ContainmentFacts(user_scope=True, linger=False, detail='linger is off'))},
     ('linger is off',)),
    (Requirement.PROJECT_REPOSITORY,
     {'facts': _facts(repository=RepositoryFacts(is_repository=False, writable=False, detail='not a repo'))},
     ('not a repo', '/srv/df.git')),
    (Requirement.PROJECT_REPOSITORY,
     {'facts': _facts(repository=RepositoryFacts(is_repository=True, writable=False, detail='cannot write'))},
     ('cannot write',)),
]


@pytest.mark.parametrize(
    ('requirement', 'fault', 'said'), _FAULTS, ids=[f'{fault[0]}-{i}' for i, fault in enumerate(_FAULTS)],
)
def test_one_fault_makes_exactly_its_requirement_unmet(
    requirement: Requirement, fault: dict[str, Any], said: tuple[str, ...],
):
    findings = _findings(**fault)

    [unmet] = [finding for finding in findings if not finding.met]
    assert unmet.requirement == requirement
    assert unmet.required
    for text in said:
        assert text in f'{unmet.observed} | {unmet.required}'
    report = _report(findings)
    assert not report.ready
    [refusal] = report.refusals
    assert requirement in refusal and said[0] in f'{refusal} | {unmet.required}'


def test_every_requirement_but_the_host_key_has_a_fault_above():
    assert {fault[0] for fault in _FAULTS} == set(Requirement) - {Requirement.HOST_KEY}


# ---------------------------------------------------------------------------
# the report
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('damage', [
    lambda findings: findings[:-1],
    lambda findings: (*findings, findings[-1]),
    lambda findings: (*findings[:-2], findings[-1], findings[-2]),
])
def test_a_report_holds_each_requirement_once_and_in_order(damage: Callable[[tuple[Finding, ...]], Any]):
    with pytest.raises(ValueError, match='sandbox|containment|project_repository'):
        _report(damage(_findings()))


def test_a_stage_that_never_ran_is_unmet_not_passed():
    findings = completed([trust_finding(_target())], reason='the host was not reached')

    assert [finding.requirement for finding in findings] == list(Requirement)
    assert findings[0].met
    for finding in findings[1:]:
        assert not finding.met
        assert finding.observed == 'not observed: the host was not reached'


def test_a_report_of_nothing_observed_is_not_ready():
    assert not _report(completed([], reason='stopped')).ready


def test_of_two_readings_an_unmet_one_stands():
    unmet = Finding(Requirement.MACHINE, met=False, observed='another', required='this one')
    met = Finding(Requirement.MACHINE, met=True, observed='this one', required='this one')

    for readings in ([unmet, met], [met, unmet]):
        [machine] = [f for f in completed(readings, reason='-') if f.requirement == Requirement.MACHINE]
        assert machine == unmet


def test_observed_text_is_one_bounded_line_keeping_both_ends():
    finding = Finding(
        Requirement.DEPLOYMENT, met=False, observed='first\n' + 'word ' * MAX_OBSERVED_CHARS + '\nlast', required='-',
    )

    assert len(finding.observed) <= MAX_OBSERVED_CHARS
    assert '\n' not in finding.observed
    assert finding.observed.startswith('first') and finding.observed.endswith('last')


def test_the_report_as_data():
    data = _report(_findings()).to_dict()

    assert json.loads(json.dumps(data)) == data
    assert (data['host'], data['project']) == ('box', 'dark_factory')
    assert (data['machine_id'], data['principal']) == (_MACHINE, 'agent')
    assert data['deployed'] == {'sha': _SHA, 'indeterminate': False, 'dirty_wire_path': True}
    assert data['gate'] == {'checkout': f'/srv/gate/{_SHA}', 'built': True}
    assert data['protocol'] == {
        'workstation': _OWN.model_dump(), 'host': _OWN.model_dump(),
    }
    assert data['grant'] == {'enabled': True, 'roles': ['reviewer_comprehensive'], 'slots': 2}
    assert data['observed_at'] == '2026-12-30T12:00:00+00:00'
    assert data['ready'] is True
    assert [row['requirement'] for row in data['requirements']] == [str(r) for r in Requirement]
    assert set(data['requirements'][0]) == {'requirement', 'heading', 'met', 'observed', 'required'}


def test_the_report_as_text_gives_each_requirement_a_line_and_says_what_is_missing():
    findings = _findings(facts=_facts(free_disk_bytes=1))

    text = _report(findings).render()

    lines = text.splitlines()
    for requirement in Requirement:
        assert len([line for line in lines if line.split()[1:2] == [str(requirement)]]) == 1
    [disk] = [line for line in lines if line.split()[1:2] == ['disk']]
    assert '20 GiB' in disk
    assert 'NOT READY' in lines[0]


def test_a_disabled_grant_can_be_ready_and_says_it_is_disabled():
    report = _report(_findings(), target=_target(enabled=False))

    assert report.ready
    assert report.to_dict()['grant']['enabled'] is False
    assert 'disabled' in report.render()
