"""How the workstation connects to an agent host (orchestrator/agent_host_ssh.py).

The options are resolved by the real ssh client with ``-G``, which prints the
configuration it would use and contacts nothing.
"""

from __future__ import annotations

import shlex
from pathlib import Path

import pytest
from shared.testing_own_time import run_on_own_time

from orchestrator.agent_host_ssh import agent_host_link
from orchestrator.agent_hosts import AgentHost
from orchestrator.gate_deployment import SSH_BASE_OPTS, SshLink, git_ssh_config

pytestmark = pytest.mark.medium

_HOST_KEY = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBox'

_CHILD_OWN_TIME_BUDGET_SECS = 60.0

# An operator's ssh config asking for the opposite of every option under test.
_CONTRARY_CONFIG = """\
Host *
    StrictHostKeyChecking no
    VerifyHostKeyDNS yes
    UserKnownHostsFile /home/op/.ssh/known_hosts
    GlobalKnownHostsFile /etc/ssh/ssh_known_hosts
    HostKeyAlias another
    KnownHostsCommand /bin/echo another key
    UpdateHostKeys yes
    ControlMaster auto
    ControlPath /tmp/master-%C
    BatchMode no
    ForwardAgent yes
    ForwardX11 yes
    LocalForward 8000 localhost:8000
    RequestTTY force
"""


def _printed_by(argv: list[str]) -> str:
    child = run_on_own_time(argv, budget=_CHILD_OWN_TIME_BUDGET_SECS)
    assert child.returncode == 0, child.stderr
    return child.stdout


async def _unused_run(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
    raise AssertionError('a link contacts nothing until it is used')


@pytest.fixture
def link() -> SshLink:
    host = AgentHost.model_validate({
        'ssh_host': 'box-alias', 'host_key': _HOST_KEY, 'machine_id': 'a' * 32, 'principal': 'agent',
        'worker_root': '/srv/work', 'gate_root': '/srv/gate', 'min_free_disk_gib': 1,
        'approved_files': '/srv/approved',
        'projects': {'p': {'git_target': '/srv/p.git', 'roles': ['reviewer_comprehensive'], 'slots': 1}},
    })
    return agent_host_link('box', host, _unused_run)


@pytest.fixture
def effective(link: SshLink, tmp_path: Path) -> dict[str, str]:
    """What the ssh client makes of the link's options over an operator's contrary ones."""
    config = tmp_path / 'ssh_config'
    config.write_text(_CONTRARY_CONFIG)
    printed = _printed_by(['ssh', '-G', '-F', str(config), *link.options, link.ssh_host])
    return dict(line.split(' ', 1) for line in printed.splitlines() if ' ' in line)


@pytest.mark.security_invariant
def test_only_the_rosters_key_identifies_the_host(effective: dict[str, str]):
    alias = effective['hostkeyalias']
    assert 'box' in alias
    assert effective['stricthostkeychecking'] in ('yes', 'true')
    assert effective['userknownhostsfile'] == '/dev/null'
    assert effective['globalknownhostsfile'] == '/dev/null'
    assert effective['updatehostkeys'] in ('no', 'false')
    assert effective['verifyhostkeydns'] in ('no', 'false')

    assert _printed_by(shlex.split(effective['knownhostscommand'])) == f'{alias} {_HOST_KEY}\n'


@pytest.mark.security_invariant
def test_no_shared_master_can_answer_in_the_hosts_place(effective: dict[str, str]):
    assert effective['controlmaster'] in ('no', 'false')
    assert effective.get('controlpath', 'none') == 'none'


@pytest.mark.security_invariant
def test_nothing_is_forwarded_and_nobody_is_prompted(effective: dict[str, str]):
    assert effective['batchmode'] == 'yes'
    assert effective['forwardagent'] == 'no'
    assert effective['forwardx11'] == 'no'
    assert effective['clearallforwardings'] == 'yes'
    assert 'localforward' not in effective
    assert effective['requesttty'] in ('no', 'false')


def test_the_link_keeps_the_bounds_every_remote_ssh_has(link: SshLink):
    assert link.ssh_host == 'box-alias'
    assert link.options[:len(SSH_BASE_OPTS)] == SSH_BASE_OPTS


def test_gits_shell_reads_the_options_back_unchanged(link: SshLink):
    _, config = git_ssh_config(link.options)
    assert shlex.split(config.removeprefix('core.sshCommand=')) == ['ssh', *link.options]
