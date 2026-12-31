"""scripts/deploy/agent_host_plan.py: what the agent-host provisioner reads from the roster."""

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from cli_subprocess_timeout import cli_timeout_from_env
from orchestrator.agent_host_readiness import Requirement
from orchestrator.agent_host_ssh import agent_ssh_options
from orchestrator.agent_hosts import load_agent_hosts
from orchestrator.gate_deployment import REMOTE_TOOL_PATH_PRELUDE
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

PLAN = Path(__file__).resolve().parents[1] / 'deploy' / 'agent_host_plan.py'
CLI_TIMEOUT = cli_timeout_from_env('AGENT_HOST_PLAN_TEST_TIMEOUT')
TOKEN = 'sentinel-credential'


def _tool(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f'#!/usr/bin/env bash\n{body}\n')
    path.chmod(0o755)


class Operator:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.roster = root / 'agent-hosts.yaml'
        self.approved = root / 'approved files'
        (self.approved / 'hooks').mkdir(parents=True)
        (self.approved / 'CLAUDE.md').write_text('be good\n')
        _tool(self.approved / 'hooks/guard.sh', 'exit 0')
        self.host: dict[str, Any] = {
            'ssh_host': 'box-alias', 'host_key': 'ssh-ed25519 AAAAbox', 'machine_id': 'a' * 32,
            'principal': 'agent', 'worker_root': '/srv/agent work', 'gate_root': '/srv/gate',
            'min_free_disk_gib': 20, 'approved_files': str(self.approved),
            'projects': {
                'dark_factory': {
                    'git_target': '/srv/df.git', 'roles': ['reviewer_comprehensive'], 'slots': 1,
                    'required_tools': ['git', 'uv'],
                    'trust': {'source': True, 'prompts': True, 'provider_credential': True},
                },
                'reify': {
                    'git_target': '/srv/re ify.git', 'roles': ['reviewer_comprehensive'], 'slots': 1,
                    'required_tools': ['git', 'cargo'],
                },
            },
        }
        self.tools = root / 'tools'
        _tool(self.tools / 'agent-cli', 'echo "2.1.302 (Claude Code)"')
        _tool(self.tools / 'uv', 'echo "uv 0.11.6"')
        _tool(self.tools / 'node', 'echo v22.22.3')
        self.env = {
            'HOME': str(root), 'PATH': f'{self.tools}:{os.environ["PATH"]}',
            'CLAUDE_BINARY': str(self.tools / 'agent-cli'),
            'ORCH_AGENT_HOSTS_FILE': str(self.roster),
            'ORCH_VERIFY_HOSTS_FILE': str(root / 'verify-hosts.yaml'),
            'CLAUDE_CODE_OAUTH_TOKEN': TOKEN,
        }
        self.out = root / 'out'

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(PLAN), *args], env=self.env, capture_output=True, text=True,
            timeout=CLI_TIMEOUT, check=False,
        )

    def render(self, host: str = 'box') -> subprocess.CompletedProcess[str]:
        if not self.roster.exists():
            self.roster.write_text(yaml.safe_dump({'hosts': {'box': self.host}}))
        return self.run('render', host, '--out', str(self.out))

    def refusal(self, host: str = 'box') -> str:
        proc = self.render(host)
        assert proc.returncode == 1, proc.stdout
        assert not self.out.exists()
        return proc.stderr


@pytest.fixture
def operator(tmp_path: Path) -> Operator:
    return Operator(tmp_path)


def _sourced(env_file: Path, name: str) -> list[str]:
    proc = subprocess.run(
        ['bash', '-c', 'source "$1"; declare -n value="$2"; printf "%s\\0" "${value[@]}"', '_', str(env_file), name],
        capture_output=True, text=True, timeout=CLI_TIMEOUT, check=True,
    )
    return proc.stdout.split('\0')[:-1]


def test_the_steps_are_the_requirements_in_order(operator: Operator) -> None:
    assert operator.run('steps').stdout.splitlines() == [str(requirement) for requirement in Requirement]
    titled = [line.split('\t') for line in operator.run('steps', '--titles').stdout.splitlines()]
    assert titled == [[str(requirement), requirement.heading] for requirement in Requirement]


def test_host_env_reads_back_exactly(operator: Operator) -> None:
    proc = operator.render()
    assert proc.returncode == 0, proc.stderr
    env_file = operator.out / 'host.env'

    scalars = {
        'HOST_NAME': 'box', 'SSH_HOST': 'box-alias', 'PRINCIPAL': 'agent', 'MACHINE_ID': 'a' * 32,
        'WORKER_ROOT': '/srv/agent work', 'GATE_ROOT': '/srv/gate', 'GATE_SOURCE': '/srv/gate/.source.git',
        'TOOL_PATH_PRELUDE': REMOTE_TOOL_PATH_PRELUDE,
        'REF_CLI_VERSION': '2.1.302', 'REF_UV_VERSION': '0.11.6', 'REF_NODE_VERSION': 'v22.22.3',
    }
    assert {name: _sourced(env_file, name) for name in scalars} == {name: [value] for name, value in scalars.items()}
    host = load_agent_hosts(operator.env).hosts['box']
    options = _sourced(env_file, 'SSH_OPTS')
    assert options == list(agent_ssh_options('box', host))
    assert any(' ' in option for option in options)
    assert _sourced(env_file, 'PROJECT_IDS') == ['dark_factory', 'reify']
    assert _sourced(env_file, 'TRUSTED_PROJECTS') == ['dark_factory']
    assert _sourced(env_file, 'WITHHELD_TRUST') == [
        f'hosts.box.projects.reify.trust.{item}' for item in ('source', 'prompts', 'provider_credential')
    ]
    assert _sourced(env_file, 'GIT_TARGETS') == ['/srv/df.git', '/srv/re ify.git']
    assert _sourced(env_file, 'REQUIRED_TOOLS') == ['cargo', 'git', 'uv']
    assert dict(zip(
        _sourced(env_file, 'APPROVED_FILES'), _sourced(env_file, 'APPROVED_MODES'), strict=True,
    )) == {'CLAUDE.md': '644', 'hooks/guard.sh': '755'}


def test_the_approved_files_are_rendered_as_they_were_judged(operator: Operator) -> None:
    assert operator.render().returncode == 0
    for name in ('CLAUDE.md', 'hooks/guard.sh'):
        assert (operator.out / 'approved' / name).read_bytes() == (operator.approved / name).read_bytes()


def test_no_credential_is_rendered(operator: Operator) -> None:
    proc = operator.render()
    assert proc.returncode == 0
    rendered = [path.read_text() for path in operator.out.rglob('*') if path.is_file()]
    assert not any(TOKEN in text for text in (*rendered, proc.stdout, proc.stderr))


def test_an_unknown_host_is_refused(operator: Operator) -> None:
    assert "no agent host 'nobox'" in operator.refusal('nobox')


def test_a_verify_host_is_refused(operator: Operator) -> None:
    (operator.root / 'verify-hosts.yaml').write_text(yaml.safe_dump({'hosts': {'gatebox': {
        'ssh_host': 'gatebox', 'df_checkout_path': '/srv/df', 'projects': {'dark_factory': {'git_remote': 'g'}},
    }}}))
    assert "'gatebox' is a verify host" in operator.refusal('gatebox')


def test_a_malformed_roster_is_refused(operator: Operator) -> None:
    operator.roster.write_text('hosts: {}\nhosts: {}\n')
    assert 'duplicate key' in operator.refusal()


def test_a_credential_among_the_approved_files_is_refused(operator: Operator) -> None:
    (operator.approved / '.credentials.json').write_text(TOKEN)
    refusal = operator.refusal()
    assert '.credentials.json' in refusal
    assert TOKEN not in refusal


def test_an_outsized_approved_file_is_refused(operator: Operator) -> None:
    (operator.approved / 'hooks/blob').write_bytes(b'x' * (2**20 + 1))
    assert 'hooks/blob' in operator.refusal()


def test_an_unreadable_workstation_cli_version_is_refused(operator: Operator) -> None:
    _tool(operator.tools / 'agent-cli', 'exit 1')
    refusal = operator.refusal()
    assert 'CLI' in refusal and 'exited 1' in refusal
