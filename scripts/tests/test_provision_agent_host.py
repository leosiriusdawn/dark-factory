"""scripts/deploy/provision_agent_host.sh, driven through a fake ssh that runs the host locally.

HOME, the host's directories, the roster, the approved files and every tool a
step could install or run are under tmp_path.
"""

import functools
import getpass
import json
import os
import shlex
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from cli_subprocess_timeout import cli_timeout_from_env
from fake_verify_host_ssh import write_fake_ssh
from orchestrator.agent_host_ssh import agent_ssh_options
from orchestrator.agent_hosts import load_agent_hosts
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

DEPLOY = Path(__file__).resolve().parents[1] / 'deploy'
PROVISION = DEPLOY / 'provision_agent_host.sh'
PLAN = DEPLOY / 'agent_host_plan.py'
CLI_TIMEOUT = cli_timeout_from_env('PROVISION_AGENT_HOST_TEST_TIMEOUT')
TOKEN = 'sentinel-credential'
CLI_VERSION, UV_VERSION, NODE_VERSION = '2.1.302', '0.11.6', 'v22.22.3'
TRUST = {'source': True, 'prompts': True, 'provider_credential': True}
PUBLIC_KEY = 'ssh-ed25519 AAAAoperator operator@workstation'
CHECK_ONLY = {'disk', 'protocol', 'stored_login', 'sandbox'}

# The fake ssh, plus a record of the scripts sent to it on stdin.
_RECORDING_SSH = '''#!/usr/bin/env bash
case " $* " in
    *" bash -s "*) tee -a {log} | {ssh} "$@" ;;
    *) exec {ssh} "$@" ;;
esac
'''


class Scene:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.remote = root / 'remote'
        self.home = root / 'home'
        self.bin = root / 'bin'
        self.ssh_log = root / 'ssh.log'
        self.script_log = root / 'scripts.log'
        self.home.mkdir()
        self.approved = root / 'approved'
        self.tool(self.approved / 'hooks/guard.sh', 'exit 0')
        (self.approved / 'CLAUDE.md').write_text('be good\n')
        self.factory = root / 'factory'
        subprocess.run(['git', 'init', '-q', '-b', 'main', str(self.factory)], check=True)
        self.git(self.factory, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'x')

        self.tool(self.bin / 'agent-cli', f'echo "{CLI_VERSION} (Claude Code)"')
        self.tool(self.bin / 'claude', f'echo "{CLI_VERSION} (Claude Code)"')
        self.tool(self.bin / 'uv', f'[ "$1" != --version ] || echo "uv {UV_VERSION}"')
        self.tool(self.bin / 'node', f'echo {NODE_VERSION}')
        for name in ('node', 'npm', 'npx'):
            self.tool(self.home / '.local/node/bin' / name, f'echo {NODE_VERSION}')
        self.tool(self.bin / 'loginctl', 'echo yes')
        self.tool(self.bin / 'sometool', 'exit 0')
        self.tool(self.bin / 'curl', 'echo "nothing may be downloaded" >&2; exit 1')
        self.tool(self.bin / 'dpkg-query', 'echo "install ok installed"')
        # sudo refuses unless a test allows it; getent never answers with this machine's real home.
        self.tool(self.bin / 'sudo', 'exit 1')
        self.tool(self.bin / 'getent', f'echo "$2:x:1:1::{self.home}:/bin/bash"')
        self.tool(self.bin / 'orchestrator-stub', f'printf "%s\\n" "$@" > {root}/check.argv; exit "$(cat {root}/check.rc)"')
        (root / 'check.rc').write_text('0')
        recording = self.bin / 'recording-ssh'
        recording.write_text(_RECORDING_SSH.format(
            log=shlex.quote(str(self.script_log)), ssh=shlex.quote(str(write_fake_ssh(root))),
        ))
        recording.chmod(0o755)

        self.roster = root / 'agent-hosts.yaml'
        self.fields: dict[str, Any] = {
            'ssh_host': 'box-alias', 'host_key': 'ssh-ed25519 AAAAbox',
            'machine_id': Path('/etc/machine-id').read_text().strip(), 'principal': getpass.getuser(),
            'worker_root': str(self.remote / 'agent work'), 'gate_root': str(self.remote / 'gate'),
            'min_free_disk_gib': 1, 'approved_files': str(self.approved),
            'projects': {name: {
                'git_target': str(self.remote / f'repos/{name}.git'), 'roles': ['reviewer_comprehensive'],
                'slots': 1, 'required_tools': ['git', 'sometool'], 'trust': dict(TRUST),
            } for name in ('dark_factory', 'reify')},
        }
        self.env = {
            'HOME': str(self.home), 'PATH': f'{self.bin}:{os.environ["PATH"]}',
            'LANG': os.environ.get('LANG', 'C.UTF-8'),
            'CLAUDE_BINARY': str(self.bin / 'agent-cli'),
            'ORCH_AGENT_HOSTS_FILE': str(self.roster),
            'ORCH_VERIFY_HOSTS_FILE': str(root / 'verify-hosts.yaml'),
            'AGENT_HOST_PYTHON': sys.executable,
            'AGENT_HOST_SSH': str(recording),
            'AGENT_HOST_ORCHESTRATOR': str(self.bin / 'orchestrator-stub'),
            'AGENT_HOST_FACTORY_CHECKOUT': str(self.factory),
            'FAKE_SSH_LOG': str(self.ssh_log),
        }

    def withhold(self, trust: dict[str, bool] | None) -> None:
        """Give every project's grant exactly *trust*, or no `trust` key at all."""
        for grant in self.fields['projects'].values():
            del grant['trust']
            if trust is not None:
                grant['trust'] = trust

    @staticmethod
    def tool(path: Path, body: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'#!/usr/bin/env bash\n{body}\n')
        path.chmod(0o755)

    @staticmethod
    def git(repo: Path, *args: str) -> str:
        return subprocess.run(
            ['git', '-C', str(repo), *args], capture_output=True, text=True, check=True,
        ).stdout.strip()

    def run(self, *args: str, script: Path = PROVISION) -> subprocess.CompletedProcess[str]:
        if not self.roster.exists():
            self.roster.write_text(yaml.safe_dump({'hosts': {'box': self.fields}}))
        return subprocess.run(
            [str(script), *args], env=self.env, capture_output=True, text=True, timeout=CLI_TIMEOUT, check=False,
        )

    def apply(self, *args: str) -> subprocess.CompletedProcess[str]:
        return self.run('box', '--apply', *args)

    def ssh_calls(self) -> list[dict]:
        if not self.ssh_log.exists():
            return []
        return [json.loads(line) for line in self.ssh_log.read_text().splitlines()]

    def steps_on(self, alias: str) -> set[str]:
        """The steps whose scripts ran on *alias*."""
        return {call['step'] for call in self.ssh_calls() if call['step'] and alias in call['argv']}

    def files(self) -> dict[str, tuple[bytes, int]]:
        return {
            str(path): (path.read_bytes(), path.stat().st_mtime_ns)
            for tree in (self.home, self.remote) for path in sorted(tree.rglob('*')) if path.is_file()
        }


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return Scene(tmp_path)


@functools.cache
def _step_ids() -> tuple[str, ...]:
    return tuple(subprocess.run(
        [sys.executable, str(PLAN), 'steps'], capture_output=True, text=True, timeout=CLI_TIMEOUT, check=True,
    ).stdout.splitlines())


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


# ---------------------------------------------------------------------------
# the steps are the requirements
# ---------------------------------------------------------------------------


def test_the_scripts_steps_are_the_checks_requirements(scene: Scene) -> None:
    proc = scene.run('--list-steps')
    assert proc.returncode == 0, proc.stderr
    assert tuple(proc.stdout.splitlines()) == _step_ids()


def test_a_step_list_out_of_step_with_the_table_is_refused(scene: Scene) -> None:
    copy = scene.root / 'deploy'
    copy.mkdir()
    for name in (PROVISION.name, 'remote_steps.sh'):
        (copy / name).write_text((DEPLOY / name).read_text())
    (copy / PROVISION.name).chmod(0o755)
    ids = [step for step in _step_ids() if step != 'sandbox'] + ['teleport']
    (copy / PLAN.name).write_text(f'print({chr(10).join(ids)!r})\n')

    proc = scene.run('--list-steps', script=copy / PROVISION.name)

    assert proc.returncode == 2
    assert 'sandbox' in proc.stderr and 'teleport' in proc.stderr


# ---------------------------------------------------------------------------
# dry run and refusals: no ssh at all
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('token', [None, TOKEN])
def test_a_dry_run_says_what_each_step_would_do_and_contacts_nothing(scene: Scene, token: str | None) -> None:
    if token:
        scene.env['CLAUDE_CODE_OAUTH_TOKEN'] = token

    proc = scene.run('box', '--dry-run')

    assert proc.returncode == 0, proc.stderr
    lines = {line.split(':', 1)[0]: line for line in proc.stdout.splitlines()}
    assert tuple(name for name in lines if name in _step_ids()) == _step_ids()
    assert {step for step in _step_ids() if 'only checked' in lines[step]} == CHECK_ONLY
    assert 'dark_factory' in lines['trust'] and 'reify' in lines['trust']
    for value in ('box-alias', getpass.getuser(), str(scene.remote / 'agent work'), str(scene.remote / 'gate'),
                  str(scene.remote / 'repos/dark_factory.git'), CLI_VERSION):
        assert value in proc.stdout
    assert TOKEN not in proc.stdout + proc.stderr
    assert scene.ssh_calls() == []
    assert not scene.remote.exists()
    assert not (scene.root / 'check.argv').exists()


def _trust_fields(*items: str) -> list[str]:
    return [f'hosts.box.projects.{project}.trust.{item}' for project in ('dark_factory', 'reify') for item in items]


def test_a_dry_run_on_an_untrusted_host_says_apply_would_stop(scene: Scene) -> None:
    scene.withhold(None)

    proc = scene.run('box', '--dry-run')

    assert proc.returncode == 0, proc.stderr
    lines = {line.split(':', 1)[0]: line for line in proc.stdout.splitlines()}
    assert tuple(name for name in lines if name in _step_ids()) == _step_ids()
    assert '--apply would stop here' in lines['trust']
    for field in _trust_fields(*TRUST):
        assert field in lines['trust']
    assert scene.ssh_calls() == []


@pytest.mark.defect('review:15637:f02f27e7c9bd')
@pytest.mark.parametrize(('trust', 'missing', 'options'), [
    (None, tuple(TRUST), ()),
    (dict.fromkeys(TRUST, False), tuple(TRUST), ()),
    ({**TRUST, 'source': False}, ('source',), ()),
    ({**TRUST, 'prompts': False}, ('prompts',), ()),
    (None, tuple(TRUST), ('--admin', 'root-alias')),
], ids=['no_trust', 'all_false', 'no_source', 'no_prompts', 'admin'])
def test_a_machine_no_project_trusts_is_sent_nothing(
    scene: Scene, trust: dict[str, bool] | None, missing: tuple[str, ...], options: tuple[str, ...],
) -> None:
    scene.withhold(trust)

    proc = scene.apply(*options)

    assert proc.returncode != 0
    for field in _trust_fields(*missing):
        assert field in proc.stderr
    assert scene.ssh_calls() == []
    assert not scene.remote.exists()
    assert not (scene.home / '.claude').exists()
    assert not (scene.root / 'check.argv').exists()


@pytest.mark.parametrize('args', [
    ('box',), ('box', '--dry-run', '--apply'), ('--dry-run',), ('box', '--apply', '--teleport'),
    ('box', 'other', '--apply'), ('box', '--apply', '--admin'), ('box', '--apply', '--authorized-key', '/dev/null'),
], ids=['no_mode', 'both_modes', 'no_host', 'unknown_flag', 'two_hosts', 'no_value', 'key_without_admin'])
def test_a_usage_error_exits_2(scene: Scene, args: tuple[str, ...]) -> None:
    assert scene.run(*args).returncode == 2
    assert scene.ssh_calls() == []


def test_a_host_the_roster_does_not_grant_makes_no_ssh_call(scene: Scene) -> None:
    Path(scene.env['ORCH_VERIFY_HOSTS_FILE']).write_text(yaml.safe_dump({'hosts': {'gatebox': {
        'ssh_host': 'gatebox', 'df_checkout_path': '/srv/df', 'projects': {'dark_factory': {'git_remote': 'g'}},
    }}}))
    for host, reason in (('nobox', 'no agent host'), ('gatebox', 'verify host')):
        proc = scene.run(host, '--apply')
        assert proc.returncode != 0
        assert reason in proc.stderr
    scene.roster.write_text('hosts: {}\nhosts: {}\n')
    assert scene.apply().returncode != 0
    assert scene.ssh_calls() == []


def test_a_private_key_is_refused_as_an_authorized_key(scene: Scene) -> None:
    key = scene.root / 'id_ed25519'
    key.write_text(f'-----BEGIN OPENSSH PRIVATE KEY-----\n{TOKEN}\n')

    proc = scene.apply('--admin', 'root-alias', '--authorized-key', str(key))

    assert proc.returncode != 0
    assert TOKEN not in proc.stderr
    assert scene.ssh_calls() == []


# ---------------------------------------------------------------------------
# apply
# ---------------------------------------------------------------------------


def test_apply_prepares_the_login_then_returns_the_checks_verdict(scene: Scene) -> None:
    proc = scene.apply('--config', '/some/project.yaml')

    assert proc.returncode == 0, proc.stderr
    for root in ('agent work', 'gate'):
        assert _mode(scene.remote / root) == 0o700
    source = scene.remote / 'gate/.source.git'
    assert scene.git(source, 'rev-parse', 'refs/heads/main') == scene.git(scene.factory, 'rev-parse', 'main')
    for project in ('dark_factory', 'reify'):
        assert scene.git(scene.remote / f'repos/{project}.git', 'rev-parse', '--is-bare-repository') == 'true'
    shim = scene.home / '.local/bin/orchestrator'
    assert shim.read_bytes() == (DEPLOY / 'agent-gate-shim.sh').read_bytes()
    assert os.access(shim, os.X_OK)
    for name, mode in (('CLAUDE.md', 0o644), ('hooks/guard.sh', 0o755)):
        installed = scene.home / '.claude' / name
        assert installed.read_bytes() == (scene.approved / name).read_bytes()
        assert _mode(installed) == mode
    assert sorted(p.name for p in (scene.home / '.claude').iterdir()) == ['CLAUDE.md', 'hooks']
    assert (scene.root / 'check.argv').read_text().splitlines() == [
        'agent-host', 'check', '--host', 'box', '--config', '/some/project.yaml',
    ]

    (scene.root / 'check.rc').write_text('1')
    assert scene.apply().returncode == 1


def test_applying_again_changes_no_file(scene: Scene) -> None:
    assert scene.apply().returncode == 0
    before = scene.files()

    assert scene.apply().returncode == 0

    assert scene.files() == before


def test_a_changed_approved_file_is_replaced(scene: Scene) -> None:
    assert scene.apply().returncode == 0
    (scene.approved / 'CLAUDE.md').write_text('be better\n')

    assert scene.apply().returncode == 0

    assert (scene.home / '.claude/CLAUDE.md').read_text() == 'be better\n'


def test_every_connection_is_pinned_and_none_carries_a_credential(scene: Scene) -> None:
    scene.env['CLAUDE_CODE_OAUTH_TOKEN'] = TOKEN

    proc = scene.apply()

    assert proc.returncode == 0, proc.stderr
    pinned = list(agent_ssh_options('box', load_agent_hosts(scene.env).hosts['box']))
    calls = scene.ssh_calls()
    assert any('git-receive-pack' in call['argv'][-1] for call in calls)
    for call in calls:
        assert call['argv'][:len(pinned)] == pinned
        assert not any(TOKEN in word for word in call['argv'])
    assert TOKEN not in scene.script_log.read_text()
    assert TOKEN not in proc.stdout + proc.stderr


def test_another_machine_is_left_untouched(scene: Scene) -> None:
    scene.fields['machine_id'] = 'f' * 32

    proc = scene.apply()

    assert proc.returncode != 0
    assert 'f' * 32 in proc.stderr
    assert [call['step'] for call in scene.ssh_calls()] == [None, 'machine']
    assert not scene.remote.exists()


def test_another_login_is_left_untouched(scene: Scene) -> None:
    scene.fields['principal'] = 'somebody-else'

    proc = scene.apply()

    assert proc.returncode != 0
    assert 'somebody-else' in proc.stderr
    assert scene.ssh_calls()[-1]['step'] == 'principal'
    assert not scene.remote.exists()


def test_an_existing_login_file_is_left_for_the_check_to_report(scene: Scene) -> None:
    login = scene.home / '.claude/.credentials.json'
    login.parent.mkdir()
    login.write_text(TOKEN)

    proc = scene.apply()

    assert proc.returncode == 0, proc.stderr
    assert login.read_text() == TOKEN
    [said] = [line for line in proc.stdout.splitlines() if line.startswith('stored_login:')]
    assert 'closing check' in said


def test_a_missing_project_tool_is_named_and_left_to_the_check(scene: Scene) -> None:
    (scene.bin / 'sometool').unlink()

    proc = scene.apply()

    assert proc.returncode == 0, proc.stderr
    assert 'sometool' in proc.stdout


# ---------------------------------------------------------------------------
# privilege
# ---------------------------------------------------------------------------


def test_without_an_admin_login_the_missing_account_is_a_command_to_run(scene: Scene) -> None:
    scene.env['FAKE_SSH_UNREACHABLE'] = '1'

    proc = scene.apply()

    assert proc.returncode != 0
    assert f'useradd --create-home --shell /bin/bash {getpass.getuser()}' in proc.stderr
    assert '--admin' in proc.stderr
    assert not scene.remote.exists()


def test_without_an_admin_login_a_missing_package_is_a_command_to_run(scene: Scene) -> None:
    host_tools = scene.root / 'host-tools'
    host_tools.mkdir()
    for name in ('bash', 'env', 'tee', 'cat', 'hostname', 'id', 'git', 'curl'):
        (host_tools / name).symlink_to(f'/usr/bin/{name}')
    recording = scene.bin / 'recording-ssh'
    recording.write_text(recording.read_text().replace(
        '\ncase', f'\ncase " $* " in *" bash -s "*) export PATH={shlex.quote(str(host_tools))};; esac\ncase', 1,
    ))

    proc = scene.apply()

    assert proc.returncode != 0
    assert 'xz' in proc.stderr
    assert 'sudo apt-get install' in proc.stderr


def _with_an_admin(scene: Scene) -> Path:
    """Allow sudo, for a machine on which the principal's account does not exist yet."""
    created = scene.root / 'created'
    scene.tool(scene.bin / 'sudo', f'shift; echo "$*" >> {scene.root}/sudo.log; exec "$@"')
    scene.tool(scene.bin / 'useradd', f'touch {created}')
    scene.tool(scene.bin / 'id', f'''
        case "$*" in *"{getpass.getuser()}") [ -e {created} ] || exit 1 ;; esac
        exec /usr/bin/id "$@"''')
    scene.tool(scene.bin / 'dpkg-query', 'exit 1')
    scene.tool(scene.bin / 'apt-get', 'exit 0')
    scene.tool(scene.bin / 'loginctl', '[ "$1" = enable-linger ] || echo no')
    key = scene.root / 'id_ed25519.pub'
    key.write_text(f'{PUBLIC_KEY}\n')
    return key


def test_privileged_steps_go_to_the_admin_login_and_the_rest_to_the_agents(scene: Scene) -> None:
    key = _with_an_admin(scene)

    proc = scene.apply('--admin', 'root-alias', '--authorized-key', str(key))

    assert proc.returncode == 0, proc.stderr
    assert (scene.root / 'created').exists()
    assert scene.steps_on('root-alias') == {'machine', 'principal', 'toolchain', 'containment'}
    assert scene.steps_on('box-alias') == {
        'principal', 'toolchain', 'worker_root', 'deployment', 'provider_cli', 'approved_files', 'project_repository',
    }
    sudo = (scene.root / 'sudo.log').read_text()
    assert 'useradd' in sudo and 'apt-get install' in sudo
    keys = scene.home / '.ssh/authorized_keys'
    assert keys.read_text().splitlines() == [f'restrict {PUBLIC_KEY}']
    assert _mode(keys) == 0o600


def test_the_authorized_key_is_added_once(scene: Scene) -> None:
    key = _with_an_admin(scene)
    keys = scene.home / '.ssh/authorized_keys'
    keys.parent.mkdir(mode=0o700)
    keys.write_text('ssh-ed25519 AAAAother someone')

    for _ in range(2):
        proc = scene.apply('--admin', 'root-alias', '--authorized-key', str(key))
        assert proc.returncode == 0, proc.stderr

    lines = [line for line in keys.read_text().splitlines() if line]
    assert lines == ['ssh-ed25519 AAAAother someone', f'restrict {PUBLIC_KEY}']


def test_another_cli_version_is_replaced_by_the_vendors_installer(scene: Scene) -> None:
    scene.tool(scene.bin / 'claude', 'echo "1.0.0 (Claude Code)"')
    scene.tool(scene.bin / 'curl', '''
        [ "$*" = "-fsSL https://claude.ai/install.sh" ] || exit 1
        cat <<'INSTALLER'
mkdir -p "$HOME/.local/bin"
printf '#!/usr/bin/env bash\\necho "%s (Claude Code)"\\n' "$1" > "$HOME/.local/bin/claude"
chmod +x "$HOME/.local/bin/claude"
INSTALLER''')

    proc = scene.apply()

    assert proc.returncode == 0, proc.stderr
    assert CLI_VERSION in (scene.home / '.local/bin/claude').read_text()


def test_a_cli_the_installer_does_not_fix_stops_the_step(scene: Scene) -> None:
    scene.tool(scene.bin / 'claude', 'echo "1.0.0 (Claude Code)"')
    scene.tool(scene.bin / 'curl', 'echo true')

    proc = scene.apply()

    assert proc.returncode != 0
    assert '1.0.0' in proc.stderr and CLI_VERSION in proc.stderr
