"""scripts/deploy/remote_steps.sh: the shell the two host provisioners share, driven through a fake ssh.

HOME and every tool a step could reach for are fakes under tmp_path, so nothing
here depends on this machine's packages.
"""

import json
import os
import subprocess
from pathlib import Path

import pytest
from cli_subprocess_timeout import cli_timeout_from_env
from fake_verify_host_ssh import write_fake_ssh

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

LIBRARY = Path(__file__).resolve().parents[1] / 'deploy' / 'remote_steps.sh'
CLI_TIMEOUT = cli_timeout_from_env('REMOTE_STEPS_TEST_TIMEOUT')


class Host:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.home = root / 'home'
        self.home.mkdir()
        self.log = root / 'ssh.log'
        self.ssh = write_fake_ssh(root)

    def tool(self, name: str, body: str) -> None:
        """A program on the host's PATH that logs its call before *body*."""
        path = self.root / 'bin' / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(f'#!/usr/bin/env bash\necho "{name} $*" >> "{self.root}/tools.log"\n{body}\n')
        path.chmod(0o755)

    def calls(self) -> list[str]:
        log = self.root / 'tools.log'
        return log.read_text().splitlines() if log.exists() else []

    def bash(self, lines: str) -> subprocess.CompletedProcess[str]:
        """Run *lines* as a provisioner that has set the library's variables and sourced it."""
        prologue = '''
            set -euo pipefail
            SSH_OPTS=(-o "Spaced=a b"); TOOL_PATH_PRELUDE='PATH="$HOME/.local/bin:$PATH"'
            CURRENT_STEP=trying; STEPS=(one two)
            source "$LIBRARY"
        '''
        return subprocess.run(
            ['bash', '-c', prologue + lines], capture_output=True, text=True, timeout=CLI_TIMEOUT, check=False,
            env={
                'HOME': str(self.home), 'PATH': f'{self.root / "bin"}:{os.environ["PATH"]}',
                'LIBRARY': str(LIBRARY), 'SSH_BIN': str(self.ssh), 'FAKE_SSH_LOG': str(self.log),
            },
        )

    def ssh_calls(self) -> list[dict]:
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []


@pytest.fixture
def host(tmp_path: Path) -> Host:
    return Host(tmp_path)


def test_every_argument_reaches_the_remote_script_whole(host: Host) -> None:
    proc = host.bash("remote box-alias a '' 'b c' \"it's\" <<<'printf \"<%s>\" \"$STEP\" \"$@\"'")

    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == "<trying><a><><b c><it's>"
    [call] = host.ssh_calls()
    assert call['argv'][:3] == ['-o', 'Spaced=a b', 'box-alias']
    assert call['step'] == 'trying'


def test_a_refused_sudo_stops_the_step_and_prints_the_command(host: Host) -> None:
    host.tool('sudo', 'exit 1')

    proc = host.bash("remote box-alias <<<'sudo_n install \"a b\"; echo went on'")

    assert proc.returncode == 1
    assert 'sudo install a\\ b' in proc.stderr
    assert 'went on' not in proc.stdout


def test_installing_no_packages_makes_no_call(host: Host) -> None:
    for name in ('sudo', 'apt-get', 'dpkg-query'):
        host.tool(name, 'exit 1')

    assert host.bash("remote box-alias <<<'apt_install'").returncode == 0
    assert host.calls() == []


def test_steps_that_match_the_table_are_accepted_silently(host: Host) -> None:
    proc = host.bash('step_two() { :; }; step_one() { :; }; refuse_step_mismatch some_script')
    assert (proc.returncode, proc.stdout, proc.stderr) == (0, '', '')


def test_steps_that_differ_from_the_table_are_refused_by_name(host: Host) -> None:
    proc = host.bash('step_one() { :; }; step_three() { :; }; refuse_step_mismatch some_script; echo went on')

    assert proc.returncode == 2
    assert '[some_script]' in proc.stderr
    assert '[three]' in proc.stderr and '[two]' in proc.stderr
    assert proc.stdout == ''


def test_uv_and_node_already_at_their_versions_download_nothing(host: Host) -> None:
    host.tool('curl', 'exit 1')
    host.tool('uv', '[ "$1" != --version ] || echo "uv 0.11.6"')
    node = host.home / '.local/node/bin'
    node.mkdir(parents=True)
    for name in ('node', 'npm', 'npx'):
        (node / name).write_text('#!/usr/bin/env bash\necho v22.22.3\n')
        (node / name).chmod(0o755)

    proc = host.bash('converge_uv_and_node box-alias 0.11.6 v22.22.3')

    assert proc.returncode == 0, proc.stderr
    assert not any(call.startswith('curl') for call in host.calls())
    for name in ('node', 'npm', 'npx'):
        assert (host.home / '.local/bin' / name).resolve() == (node / name).resolve()


def test_the_named_packages_are_installed_first(host: Host) -> None:
    host.tool('dpkg-query', 'exit 1')
    host.tool('sudo', 'exit 1')

    proc = host.bash('converge_uv_and_node box-alias 0.11.6 v22.22.3 libsomething')

    assert proc.returncode == 1
    assert any('libsomething' in call for call in host.calls() if call.startswith('dpkg-query'))


def test_linger_that_is_already_on_is_left_alone(host: Host) -> None:
    host.tool('loginctl', 'echo yes')
    host.tool('sudo', 'exit 1')

    assert host.bash('converge_linger box-alias').returncode == 0
    assert host.calls() and not any('enable-linger' in call for call in host.calls())


def test_linger_that_is_off_is_turned_on(host: Host) -> None:
    host.tool('loginctl', '[ "$1" = enable-linger ] || echo no')

    assert host.bash('converge_linger box-alias').returncode == 0
    assert any('enable-linger' in call for call in host.calls())
