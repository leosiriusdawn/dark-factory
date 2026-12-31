"""Deploying one factory commit to a remote host (orchestrator/gate_deployment.py).

A fake ``ssh``, first on PATH, parses its command line as the client does and
runs the remote command on this machine under a bare "host" environment, so
git's own ssh transport, the word quoting and ensure-gate.sh are all real.  No
host is contacted.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

from orchestrator.gate_deployment import (
    SSH_BASE_OPTS,
    GateDeployment,
    GateUnavailable,
    SshLink,
    gate_python,
    git_ssh_config,
    run_captured,
)
from orchestrator.verify_cancel import SSH_SERVER_ALIVE_COUNT_MAX, SSH_SERVER_ALIVE_INTERVAL

pytestmark = pytest.mark.medium

_FINGERPRINT = 'a' * 64
_PINNED = ('-o', 'KnownHostsCommand=/bin/echo a b c')
_CONNECT_REFUSED = 'ssh: connect to host box port 22: Connection refused'

# One record per call, its words NUL-separated.  A line of $SCENE/refusals,
# "<rc> <message>", answers one call in the host's place.
_FAKE_SSH = r'''#!/usr/bin/env bash
set -eu
printf '%s\0' "$@" >> "$SCENE/ssh.log"
printf '\036' >> "$SCENE/ssh.log"
while [[ ${1:-} == -* ]]; do
	[[ $1 == -o ]] && shift
	shift
done
shift
if [[ -s $SCENE/refusals ]]; then
	read -r rc message < "$SCENE/refusals"
	sed -i 1d "$SCENE/refusals"
	echo "$message" >&2
	exit "$rc"
fi
cd "$SCENE/home"
exec env -i HOME="$SCENE/home" PATH="$SCENE/sysbin:/usr/local/bin:/usr/bin:/bin" bash -c "$*"
'''

_FAKE_UV = f'''#!/usr/bin/env bash
set -eu
mkdir -p .venv/bin
cat > .venv/bin/orchestrator <<'BIN'
#!/usr/bin/env bash
sha=$(git -C "$(dirname "$0")/../.." rev-parse HEAD)
printf '{{"code_sha": "%s", "wire_fingerprint": "{_FINGERPRINT}"}}\\n' "$sha"
BIN
chmod +x .venv/bin/orchestrator
'''


def _executable(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), *args], capture_output=True, text=True, check=True,
    ).stdout.strip()


@dataclass(frozen=True)
class _Scene:
    root: Path
    deployment: GateDeployment

    def refuse(self, *replies: tuple[int, str]) -> None:
        """Answer the next ssh calls with these exit statuses and stderr lines."""
        (self.root / 'refusals').write_text(''.join(f'{rc} {message}\n' for rc, message in replies))

    def ssh_calls(self) -> list[list[str]]:
        log = self.root / 'ssh.log'
        if not log.exists():
            return []
        return [call.split('\0')[:-1] for call in log.read_text().split('\036')[:-1]]


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    checkout = tmp_path / 'factory'
    checkout.mkdir()
    _git(checkout, 'init', '-q')
    _git(checkout, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', 'one')
    source = tmp_path / 'source.git'
    _git(tmp_path, 'init', '-q', '--bare', str(source))
    (tmp_path / 'home').mkdir()
    _executable(tmp_path / 'bin/ssh', _FAKE_SSH)
    _executable(tmp_path / 'sysbin/uv', _FAKE_UV)
    _executable(tmp_path / 'sysbin/orchestrator', '#!/usr/bin/env bash\nexec "${ORCH_GATE_BIN:?}" "$@"\n')
    monkeypatch.setenv('SCENE', str(tmp_path))
    monkeypatch.setenv('PATH', f'{tmp_path / "bin"}:{os.environ["PATH"]}')
    monkeypatch.setattr('orchestrator.gate_deployment.REFUSED_PUSH_RETRY_DELAY_SECS', 0.0)
    return _Scene(root=tmp_path, deployment=GateDeployment(
        link=SshLink(ssh_host='box', run=run_captured),
        source=str(source), root=str(tmp_path / 'gates'),
        sha=_git(checkout, 'rev-parse', 'HEAD'), code_checkout=checkout,
    ))


@pytest.mark.asyncio
async def test_publish_then_ensure_leaves_a_ready_checkout_of_the_sha(scene: _Scene):
    deployment = scene.deployment

    await deployment.publish()
    first = await deployment.ensure()
    second = await deployment.ensure()

    assert (first.built, second.built) == (True, False)
    assert first.identity.code_sha == deployment.sha
    assert _git(Path(deployment.checkout), 'rev-parse', 'HEAD') == deployment.sha
    assert (Path(deployment.checkout) / '.ready').exists()


def test_a_deployment_names_its_checkout_and_programs(scene: _Scene):
    deployment = scene.deployment
    checkout = f'{scene.root}/gates/{deployment.sha}'

    assert deployment.checkout == checkout
    assert deployment.binary == f'{checkout}/.venv/bin/orchestrator'
    assert deployment.python == f'{checkout}/.venv/bin/python'
    assert gate_python(deployment.root, deployment.sha) == deployment.python


@pytest.mark.asyncio
async def test_the_links_options_reach_the_push_and_the_ensure_word_for_word(scene: _Scene):
    link = dataclasses.replace(scene.deployment.link, options=(*SSH_BASE_OPTS, *_PINNED))
    deployment = dataclasses.replace(scene.deployment, link=link)

    await deployment.publish()
    await deployment.ensure()

    calls = scene.ssh_calls()
    assert 'git-receive-pack' in calls[0][-1]
    assert calls[-1][-1].endswith(' ensure-gate')
    for call in calls:
        assert call[:len(link.options)] == list(link.options)
        assert 'box' in call


@pytest.mark.asyncio
async def test_no_ssh_command_of_the_operators_replaces_the_links_options(scene: _Scene, monkeypatch):
    monkeypatch.setenv('GIT_SSH_COMMAND', 'false')
    monkeypatch.setenv('GIT_SSH_VARIANT', 'simple')
    link = dataclasses.replace(scene.deployment.link, options=(*SSH_BASE_OPTS, *_PINNED))

    await dataclasses.replace(scene.deployment, link=link).publish()

    [push] = scene.ssh_calls()
    assert push[:len(link.options)] == list(link.options)


@pytest.mark.asyncio
@pytest.mark.parametrize(('refusal', 'kind'), [
    ((255, _CONNECT_REFUSED), 'transport'),
    ((70, 'ensure-gate: fresh gate failed its handshake'), 'gate'),
])
async def test_a_failed_ensure_is_classed_and_carries_the_hosts_words(scene: _Scene, refusal, kind):
    scene.refuse(refusal)

    with pytest.raises(GateUnavailable) as excinfo:
        await scene.deployment.ensure()

    assert excinfo.value.kind == kind
    assert excinfo.value.stderr == refusal[1]
    assert refusal[1] in str(excinfo.value)


@pytest.mark.asyncio
async def test_an_unreadable_ensure_reply_is_gate(scene: _Scene):
    async def garbled(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        return (0, 'not json', '')

    link = dataclasses.replace(scene.deployment.link, run=garbled)

    with pytest.raises(GateUnavailable, match='malformed reply') as excinfo:
        await dataclasses.replace(scene.deployment, link=link).ensure()

    assert excinfo.value.kind == 'gate'


@pytest.mark.timing(reason='the client-side bound on a push or an ensure is the behaviour under test')
@pytest.mark.asyncio
@pytest.mark.parametrize('operation', ['publish', 'ensure'])
async def test_a_command_that_never_returns_is_gate(scene: _Scene, monkeypatch, operation: str):
    monkeypatch.setattr('orchestrator.gate_deployment.ENSURE_CLIENT_TIMEOUT_SECS', 0.05)

    async def hang(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        await asyncio.Event().wait()
        raise AssertionError('unreachable')

    link = dataclasses.replace(scene.deployment.link, run=hang)

    with pytest.raises(GateUnavailable, match='exceeded') as excinfo:
        await getattr(dataclasses.replace(scene.deployment, link=link), operation)()

    assert excinfo.value.kind == 'gate'


@pytest.mark.asyncio
async def test_a_publish_refused_once_by_a_reached_host_is_retried(scene: _Scene):
    scene.refuse((1, 'cannot lock ref'))

    await scene.deployment.publish()

    assert len(scene.ssh_calls()) == 2
    source = Path(scene.deployment.source)
    assert _git(source, 'rev-parse', f'refs/gate/{scene.deployment.sha}') == scene.deployment.sha


@pytest.mark.asyncio
async def test_a_publish_refused_twice_is_gate(scene: _Scene):
    scene.refuse((1, 'cannot lock ref'), (1, 'cannot lock ref'))

    with pytest.raises(GateUnavailable, match='cannot lock ref') as excinfo:
        await scene.deployment.publish()

    assert excinfo.value.kind == 'gate'


@pytest.mark.asyncio
async def test_a_publish_that_never_reached_the_host_is_not_retried(scene: _Scene):
    scene.refuse((255, _CONNECT_REFUSED))

    with pytest.raises(GateUnavailable) as excinfo:
        await scene.deployment.publish()

    assert excinfo.value.kind == 'transport'
    assert _CONNECT_REFUSED in excinfo.value.stderr
    assert len(scene.ssh_calls()) == 1


_LOCK_LOST = (1, 'cannot lock ref')


@pytest.mark.asyncio
@pytest.mark.parametrize(('replies', 'pushes', 'arrives'), [
    ((), 1, True),
    ((_LOCK_LOST,), 2, True),
    ((_LOCK_LOST, _LOCK_LOST), 2, False),
    (((255, _CONNECT_REFUSED),), 1, False),
], ids=['accepted', 'refused-once', 'refused-twice', 'host-not-reached'])
async def test_a_push_is_repeated_once_when_a_reached_host_refused_it(
    scene: _Scene, replies: tuple[tuple[int, str], ...], pushes: int, arrives: bool,
):
    deployment = scene.deployment
    scene.refuse(*replies)

    pushed = deployment.link.push_past_a_lock(
        f'box:{deployment.source}', f'{deployment.sha}:refs/pushed/one', cwd=deployment.code_checkout)
    with contextlib.nullcontext() if arrives else pytest.raises(GateUnavailable, match=replies[-1][1]):
        await pushed

    assert len(scene.ssh_calls()) == pushes
    held = _git(Path(deployment.source), 'for-each-ref', '--format=%(refname)')
    assert held == ('refs/pushed/one' if arrives else '')


def test_the_base_options_reach_git_as_one_transport_command():
    block = [
        '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
        '-o', f'ServerAliveInterval={SSH_SERVER_ALIVE_INTERVAL}',
        '-o', f'ServerAliveCountMax={SSH_SERVER_ALIVE_COUNT_MAX}',
    ]
    assert git_ssh_config(SSH_BASE_OPTS) == ('-c', 'core.sshCommand=ssh ' + ' '.join(block))


def test_an_option_holding_spaces_survives_gits_shell():
    flag, value = git_ssh_config(_PINNED)
    assert flag == '-c'
    assert shlex.split(value.removeprefix('core.sshCommand=')) == ['ssh', *_PINNED]


@pytest.mark.asyncio
async def test_a_program_that_is_not_there_is_an_oserror():
    """Callers class a local spawn failure as transport, which an exit status would not be."""
    with pytest.raises(FileNotFoundError, match='no-such-program'):
        await run_captured(['no-such-program'])
