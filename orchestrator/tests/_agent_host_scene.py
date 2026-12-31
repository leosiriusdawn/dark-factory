"""An agent host that is this machine, for tests of the whole check (tasks 15637 and later).

Two isolated trees under one temporary root.  ``workstation/`` holds a small
repository standing for the factory checkout, the operator's approved files, a
fake provider CLI and the roster.  ``host/`` holds a login's home, its gate,
worker and project directories, and its tools.  A fake ``ssh``, first on the
workstation's PATH, checks the pinned host key as the client does and then
runs the remote words under the host's environment alone; the words that start
a worker go through ``_agent_frame_relay.py``.  The gate it builds runs the
real ``agent_host_probe.main`` and ``agent_worker.main``.  So the push,
ensure-gate.sh, the probe, the judge and the worker are real, and no host is
contacted.
"""

from __future__ import annotations

import getpass
import json
import os
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import _agent_frame_relay
import pytest
import yaml
from _agent_frame_relay import RelayedWorkers
from _fake_review_cli import CLI_VERSION
from df_pytest_child_env import workspace_child_env

from orchestrator.agent_bootstrap import AgentHostProof, check_agent_host, ensure_agent_host
from orchestrator.agent_host_readiness import AgentHostReport
from orchestrator.agent_hosts import AgentHostTarget, load_agent_hosts
from orchestrator.deployed_sha import DeployedSha

PROJECT_ID = 'dark_factory'
HOST_NAME = 'box'
_REPO_ROOT = Path(__file__).resolve().parents[2]
_HOST_KEY = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBoxBox'
OTHER_HOST_KEY = _HOST_KEY.replace('Box', 'Xob')

_FAKE_SSH = r'''#!/usr/bin/env bash
set -eu
scene=@@SCENE@@
printf '%s\0' "$@" >> "$scene/ssh.log"
printf '\036' >> "$scene/ssh.log"
if [[ -e $scene/unreachable ]]; then
	echo 'ssh: connect to host box-alias port 22: No route to host' >&2
	exit 255
fi
known=
while [[ $1 == -* ]]; do
	if [[ $1 == -o ]]; then
		shift
		[[ $1 != KnownHostsCommand=* ]] || known=$(${1#*=})
	fi
	shift
done
shift
if [[ ${known#* } != "$(cat "$scene/host/host_key")" ]]; then
	echo 'Host key verification failed.' >&2
	exit 255
fi
cd "$scene/host/home"
host_env=(HOME="$PWD" PATH="$scene/host/sysbin:/usr/local/bin:/usr/bin:/bin")
env -i "${host_env[@]}" env >> "$scene/host/environment.log"
if [[ $* == *' orchestrator.agent_worker '* ]]; then
	exec env -i "${host_env[@]}" PYTHONPATH=@@PYTHONPATH@@ @@PYTHON@@ @@RELAY@@ "$scene/relay" bash -c "$*"
fi
exec env -i "${host_env[@]}" bash -c "$*"
'''

# What `uv sync` leaves in a gate checkout: a binary answering gate-identity,
# with a verify fingerprint that is not ours, and an interpreter.
_FAKE_UV = r'''#!/usr/bin/env bash
set -eu
mkdir -p .venv/bin
cat > .venv/bin/orchestrator <<'BIN'
#!/usr/bin/env bash
sha=$(cat @@HOST@@/gate-answers 2>/dev/null || git -C "$(dirname "$0")/../.." rev-parse HEAD)
printf '{"code_sha": "%s", "wire_fingerprint": "%s"}\n' "$sha" "$(printf 'a%.0s' {1..64})"
BIN
cat > .venv/bin/python <<'BIN'
#!/usr/bin/env bash
PYTHONPATH=@@PYTHONPATH@@ exec @@PYTHON@@ @@HOST@@/gate_python.py "$(cd "$(dirname "$0")/../.." && pwd)" "$@"
BIN
chmod +x .venv/bin/orchestrator .venv/bin/python
'''

# The gate's interpreter: the real worker, or the real probe, over the gate
# directory. The probe's answer is edited as host/drift.json says, and it does
# not try the sandbox for real.
_GATE_PYTHON = '''
import contextlib, io, json, pathlib, sys
from orchestrator.agent_host_probe import SandboxFacts, main

checkout, *words = sys.argv[1:]
if words[:3] == ['-I', '-m', 'orchestrator.agent_worker']:
    from orchestrator import agent_worker
    sys.exit(agent_worker.main(words[3:], checkout=pathlib.Path(checkout)))
assert words[:3] == ['-I', '-m', 'orchestrator.agent_host_probe'], words
drift = json.loads(pathlib.Path(__file__).with_name('drift.json').read_text())
confines = drift.get('confines', True)
answered = io.StringIO()
with contextlib.redirect_stdout(answered):
    status = main(
        words[3:], checkout=pathlib.Path(checkout),
        probe_sandbox=lambda _: SandboxFacts(
            available=True, confines=confines, detail='' if confines else 'a write escaped'),
    )
if status:
    sys.exit(status)
document = json.loads(answered.getvalue())
document['protocol'].update(drift.get('protocol', {}))
document['facts'].update(drift.get('facts', {}))
print(json.dumps(document))
'''


def executable(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body if body.startswith('#!') else f'#!/usr/bin/env bash\n{body}\n')
    path.chmod(0o755)


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(repo), '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


@dataclass
class AgentHostScene:
    root: Path
    deployed: DeployedSha
    environ: dict[str, str]
    host_fields: dict[str, Any] = field(default_factory=dict)
    """Roster fields to override; ``grant_fields`` are the project grant's."""
    grant_fields: dict[str, Any] = field(default_factory=dict)

    @property
    def host(self) -> Path:
        return self.root / 'host'

    @property
    def home(self) -> Path:
        return self.host / 'home'

    @property
    def sysbin(self) -> Path:
        return self.host / 'sysbin'

    @property
    def gate_root(self) -> Path:
        return self.host / 'gate'

    @property
    def gate_checkout(self) -> Path:
        return self.gate_root / self.deployed.sha

    @property
    def factory(self) -> Path:
        return self.root / 'workstation/factory'

    @property
    def workers(self) -> RelayedWorkers:
        """The workers started on the host, and what befalls their connections."""
        return RelayedWorkers(self.root / 'relay')

    @property
    def project(self) -> Path:
        """The host's bare repository of the project."""
        return self.host / 'project.git'

    @property
    def approved(self) -> Path:
        return self.root / 'workstation/approved'

    @property
    def roster(self) -> Path:
        return self.root / 'workstation/agent-hosts.yaml'

    def write_roster(self) -> None:
        self.roster.write_text(yaml.safe_dump({'hosts': {HOST_NAME: {
            'ssh_host': 'box-alias',
            'host_key': _HOST_KEY,
            'machine_id': Path('/etc/machine-id').read_text().strip(),
            'principal': getpass.getuser(),
            'worker_root': str(self.host / 'work'),
            'gate_root': str(self.gate_root),
            'min_free_disk_gib': 1,
            'approved_files': str(self.approved),
            'projects': {PROJECT_ID: {
                'git_target': str(self.project),
                'roles': ['reviewer_comprehensive'],
                'slots': 2,
                'required_tools': ['sometool'],
                'trust': {'source': True, 'prompts': True, 'provider_credential': True},
                'enabled': True,
                **self.grant_fields,
            }},
            **self.host_fields,
        }}}))

    def target(self) -> AgentHostTarget:
        self.write_roster()
        return load_agent_hosts(self.environ).target(HOST_NAME, PROJECT_ID)

    async def check(self) -> AgentHostReport:
        return await check_agent_host(
            self.target(), deployed_sha=self.deployed, code_checkout=self.factory, environ=self.environ,
        )

    async def ensure(self) -> AgentHostProof:
        return await ensure_agent_host(
            self.target(), deployed_sha=self.deployed, code_checkout=self.factory, environ=self.environ,
        )

    def drift(self, **edits: Any) -> None:
        """Edit what the host's probe answers: ``protocol`` and ``facts`` fields, or ``confines``."""
        (self.host / 'drift.json').write_text(json.dumps(edits))

    def ssh_calls(self) -> list[list[str]]:
        log = self.root / 'ssh.log'
        if not log.exists():
            return []
        return [call.split('\0')[:-1] for call in log.read_text().split('\036')[:-1]]

    def received_code(self) -> bool:
        """Whether any object, ref or gate checkout reached the host."""
        source = self.gate_root / '.source.git'
        return (
            any('git-receive-pack' in call[-1] for call in self.ssh_calls())
            or git(source, 'count-objects') != '0 objects, 0 kilobytes'
            or git(source, 'for-each-ref') != ''
            or [entry.name for entry in self.gate_root.iterdir()] != ['.source.git']
        )


def build_agent_host_scene(root: Path, monkeypatch: pytest.MonkeyPatch) -> AgentHostScene:
    """A host that meets every requirement, on a workstation whose checkout is one commit past the deployed one."""
    factory = root / 'workstation/factory'
    (factory / 'orchestrator/src').mkdir(parents=True)
    git(factory, 'init', '-q')
    for text in ('deployed', 'later'):
        (factory / 'orchestrator/src/module.py').write_text(f'{text}\n')
        git(factory, 'add', '-A')
        git(factory, 'commit', '-q', '-m', text)
    approved = root / 'workstation/approved'
    executable(approved / 'hooks/guard.sh', 'exit 0')
    (approved / 'CLAUDE.md').write_text('be good\n')
    executable(root / 'workstation/bin/agent-cli', f'echo "{CLI_VERSION} (Claude Code)"')

    host = root / 'host'
    (host / 'work').mkdir(parents=True, mode=0o700)
    (host / 'host_key').write_text(f'{_HOST_KEY}\n')
    for repository in ('gate/.source.git', 'project.git'):
        subprocess.run(['git', 'init', '-q', '--bare', str(host / repository)], check=True)
    shutil.copytree(approved, host / 'home/.claude')
    executable(host / 'home/.local/bin/orchestrator', (_REPO_ROOT / 'scripts/deploy/agent-gate-shim.sh').read_text())
    substitutions = {
        '@@SCENE@@': shlex.quote(str(root)), '@@RELAY@@': shlex.quote(_agent_frame_relay.__file__),
        '@@HOST@@': shlex.quote(str(host)), '@@PYTHON@@': shlex.quote(sys.executable),
        '@@PYTHONPATH@@': shlex.quote(workspace_child_env()['PYTHONPATH']),
    }
    uv, ssh = _FAKE_UV, _FAKE_SSH
    for name, value in substitutions.items():
        uv, ssh = uv.replace(name, value), ssh.replace(name, value)
    executable(host / 'sysbin/uv', uv)
    executable(root / 'workstation/bin/ssh', ssh)
    executable(host / 'sysbin/claude', f'echo "{CLI_VERSION} (Claude Code)"')
    executable(host / 'sysbin/systemd-run', 'exit 0')
    executable(host / 'sysbin/loginctl', 'echo yes')
    executable(host / 'sysbin/sometool', 'exit 0')
    (host / 'gate_python.py').write_text(_GATE_PYTHON)

    monkeypatch.setenv('PATH', f'{root / "workstation/bin"}:{os.environ["PATH"]}')
    monkeypatch.setattr('orchestrator.gate_deployment.REFUSED_PUSH_RETRY_DELAY_SECS', 0.0)
    scene = AgentHostScene(
        root=root,
        deployed=DeployedSha(git(factory, 'rev-parse', 'HEAD~1'), indeterminate=False, dirty_wire_path=False),
        environ={
            'HOME': str(root / 'workstation'), 'PATH': os.environ['PATH'],
            'CLAUDE_BINARY': str(root / 'workstation/bin/agent-cli'),
            'ORCH_AGENT_HOSTS_FILE': str(root / 'workstation/agent-hosts.yaml'),
            'ORCH_VERIFY_HOSTS_FILE': str(root / 'workstation/verify-hosts.yaml'),
        },
    )
    scene.drift()
    scene.write_roster()
    return scene
