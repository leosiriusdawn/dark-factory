"""A stateful fake ``systemd-run`` / ``systemctl`` pair that models verify scopes.

A scope is modelled as the spawn's process group: ``systemd-run`` is spawned
with ``start_new_session=True``, so the fake's own pid IS the pgid, and it
survives the ``exec`` of the payload. A ``( cmd & )`` orphan stays in that group
after it is reparented to the user manager, so killing the group reaches what a
``/proc`` descendant walk cannot, which is exactly what a real cgroup kill does.

``systemctl --user is-active UNIT`` reports ``active`` while the group has a
member, ``kill`` and ``stop`` SIGKILL the group, and ``stop`` also forgets the
unit. A ``<state_dir>/<unit>.stuck`` marker makes a scope unkillable.

Imported by bare module name, like ``_fake_systemd_run``. A module using the
fixture re-exports it by redundant alias
(``from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd``):
the import binding is what registers it with pytest. A module rather than
``conftest.py`` because a conftest.py edit trips verify.py's has_conftest and
widens the merge-time verify to the whole owning-package suite.
"""

from __future__ import annotations

import contextlib
import os
import select
import shlex
import signal
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest
from shared.proc_group import pid_running

_ORCHESTRATOR_SRC = Path(__file__).resolve().parent.parent / 'src'


@dataclass(frozen=True)
class FakeScopeSystemd:
    bin_dir: Path
    state_dir: Path
    calls_file: Path

    def path_env(self) -> str:
        """A PATH value for a child process: the fakes first, then the current PATH."""
        rest = [
            entry for entry in os.environ.get('PATH', '').split(os.pathsep)
            if entry and entry != str(self.bin_dir)
        ]
        return os.pathsep.join([str(self.bin_dir), *rest])

    def mark_stuck(self, unit: str) -> Path:
        marker = self.state_dir / f'{unit}.stuck'
        marker.touch()
        return marker


def _write_executable(path: Path, body: str) -> None:
    path.write_text('#!/bin/bash\n' + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _systemd_run_script(state_dir: Path) -> str:
    state = shlex.quote(str(state_dir))
    return (
        'for a in "$@"; do\n'
        f'  case "$a" in --unit=*) printf \'%s\\n\' "$$" > {state}/"${{a#--unit=}}";; esac\n'
        'done\n'
        'while [ $# -gt 0 ]; do\n'
        '  case "$1" in -p) shift 2;; -*) shift;; *) break;; esac\n'
        'done\n'
        'exec "$@"\n'
    )


def _systemctl_script(state_dir: Path, calls_file: Path) -> str:
    state = shlex.quote(str(state_dir))
    return (
        f'printf \'%s\\n\' "$*" >> {shlex.quote(str(calls_file))}\n'
        '[ "$1" = --user ] && shift\n'
        'verb=$1\n'
        'for unit; do :; done\n'
        f'record={state}/"$unit"\n'
        'pgid=$(cat "$record" 2>/dev/null)\n'
        'case "$verb" in\n'
        '  is-active)\n'
        '    if [ -n "$pgid" ] && kill -0 -- "-$pgid" 2>/dev/null; then echo active; exit 0; fi\n'
        '    echo inactive; exit 3;;\n'
        '  kill|stop)\n'
        '    if [ -n "$pgid" ] && [ ! -e "$record.stuck" ]; then\n'
        '      kill -KILL -- "-$pgid" 2>/dev/null\n'
        '      [ "$verb" = stop ] && rm -f "$record"\n'
        '    fi\n'
        '    exit 0;;\n'
        'esac\n'
        'exit 0\n'
    )


@pytest.fixture
def fake_scope_systemd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeScopeSystemd:
    """Put the stateful fake ``systemd-run`` and ``systemctl`` first on PATH."""
    fake = FakeScopeSystemd(
        bin_dir=tmp_path / 'fake-systemd-bin',
        state_dir=tmp_path / 'fake-systemd-state',
        calls_file=tmp_path / 'systemctl.calls',
    )
    fake.bin_dir.mkdir()
    fake.state_dir.mkdir()
    _write_executable(fake.bin_dir / 'systemd-run', _systemd_run_script(fake.state_dir))
    _write_executable(
        fake.bin_dir / 'systemctl', _systemctl_script(fake.state_dir, fake.calls_file),
    )
    monkeypatch.setenv('PATH', fake.path_env())
    return fake


def calls(fake: FakeScopeSystemd) -> list[str]:
    """Every recorded ``systemctl`` invocation's arguments, one string each."""
    if not fake.calls_file.exists():
        return []
    return fake.calls_file.read_text().splitlines()


def fresh_unit() -> str:
    return f'df-verify-t7805-{uuid.uuid4().hex[:12]}.scope'


def orphan_command(pidfile: Path) -> str:
    """A ``sleep 300`` that escapes its spawner's /proc tree but stays in the scope's group."""
    return f'( sleep 300 >/dev/null 2>&1 & echo $! > {shlex.quote(str(pidfile))} )'


def launch_scope(unit: str, command: str) -> None:
    """Run *command* inside a fake scope named *unit*, as verify.py's _run_cmd does."""
    subprocess.run(
        ['systemd-run', '--user', '--scope', f'--unit={unit}', '/bin/bash', '-c', command],
        start_new_session=True, check=True, timeout=30,
    )


def wait_for_pidfile(path: Path, timeout: float = 30.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with contextlib.suppress(OSError, ValueError):
            return int(path.read_text().strip())
        time.sleep(0.05)
    pytest.fail(f'{path} held no pid within {timeout}s')


def wait_pid_gone(pid: int, timeout: float = 10.0) -> bool:
    """True once *pid* is no longer running (a zombie counts as gone)."""
    deadline = time.monotonic() + timeout
    while pid_running(pid):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)
    return True


def kill_if_alive(pid: int | None) -> None:
    if pid is not None and pid_running(pid):
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


_SCOPE_OWNER_SCRIPT = '''
import subprocess, sys, uuid
from pathlib import Path
from orchestrator.verify_scope_registry import ScopeRun

directory, project, pidfile, command = sys.argv[1:5]
run = ScopeRun.open(Path(directory), project=project)
unit = f'df-verify-t7805-{uuid.uuid4().hex[:12]}.scope'
run.record(unit)
subprocess.run(
    ['systemd-run', '--user', '--scope', f'--unit={unit}', '/bin/bash', '-c', command],
    start_new_session=True, check=True, timeout=30,
)
int(Path(pidfile).read_text())
print('READY', unit, flush=True)
sys.stdin.read()
run.close()
'''


def start_scope_owner(
    directory: Path, project: str, orphan_pidfile: Path, env: Mapping[str, str],
) -> subprocess.Popen[str]:
    """A separate process that owns a scope run holding one orphaned scope.

    It prints ``READY <unit>`` once the orphan is up, then blocks on stdin and
    closes its run normally on EOF. SIGKILL it to model a dead owner.
    """
    child_env = dict(env)
    existing = child_env.get('PYTHONPATH', '')
    child_env['PYTHONPATH'] = (
        f'{_ORCHESTRATOR_SRC}{os.pathsep}{existing}' if existing else str(_ORCHESTRATOR_SRC)
    )
    return subprocess.Popen(
        [
            sys.executable, '-c', _SCOPE_OWNER_SCRIPT,
            str(directory), project, str(orphan_pidfile), orphan_command(orphan_pidfile),
        ],
        env=child_env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True,
    )


def read_ready_unit(owner: subprocess.Popen[str], timeout: float = 30.0) -> str:
    """The unit a :func:`start_scope_owner` process reports once its orphan is up."""
    assert owner.stdout is not None
    ready, _, _ = select.select([owner.stdout], [], [], timeout)
    line = owner.stdout.readline() if ready else ''
    if not line.startswith('READY '):
        owner.kill()
        _, stderr = owner.communicate(timeout=10)
        pytest.fail(f'scope owner never got ready (line={line!r}): {stderr[-2000:]}')
    return line.split()[1]


def sigkill_owner(owner: subprocess.Popen[str]) -> None:
    owner.kill()
    owner.communicate(timeout=10)
