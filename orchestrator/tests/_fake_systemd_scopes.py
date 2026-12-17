"""A stateful fake ``systemd-run`` / ``systemctl`` pair that models verify scopes.

A scope is modelled as the spawn's process group: ``systemd-run`` is spawned
with ``start_new_session=True``, so the fake's own pid IS the pgid, and it
survives the ``exec`` of the payload. A ``( cmd & )`` orphan stays in that group
after it is reparented to the user manager, so killing the group reaches what a
``/proc`` descendant walk cannot, which is exactly what a real cgroup kill does.

``systemctl --user is-active UNIT`` reports ``active`` while the group has a
member, ``kill`` and ``stop`` SIGKILL the group, and ``stop`` also forgets the
unit. A ``<state_dir>/<unit>.stuck`` marker makes a scope unkillable, and a
``<state_dir>/unreachable`` marker fails every call the way a dead user bus
does: no stdout, the bus error on stderr, rc 1.

Imported by bare module name, like ``_fake_systemd_run``. A module using the
fixture re-exports it by redundant alias
(``from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd``):
the import binding is what registers it with pytest. A module rather than
``conftest.py`` because a conftest.py edit trips verify.py's has_conftest and
widens the merge-time verify to the whole owning-package suite.
"""

from __future__ import annotations

import contextlib
import errno
import os
import select
import shlex
import signal
import stat
import subprocess
import sys
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest
from shared.pidfd import pidfd_open
from shared.proc_group import pid_running
from shared.testing_own_time import (
    OwnTimeExceeded,
    WallLimitExceeded,
    exited_unreaped,
    wait_on_own_time,
)
from shared.verify_scope_tag import verify_scope_unit_name

_ORCHESTRATOR_SRC = Path(__file__).resolve().parent.parent / 'src'

# A backstop for an orphan reparented to the user manager, whose own time is
# unreadable: far below its 300 s life, so a scope that was never stopped
# still fails the wait.
PID_EXIT_BOUND_SECS = 20.0
CHILD_OWN_TIME_BUDGET_SECS = 30.0
FAKE_SCOPE_TAG = 't7805-0000beef'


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

    def mark_unreachable(self) -> Path:
        marker = self.state_dir / 'unreachable'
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
        f'if [ -e {state}/unreachable ]; then\n'
        '  echo "Failed to connect to bus: Connection refused" >&2; exit 1\n'
        'fi\n'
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
    return verify_scope_unit_name(FAKE_SCOPE_TAG, uuid.uuid4().hex[:12])


def orphan_command(pidfile: Path, *, spawner_gate: Path | None = None) -> str:
    """A ``sleep 300`` that escapes its spawner's /proc tree but stays in the scope's group.

    With *spawner_gate*, a fifo, the spawner exits, and so lets the orphan escape,
    only once something opens that fifo for writing.
    """
    gate = f'; : < {shlex.quote(str(spawner_gate))}' if spawner_gate is not None else ''
    return f'( sleep 300 >/dev/null 2>&1 & echo $! > {shlex.quote(str(pidfile))}{gate} )'


def spawner_gate_release(gate: Path) -> Callable[[], bool]:
    """A wait predicate releasing the spawner blocked on *gate* (see orphan_command).

    It opens the fifo for writing and answers False only while no reader holds it,
    then True from the releasing call onward, so a wait that re-checks its
    predicate (_verify_task_cli.py::wait_for_child) still sees it released.
    """
    released = False

    def release() -> bool:
        nonlocal released
        released = released or _try_open_for_writing(gate)
        return released

    return release


def _try_open_for_writing(fifo: Path) -> bool:
    """Open and close *fifo* for writing; False only when no reader holds it (ENXIO)."""
    try:
        fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
    except OSError as exc:
        if exc.errno != errno.ENXIO:
            raise
        return False
    os.close(fd)
    return True


def launch_scope(unit: str, command: str) -> None:
    """Run *command* to its exit inside a fake scope named *unit*, as verify.py's _run_cmd does."""
    child = subprocess.Popen(
        ['systemd-run', '--user', '--scope', f'--unit={unit}', '/bin/bash', '-c', command],
        start_new_session=True,
    )
    try:
        wait_on_own_time(
            child.pid, lambda: exited_unreaped(child.pid), budget=CHILD_OWN_TIME_BUDGET_SECS,
        )
    except (OwnTimeExceeded, WallLimitExceeded):
        child.kill()
        child.wait()
        raise
    returncode = child.wait()
    if returncode != 0:
        pytest.fail(f'launching scope {unit} exited {returncode}')


def read_pidfile(path: Path) -> int:
    """The pid a synchronous writer already put in *path*: one read, no wait."""
    try:
        held = path.read_text()
    except OSError as exc:
        pytest.fail(f'{path} held no pid: {exc}')
    try:
        return int(held.strip())
    except ValueError:
        pytest.fail(f'{path} held no pid: {held!r}')


def wait_pid_gone(pid: int) -> bool:
    """True once *pid* has exited (a zombie counts as gone); False at PID_EXIT_BOUND_SECS.

    *pid* need not be this process's child: its pidfd polls readable on exit.
    """
    try:
        pidfd = pidfd_open(pid)
    except ProcessLookupError:
        return True
    try:
        readable, _, _ = select.select([pidfd], [], [], PID_EXIT_BOUND_SECS)
    finally:
        os.close(pidfd)
    return bool(readable)


def kill_if_alive(pid: int | None) -> None:
    if pid is not None and pid_running(pid):
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


_SCOPE_OWNER_SCRIPT = '''
import subprocess, sys, uuid
from pathlib import Path
from orchestrator.verify_scope_registry import ScopeRun
from shared.verify_scope_tag import verify_scope_unit_name

directory, project, pidfile, command, tag = sys.argv[1:6]
run = ScopeRun.open(Path(directory), project=project)
unit = verify_scope_unit_name(tag, uuid.uuid4().hex[:12])
run.record(unit)
subprocess.run(
    ['systemd-run', '--user', '--scope', f'--unit={unit}', '/bin/bash', '-c', command],
    start_new_session=True, check=True,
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
            FAKE_SCOPE_TAG,
        ],
        env=child_env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True,
    )


def read_ready_unit(owner: subprocess.Popen[str]) -> str:
    """The unit a :func:`start_scope_owner` process reports once its orphan is up."""
    stdout = owner.stdout
    assert stdout is not None

    def has_output() -> bool:
        readable, _, _ = select.select([stdout], [], [], 0)
        return bool(readable)

    line = ''
    with contextlib.suppress(OwnTimeExceeded, WallLimitExceeded):
        wait_on_own_time(
            owner.pid, lambda: has_output() or exited_unreaped(owner.pid),
            budget=CHILD_OWN_TIME_BUDGET_SECS,
        )
        if has_output():
            line = stdout.readline()
    if not line.startswith('READY '):
        stderr = sigkill_owner(owner)
        pytest.fail(f'scope owner never got ready (line={line!r}): {stderr[-2000:]}')
    return line.split()[1]


def _reap(owner: subprocess.Popen[str]) -> tuple[int, str]:
    """Reap *owner*, which has exited or been SIGKILLed; its exit code and unread stderr.

    Nothing but the owner holds its stdout and stderr (its orphan's are
    /dev/null), so once it is gone they are at EOF and draining needs no timeout.
    """
    stderr = '' if owner.stderr is None or owner.stderr.closed else owner.stderr.read()
    for stream in (owner.stdin, owner.stdout, owner.stderr):
        if stream is not None:
            with contextlib.suppress(OSError):
                stream.close()
    return owner.wait(), stderr


def _end_owner(owner: subprocess.Popen[str], end: Callable[[], None]) -> tuple[int, str]:
    """End *owner* by *end*, wait out its exit on its own time, and reap it.

    Safe on an owner already reaped.
    """
    end()
    if owner.returncode is None:
        try:
            wait_on_own_time(
                owner.pid, lambda: exited_unreaped(owner.pid), budget=CHILD_OWN_TIME_BUDGET_SECS,
            )
        except (OwnTimeExceeded, WallLimitExceeded) as exceeded:
            owner.kill()
            _, stderr = _reap(owner)
            pytest.fail(f'scope owner {owner.pid} did not exit: {exceeded}; {stderr[-2000:]}')
    return _reap(owner)


def _close_stdin(owner: subprocess.Popen[str]) -> None:
    if owner.stdin is not None:
        with contextlib.suppress(OSError):
            owner.stdin.close()


def sigkill_owner(owner: subprocess.Popen[str]) -> str:
    """SIGKILL *owner* (a dead run) and reap it; its stderr."""
    _, stderr = _end_owner(owner, owner.kill)
    return stderr


def hang_up_owner(owner: subprocess.Popen[str]) -> int:
    """Close *owner*'s stdin so it closes its run normally, and reap it; its exit code."""
    returncode, _ = _end_owner(owner, lambda: _close_stdin(owner))
    return returncode
