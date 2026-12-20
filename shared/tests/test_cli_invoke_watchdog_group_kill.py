"""run_cli_subprocess's watchdog kill leaves no live member of the session's process group.

Real ``sh`` sessions, driven through the public seam with nothing patched.  A
session leader that dies on TERM without forwarding it, as bwrap does, must not
leave its group behind: the TERM and the SIGKILL reach the group through a
pidfd held on the leader, which still names the group after the leader is
reaped (task 13849).

Each session writes its member's pid, then creates an empty transcript, so the
startup-grace kill reads an explicit 0-turn transcript only once the member
exists.
"""
from __future__ import annotations

import contextlib
import os
import shlex
import signal
import sys
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from _pidfd_kernel import needs_group_pidfd_signals

from shared.claude_runner import ArgvWrapper, TranscriptWatch, run_cli_subprocess
from shared.cli_result import SubprocessResult
from shared.proc_group import pid_running, process_group_members
from shared.testing_own_time import OwnTimeExceeded, WallLimitExceeded, run_on_own_time

pytestmark = [pytest.mark.skipif(sys.platform != 'linux', reason='pidfds are Linux-only'), pytest.mark.medium]

#: Only needs to be small: the startup kill fires on an explicit 0-turn read,
#: so it cannot come before the transcript, which the member creates.
_STARTUP_GRACE_SECS = 1.0
#: Each would wrap the session in a ``systemd-run --user --scope``, a host-class spawn.
_CPU_GOVERN_ENV = ('DF_AGENT_CPU_GOVERN', 'DF_AGENT_CPU_NICE')
#: A backstop only: every case is killed by the startup grace.
_CEILING_SECS = 600.0
_BWRAP = '/usr/bin/bwrap'
_BWRAP_PROBE_BUDGET_SECS = 10


@dataclass(frozen=True)
class _Session:
    """Where a session script reports its member and creates its transcript."""

    tmp: Path
    session_id: str

    @property
    def config_dir(self) -> Path:
        return self.tmp / 'cfg'

    @property
    def pid_file(self) -> Path:
        return self.tmp / 'member.pid'

    @property
    def pgid_file(self) -> Path:
        return self.tmp / 'member.pgid'

    def announce(self) -> str:
        """Shell that records the running shell's pid and group, then creates the transcript."""
        transcript = self.config_dir / 'projects' / 'p' / f'{self.session_id}.jsonl'
        return (
            f'echo $$ > {shlex.quote(str(self.pid_file))}; '
            f"cut -d' ' -f5 /proc/$$/stat > {shlex.quote(str(self.pgid_file))}; "
            f': > {shlex.quote(str(transcript))}'
        )

    def member(self) -> int:
        assert self.pid_file.exists(), 'the session never announced its member: the kill came before it'
        return int(self.pid_file.read_text())

    def group(self) -> int:
        return int(self.pgid_file.read_text())


@pytest.fixture
def session(tmp_path: Path) -> Iterator[_Session]:
    s = _Session(tmp_path, str(uuid.uuid4()))
    (s.config_dir / 'projects' / 'p').mkdir(parents=True)
    try:
        yield s
    finally:
        if s.pgid_file.exists() and s.pgid_file.read_text().strip():
            _kill_running_members(s.group())


def _kill_running_members(pgid: int) -> None:
    """SIGKILL each still-running member of *pgid*, one pid at a time: none is left by a passing run."""
    for member in process_group_members(pgid):
        if not member.terminated:
            with contextlib.suppress(ProcessLookupError):
                os.kill(member.pid, signal.SIGKILL)


async def _run(session: _Session, script: str, *, wrap_argv: ArgvWrapper | None = None) -> SubprocessResult:
    return await run_cli_subprocess(
        ['sh', '-c', script],
        session.tmp,
        {k: v for k, v in os.environ.items() if k not in _CPU_GOVERN_ENV},
        backend='claude',
        model='watchdog-group-kill-test',
        timeout_seconds=_CEILING_SECS,
        wrap_argv=wrap_argv,
        transcript=TranscriptWatch(
            session_id=session.session_id,
            config_dir=session.config_dir,
            startup_grace_secs=_STARTUP_GRACE_SECS,
        ),
    )


def _wrapped(inner: str) -> str:
    """A leader ``sh`` that dies on TERM without forwarding it to *inner*, which it waits on."""
    return f'sh -c {shlex.quote(inner)} & wait'


@pytest.mark.large
@needs_group_pidfd_signals
async def test_a_term_ignoring_member_outliving_a_wrapper_leader_is_sigkilled(session: _Session) -> None:
    result = await _run(session, _wrapped(f"trap '' TERM; {session.announce()}; exec sleep 600"))

    member = session.member()
    assert result.timed_out
    assert 'SIGTERM+SIGKILL' in result.stderr
    assert not pid_running(member), f'member {member} outlived the kill of its reaped wrapper leader'


@needs_group_pidfd_signals
async def test_the_first_term_reaches_the_member_behind_a_wrapper_leader(session: _Session) -> None:
    result = await _run(
        session,
        _wrapped(
            f"trap 'echo FLUSHED; exit 0' TERM; {session.announce()}; "
            'sleep 600 >/dev/null 2>&1 & wait'
        ),
    )

    member = session.member()
    assert 'FLUSHED' in result.stdout
    assert result.stderr.startswith('Process terminated after')
    assert not pid_running(member)


@needs_group_pidfd_signals
async def test_a_term_ignoring_member_without_the_session_pipes_is_killed_after_the_flush(
    session: _Session,
) -> None:
    inner = f"trap '' TERM; {session.announce()}; exec sleep 600"
    result = await _run(session, f'sh -c {shlex.quote(inner)} >/dev/null 2>&1 </dev/null & wait')

    member = session.member()
    assert result.timed_out
    assert result.stderr.startswith('Process terminated after'), 'the pipes did not close inside the grace'
    assert not pid_running(member), f'member {member} survived a kill whose flush branch returned'


async def test_an_unwrapped_session_ending_on_term_is_killed_as_before(session: _Session) -> None:
    result = await _run(session, f'{session.announce()}; exec sleep 600')

    member = session.member()
    assert result.timed_out
    assert result.stderr.startswith('Process terminated after')
    assert not pid_running(member)


def _bwrap_can_bind() -> bool:
    if not Path(_BWRAP).exists():
        return False
    try:
        probe = run_on_own_time([_BWRAP, '--dev-bind', '/', '/', 'true'], budget=_BWRAP_PROBE_BUDGET_SECS)
    except (OSError, OwnTimeExceeded, WallLimitExceeded):
        return False
    return probe.returncode == 0


@pytest.fixture
def session_bind(tmp_path: Path) -> ArgvWrapper:
    """The argv task 10785's ``build_canon.session_bind_prefix`` puts before a session.

    No ``--die-with-parent``, ``--new-session``, ``--unshare-pid`` or
    ``--as-pid-1``: bwrap stays the group leader, and its child's pids are host pids.
    """
    if not _bwrap_can_bind():
        pytest.skip('bwrap cannot create a mount namespace here')
    lane = tmp_path / 'lane'
    canon = tmp_path / 'canon'
    lane.mkdir()
    canon.mkdir()
    prefix = [_BWRAP, '--dev-bind', '/', '/', '--bind', str(lane.resolve()), str(canon)]
    return lambda argv: [*prefix, *argv]


@pytest.mark.large
@needs_group_pidfd_signals
async def test_a_bwrap_session_s_term_ignoring_child_leaves_no_member_of_the_group(
    session: _Session, session_bind: ArgvWrapper,
) -> None:
    result = await _run(
        session, f"trap '' TERM; {session.announce()}; exec sleep 600", wrap_argv=session_bind,
    )

    member = session.member()
    survivors = [m for m in process_group_members(session.group()) if not m.terminated]
    assert result.timed_out
    assert not pid_running(member)
    assert survivors == []


@pytest.mark.large
@needs_group_pidfd_signals
async def test_a_bwrap_session_s_child_flushes_on_the_first_term(
    session: _Session, session_bind: ArgvWrapper,
) -> None:
    result = await _run(
        session,
        f"trap 'echo FLUSHED; exit 0' TERM; {session.announce()}; sleep 600 >/dev/null 2>&1 & wait",
        wrap_argv=session_bind,
    )

    assert 'FLUSHED' in result.stdout
    assert not pid_running(session.member())
