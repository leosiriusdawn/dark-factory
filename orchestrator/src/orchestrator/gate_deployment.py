"""Puts an immutable checkout of one factory commit on a remote host, over git push and ssh.

:class:`SshLink` is one way of reaching a host: ``git push`` and ``ssh`` with
the same ssh options.  :class:`GateDeployment` publishes a commit to the
host's bare factory repository and has ``remote_gate/ensure-gate.sh`` build a
checkout of it that nothing writes to afterwards.  Whoever deploys decides
what the answered identity must match; nothing here knows what the checkout
is for.
"""

from __future__ import annotations

import asyncio
import errno
import logging
import os
import posixpath
import shlex
import shutil
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from shared.git_async import run_git

from orchestrator.remote_gate import (
    EnsureReport,
    GateReplyError,
    RunnerUnavailableKind,
    classify_remote_exit,
    ensure_script_text,
    parse_ensure_report,
)
from orchestrator.verify_cancel import SSH_SERVER_ALIVE_COUNT_MAX, SSH_SERVER_ALIVE_INTERVAL

logger = logging.getLogger(__name__)

# ``(argv, *, cwd=None) -> (returncode, stdout, stderr)``.
Run = Callable[..., Awaitable[tuple[int, str, str]]]

# Never prompt, and give up on an unreachable or lost host within about a
# minute.  The keepalive values come from verify_cancel, which derives the
# remote watchdog's deadline from them (task 4195).
SSH_BASE_OPTS: tuple[str, ...] = (
    '-o', 'BatchMode=yes',
    '-o', 'ConnectTimeout=10',
    '-o', f'ServerAliveInterval={SSH_SERVER_ALIVE_INTERVAL}',
    '-o', f'ServerAliveCountMax={SSH_SERVER_ALIVE_COUNT_MAX}',
)

# A plain (non-login) ssh shell gets sshd's default PATH, which omits the uv
# installer's ~/.local/bin (and its older ~/.cargo/bin).  $HOME expands on the
# REMOTE side, so this is never passed through shlex.quote.
REMOTE_TOOL_PATH_PRELUDE = 'PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"'

# Client-side bound on one push or one ensure round trip: ensure-gate.sh's
# 300 s build-lock wait plus a cold ``uv sync``.
ENSURE_CLIENT_TIMEOUT_SECS = 600

# Pause before the one plain retry of a refused push that may have lost a ref
# lock race to another role.
REFUSED_PUSH_RETRY_DELAY_SECS: float = 1.0

# How much of a failed command's stderr is kept: the cause is at the end.
_STDERR_TAIL_CHARS = 1500

# git prefers these to the core.sshCommand that carries a link's options.
_WITHOUT_AMBIENT_GIT_SSH = ('env', '-u', 'GIT_SSH_COMMAND', '-u', 'GIT_SSH_VARIANT')


async def run_captured(
    argv: list[str],
    *,
    cwd: str | Path | None = None,
) -> tuple[int, str, str]:
    """Run *argv* to ``(returncode, stdout, stderr)``, both streams stripped.

    A thin adapter over ``shared.git_async.run_git``, which owns the
    cancellation contract: on any interruption, including one landing
    mid-spawn, the child's whole process group is killed and reaped (task
    6346; this transport's former copy lacked the mid-spawn half, task 7304),
    so a timed-out ``git push`` takes its ssh with it.  ``bounded=False``
    because every caller imposes its own deadline and pushes are long-lived.
    ``pin_c_locale=False`` because the child must see the dispatcher's own
    environment: ssh forwards ``LANG``/``LC_*`` to the remote host.  Only an
    ssh command meant for git is withheld from it.  A missing binary or
    ``cwd`` surfaces as a raw ``FileNotFoundError``, which callers class as
    transport.
    """
    if shutil.which(argv[0]) is None:
        # env would report it as an exit status, which reads as an answer.
        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), argv[0])
    result = await run_git([*_WITHOUT_AMBIENT_GIT_SSH, *argv], cwd, bounded=False, pin_c_locale=False)
    return (result.returncode, result.stdout, result.stderr)


def git_ssh_config(options: Sequence[str]) -> tuple[str, str]:
    """The ``git -c`` global option making git's own ssh transport use *options*.

    ``GIT_SSH_COMMAND`` overrides it, so git must be run through :func:`run_captured`.
    """
    return ('-c', f'core.sshCommand={shlex.join(["ssh", *options])}')


class GateUnavailable(Exception):
    """A push or a remote command that did not deliver; the message says which and why.

    ``kind`` is ``classify_remote_exit``'s: 'transport' when the host was not
    reached, 'gate' when it was and refused, hung or answered nonsense.
    ``stderr`` is the tail of what the failed command wrote.
    """

    def __init__(self, message: str, *, kind: RunnerUnavailableKind, stderr: str = '') -> None:
        super().__init__(message)
        self.kind: RunnerUnavailableKind = kind
        self.stderr = stderr[-_STDERR_TAIL_CHARS:]


@dataclass(frozen=True)
class SshLink:
    """How one host is reached: its ssh destination and the options every ssh to it carries."""

    ssh_host: str
    run: Run
    options: tuple[str, ...] = SSH_BASE_OPTS

    def argv(self, remote_cmd: str) -> list[str]:
        return ['ssh', *self.options, self.ssh_host, remote_cmd]

    async def push(self, target: str, *push_args: str, cwd: str | Path) -> None:
        """``git push <target> <push_args...>`` from *cwd*, or raise GateUnavailable.

        The ssh options make an unreachable or lost host fail within about a
        minute with an ssh client line ('transport'), so a push still running
        after ``ENSURE_CLIENT_TIMEOUT_SECS`` has a live session to a host whose
        receive-pack or hook hung: 'gate'.
        """
        argv = ['git', *git_ssh_config(self.options), 'push', target, *push_args]
        pushed = ' '.join(push_args)
        try:
            async with asyncio.timeout(ENSURE_CLIENT_TIMEOUT_SECS):
                rc, _, stderr = await self.run(argv, cwd=cwd)
        except TimeoutError as exc:
            # BEFORE the OSError clause: TimeoutError subclasses OSError.
            raise GateUnavailable(
                f'git push {target} {pushed} exceeded {ENSURE_CLIENT_TIMEOUT_SECS}s '
                'on a reached host',
                kind='gate',
            ) from exc
        except OSError as exc:
            raise GateUnavailable(
                f'git push spawn failed: {exc}', kind=classify_remote_exit(None),
            ) from exc
        if rc != 0:
            raise GateUnavailable(
                f'git push {target} {pushed} failed (rc={rc}): {stderr}',
                kind=classify_remote_exit(rc, stderr, channel='git_push'), stderr=stderr,
            )

    async def push_past_a_lock(self, target: str, *push_args: str, cwd: str | Path) -> None:
        """:meth:`push`, tried once more when a reached host refused it.

        Two roles that push to one repository can collide on ``cannot lock ref``,
        which is classed 'gate'. A real refusal fails twice.
        """
        try:
            await self.push(target, *push_args, cwd=cwd)
        except GateUnavailable as exc:
            if exc.kind == 'transport':
                raise
            logger.info('push to %r refused, retrying once: %s', self.ssh_host, exc)
            await asyncio.sleep(REFUSED_PUSH_RETRY_DELAY_SECS)
            await self.push(target, *push_args, cwd=cwd)

    async def command(self, remote_cmd: str, *, what: str, timeout_secs: float) -> str:
        """Run *remote_cmd* in the host's shell and return its stdout, or raise GateUnavailable naming *what*."""
        try:
            async with asyncio.timeout(timeout_secs):
                rc, stdout, stderr = await self.run(self.argv(remote_cmd))
        except TimeoutError as exc:
            # BEFORE the OSError clause: TimeoutError subclasses OSError.
            raise GateUnavailable(
                f'{what} on {self.ssh_host!r} exceeded {timeout_secs}s', kind='gate',
            ) from exc
        except OSError as exc:
            raise GateUnavailable(
                f'ssh spawn failed: {exc}', kind=classify_remote_exit(None),
            ) from exc
        if rc != 0:
            raise GateUnavailable(
                f'{what} on {self.ssh_host!r} exited {rc}: {stderr[-_STDERR_TAIL_CHARS:]}',
                kind=classify_remote_exit(rc), stderr=stderr,
            )
        return stdout


def gate_python(root: str, sha: str) -> str:
    """The interpreter of the checkout of *sha* under the gate directory *root* on its host."""
    return posixpath.join(root, sha, '.venv', 'bin', 'python')


@dataclass(frozen=True)
class GateDeployment:
    """One factory commit on one host.

    ``source`` is the host's repository the checkouts are cloned from and
    ``root`` the absolute directory holding one checkout per commit, both paths
    on the host.  ``code_checkout`` is the local checkout ``sha`` is pushed from.
    """

    link: SshLink
    source: str
    root: str
    sha: str
    code_checkout: str | Path

    @property
    def checkout(self) -> str:
        return posixpath.join(self.root, self.sha)

    @property
    def binary(self) -> str:
        return posixpath.join(self.checkout, '.venv', 'bin', 'orchestrator')

    @property
    def python(self) -> str:
        return gate_python(self.root, self.sha)

    async def publish(self) -> None:
        """Push the commit to the host's source repository as ``refs/gate/<sha>``.

        The push names the host by URL, so it delivers a commit no named remote
        has ever seen.  Near-free when the host already holds the objects.

        ensure-gate.sh deletes ``refs/gate/<sha>`` after every ensure, so two
        roles publishing one sha collide on its lock; the retry finds the ref
        present or absent.
        """
        await self.link.push_past_a_lock(
            f'{self.link.ssh_host}:{self.source}', f'{self.sha}:refs/gate/{self.sha}', cwd=self.code_checkout)

    async def ensure(self) -> EnsureReport:
        """Have the host hold a ready checkout of the published commit; returns what its gate answered.

        One ssh round trip running ``remote_gate/ensure-gate.sh``.  The caller
        compares the answered identity with the one it needs.
        """
        script = shlex.join([
            'env', f'GATE_ROOT={self.root}', f'SHA={self.sha}', f'SOURCE={self.source}',
            'bash', '-c', ensure_script_text(), 'ensure-gate',
        ])
        reply = await self.link.command(
            f'{REMOTE_TOOL_PATH_PRELUDE} {script}',
            what='ensure-gate', timeout_secs=ENSURE_CLIENT_TIMEOUT_SECS,
        )
        try:
            return parse_ensure_report(reply)
        except GateReplyError as exc:
            raise GateUnavailable(
                f'ensure-gate on {self.link.ssh_host!r} gave a malformed reply: {exc}', kind='gate',
            ) from exc
