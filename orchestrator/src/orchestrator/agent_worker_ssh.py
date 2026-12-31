"""One ssh process that runs one worker on its host, as the ``FrameStream`` of a conversation.

The worker comes from the host's own checkout of the factory commit an attempt
is pinned to, and ssh knows the host by the pinned key alone. This side ends
its ssh client however it leaves. That is never the end of the attempt: the
worker outlives its connection, and what became of it is asked over a new one.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shlex
from collections.abc import AsyncIterator
from typing import Final

from shared.proc_group import (
    LeaderPidfd,
    open_leader_pidfd,
    sigkill_process_group,
    spawn_group_leader,
)
from shared.secret_env import without_secret_env

from orchestrator.agent_attempt_state import HostBinding
from orchestrator.agent_frame_stream import FrameStream, open_pipes
from orchestrator.agent_host_ssh import bound_host_link
from orchestrator.agent_protocol import Side, TransportPolicy
from orchestrator.gate_deployment import REMOTE_TOOL_PATH_PRELUDE, gate_python

__all__ = ['WorkerLost', 'ssh_worker', 'worker_command']

_STDERR_TAIL_BYTES: Final = 1500
_READ_BYTES: Final = 2**16


class WorkerLost(ConnectionError):
    """The connection to the worker failed; the message says how, and how ssh ended."""


def worker_command(host: HostBinding, factory_sha: str, policy: TransportPolicy) -> str:
    """What ssh runs on *host*: the worker of the checkout of *factory_sha* there, over its stdin and stdout."""
    words = [
        gate_python(host.gate_root, factory_sha), '-I', '-m', 'orchestrator.agent_worker',
        '--root', host.worker_root, '--repository', host.git_target,
        '--heartbeat-secs', str(policy.heartbeat_secs), '--lease-secs', str(policy.lease_secs),
    ]
    return f'{REMOTE_TOOL_PATH_PRELUDE} {shlex.join(words)}'


@contextlib.asynccontextmanager
async def ssh_worker(host: HostBinding, factory_sha: str, policy: TransportPolicy) -> AsyncIterator[FrameStream]:
    """A connection to a new worker process on *host*.

    A ``ConnectionError`` that leaves the block, from whatever noticed it
    first, is raised as ``WorkerLost``.
    """
    argv = bound_host_link(host).argv(worker_command(host, factory_sha, policy))
    try:
        process, read_fd, write_fd, stderr_fd = await _spawned(argv)
    except OSError as failure:
        raise WorkerLost(f'ssh to {host.ssh_alias} could not be started: {failure}') from failure
    lost: ConnectionError | None = None
    with _StderrTail(stderr_fd, policy.exit_grace_secs) as stderr, open_leader_pidfd(process) as leader:
        try:
            stream = await open_pipes(read_fd, write_fd, side=Side.CONTROLLER, policy=policy)
            try:
                yield stream
            finally:
                await stream.close()
        except ConnectionError as failure:
            lost = failure
        finally:
            ended = await _end(process, leader, policy.exit_grace_secs)
        if lost is not None:
            raise WorkerLost(f'{lost}; ssh to {host.ssh_alias} {ended}: {await stderr.settled()}') from lost


async def _spawned(argv: list[str]) -> tuple[asyncio.subprocess.Process, int, int, int]:
    """*argv* as the leader of a group of its own, and this side's ends of its stdout, stdin and stderr.

    The pipes are not asyncio's, whose ``Process.wait`` waits for every one of
    them to close, and a process ssh left behind can hold one open.
    """
    child_in, write_fd = os.pipe()
    read_fd, child_out = os.pipe()
    stderr_fd, child_err = os.pipe()
    try:
        process = await spawn_group_leader(
            *argv, kill_group=_kill_group, stdin=child_in, stdout=child_out, stderr=child_err,
            env=without_secret_env(os.environ),
        )
    except BaseException:
        for fd in (write_fd, read_fd, stderr_fd):
            os.close(fd)
        raise
    finally:
        for fd in (child_in, child_out, child_err):
            os.close(fd)
    return process, read_fd, write_fd, stderr_fd


async def _kill_group(process: asyncio.subprocess.Process) -> None:
    sigkill_process_group(process, process.pid)
    await process.wait()


async def _end(process: asyncio.subprocess.Process, leader: LeaderPidfd | None, grace_secs: float) -> str:
    """See ssh's whole group gone, even if this is cancelled meanwhile, and say how ssh ended within *grace_secs*."""
    try:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(grace_secs):
                await process.wait()
        ended = 'still ran' if process.returncode is None else f'exited {process.returncode}'
    finally:
        sigkill_process_group(process, process.pid, leader_pidfd=leader)
    await process.wait()
    return ended


class _StderrTail:
    """Takes what ssh writes to stderr as it comes, and keeps the end of it."""

    def __init__(self, fd: int, grace_secs: float) -> None:
        self._fd = fd
        self._grace_secs = grace_secs
        self._kept = b''
        self._ended = asyncio.Event()

    def __enter__(self) -> _StderrTail:
        os.set_blocking(self._fd, False)
        asyncio.get_running_loop().add_reader(self._fd, self._take)
        return self

    def __exit__(self, *_: object) -> None:
        asyncio.get_running_loop().remove_reader(self._fd)
        os.close(self._fd)

    def _take(self) -> None:
        try:
            data = os.read(self._fd, _READ_BYTES)
        except BlockingIOError:
            return
        self._kept = (self._kept + data)[-_STDERR_TAIL_BYTES:]
        if not data:
            asyncio.get_running_loop().remove_reader(self._fd)
            self._ended.set()

    async def settled(self) -> str:
        """The end of it, once ssh is gone and wrote its last."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(self._grace_secs):
                await self._ended.wait()
        return self._kept.decode(errors='replace').strip()
