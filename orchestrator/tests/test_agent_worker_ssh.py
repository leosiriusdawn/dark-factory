"""One ssh process that runs one worker (plans/remote-agent-workers-prd.md §3).

``ssh`` is a small script, first on PATH, that stands for the client, the
connection and the worker behind it.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import shlex
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import pytest
from _agent_attempt_fakes import FACTORY, NOW, binding
from _agent_worker_peer import review_spec
from _fake_ssh import executable
from _poll_responsive import poll_responsive
from df_pytest_child_env import workspace_child_env
from shared.proc_group import pid_running
from shared.secret_env import is_secret_env_name

from orchestrator.agent_attempt_state import AttemptRecord, HostBinding, LeasePolicy
from orchestrator.agent_channel import AgentChannel, conversation
from orchestrator.agent_host_ssh import bound_host_link
from orchestrator.agent_protocol import Phase, TransportPolicy
from orchestrator.agent_worker_ssh import WorkerLost, ssh_worker
from orchestrator.gate_deployment import REMOTE_TOOL_PATH_PRELUDE

pytestmark = pytest.mark.medium

_HOST = binding(worker_root='/srv/df agent')
_NO_ROUTE = 'ssh: connect to host laptop-agent port 22: No route to host'

_ANSWERING_WORKER = '''
import os
from datetime import UTC, datetime
from orchestrator.agent_protocol import (
    FrameDecoder, Inspect, Phase, ProcessState, Status, TransportPolicy, WorkerIdentity, encode_frame)

policy, sequence = TransportPolicy(), 0
decoder = FrameDecoder(policy)
while data := os.read(0, 65536):
    for received in decoder.feed(data):
        if isinstance(received.frame, Inspect):
            sequence += 1
            os.write(1, encode_frame(Status(
                request=received.frame.request, sequence=sequence, phase=Phase.NEW, process=ProcessState.NOT_STARTED,
                worker=WorkerIdentity(machine_id='m-1', principal='df-agent', boot_id='b', factory_sha='a' * 40),
                spec_digest=None, manifest_digest=None, observed_at=datetime.now(UTC)), policy))
'''


@pytest.fixture
def ssh(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[str], None]:
    """Installs an ssh with the given bash body, which runs in ``tmp_path``."""
    monkeypatch.setenv('PATH', f'{tmp_path / "bin"}:{os.environ["PATH"]}')

    def install(body: str) -> None:
        executable(tmp_path / 'bin/ssh', f'#!/usr/bin/env bash\ncd {shlex.quote(str(tmp_path))}\n{body}\n')

    return install


@contextlib.asynccontextmanager
async def _talking(host: HostBinding = _HOST, policy: TransportPolicy | None = None) -> AsyncIterator[AgentChannel]:
    record = AttemptRecord.reserved(review_spec(), host, at=NOW, policy=LeasePolicy())
    async with (
        ssh_worker(host, FACTORY, policy or TransportPolicy()) as stream, conversation(stream, record) as channel,
    ):
        yield channel


async def _lost() -> WorkerLost:
    with pytest.raises(WorkerLost) as lost:
        async with _talking() as channel:
            await channel.where_it_stands()
    return lost.value


@pytest.mark.asyncio
class TestTheCommand:
    async def test_ssh_is_given_the_pinned_link_and_one_command_that_names_the_pinned_worker(
        self, ssh: Callable[[str], None], tmp_path: Path,
    ) -> None:
        ssh("printf '%s\\0' \"$@\" > argv")
        policy = TransportPolicy(heartbeat_secs=2.5, lease_secs=60.0)

        async with ssh_worker(_HOST, FACTORY, policy) as stream:
            assert await stream.receive() is None

        *pinned, command = (tmp_path / 'argv').read_text().split('\0')[:-1]
        assert ['ssh', *pinned, command] == bound_host_link(_HOST).argv(command)
        assert command.startswith(f'{REMOTE_TOOL_PATH_PRELUDE} ')
        assert shlex.split(command.removeprefix(REMOTE_TOOL_PATH_PRELUDE)) == [
            f'/srv/df-gate/{FACTORY}/.venv/bin/python', '-I', '-m', 'orchestrator.agent_worker',
            '--root', '/srv/df agent', '--repository', _HOST.git_target,
            '--heartbeat-secs', '2.5', '--lease-secs', '60.0',
        ]

    async def test_frames_travel_both_ways(self, ssh: Callable[[str], None], tmp_path: Path) -> None:
        (tmp_path / 'worker.py').write_text(_ANSWERING_WORKER)
        python_path = workspace_child_env()['PYTHONPATH']
        ssh(f'PYTHONPATH={shlex.quote(python_path)} exec {shlex.quote(sys.executable)} worker.py')

        async with _talking() as channel:
            phases = [(await channel.where_it_stands()).phase for _ in range(2)]

        assert phases == [Phase.NEW, Phase.NEW]

    @pytest.mark.security_invariant
    async def test_no_secret_of_this_workstation_is_in_its_environment(
        self, ssh: Callable[[str], None], tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv('CLAUDE_CODE_OAUTH_TOKEN', 'a-token')
        monkeypatch.setenv('SOME_API_KEY', 'a-key')
        ssh('env -0 > environment')

        async with ssh_worker(_HOST, FACTORY, TransportPolicy()) as stream:
            await stream.receive()

        names = [entry.split('=')[0] for entry in (tmp_path / 'environment').read_text().split('\0')]
        assert 'PATH' in names
        assert not [name for name in names if is_secret_env_name(name)]


@pytest.mark.asyncio
class TestALostWorker:
    @pytest.mark.parametrize(('body', 'status', 'said'), [
        (f'echo {shlex.quote(_NO_ROUTE)} >&2; exit 255', 255, _NO_ROUTE),
        ("echo 'bash: line 1: .venv/bin/python: No such file' >&2; exit 127", 127, '.venv/bin/python: No such file'),
        ('exit 1', 1, ''),
    ], ids=['no-route', 'no-gate', 'wordless'])
    async def test_what_ssh_said_and_how_it_ended_are_in_the_error(
        self, ssh: Callable[[str], None], body: str, status: int, said: str,
    ) -> None:
        ssh(body)

        lost = await _lost()

        assert isinstance(lost, ConnectionError)
        assert str(status) in str(lost) and said in str(lost)
        assert _HOST.ssh_alias in str(lost)

    async def test_a_workstation_without_ssh_is_one_too(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv('PATH', str(tmp_path))

        assert 'ssh' in str(await _lost())

    async def test_a_flood_of_stderr_neither_blocks_nor_fills_the_error(self, ssh: Callable[[str], None]) -> None:
        ssh("head -c 3000000 /dev/zero | tr '\\0' x >&2; echo the-cause >&2; exit 3")

        text = str(await _lost())

        assert text.endswith('the-cause')
        assert len(text) < 5000

    async def test_another_failure_of_the_caller_is_left_as_it_is(self, ssh: Callable[[str], None]) -> None:
        ssh('exec cat')

        with pytest.raises(LookupError):
            async with ssh_worker(_HOST, FACTORY, TransportPolicy()):
                raise LookupError('of the caller')


_DEAF = """
trap '' TERM
sleep 1000 & echo $! > child; echo $$ > leader.new; mv leader.new leader
exec sleep 1000
"""


_HASTY = TransportPolicy(exit_grace_secs=0.2)


def _started_in(scene: Path) -> list[int]:
    """The processes that inherited the PATH of the test whose directory *scene* is."""
    pids = []
    for environ in Path('/proc').glob('[0-9]*/environ'):
        with contextlib.suppress(OSError):
            if os.fsencode(scene / 'bin') in environ.read_bytes():
                pids.append(int(environ.parent.name))
    return pids


@pytest.mark.asyncio
@pytest.mark.timing(reason='the grace ssh gets to end by itself is waited out')
class TestLeaving:
    """Whichever way the caller leaves, no process of ssh's group is left behind."""

    @staticmethod
    async def _processes(tmp_path: Path) -> list[int]:
        await poll_responsive((tmp_path / 'leader').exists, label='ssh to start')
        pids = [int((tmp_path / name).read_text()) for name in ('leader', 'child')]
        assert all(map(pid_running, pids))
        return pids

    async def test_normally(self, ssh: Callable[[str], None], tmp_path: Path) -> None:
        ssh(_DEAF)
        async with ssh_worker(_HOST, FACTORY, _HASTY):
            pids = await self._processes(tmp_path)

        await poll_responsive(lambda: not any(map(pid_running, pids)), label='the group to be gone')

    async def test_by_an_exception(self, ssh: Callable[[str], None], tmp_path: Path) -> None:
        ssh(_DEAF)
        pids: list[int] = []
        with pytest.raises(LookupError):
            async with ssh_worker(_HOST, FACTORY, _HASTY):
                pids += await self._processes(tmp_path)
                raise LookupError('of the caller')

        await poll_responsive(lambda: not any(map(pid_running, pids)), label='the group to be gone')

    async def test_by_a_cancellation_at_any_step_of_connecting(self, ssh: Callable[[str], None], tmp_path: Path) -> None:
        ssh(_DEAF)
        cancelled_with_ssh_running = 0
        for steps in itertools.count():
            async with contextlib.AsyncExitStack() as connection:
                connecting = asyncio.create_task(
                    connection.enter_async_context(ssh_worker(_HOST, FACTORY, _HASTY)))
                for _ in range(steps):
                    await asyncio.sleep(0)
                if connecting.done():
                    await connecting
                    break
                cancelled_with_ssh_running += bool(_started_in(tmp_path))
                connecting.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await connecting

        assert cancelled_with_ssh_running > 1
        await poll_responsive(lambda: not _started_in(tmp_path), label='every group to be gone')

    @pytest.mark.parametrize('cancellations', [1, 2])
    async def test_by_a_cancellation(
        self, ssh: Callable[[str], None], tmp_path: Path, cancellations: int,
    ) -> None:
        ssh(_DEAF)

        async def talk() -> None:
            async with ssh_worker(_HOST, FACTORY, _HASTY) as stream:
                await stream.receive()

        talking = asyncio.create_task(talk())
        pids = await self._processes(tmp_path)
        for _ in range(cancellations):
            talking.cancel()
            await asyncio.sleep(0.05)
        with pytest.raises(asyncio.CancelledError):
            await talking

        await poll_responsive(lambda: not any(map(pid_running, pids)), label='the group to be gone')
