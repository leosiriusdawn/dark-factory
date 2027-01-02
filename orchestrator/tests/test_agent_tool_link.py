"""The socket between an attempt's tool servers and its worker (``plans/remote-agent-workers-prd.md`` §6)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import socket
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Final

import pytest
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from shared.sandbox import landlock_exec

from orchestrator.agent_protocol import ToolMethod
from orchestrator.agent_tool_link import (
    SOCKET_NAME,
    LinkedAnswer,
    LinkedCall,
    LinkLost,
    ask,
    tool_link,
)

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

MOST_BYTES: Final = 2**20


def _call(call_id: str = 'call-1', **arguments: Any) -> LinkedCall:
    return LinkedCall(
        call_id=call_id, server='fused-memory', method=ToolMethod.CALL, tool='search', arguments=arguments)


async def _echo(call: LinkedCall) -> LinkedAnswer:
    return LinkedAnswer(result={'heard': call.model_dump(mode='json')}, is_error=False)


async def _send_raw(directory: Path, data: bytes) -> LinkedAnswer:
    """What the worker answers to *data*."""
    with _at(directory) as address:
        reader, writer = await asyncio.open_unix_connection(address)
    writer.write(data)
    writer.write_eof()
    answer = await reader.read()
    writer.close()
    return LinkedAnswer.model_validate_json(answer)


@contextlib.contextmanager
def _at(directory: Path) -> Iterator[str]:
    """An address of the link's socket that is short enough, whatever the directory is called."""
    fd = os.open(directory, os.O_PATH)
    try:
        yield f'/proc/self/fd/{fd}/{SOCKET_NAME}'
    finally:
        os.close(fd)


async def test_a_call_gets_the_answer_it_was_given(tmp_path: Path) -> None:
    call = _call(query='ü', nested={'n': [1, None]})

    async with tool_link(tmp_path, _echo, max_bytes=MOST_BYTES):
        assert await ask(tmp_path, call) == await _echo(call)


async def test_calls_at_once_each_get_their_own_answer(tmp_path: Path) -> None:
    calls = [_call(f'call-{number}') for number in range(5)]
    all_arrived = asyncio.Barrier(len(calls))

    async def together(call: LinkedCall) -> LinkedAnswer:
        await all_arrived.wait()
        return await _echo(call)

    async with tool_link(tmp_path, together, max_bytes=MOST_BYTES):
        answers = await asyncio.gather(*(ask(tmp_path, call) for call in calls))

    assert answers == [await _echo(call) for call in calls]


async def test_the_directorys_path_may_be_longer_than_a_socket_address(tmp_path: Path) -> None:
    deep = tmp_path / ('d' * 200)
    deep.mkdir()

    async with tool_link(deep, _echo, max_bytes=MOST_BYTES):
        assert await ask(deep, _call()) == await _echo(_call())


async def test_the_socket_of_a_dead_worker_is_replaced(tmp_path: Path) -> None:
    with _at(tmp_path) as address, socket.socket(socket.AF_UNIX) as dead:
        dead.bind(address)

    async with tool_link(tmp_path, _echo, max_bytes=MOST_BYTES):
        assert await ask(tmp_path, _call()) == await _echo(_call())


async def test_afterwards_the_link_is_gone(tmp_path: Path) -> None:
    async with tool_link(tmp_path, _echo, max_bytes=MOST_BYTES):
        assert list(tmp_path.iterdir()) == [tmp_path / SOCKET_NAME]

    assert list(tmp_path.iterdir()) == []
    with pytest.raises(LinkLost):
        await ask(tmp_path, _call())


async def test_a_call_that_waits_when_the_link_ends_is_lost(tmp_path: Path) -> None:
    arrived = asyncio.Event()

    async def never(call: LinkedCall) -> LinkedAnswer:
        arrived.set()
        return await asyncio.get_running_loop().create_future()

    async with tool_link(tmp_path, never, max_bytes=MOST_BYTES):
        asking = asyncio.create_task(ask(tmp_path, _call()))
        await arrived.wait()

    with pytest.raises(LinkLost):
        await asking


async def test_a_directory_that_is_not_there_has_no_link(tmp_path: Path) -> None:
    with pytest.raises(LinkLost):
        await ask(tmp_path / 'absent', _call())
    with pytest.raises(OSError):
        async with tool_link(tmp_path / 'absent', _echo, max_bytes=MOST_BYTES):
            pass


@pytest.mark.parametrize('data', [
    b'', b'no json', b'{}', json.dumps({**_call().model_dump(mode='json'), 'url': 'http://x'}).encode(),
    b'\xff\xfe',
], ids=['nothing', 'no json', 'no call', 'an unknown field', 'no text'])
async def test_what_is_no_call_is_answered_with_an_error(tmp_path: Path, data: bytes) -> None:
    async with tool_link(tmp_path, _echo, max_bytes=MOST_BYTES):
        refused = await _send_raw(tmp_path, data)

        assert refused.is_error
        assert await ask(tmp_path, _call()) == await _echo(_call())


async def test_a_call_over_the_limit_reaches_nobody(tmp_path: Path) -> None:
    heard: list[str] = []

    async def listen(call: LinkedCall) -> LinkedAnswer:
        heard.append(call.call_id)
        return await _echo(call)

    async with tool_link(tmp_path, listen, max_bytes=1000):
        refused = await ask(tmp_path, _call('large', text='x' * 3_000_000))
        await ask(tmp_path, _call('small'))

    assert refused.is_error
    assert '1000 bytes' in str(refused.result)
    assert heard == ['small']


async def test_a_caller_that_goes_away_disturbs_nobody(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    arrived, release, ended = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def slowly(call: LinkedCall) -> LinkedAnswer:
        if call.call_id == 'abandoned':
            arrived.set()
            await release.wait()
            ended.set()
        return await _echo(call)

    async with tool_link(tmp_path, slowly, max_bytes=MOST_BYTES):
        asking = asyncio.create_task(ask(tmp_path, _call('abandoned')))
        await arrived.wait()
        asking.cancel()
        await asyncio.wait([asking])
        release.set()
        await ended.wait()

        assert await ask(tmp_path, _call()) == await _echo(_call())
    assert caplog.text == ''


async def test_text_that_cannot_be_sent_is_no_crash(tmp_path: Path) -> None:
    async with tool_link(tmp_path, _echo, max_bytes=MOST_BYTES):
        with pytest.raises(LinkLost):
            await ask(tmp_path, _call(text='\ud800'))


_ASK_AND_UNLINK: Final = '''
import asyncio, os, sys
from pathlib import Path
from orchestrator.agent_tool_link import SOCKET_NAME, LinkedCall, ask
from orchestrator.agent_protocol import ToolMethod
directory = Path(sys.argv[1])
call = LinkedCall(call_id='c', server='s', method=ToolMethod.LIST, tool=None, arguments={})
print(asyncio.run(ask(directory, call)).is_error)
try:
    os.unlink(directory / SOCKET_NAME)
except PermissionError:
    print('kept')
'''


@pytest.fixture
def outside_tmp(tmp_path: Path) -> Iterator[Path]:
    """A directory the sandbox of an agent keeps from being written: it lets its child write anywhere in /tmp."""
    try:
        directory = Path(tempfile.mkdtemp(dir='/var/tmp', prefix='df-tool-link-'))
    except OSError:
        assert not tmp_path.resolve().is_relative_to('/tmp'), 'this host has no writable directory outside /tmp'
        yield tmp_path
    else:
        yield directory
        shutil.rmtree(directory)


@pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON)
async def test_a_sandboxed_agent_can_ask_and_cannot_remove_the_link(outside_tmp: Path) -> None:
    async with tool_link(outside_tmp, _echo, max_bytes=MOST_BYTES):
        child = await asyncio.create_subprocess_exec(
            sys.executable, str(landlock_exec.__file__), '--',
            sys.executable, '-c', _ASK_AND_UNLINK, str(outside_tmp),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await child.communicate()

    assert out.decode().split() == ['False', 'kept'], err.decode()
