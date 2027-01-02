"""The local link between an attempt's tool servers and its worker process, both ends.

The agent's CLI starts its tool servers itself and can only give them standard
input and output. So each of them finds its worker by a socket in the
attempt's own workspace directory. One connection carries one call and its
answer, and nothing else.

Nothing here decides what may be called. An agent can talk to the socket
itself, so that is for the controller to judge (``agent_broker.py``).

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from pathlib import Path
from typing import Final, TypeAlias

from pydantic import Field, JsonValue, ValidationError
from pydantic_core import PydanticSerializationError

from orchestrator.agent_execution import ContractRecord, NonBlank
from orchestrator.agent_protocol import ToolMethod

__all__ = ['SOCKET_NAME', 'AnswerCall', 'LinkLost', 'LinkedAnswer', 'LinkedCall', 'ask', 'has_link', 'tool_link']

SOCKET_NAME: Final = '.tools.sock'
"""In the attempt's directory. No task id starts with a dot, so no worktree there is called this."""
_READ_BYTES: Final = 2**16


class LinkLost(Exception):
    """No worker answered the call, and nothing says whether one heard it."""


class LinkedCall(ContractRecord):
    """One call of the agent to one central server."""

    call_id: NonBlank
    server: NonBlank
    method: ToolMethod
    tool: NonBlank | None
    arguments: dict[str, JsonValue] = Field(repr=False)


class LinkedAnswer(ContractRecord):
    result: JsonValue = Field(repr=False)
    """What the server answered, or the text of the error if it was not asked."""
    is_error: bool


AnswerCall: TypeAlias = Callable[[LinkedCall], Awaitable[LinkedAnswer]]


@contextlib.contextmanager
def _addressed(directory: Path) -> Iterator[str]:
    """The socket's address, which is short however long *directory*'s path is, while the block runs."""
    fd = os.open(directory, os.O_PATH | os.O_DIRECTORY)
    try:
        yield f'/proc/self/fd/{fd}/{SOCKET_NAME}'
    finally:
        os.close(fd)


# --- The worker's end --------------------------------------------------------


@contextlib.asynccontextmanager
async def tool_link(directory: Path, answer: AnswerCall, *, max_bytes: int) -> AsyncIterator[None]:
    """Have *answer* answer every call that comes through *directory*; one over *max_bytes* does not reach it.

    Raises ``OSError`` when the link cannot be opened. Calls that wait when the
    block ends are lost.
    """
    answering: set[asyncio.Task[None]] = set()

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        serving = asyncio.current_task()
        assert serving is not None
        answering.add(serving)
        try:
            # A caller that has gone away is no fault here.
            with contextlib.suppress(ConnectionError):
                writer.write((await _answered(reader, answer, max_bytes)).model_dump_json().encode())
                writer.close()
                await writer.wait_closed()
        finally:
            answering.discard(serving)
            writer.transport.abort()

    with _addressed(directory) as address:
        # A worker that died left its socket behind.
        Path(address).unlink(missing_ok=True)
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(address)
            server = await asyncio.start_unix_server(serve, sock=listener)
        except BaseException:
            listener.close()
            raise
        try:
            yield
        finally:
            server.close()
            for waiting in tuple(answering):
                waiting.cancel()
            await asyncio.gather(*answering, return_exceptions=True)
            await server.wait_closed()
            Path(address).unlink(missing_ok=True)


async def _answered(reader: asyncio.StreamReader, answer: AnswerCall, max_bytes: int) -> LinkedAnswer:
    data = await _read_at_most(reader, max_bytes)
    if data is None:
        return LinkedAnswer(result=f'the call is larger than {max_bytes} bytes', is_error=True)
    try:
        call = LinkedCall.model_validate_json(data)
    except ValidationError as invalid:
        named = ', '.join('.'.join(str(part) for part in error['loc']) or 'call' for error in invalid.errors())
        return LinkedAnswer(result=f'this is no call: {named}', is_error=True)
    return await answer(call)


async def _read_at_most(reader: asyncio.StreamReader, max_bytes: int) -> bytes | None:
    """Everything the caller sent, or None if that is more than *max_bytes*, which are never held at once."""
    data = bytearray()
    size = 0
    # A caller reads its answer only once all of its call is taken, so what is too much is read and dropped.
    while piece := await reader.read(_READ_BYTES):
        size += len(piece)
        if size <= max_bytes:
            data += piece
    return bytes(data) if size <= max_bytes else None


# --- The caller's end --------------------------------------------------------


def has_link(directory: Path) -> bool:
    """Whether a worker has opened its link in *directory*."""
    return (directory / SOCKET_NAME).is_socket()


async def ask(directory: Path, call: LinkedCall) -> LinkedAnswer:
    """What the worker whose link is in *directory* answers to *call*; raises ``LinkLost`` if none does."""
    try:
        request = call.model_dump_json().encode()
        with _addressed(directory) as address:
            reader, writer = await asyncio.open_unix_connection(address)
        try:
            writer.write(request)
            writer.write_eof()
            return LinkedAnswer.model_validate_json(await reader.read())
        finally:
            writer.close()
    except (OSError, PydanticSerializationError, ValidationError) as failure:
        raise LinkLost(f'the worker of this attempt did not answer: {type(failure).__name__}') from None
