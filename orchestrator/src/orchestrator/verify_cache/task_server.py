"""One conversation with the fused-memory task server about one project's tasks: calls that never
raise, and all end by one deadline."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, NamedTuple

from shared.mcp_envelope import write_failure_reason
from shared.mcp_post import call_mcp_tool, open_mcp_client

#: Bound on one whole conversation.
SERVER_DEADLINE_SECS = 120.0
#: Calls in flight at once, so a conversation's time grows slower than its calls.
CONCURRENT_CALLS = 8
CALL_TIMEOUT_SECS = 10.0
#: What an answer with neither a reply nor a failure of its own is said to have failed for.
NO_REPLY = 'no tool reply; see the shared.mcp_post / shared.mcp_envelope warning'


class Answer(NamedTuple):
    """A call's reply, or why there is none, and whether the server got to answer it."""

    reply: dict | None
    failure: str | None
    delivered: bool


@dataclass(frozen=True)
class TaskServer:
    """The server at *base_url*, asked about the tasks of *project_root* until *deadline*, an instant
    of the running loop's clock; *context* names the caller in the logs."""

    client: Any
    base_url: str
    project_root: str
    context: str
    deadline: float

    async def call(self, tool: str, arguments: Mapping[str, Any], *, timeout: float = CALL_TIMEOUT_SECS) -> Answer:
        """The tool's reply, or why there is none; never raises."""
        bound = asyncio.timeout_at(self.deadline)
        try:
            async with bound:
                reply = await call_mcp_tool(
                    self.client, self.base_url, tool, {'project_root': self.project_root, **arguments},
                    context=self.context, timeout=timeout,
                )
        except Exception as exc:
            if bound.expired():
                return Answer(None, f'no reply within the {SERVER_DEADLINE_SECS:g}s attempt deadline', False)
            return Answer(None, f'{type(exc).__name__}: {exc}', False)
        if reply is None:
            return Answer(None, NO_REPLY, True)
        failure = write_failure_reason(reply)
        return Answer(None if failure else reply, failure, True)

    async def call_each(
        self, tool: str, arguments: Sequence[Mapping[str, Any]], *, timeout: float = CALL_TIMEOUT_SECS,
    ) -> list[Answer]:
        """Each call's answer, in the order of *arguments*, CONCURRENT_CALLS at most in flight; never raises."""
        gate = asyncio.Semaphore(CONCURRENT_CALLS)

        async def gated(one: Mapping[str, Any]) -> Answer:
            async with gate:
                return await self.call(tool, one, timeout=timeout)

        return list(await asyncio.gather(*(gated(one) for one in arguments)))

    def seconds_left(self) -> float:
        return max(0.0, self.deadline - asyncio.get_running_loop().time())


@asynccontextmanager
async def open_task_server(base_url: str, project_root: Path, context: str) -> AsyncIterator[TaskServer]:
    """A conversation about *project_root*'s tasks, over one client, whose deadline runs from now."""
    async with open_mcp_client() as client:
        yield TaskServer(
            client, base_url, str(project_root), context,
            asyncio.get_running_loop().time() + SERVER_DEADLINE_SECS,
        )
