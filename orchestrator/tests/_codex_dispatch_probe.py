"""Send every codex dispatch of a stubbed eval cell through the real invoke_agent too, recording the child's env.

Installed where the eval harnesses patch the agent seam
(``orchestrator.workflow.invoke_agent``). A call whose backend is codex also
runs the real ``orchestrator.agents.invoke.invoke_agent`` over a recording
CliRunner, so the env a codex child would have been spawned with is observed
and no codex runs. ``CodexDispatchProbe`` then answers every call by
*stub_invoke*, so the workflow proceeds as the harness scripts it;
``CodexDispatchAnswers`` answers a codex call by the real dispatch's own
result instead, so a refusal reaches the workflow as it would in production.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from shared.cli_result import AgentResult, SubprocessResult

from orchestrator.agents.invoke import invoke_agent

_CODEX_JSONL = '\n'.join(json.dumps(event) for event in (
    {'type': 'thread.started', 'thread_id': 'probe-thread'},
    {'type': 'item.completed', 'item': {'type': 'agent_message', 'text': 'done'}},
    {'type': 'turn.completed', 'usage': {'input_tokens': 10, 'cached_input_tokens': 0, 'output_tokens': 5}},
))


class CodexDispatchProbe:
    """A stub invoke that also renders each codex dispatch; *envs* lists the spawned children's envs, *results* the real dispatch's answers."""

    def __init__(self, stub_invoke: Callable[..., Awaitable[AgentResult]]) -> None:
        self._stub_invoke = stub_invoke
        self.envs: list[dict[str, str]] = []
        self.results: list[AgentResult] = []

    async def _record(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        self.envs.append(dict(env))
        return SubprocessResult(stdout=_CODEX_JSONL, stderr='', returncode=0, duration_ms=1)

    async def _dispatch_codex(self, kwargs: dict[str, Any]) -> AgentResult:
        result = await invoke_agent(**{**kwargs, 'runner': self._record})
        self.results.append(result)
        return result

    async def invoke_agent(self, **kwargs: Any) -> AgentResult:
        if kwargs.get('backend') == 'codex':
            await self._dispatch_codex(kwargs)
        return await self._stub_invoke(**kwargs)


class CodexDispatchAnswers(CodexDispatchProbe):
    """As ``CodexDispatchProbe``, but a codex call is answered by the real dispatch's result, not the stub's."""

    async def invoke_agent(self, **kwargs: Any) -> AgentResult:
        if kwargs.get('backend') == 'codex':
            return await self._dispatch_codex(kwargs)
        return await self._stub_invoke(**kwargs)
