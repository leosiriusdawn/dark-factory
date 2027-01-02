"""Build the dark-factory escalation server the way the harness composes it, for tests.

``dark_factory_server`` is the one test builder of the composed server:
``escalation.server.create_server`` plus the orchestrator's operator tools
(``orchestrator/src/orchestrator/mcp/ops_tools.py::register_ops_tools``).
Every port it is not handed is a loud stub that raises AssertionError naming
what was called, so a test that forgets to wire a port fails instead of
passing on a silent idle fake.

A plain importable module rather than a ``conftest.py`` fixture, for the same
reason as ``_orch_helpers.py``: a root-level pytest run that loads several
subprojects' conftests collides on ``sys.modules['conftest']``.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import Any

from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp import FastMCP
from fastmcp.tools import FunctionTool
from shared.task_statuses import TaskStatus

from orchestrator.agent_attempt_state import EffectOutcome
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder
from orchestrator.git_ops import GitOps
from orchestrator.mcp.ops_tools import (
    OPS_TOOL_NAMES,
    HarnessOps,
    ParkingScheduler,
    WorkflowSlots,
    register_ops_tools,
)
from orchestrator.task_runtime import TaskRuntimeState

__all__ = ['StubHarnessOps', 'call_tool', 'dark_factory_server']


class StubHarnessOps:
    """A ``HarnessOps`` whose every method delegates to the callable a test supplied.

    A method the test supplied no callable for raises AssertionError naming it.
    """

    def __init__(
        self,
        *,
        task_runtime_snapshot: Callable[..., Any] | None = None,
        halt_merge_queue: Callable[..., Any] | None = None,
        force_unhalt_merge_queue: Callable[..., Any] | None = None,
        get_merge_halt_status: Callable[..., Any] | None = None,
        force_halt_scheduler: Callable[..., Any] | None = None,
        force_resume_scheduler: Callable[..., Any] | None = None,
        reload_config: Callable[..., Any] | None = None,
        clear_verify_host_quarantine: Callable[..., Any] | None = None,
        recover_agent_attempt: Callable[..., Any] | None = None,
        abandon_agent_attempt: Callable[..., Any] | None = None,
        run_agent_trial: Callable[..., Any] | None = None,
    ) -> None:
        self._delegates: dict[str, Callable[..., Any] | None] = {
            'task_runtime_snapshot': task_runtime_snapshot,
            'halt_merge_queue': halt_merge_queue,
            'force_unhalt_merge_queue': force_unhalt_merge_queue,
            'get_merge_halt_status': get_merge_halt_status,
            'force_halt_scheduler': force_halt_scheduler,
            'force_resume_scheduler': force_resume_scheduler,
            'reload_config': reload_config,
            'clear_verify_host_quarantine': clear_verify_host_quarantine,
            'recover_agent_attempt': recover_agent_attempt,
            'abandon_agent_attempt': abandon_agent_attempt,
            'run_agent_trial': run_agent_trial,
        }

    def _delegate(self, method: str) -> Callable[..., Any]:
        fn = self._delegates[method]
        if fn is None:
            raise AssertionError(
                f'HarnessOps.{method} was called, but the test gave StubHarnessOps no {method}='
            )
        return fn

    def task_runtime_snapshot(self) -> list[TaskRuntimeState]:
        return self._delegate('task_runtime_snapshot')()

    def halt_merge_queue(self, reason: str) -> dict[str, Any]:
        return self._delegate('halt_merge_queue')(reason)

    def force_unhalt_merge_queue(self, reason: str) -> dict[str, Any]:
        return self._delegate('force_unhalt_merge_queue')(reason)

    def get_merge_halt_status(self) -> dict[str, Any]:
        return self._delegate('get_merge_halt_status')()

    async def force_halt_scheduler(self, reason: str) -> dict[str, Any]:
        return await self._delegate('force_halt_scheduler')(reason)

    async def force_resume_scheduler(
        self, reason: str, pause_class: str = 'operator',
    ) -> dict[str, Any]:
        return await self._delegate('force_resume_scheduler')(reason, pause_class=pause_class)

    async def reload_config(self) -> dict[str, Any]:
        return await self._delegate('reload_config')()

    async def clear_verify_host_quarantine(self, host: str) -> dict[str, Any]:
        return await self._delegate('clear_verify_host_quarantine')(host)

    async def recover_agent_attempt(
        self, ref: RequestRef, *, operator: str, reason: str, effects: Mapping[str, EffectOutcome],
    ) -> dict[str, Any]:
        return await self._delegate('recover_agent_attempt')(ref, operator=operator, reason=reason, effects=effects)

    async def abandon_agent_attempt(self, ref: RequestRef, order: AbandonOrder) -> dict[str, Any]:
        return await self._delegate('abandon_agent_attempt')(ref, order)

    async def run_agent_trial(self, host: str, role: str) -> dict[str, Any]:
        return await self._delegate('run_agent_trial')(host, role)


def _unwired(port: str, method: str) -> AssertionError:
    return AssertionError(f'{port}.{method} was called, but the test wired no {port}')


class _UnwiredSlots:
    """The default ``slots``: any call means the test needed a WorkflowSlots it did not wire."""

    def is_active(self, task_id: str) -> bool:
        raise _unwired('WorkflowSlots', 'is_active')

    def cancel(self, task_id: str) -> bool:
        raise _unwired('WorkflowSlots', 'cancel')

    async def wait_cleared(self, task_id: str, timeout_secs: float) -> bool:
        raise _unwired('WorkflowSlots', 'wait_cleared')


class _UnwiredScheduler:
    """The default ``scheduler``: any call means the test needed a scheduler it did not wire."""

    async def get_status(self, task_id: str, /) -> str | None:
        raise _unwired('ParkingScheduler', 'get_status')

    async def set_task_status(self, task_id: str, status: TaskStatus, /) -> None:
        raise _unwired('ParkingScheduler', 'set_task_status')

    def note_workflow_cancelled(self, tid: str, /) -> None:
        raise _unwired('ParkingScheduler', 'note_workflow_cancelled')


def dark_factory_server(
    queue: EscalationQueue,
    *,
    ops: HarnessOps | None = None,
    slots: WorkflowSlots | None = None,
    scheduler: ParkingScheduler | None = None,
    git_ops: GitOps | None = None,
    **create_server_kwargs: Any,
) -> FastMCP:
    """``create_server(queue, **create_server_kwargs)`` with the operator tools registered on it.

    *ops*, *slots* and *scheduler* default to loud stubs; *git_ops* defaults
    to None, the warm-worktree verbs' no-git-authority answer.  Like the
    harness, it declares the operator tools to ``create_server``.
    """
    mcp = create_server(queue, composed_tool_names=OPS_TOOL_NAMES, **create_server_kwargs)
    register_ops_tools(
        mcp,
        ops=StubHarnessOps() if ops is None else ops,
        slots=_UnwiredSlots() if slots is None else slots,
        scheduler=_UnwiredScheduler() if scheduler is None else scheduler,
        git_ops=git_ops,
    )
    return mcp


async def call_tool(server: FastMCP, name: str, /, **kwargs: Any) -> Any:
    """Call the tool registered as *name* in process, awaiting it only when it is ``async def``.

    Copied from ``escalation/tests/_tool_calls.py::call_tool``: orchestrator/tests
    cannot import escalation/tests.
    """
    tool = await server.get_tool(name)
    assert isinstance(tool, FunctionTool), (
        f'{name!r} is not registered on the server as a FunctionTool (got {tool!r})'
    )
    result = tool.fn(**kwargs)
    return await result if inspect.isawaitable(result) else result
