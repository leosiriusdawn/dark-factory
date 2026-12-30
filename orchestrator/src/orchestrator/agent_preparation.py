"""What one agent launch needs from the machine that runs it: its sandbox and its MCP servers.

Everything here names local paths and local processes, so each machine prepares
its own launches: the workflow for a session it runs in place, a remote worker
for one it was sent (``plans/remote-agent-workers-prd.md`` §3). A worker has no
workflow, so this module never imports ``orchestrator.workflow``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from shared.backends import parse_backend
from shared.sandbox.backends import ResolvedBackend

from orchestrator.agents.briefing import caller_agent_id
from orchestrator.agents.invocation_scope import InvocationScope
from orchestrator.agents.roles import AgentRole
from orchestrator.agents.sandbox_dispatch import resolve_backend_or_refuse
from orchestrator.agents.write_set import (
    WriteSet,
    compute_write_set,
    ensure_sandbox_dirs,
    sandbox_tool_env,
)
from orchestrator.mcp_lifecycle import McpConfigSource, compose_invocation_mcp_config
from orchestrator.stale_pick_markers import clear_stale_pick_markers

__all__ = ['PreparedLaunch', 'PreparedSandbox', 'prepare_launch']

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PreparedSandbox:
    """The OS sandbox one launch runs in: the backend that resolved and what it may write."""

    backend: ResolvedBackend
    write_set: WriteSet


@dataclass(frozen=True)
class PreparedLaunch:
    """The host-local half of one agent launch; ``sandbox`` is None for a role that runs unsandboxed."""

    mcp_config: dict | None
    sandbox: PreparedSandbox | None

    @property
    def sandbox_extras(self) -> list[str] | None:
        """The full write grant, worktree included (``write_set.py::WriteSet.writable_paths``)."""
        if self.sandbox is None:
            return None
        return [str(path) for path in self.sandbox.write_set.writable_paths()]

    @property
    def tool_env(self) -> dict[str, str]:
        """The tool-cache redirects a sandboxed role needs; the base layer of its environment."""
        return {} if self.sandbox is None else sandbox_tool_env(self.sandbox.write_set)


async def prepare_launch(
    role: AgentRole,
    scope: InvocationScope,
    *,
    worktree: Path,
    task_id: str,
    task_root: Path,
    cli_backend: str,
    declared_files: object,
    mcp: McpConfigSource | None,
    escalation_url: str | None,
    resolve_backend: Callable[[], ResolvedBackend] = resolve_backend_or_refuse,
) -> PreparedLaunch:
    """Prepare *worktree* for one *role* launch under *scope*, or refuse.

    *task_root* is the task root this dispatch uses. *cli_backend* is the agent
    CLI, which decides whether codex's home is granted. *declared_files* is the
    task's file scope: a docs-only one also grants the main checkout, and only
    to a role that edits files, because no other role commits to main (task 3262).

    *resolve_backend* names this machine's sandbox and refuses by raising
    (fail closed, PRD os-sandbox D4); the workflow passes one that also
    reports the refusal. A malformed worktree raises ``ValueError``.
    """
    sandbox = None
    if scope.sandboxed:
        sandbox = _prepare_sandbox(
            compute_write_set(
                worktree, task_id=task_id, task_root=task_root,
                declared_files=declared_files if role.edits_files else None,
                backend=parse_backend(cli_backend),
            ),
            task_id=task_id, resolve_backend=resolve_backend,
        )
        # Never start a sandboxed agent on residue; see stale_pick_markers.py.
        await asyncio.to_thread(clear_stale_pick_markers, worktree)
    return PreparedLaunch(
        mcp_config=compose_invocation_mcp_config(
            role,
            mcp=mcp,
            escalation_url=escalation_url,
            escalation_identity=caller_agent_id(task_id, role.name),
            cwd=worktree,
            task_root=task_root,
            strict_mcp_config=scope.strict_mcp_config,
            sandboxed=scope.sandboxed,
        ),
        sandbox=sandbox,
    )


def _prepare_sandbox(
    write_set: WriteSet, *, task_id: str, resolve_backend: Callable[[], ResolvedBackend],
) -> PreparedSandbox:
    """Create the carve-outs of *write_set* outside the sandbox, then resolve its backend.

    A carve-out that cannot be created costs only what writes beneath it, so it
    is warned about and the launch goes on. The codex rows are fail-loud:
    their ``OSError`` propagates (``write_set.py::ensure_codex_home``).
    """
    for failed_path in ensure_sandbox_dirs(write_set):
        logger.warning(
            'task %s: could not pre-create %s outside the sandbox — both '
            'backends skip a nonexistent writable path, so this carve-out '
            'will be dropped from the sandbox and in-sandbox writes beneath '
            'it will fail with EACCES',
            task_id, failed_path,
        )
    return PreparedSandbox(backend=resolve_backend(), write_set=write_set)
