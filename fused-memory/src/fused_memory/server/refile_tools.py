"""The cross-project refile tools on the fused-memory MCP server (task 3124).

Their contract is the saga in ``fused_memory/middleware/task_refile.py``; this
module only binds it to MCP parameters and normalises the two project roots.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Annotated, Any

from mcp.server.fastmcp import Context, FastMCP
from pydantic import Field

from fused_memory.middleware.task_refile import TaskRefile
from fused_memory.server.tool_errors import mcp_tool_errors

RootNormaliser = Callable[[str], 'str | dict[str, Any]']
AgentResolver = Callable[['str | None', 'Context | None'], 'str | None']

SourceProjectRoot = Annotated[str, Field(
    description='Absolute path to the project that holds the misfiled task (any checkout of it).',
)]
DestProjectRoot = Annotated[str, Field(
    description='Absolute path to the project the task belongs in (any checkout of it).',
)]
SourceTaskId = Annotated[int, Field(description='The misfiled top-level task id in the source project.')]
RefileReason = Annotated[str, Field(
    description="Why the task belongs in the destination; the source's cancel_reason note.",
)]


def register_refile_tools(
    mcp: FastMCP, refile: TaskRefile, *, normalize_root: RootNormaliser, resolve_agent: AgentResolver,
) -> None:
    """Register the refile tools on *mcp*, resolving each root through *normalize_root* and
    the mutating call's attribution through *resolve_agent*."""

    async def _roots(source: str, dest: str) -> tuple[str, str] | dict[str, Any]:
        normalised = [await asyncio.to_thread(normalize_root, raw) for raw in (source, dest)]
        for root in normalised:
            if isinstance(root, dict):
                return root
        source_root, dest_root = normalised
        return str(source_root), str(dest_root)

    @mcp.tool()
    @mcp_tool_errors()
    async def refile_task_preview(
        source_project_root: SourceProjectRoot,
        source_task_id: SourceTaskId,
        dest_project_root: DestProjectRoot,
        reason: RefileReason,
    ) -> dict[str, Any]:
        """Preview moving a misfiled task into another project. Read-only: writes nothing.

        Reports what refile_task would do with the same arguments:
        - outcome: 'preview', or 'refused' when refusals is non-empty;
        - refusals: [{code, detail}], e.g. same_project, unknown_destination_project,
          source_not_found, source_status_not_refileable (only pending, blocked and
          deferred move), source_task_kind_not_normal, reason_invalid,
          external_dependents_unchecked;
        - source: its project, id, "<pid>:<id>" ref and status;
        - destination: its project, task_id (null until created, or the task an earlier
          refile created) and draft, the create arguments: the source's title,
          description, details and priority, and metadata holding only
          cross_repo_refile_of;
        - refile_in_progress: {task_id, status} when an earlier refile_task created the
          destination but did not cancel the source; re-run refile_task to finish it;
        - dropped_metadata_keys: the source metadata the destination does not carry;
        - dependencies: the source's live dependencies spelled from the destination;
        - repoint: every live dependent's edge, {project_id, task_id, relation, add,
          remove}; '<new>' stands for the destination's id;
        - kept_children: spawned-only children, kept on the cancelled source;
        - open_escalations: the source's pending escalations, each with `close`, the
          resolve_issue arguments to send to escalation_server.url (the source
          project's server; warnings names a missing one).
        """
        roots = await _roots(source_project_root, dest_project_root)
        if isinstance(roots, dict):
            return roots
        source_root, dest_root = roots
        return await refile.preview(
            source_root=source_root, source_task_id=source_task_id,
            dest_root=dest_root, reason=reason,
        )

    @mcp.tool()
    @mcp_tool_errors()
    async def refile_task(
        source_project_root: SourceProjectRoot,
        source_task_id: SourceTaskId,
        dest_project_root: DestProjectRoot,
        reason: RefileReason,
        agent_id: str | None = None,
        ctx: Context | None = None,
    ) -> dict[str, Any]:
        """Move a misfiled task into another project. Operator-only; run refile_task_preview first.

        Creates the destination from the source's text (planning mode, no curator), adds its
        translated dependencies and releases it, re-points every live dependent (the new
        edge before the old one goes), stamps the source refiled_as and cancels it with
        cancel_reason kind 'refiled', keeping spawned-only children.

        Re-run it with the same arguments to resume or confirm: each step is judged from the
        stores and skipped once landed, and the destination is found by its
        cross_repo_refile_of marker, so a re-run never creates a second one.

        outcome:
        - 'refused': refusals as in refile_task_preview; nothing written.
        - 'failed': `step` names the write that did not land, `reply` the store's answer,
          `landed` what did. Re-run to resume.
        - 'awaiting_escalation_closure': the move landed but the source still has pending
          escalations. It never resolves them: close each with its `close` arguments on
          escalation_server.url (the SOURCE project's server), then re-run.
        - 'complete', with success true: the move landed and none is pending.
        Every reply but 'refused' carries dest_project_id, dest_task_id and dest_ref; a
        landed one also repointed, repend_required (blocked dependents to re-pend),
        open_escalations and warnings (e.g. possible_scope_mismatch).
        """
        roots = await _roots(source_project_root, dest_project_root)
        if isinstance(roots, dict):
            return roots
        source_root, dest_root = roots
        return await refile.refile(
            source_root=source_root, source_task_id=source_task_id,
            dest_root=dest_root, reason=reason, agent_id=resolve_agent(agent_id, ctx),
        )
