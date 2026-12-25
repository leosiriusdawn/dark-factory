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

from fused_memory.middleware.task_refile import RefileRequest, TaskRefile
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
DestTaskId = Annotated[int | None, Field(
    description='Adopt this existing destination task instead of creating one.',
)]


def register_refile_tools(
    mcp: FastMCP, refile: TaskRefile, *, normalize_root: RootNormaliser, resolve_agent: AgentResolver,
) -> None:
    """Register the refile tools on *mcp*, resolving each root through *normalize_root* and
    the mutating call's attribution through *resolve_agent*."""

    async def _request(
        source: str, source_task_id: int, dest: str, reason: str, dest_task_id: int | None,
    ) -> RefileRequest | dict[str, Any]:
        normalised = [await asyncio.to_thread(normalize_root, raw) for raw in (source, dest)]
        for root in normalised:
            if isinstance(root, dict):
                return root
        source_root, dest_root = normalised
        return RefileRequest(
            source_root=str(source_root), source_task_id=source_task_id,
            dest_root=str(dest_root), reason=reason, dest_task_id=dest_task_id,
        )

    @mcp.tool()
    @mcp_tool_errors()
    async def refile_task_preview(
        source_project_root: SourceProjectRoot,
        source_task_id: SourceTaskId,
        dest_project_root: DestProjectRoot,
        reason: RefileReason,
        dest_task_id: DestTaskId = None,
    ) -> dict[str, Any]:
        """Preview moving a misfiled task into another project. Read-only: writes nothing.

        Reports what refile_task would do with the same arguments:
        - outcome: 'preview', or 'refused' when refusals is non-empty;
        - refusals: [{code, detail}], e.g. same_project, unknown_destination_project,
          source_not_found, source_status_not_refileable (only pending, blocked and
          deferred move), source_task_kind_not_normal, reason_invalid,
          external_dependents_unchecked, dependent_project_unknown, and for dest_task_id
          dest_task_not_found, dest_task_cancelled, dest_marker_conflict,
          dest_refile_of_another_source;
        - source: its project, id, "<pid>:<id>" ref and status;
        - destination: its project, task_id (null until created, the task an earlier
          refile created, or dest_task_id), adopting, and draft (null when adopting), the
          create arguments: the source's title, description, details and priority, and
          metadata holding only cross_repo_refile_of;
        - refile_in_progress: {task_id, status} when an earlier refile_task created the
          destination but did not cancel the source; re-run refile_task to finish it;
        - dropped_metadata_keys: the source metadata the destination does not carry;
        - dependencies: the source's live dependencies spelled from the destination;
        - repoint: every live dependent's edge, {project_id, task_id, relation, add,
          remove}; '<new>' stands for the destination's id;
        - kept_children: children spawned from the source, kept on it once cancelled
          (one that also depends on it is re-pointed first);
        - open_escalations: the source's pending escalations, each with `close`, the
          resolve_issue arguments to send to escalation_server.url (the source
          project's server; warnings names a missing one).
        """
        request = await _request(
            source_project_root, source_task_id, dest_project_root, reason, dest_task_id,
        )
        if isinstance(request, dict):
            return request
        return await refile.preview(request)

    @mcp.tool()
    @mcp_tool_errors()
    async def refile_task(
        source_project_root: SourceProjectRoot,
        source_task_id: SourceTaskId,
        dest_project_root: DestProjectRoot,
        reason: RefileReason,
        dest_task_id: DestTaskId = None,
        agent_id: str | None = None,
        ctx: Context | None = None,
    ) -> dict[str, Any]:
        """Move a misfiled task into another project. Operator-only; run refile_task_preview first.

        Creates the destination from the source's text (planning mode, no curator), adds its
        translated dependencies and releases it; or, given dest_task_id, adopts that task,
        stamping only the marker and leaving its dependencies and status. It then re-points
        every live dependent (the new edge before the old one goes), stamps the source
        refiled_as and cancels it with cancel_reason kind 'refiled', keeping spawned-only
        children.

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
        open_escalations and warnings (e.g. possible_scope_mismatch, or destination_held: the
        destination is deferred under a hold this refile did not place, and stays deferred).
        """
        request = await _request(
            source_project_root, source_task_id, dest_project_root, reason, dest_task_id,
        )
        if isinstance(request, dict):
            return request
        return await refile.refile(request, agent_id=resolve_agent(agent_id, ctx))
