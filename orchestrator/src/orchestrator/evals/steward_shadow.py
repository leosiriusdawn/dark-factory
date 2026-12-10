"""The shadow steward's invocation: production's steward, confined to a recording escalation server.

``steward_shadow_isolation`` is the one producer of the isolation-bearing
kwargs. ``steward_shadow_invocation`` spreads them unchanged, and
``shadow_isolation.py::steward_eval_leg`` probes them, so the probe a steward
cell is gated on reads what the cell dispatches. Modelled on
``architect_eval.py::architect_eval_isolation`` / ``architect_invocation``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestrator.agents.invocation_scope import invocation_scope
from orchestrator.agents.roles import STEWARD
from orchestrator.agents.write_set import sandbox_tool_env
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.architect_eval import eval_write_set
from orchestrator.mcp.escalation_recorder import SERVER_NAME, recorder_server_entry

__all__ = [
    'StewardRecordPaths',
    'steward_record_paths',
    'steward_shadow_invocation',
    'steward_shadow_isolation',
]


@dataclass(frozen=True)
class StewardRecordPaths:
    """Where one cell's recording server appends its calls and reads its L0 snapshot."""

    calls: Path
    snapshot: Path


def steward_record_paths(worktree: Path, cell_id: str) -> StewardRecordPaths:
    """The cell's record under the worktree's meta root, which the sandbox grants and cell release removes.

    Keyed per cell, so the L0s one lineage worktree handles never share a record.
    """
    cell_dir = TaskArtifacts.meta_root_for(worktree.parent, worktree.name) / 'steward-shadow' / cell_id
    return StewardRecordPaths(calls=cell_dir / 'calls.jsonl', snapshot=cell_dir / 'snapshot.json')


def steward_shadow_isolation(
    orch_config: OrchestratorConfig, worktree: Path, *, cell_id: str,
) -> dict[str, Any]:
    """The isolation-bearing kwargs of a shadow steward dispatch.

    The sandbox is forced on whenever the shadow config enables one, although
    production's steward is unsandboxed: the shadow arm must not reach the
    host. Its only MCP server is the cell's recorder, strictly scoped.
    """
    paths = steward_record_paths(worktree, cell_id)
    return {
        'sandbox_modules': [] if orch_config.sandbox.enabled else None,
        'mcp_config': {'mcpServers': {SERVER_NAME: recorder_server_entry(paths.calls, paths.snapshot)}},
        'strict_mcp_config': True,
    }


def steward_shadow_invocation(
    orch_config: OrchestratorConfig,
    *,
    prompt: str,
    model: str,
    effort: str,
    max_turns: int,
    max_budget_usd: float,
    worktree: Path,
    cell_id: str,
    resume_session_id: str | None,
    resume_prior_total_cost_usd: float | None,
) -> dict[str, Any]:
    """The shadow steward's agent kwargs: production's steward role under the shadow isolation.

    A confined dispatch is granted the eval write set ``architect_invocation``
    derives, and gets the sandbox tool env that redirects tool caches into it.
    The resume pair is passed only when there is a session to resume, as
    ``TaskSteward`` passes it.
    """
    isolation = steward_shadow_isolation(orch_config, worktree, cell_id=cell_id)
    invocation: dict[str, Any] = {
        'prompt': prompt,
        'system_prompt': STEWARD.system_prompt,
        'cwd': worktree,
        'model': model,
        'effort': effort,
        'max_turns': max_turns,
        'max_budget_usd': max_budget_usd,
        'allowed_tools': STEWARD.allowed_tools or None,
        'disallowed_tools': STEWARD.disallowed_tools or None,
        'claude_md_in_system_prompt': invocation_scope(
            orch_config, STEWARD,
        ).claude_md_in_system_prompt,
        **isolation,
    }
    if isolation['sandbox_modules'] is not None:
        write_set = eval_write_set(worktree, task_id=worktree.name)
        invocation['sandbox_extras'] = [str(path) for path in write_set.writable_paths()]
        invocation['env_overrides'] = sandbox_tool_env(write_set) or None
    if resume_session_id is not None:
        invocation['resume_session_id'] = resume_session_id
        if resume_prior_total_cost_usd is not None:
            invocation['resume_prior_total_cost_usd'] = resume_prior_total_cost_usd
    return invocation
