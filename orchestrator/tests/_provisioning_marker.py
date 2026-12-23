"""A stand-in provisioning command that records the verify role a tree was provisioned under.

``PROVISION`` replaces the deployed ``uv sync --all-packages && npm ci`` as a
config's ``verify_cold_preprovision_command``; ``provisioned_role`` reads back
what it left in the tree, and ``provisioned_config`` builds the config and
GitOps that mint such trees from a seed repo.
"""

from __future__ import annotations

from pathlib import Path

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps

PROVISIONED = '.provisioned'
PROVISION = f'printf %s "$DF_VERIFY_ROLE" > {PROVISIONED}'


def provisioned_role(tree: Path) -> str | None:
    """The verify role *tree* was provisioned under, or None if it never was."""
    marker = tree / PROVISIONED
    return marker.read_text() if marker.exists() else None


def provisioned_config(repo: Path, provision: str) -> tuple[OrchestratorConfig, GitOps]:
    """A config over *repo* whose worktrees are provisioned by *provision*, and its GitOps."""
    config = OrchestratorConfig(
        project_root=repo,
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        ),
        verify_cold_preprovision_command=provision,
    )
    return config, GitOps(config.git, repo)
