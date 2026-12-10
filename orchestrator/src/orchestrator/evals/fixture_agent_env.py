"""The agent env an eval cell's agents run with: their fixture project's own, with a live architect candidate's endpoint env layered in.

A corpus cell runs under the campaign's base config, but its worktree is cut
from the fixture's project, whose production agents run with that project's
``role_env_overrides`` (reify's cache redirects keep cargo, npm and XDG writes
inside the shared sandbox write set). So a cell takes the fixture project's
``role_env_overrides`` in place of the base's, whole: the two are not merged,
and every role the project names takes its entry, unsandboxed roles included.

``workflow.py::TaskWorkflow._build_agent_env`` merges ``role_env_overrides``
after ``env_overrides``, so a key both set would let the project's value
outrank the candidate's endpoint env with only a warning. That is refused here.

A live architect candidate's endpoint env is layered into the ``architect``
entry here too. The workflow forwards ``env_overrides`` only to
``config.py::ENV_OVERRIDE_ROLES`` (implementer, debugger), so
``role_env_overrides`` is the architect's one channel.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

from orchestrator.config import OrchestratorConfig, project_role_env_overrides

_NO_ENV: Mapping[str, str] = MappingProxyType({})


def cell_role_env_overrides(
    base_config: OrchestratorConfig,
    project_root: Path,
    candidate_env: Mapping[str, str],
    *,
    architect_env: Mapping[str, str] = _NO_ENV,
) -> dict[str, dict[str, str]]:
    """The cell's role_env_overrides: the fixture project's at *project_root*, with *architect_env* layered in.

    The project's are the base's own when it is that project. *architect_env*
    is merged over the project's ``architect`` entry. Raises
    ValueError when any role's entry sets a key *candidate_env* or
    *architect_env* also sets.
    """
    overrides = (
        base_config.role_env_overrides
        if project_root.resolve() == Path(base_config.project_root).resolve()
        else project_role_env_overrides(project_root)
    )
    candidate_keys = candidate_env.keys() | architect_env.keys()
    outranking = {
        role: sorted(env.keys() & candidate_keys)
        for role, env in overrides.items()
        if env.keys() & candidate_keys
    }
    if outranking:
        raise ValueError(
            f'the role_env_overrides of the fixture project at {project_root} set '
            f'keys the candidate env_overrides also sets ({outranking}, role: keys); '
            f'role_env_overrides is merged last, so they would outrank the candidate '
            f'under test',
        )
    if not architect_env:
        return overrides
    return {**overrides, 'architect': {**overrides.get('architect', {}), **architect_env}}
