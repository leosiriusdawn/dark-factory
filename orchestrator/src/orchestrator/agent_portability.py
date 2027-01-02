"""Whether one prepared attempt may leave this machine, and what it takes along if it does.

A worker starts from two commits and the task's files. So whatever else the
attempt would find here keeps it here: uncommitted work, an initialised
submodule, a lane with its own build state, or an environment variable that
means something on this machine only. What a role may be sent is its worker
profile's rule (``agent_worker_profiles.py::WorkerProfile.check``) and is not
repeated here.

Contract: ``plans/remote-agent-workers-prd.md`` §2 and §3.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from orchestrator.agent_execution import (
    PORTABLE_ENV,
    AgentAttemptSpec,
    AttemptContext,
    LaunchInputs,
)
from orchestrator.agent_inputs import AttemptInputs, InputsUnusable, capture_inputs
from orchestrator.agent_pool import NotPlaced, NotPlacedReason
from orchestrator.agent_protocol import TransportPolicy
from orchestrator.agent_worker_profiles import ProfileRefused, WorkerProfile
from orchestrator.agents.write_set import SANDBOX_TOOL_VARS
from orchestrator.artifacts import TaskArtifacts
from orchestrator.git_run import run_git
from orchestrator.mcp_lifecycle import ESCALATION_IDENTITY_ENV

__all__ = ['AttemptSite', 'Departure', 'prepare_departure']

_GIT_TIMEOUT_SECS: Final = 60.0
_MOST_PATHS_TOLD: Final = 5
_LANE_DIR: Final = '.task/'
_GITLINK_MODE: Final = '160000'

_LEFT_BEHIND: Final = frozenset({ESCALATION_IDENTITY_ENV, *SANDBOX_TOOL_VARS})
"""The variables a worker makes for itself, or whose service it does not reach."""


@dataclass(frozen=True, kw_only=True)
class AttemptSite:
    """What a workflow knows of the place its session runs in, beyond the launch itself."""

    artifacts: TaskArtifacts
    base: Callable[[], Awaitable[str]]
    """The commit the task's own work starts from, by any name git knows it by."""
    pooled: bool
    """Whether this host keeps a pool of warm or spec lanes."""
    archive_root: Callable[[], Path | None]
    """Where transcripts are archived now, or None while archival is off."""
    run_id: str
    charge_role: str | None
    """The role its cost is booked under; None for the session's own."""
    account_name_of: Callable[[str | None], str]
    """The name of the account a credential belongs to."""


@dataclass(frozen=True)
class Departure:
    """What another machine is given of an attempt that may leave this one."""

    launch: LaunchInputs
    inputs: AttemptInputs
    base_sha: str
    tip_sha: str


class _Stays(Exception):
    """The attempt has to run here."""

    def __init__(self, reason: NotPlacedReason, detail: str) -> None:
        super().__init__(detail)
        self.placement = NotPlaced(reason, detail)


async def prepare_departure(
    spec: AgentAttemptSpec, context: AttemptContext, site: AttemptSite, *, profile: WorkerProfile,
    policy: TransportPolicy,
) -> Departure | NotPlaced:
    """What *spec*'s attempt takes to a worker of *profile*, or why it has to run here."""
    try:
        launch = _portable_launch(spec, context, site, profile)
        checkout = _Checkout(context.cwd)
        tip_sha = await checkout.commit('HEAD')
        base_sha = await checkout.commit(await _base_of(site))
        await checkout.require_committed()
        await checkout.require_no_submodule()
        inputs = await asyncio.to_thread(capture_inputs, site.artifacts, profile.inputs, policy)
    except _Stays as stays:
        return stays.placement
    except (ProfileRefused, InputsUnusable, OSError) as unsupported:
        return NotPlaced(NotPlacedReason.UNSUPPORTED, str(unsupported))
    return Departure(launch=launch, inputs=inputs, base_sha=base_sha, tip_sha=tip_sha)


def _portable_launch(
    spec: AgentAttemptSpec, context: AttemptContext, site: AttemptSite, profile: WorkerProfile,
) -> LaunchInputs:
    """The launch as a worker gets it, with the settings that travel; decided without reading the checkout."""
    profile.check(spec)
    _require_reachable(profile.relayed, context.mcp_config)
    if context.oauth_token is None:
        raise _unsupported('no credential was selected for it, and a worker has none of its own')
    if context.canon_root:
        raise _unsupported(f'it builds under the canonical root {context.canon_root}, which only this machine has')
    if site.pooled:
        raise _unsupported('this host keeps a warm lane pool, whose build state no commit carries')
    settings = _travelling(context.env_overrides or {})
    if not settings:
        return spec.launch
    return spec.launch.model_copy(update={'spawn_env': {**settings, **spec.launch.spawn_env}})


def _require_reachable(relayed: Collection[str], mcp_config: Mapping[str, Any] | None) -> None:
    """Refuse a session whose own configuration does not say where each central server is that its tools are on."""
    servers = (mcp_config or {}).get('mcpServers', {})
    for server in relayed:
        if servers.get(server, {}).get('type') != 'http':
            raise _unsupported(f'its role uses tools of {server}, and its configuration names no HTTP server for them')


def _travelling(overrides: Mapping[str, str]) -> dict[str, str]:
    """The *overrides* that mean the same on a worker; refuses, by name, one that nobody vouches for."""
    if bound := sorted(overrides.keys() - PORTABLE_ENV - _LEFT_BEHIND):
        raise _unsupported(f'its environment sets {", ".join(bound)}, which may mean something on this machine only')
    return {name: value for name, value in overrides.items() if name in PORTABLE_ENV}


async def _base_of(site: AttemptSite) -> str:
    try:
        return await site.base()
    except Exception as unknown:
        raise _unsupported(f'its base is unknown: {type(unknown).__name__}: {unknown}') from unknown


@dataclass(frozen=True)
class _Checkout:
    """The git questions about the checkout at *path*; each raises ``_Stays``."""

    path: Path

    async def commit(self, name: str) -> str:
        return (await self._ask('rev-parse', '--verify', '--end-of-options', f'{name}^{{commit}}')).strip()

    async def require_committed(self) -> None:
        """Refuse a checkout with work that no commit holds. The lane's own directory is no work."""
        # Not v1: its entries can start with a blank, which the runner strips off the whole output.
        listed = await self._ask(
            'status', '--porcelain=v2', '-z', '--no-renames', '--untracked-files=normal', '--ignore-submodules=none')
        paths = [_path_of(entry) for entry in listed.split('\0') if entry]
        if changed := [path for path in paths if not path.startswith(_LANE_DIR)]:
            raise _Stays(NotPlacedReason.DIRTY, f'{self.path} has uncommitted changes: {_some_of(changed)}')

    async def require_no_submodule(self) -> None:
        """Refuse a checkout that filled a submodule in: the worker's checkout would have it empty."""
        listed = await self._ask('ls-tree', '-r', '-z', 'HEAD')
        entries = (entry.partition('\t') for entry in listed.split('\0') if entry.startswith(_GITLINK_MODE))
        if filled := [path for _, _, path in entries if (self.path / path / '.git').exists()]:
            raise _unsupported(f'{self.path} has initialised submodules: {_some_of(filled)}')

    async def _ask(self, *args: str) -> str:
        answer = await run_git(['git', *args], self.path, timeout=_GIT_TIMEOUT_SECS)
        if answer.returncode != 0:
            raise _unsupported(f'git {args[0]} in {self.path} exited {answer.returncode}: {answer.stderr.strip()}')
        return answer.stdout


def _path_of(entry: str) -> str:
    """The path in one entry of ``git status --porcelain=v2 -z --no-renames``, which comes after the kind's own fields."""
    return entry.split(' ', {'1': 8, 'u': 10}.get(entry[0], 1))[-1]


def _some_of(paths: list[str]) -> str:
    more = len(paths) - _MOST_PATHS_TOLD
    return ', '.join(paths[:_MOST_PATHS_TOLD]) + (f' and {more} more' if more > 0 else '')


def _unsupported(detail: str) -> _Stays:
    return _Stays(NotPlacedReason.UNSUPPORTED, detail)
