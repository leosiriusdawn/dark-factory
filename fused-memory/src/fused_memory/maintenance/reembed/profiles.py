"""Re-embed run profiles: which stores and config a run targets, and whose project registry it uses.

A tracked profile lives in fused-memory/config/reembed-profiles/<name>.yaml. Every run's output
opens with the registry header, so a reader always sees which registry scoped it. A profile's
``artifacts_dir`` is where its run's backups and caches live.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from fused_memory.config.checkout_anchor import CHECKOUT_ROOT
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry

PROFILES_DIR = Path(__file__).resolve().parents[4] / 'config' / 'reembed-profiles'

DEFAULT_ARTIFACTS_DIR = CHECKOUT_ROOT / 'data' / 'embedding-cutover'
"""The one definition of where cutover artifacts live: the checkout's untracked ``data/`` dir."""

_REGISTRY_PATH = ('embedder', 'scope', 'registry')
_FILE_RELATIVE_FIELDS = ('config_path', 'artifacts_dir')

FetchStatus = Callable[[str], Awaitable[Mapping[str, Any]]]


class ProfileInvalid(ValueError):
    pass


class ProfileNotFound(LookupError):
    pass


class RegistryUnavailable(RuntimeError):
    pass


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')


class LiveStatusRegistry(_Frozen):
    source: Literal['live_status']


class InlineRegistry(_Frozen):
    source: Literal['inline']
    primary_root: str
    extra_roots: tuple[str, ...] = ()


class ReembedProfile(_Frozen):
    name: str = Field(min_length=1)
    config_path: Path
    falkordb_uri: str = Field(min_length=1)
    qdrant_url: str = Field(min_length=1)
    mcp_endpoint: str = Field(min_length=1)
    registry: Annotated[LiveStatusRegistry | InlineRegistry, Field(discriminator='source')]
    artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR


def load_profile(name_or_path: str) -> ReembedProfile:
    """A profile by tracked name, or by path when the value ends in .yaml/.yml or contains a slash.

    A relative ``config_path`` or ``artifacts_dir`` resolves against the profile file's own directory.
    """
    is_path = name_or_path.endswith(('.yaml', '.yml')) or '/' in name_or_path
    path = Path(name_or_path) if is_path else PROFILES_DIR / f'{name_or_path}.yaml'
    if not path.is_file():
        tracked = ', '.join(sorted(p.stem for p in PROFILES_DIR.glob('*.yaml')))
        raise ProfileNotFound(f'no re-embed profile {name_or_path!r} ({path}); tracked: {tracked}')
    data = yaml.safe_load(path.read_text())
    if not isinstance(data, dict):
        raise ProfileInvalid(f'profile {path} is not a mapping')
    for field in _FILE_RELATIVE_FIELDS:
        if isinstance(data.get(field), str):
            data[field] = (path.parent / data[field]).resolve()
    try:
        return ReembedProfile.model_validate(data)
    except ValidationError as exc:
        problems = '; '.join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors()
        )
        raise ProfileInvalid(f'profile {path} is invalid ({problems})') from exc


@dataclass(frozen=True)
class ResolvedRegistry:
    registry: ProjectRegistry
    source: str

    def header(self) -> str:
        return f'registry: {self.source}; {len(self.registry.projects())} project roots'

    def as_status(self) -> dict[str, Any]:
        return {
            'source': self.source,
            'root_count': len(self.registry.projects()),
            **self.registry.as_status(),
        }


async def fetch_live_status(mcp_endpoint: str) -> Mapping[str, Any]:
    """The live server's get_status structured result over its MCP endpoint."""
    async with streamablehttp_client(mcp_endpoint) as (read, write, _session_id), ClientSession(
        read, write,
    ) as session:
        await session.initialize()
        result = await session.call_tool('get_status', {})
    if result.isError or not result.structuredContent:
        raise RegistryUnavailable(
            f'get_status at {mcp_endpoint} returned no structured result: {result.content!r}'
        )
    return result.structuredContent


async def resolve_registry(
    profile: ReembedProfile | None,
    *,
    config: FusedMemoryConfig,
    fetch_status: FetchStatus = fetch_live_status,
) -> ResolvedRegistry:
    if profile is None:
        return ResolvedRegistry(
            ProjectRegistry.from_environment(config.taskmaster),
            "this process's environment, because no profile was given",
        )
    match profile.registry:
        case InlineRegistry(primary_root=primary_root, extra_roots=extra_roots):
            return ResolvedRegistry(
                ProjectRegistry(primary_root, extra_roots),
                f'profile {profile.name} inline registry',
            )
        case LiveStatusRegistry():
            status = _unwrapped(await fetch_status(profile.mcp_endpoint))
            return ResolvedRegistry(
                ProjectRegistry.from_status(_registry_status(status, profile.mcp_endpoint)),
                f'profile {profile.name} live get_status at {profile.mcp_endpoint}',
            )


def _unwrapped(status: Mapping[str, Any]) -> Mapping[str, Any]:
    inner = status.get('result')
    return inner if set(status) == {'result'} and isinstance(inner, Mapping) else status


def _registry_status(status: Mapping[str, Any], endpoint: str) -> Mapping[str, Any]:
    node = status
    for part in _REGISTRY_PATH:
        if not isinstance(node, Mapping) or part not in node:
            raise RegistryUnavailable(
                f'get_status at {endpoint} carries no {".".join(_REGISTRY_PATH)}'
            )
        node = node[part]
    if not isinstance(node, Mapping):
        raise RegistryUnavailable(f'get_status at {endpoint}: {".".join(_REGISTRY_PATH)} is not a mapping')
    return node
