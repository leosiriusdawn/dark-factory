"""Width guards for unit tests that are not about embedder width."""

from __future__ import annotations

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.scope import ProjectRegistry, ScopeRules
from fused_memory.embedder.width_guard import EmbedderWidthGuard


def empty_registry_guard(config: FusedMemoryConfig) -> EmbedderWidthGuard:
    """A complete-registry guard over no project, so a width-agnostic test's graph writes never probe through a mock driver."""
    return EmbedderWidthGuard(
        ScopeRules.from_config(config, ProjectRegistry(primary_root='')),
        configured_width=config.embedder.dimensions,
    )
