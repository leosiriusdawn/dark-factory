"""The get_status blocks that report the embedder identity.

``embedder`` is the startup endpoint probe's cached result. With a width sweep, it also carries
``scope.registry`` (the project registry C0 classified against) and ``width_guard`` (the sweep's
verdicts). ``config_overlay`` is the live config's overlay provenance, present only while an
overlay is active.
"""

from typing import Any

from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.embedder.endpoint_probe import EmbedderEndpointProbe
from fused_memory.embedder.width_sweep import WidthSweep


def embedder_identity_status(
    config: FusedMemoryConfig, probe: EmbedderEndpointProbe, width_sweep: WidthSweep | None = None,
) -> dict[str, Any]:
    embedder = probe.status_block()
    if width_sweep is not None:
        embedder['scope'] = {'registry': width_sweep.registry.as_status()}
        embedder['width_guard'] = width_sweep.status_block()
    status: dict[str, Any] = {'embedder': embedder}
    if config.config_overlay is not None:
        status['config_overlay'] = config.config_overlay.model_dump(mode='json')
    return status
