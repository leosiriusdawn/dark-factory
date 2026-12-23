"""A graph write run end to end over a real backend, so its declared links reach a registry.

``graph_write_service`` builds a real ``MemoryService`` whose graph backend is
the conftest ``make_backend_over_fake_graphiti`` over a stateful
``FakeGraphitiClient``, with the declared link registry the caller passes, and
whose ``durable_queue.enqueue`` is captured instead of started.
``run_enqueued_write`` then runs the captured value through the service's
graph-write executor, as a queue worker would, and returns the episode uuid
graphiti_core minted: the provenance key a later search's registry read
resolves. Pass the conftest fixtures in.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

from _graphiti_fake import FakeGraphitiClient

from fused_memory.services.queued_writes import QueuedEpisodeWrite, QueuedGraphitiMemoryWrite

QueuedGraphWrite = QueuedEpisodeWrite | QueuedGraphitiMemoryWrite


def graph_write_service(
    build_memory_service, config, journal, registry: Any, make_backend_over_fake_graphiti,
) -> tuple[Any, FakeGraphitiClient]:
    fake = FakeGraphitiClient()
    svc = build_memory_service(
        config,
        graphiti=make_backend_over_fake_graphiti(config, fake),
        mem0=MagicMock(),
        write_journal=journal,
        declared_link_registry=registry,
    )
    svc.durable_queue = MagicMock()
    svc.durable_queue.enqueue = AsyncMock(return_value=1)
    return svc, fake


def enqueued_write(svc) -> QueuedGraphWrite:
    svc.durable_queue.enqueue.assert_called_once()
    value = svc.durable_queue.enqueue.call_args.args[0]
    assert isinstance(value, QueuedGraphWrite)
    return value


async def run_enqueued_write(svc, fake: FakeGraphitiClient) -> tuple[str, QueuedGraphWrite]:
    """Run the enqueued write; the uuid graphiti_core minted, and the value run."""
    value = enqueued_write(svc)
    await svc._execute_graphiti_write(value)
    [episode_uuid] = fake.episodes
    return episode_uuid, value
