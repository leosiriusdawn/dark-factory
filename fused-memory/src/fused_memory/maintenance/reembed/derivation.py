"""The one home of re-embed text derivation: each family's stored record to the text its writer embedded.

Mem0 stores ``payload['data']`` raw and embeds it with newlines replaced by spaces; Graphiti's
add_episode bulk path embeds a name or fact raw; the curator backfill embeds a task's composed
title, description and files. tests/test_reembed_derivation.py pins each derivation against the
writer's own request at the HTTP layer.
"""

from collections.abc import Mapping
from typing import Any

from fused_memory.middleware.curator_types import stored_task_embedding_text


def mem0_text(data: str) -> str:
    return data.replace('\n', ' ')


def graph_text(text: str) -> str:
    return text


def curator_text(task: Mapping[str, Any]) -> str | None:
    return stored_task_embedding_text(task)


def mem0_payload_text(payload: Mapping[str, Any] | None) -> str | None:
    """The text a Mem0 point was embedded from, or None when its payload has no non-empty string ``data``."""
    data = (payload or {}).get('data')
    return mem0_text(data) if isinstance(data, str) and data else None


def graph_record_text(value: Any) -> str | None:
    """The text a graph vector was embedded from, or None when the stored name or fact is not a non-empty string."""
    return graph_text(value) if isinstance(value, str) and value else None
