"""An active EdgeDetail with full-uuid defaults, for doubles of get_edge / get_edge_detail."""

from __future__ import annotations

from typing import Any

from fused_memory.backends.edge_detail import EdgeDetail, EdgeEndpoint

EDGE_UUID = '71416f6c-0908-45ef-9e93-56bc86fca820'
SOURCE_UUID = 'f46b670d-1d8e-4596-a77f-98b7acb9d9c9'
TARGET_UUID = 'c07518f2-d1a5-41aa-bcc0-e2fd51afa6b0'


def edge_detail(**overrides: Any) -> EdgeDetail:
    fields: dict[str, Any] = {
        'uuid': EDGE_UUID,
        'name': 'GATED_BY',
        'fact': 'Task 99 is gated by task 98.',
        'source': EdgeEndpoint(uuid=SOURCE_UUID, name='Task 98'),
        'target': EdgeEndpoint(uuid=TARGET_UUID, name='Task 99'),
        'valid_at': '2026-08-24T16:20:13+00:00',
        'invalid_at': None,
        'active': True,
    }
    return EdgeDetail(**{**fields, **overrides})
