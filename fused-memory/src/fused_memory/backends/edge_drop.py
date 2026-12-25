"""The input to ``TaskBackendProtocol.drop_edges_with_metadata``."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EdgeDrop:
    """Drop *task_id*'s local edge to *depends_on* and merge *metadata* into its blob (merge mode)."""

    task_id: int
    depends_on: int
    metadata: Mapping[str, Any]
