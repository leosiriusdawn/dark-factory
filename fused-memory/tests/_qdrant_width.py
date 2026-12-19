"""An async Qdrant client double that answers the embedder width probe (``embedder/width_probes.py``).

For a unit test whose store double never doubled the Qdrant client: since task 6800 a vector
write or search first asks the client whether the collection exists and how wide its vectors
are, and without this double that question would go to the real Qdrant.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from qdrant_client.models import Distance, VectorParams


def qdrant_reporting_width(width: int) -> MagicMock:
    """A client whose every collection exists with one cosine vector config *width* wide."""
    client = MagicMock()
    client.collection_exists = AsyncMock(return_value=True)
    client.get_collection = AsyncMock(return_value=SimpleNamespace(config=SimpleNamespace(params=SimpleNamespace(
        vectors=VectorParams(size=width, distance=Distance.COSINE),
    ))))
    client.close = AsyncMock()
    return client
