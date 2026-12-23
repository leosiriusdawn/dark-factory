"""Width refusals and the one vector-width chokepoint helper.

A dependency-free leaf: it imports nothing from backends, services or config, so the arm harness
and maintenance code can import it cheaply.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class Store(StrEnum):
    QDRANT = 'qdrant'
    FALKORDB = 'falkordb'


class ContainerFamily(StrEnum):
    """The three kinds of vector container fused-memory writes."""

    QDRANT_MEM0 = 'qdrant_mem0'
    QDRANT_CURATOR = 'qdrant_curator'
    GRAPH = 'graph'

    @property
    def store(self) -> Store:
        return Store.FALKORDB if self is ContainerFamily.GRAPH else Store.QDRANT


class EmbedderWidthRefusal(Exception):
    """A vector write or search refused because a container's width is not the configured one."""

    def __init__(self, message: str, *, family: ContainerFamily, container: str, configured: int) -> None:
        super().__init__(message)
        self.family = family
        self.container = container
        self.configured = configured

    def _base_error_dict(self) -> dict[str, Any]:
        return {
            'error': str(self),
            'error_type': type(self).__name__,
            'family': str(self.family),
            'container': self.container,
            'configured': self.configured,
        }

    def to_error_dict(self) -> dict[str, Any]:
        raise NotImplementedError


class EmbedderWidthMismatch(EmbedderWidthRefusal):
    """The container holds vectors of another width. ``live`` is None when the store exposes no width (FalkorDB)."""

    def __init__(self, *, family: ContainerFamily, container: str, configured: int, live: int | None) -> None:
        live_text = f'width {live}' if live is not None else f'a width other than {configured}'
        super().__init__(
            f'{family} container {container!r} holds vectors of {live_text}; the configured '
            f'embedder width is {configured}. The guard never repairs: re-embed the container.',
            family=family, container=container, configured=configured,
        )
        self.live = live

    def to_error_dict(self) -> dict[str, Any]:
        return self._base_error_dict() | {'live': self.live}


class EmbedderWidthUnverified(EmbedderWidthRefusal):
    """The container's width could not be verified, so a vector write is refused until a probe succeeds."""

    def __init__(self, *, family: ContainerFamily, container: str, configured: int, cause: str) -> None:
        super().__init__(
            f'{family} container {container!r}: its vector width could not be verified against '
            f'the configured {configured} ({cause}); vector writes are refused until a probe succeeds.',
            family=family, container=container, configured=configured,
        )
        self.cause = cause

    def to_error_dict(self) -> dict[str, Any]:
        return self._base_error_dict() | {'cause': self.cause}


def require_vector_width(width: int, *, expected: int, family: ContainerFamily, container: str) -> None:
    """Raise EmbedderWidthMismatch unless a vector about to be written is *expected* wide."""
    if width != expected:
        raise EmbedderWidthMismatch(family=family, container=container, configured=expected, live=width)
