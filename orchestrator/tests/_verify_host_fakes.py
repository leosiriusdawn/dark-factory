"""Test doubles shared by the verify-host bench, disk-floor and merge-lane dispatch tests.

``HostBenchEvents`` is an ``EventStore`` that keeps each emit's event type and
data in memory and opens no sqlite file; ``of`` reads one type's data back.
``nearest_existing`` is the directory a disk reading of a not-yet-created path
measures: the path itself, or its nearest existing ancestor.
``fake_local_allocator`` is a ``HostAllocator`` double with one free local slot.

A test file never imports another test file, so these live here.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from orchestrator.event_store import EventStore
from orchestrator.verify_runner import HostLease


class HostBenchEvents(EventStore):
    """An EventStore that keeps what is emitted instead of writing it."""

    def __init__(self) -> None:
        object.__init__(self)
        self.events: list[tuple[Any, dict[str, Any]]] = []

    def emit(self, event_type: Any, *, data: dict[str, Any] | None = None, **_: Any) -> None:
        self.events.append((event_type, dict(data or {})))

    def of(self, event_type: Any) -> list[dict[str, Any]]:
        return [data for kind, data in self.events if kind == event_type]


def nearest_existing(path: Path) -> Path:
    """*path*, or its nearest ancestor that exists."""
    while not path.exists():
        path = path.parent
    return path


def fake_local_allocator() -> MagicMock:
    """A HostAllocator double with one free local slot, whose every lease call can be awaited."""
    allocator = MagicMock()
    allocator.free_host_count.return_value = 1
    allocator.acquire = AsyncMock(
        return_value=HostLease(name='local', runner=MagicMock(), is_local=True),
    )
    allocator.release = AsyncMock()
    allocator.cancel_and_release = AsyncMock(return_value=True)
    allocator.quarantine_and_release = AsyncMock()
    return allocator
