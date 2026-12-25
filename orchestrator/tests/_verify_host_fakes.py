"""Test doubles shared by the verify-host bench and disk-floor tests (task 7038).

``HostBenchEvents`` is an ``EventStore`` that keeps each emit's event type and
data in memory and opens no sqlite file; ``of`` reads one type's data back.
``nearest_existing`` is the directory a disk reading of a not-yet-created path
measures: the path itself, or its nearest existing ancestor.

A test file never imports another test file, so these live here.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from orchestrator.event_store import EventStore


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
