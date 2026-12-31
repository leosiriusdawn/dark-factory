"""Files received in chunks, readable only once every byte is there and matches the digest that names them.

Synchronous and blocking; a coroutine calls it on a worker thread.
"""

from __future__ import annotations

import hashlib
import os
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from shared.durability import durable_fsync

from orchestrator.agent_protocol import FaultCode, ProtocolViolation

__all__ = ['ObjectStaging']


@dataclass
class _Unfinished:
    """An object that is still arriving: how much of it is written, and the digest of that much."""

    size: int = 0
    digest: hashlib._Hash = field(default_factory=hashlib.sha256)


class ObjectStaging:
    """The objects of one *directory*, each under its sha256 once it is complete.

    A later instance over the same directory finds the finished ones. An
    unfinished object belongs to the instance that is receiving it, so it is
    sent again from its start on another connection.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._part_suffix = f'.{uuid.uuid4().hex}.part'
        self._sizes: dict[str, int] = {}
        self._unfinished: dict[str, _Unfinished] = {}

    def expect(self, sizes: Mapping[str, int]) -> None:
        """Accept exactly the objects *sizes* names, by sha256, with their sizes in bytes."""
        self._sizes = dict(sizes)
        for sha256, size in sizes.items():
            if size == 0 and not self._finished(sha256):
                self._receive(sha256, 0, b'')

    def missing(self) -> frozenset[str]:
        """The expected objects that are not readable yet."""
        return frozenset(sha256 for sha256 in self._sizes if not self._finished(sha256))

    def path_of(self, sha256: str) -> Path:
        """The verified object *sha256*; a ``LookupError`` while it is not complete."""
        if not self._finished(sha256):
            raise LookupError(f'object {sha256} is not complete')
        return self._directory / sha256

    def add(self, sha256: str, offset: int, data: bytes) -> None:
        """Take the bytes of *sha256* that start at *offset*: its next ones, or its first ones again.

        A finished object is left alone. Anything else this side did not ask
        for is a ``ProtocolViolation``, and what it is about stays unreadable.
        """
        if self._finished(sha256):
            return
        if sha256 not in self._sizes:
            raise ProtocolViolation(FaultCode.MISMATCHED_IDENTITY, f'object {sha256} is not one that is expected')
        self._receive(sha256, offset, data)

    def discard_unfinished(self) -> None:
        """Delete what this instance has received of objects it did not finish."""
        self._unfinished.clear()
        for part in self._directory.glob(f'*{self._part_suffix}'):
            part.unlink(missing_ok=True)

    def _receive(self, sha256: str, offset: int, data: bytes) -> None:
        arriving = self._unfinished.get(sha256) or _Unfinished()
        if offset == 0:
            arriving = _Unfinished()
        elif offset != arriving.size:
            raise ProtocolViolation(
                FaultCode.BAD_ORDER, f'object {sha256} continues at byte {offset}, expected byte {arriving.size}')
        expected = self._sizes[sha256]
        if offset + len(data) > expected:
            raise ProtocolViolation(
                FaultCode.OVERSIZE, f'object {sha256} reaches {offset + len(data)} bytes, but was declared as {expected}')
        part = self._directory / (sha256 + self._part_suffix)
        # Later bytes never create the file: without the first ones they are not the object.
        fd = os.open(part, os.O_WRONLY | (os.O_APPEND if offset else os.O_CREAT | os.O_TRUNC), 0o600)
        with os.fdopen(fd, 'wb') as file:
            file.write(data)
        arriving.size += len(data)
        arriving.digest.update(data)
        self._unfinished[sha256] = arriving
        if arriving.size == expected:
            del self._unfinished[sha256]
            self._publish(part, sha256, arrived=arriving.digest.hexdigest())

    def _publish(self, part: Path, sha256: str, *, arrived: str) -> None:
        """Make the whole file *part* readable as *sha256*, if that is what it *arrived* as."""
        if arrived != sha256:
            part.unlink()
            raise ProtocolViolation(FaultCode.MISMATCHED_IDENTITY, f'object {sha256} arrived as {arrived}')
        with part.open('rb') as file:
            durable_fsync(file.fileno())
        part.replace(self._directory / sha256)

    def _finished(self, sha256: str) -> bool:
        return (self._directory / sha256).is_file()
