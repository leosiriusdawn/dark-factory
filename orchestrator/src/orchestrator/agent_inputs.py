"""The files an attempt starts from, read once, before anything is leased or sent.

What a worker gets and what the spec's ``input_digest`` pins are one reading,
so an edit to the plan afterwards reaches neither.
"""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from orchestrator.agent_protocol import InputEntry, InputKind, InputManifest, TransportPolicy
from orchestrator.artifacts import TaskArtifacts

__all__ = ['AttemptInputs', 'InputsUnusable', 'capture_inputs']


class InputsUnusable(Exception):
    """An input file cannot be sent; the message names it and says why."""


@dataclass(frozen=True)
class AttemptInputs:
    """The *manifest* an attempt is pinned to, and the bytes of every file it names, by sha256."""

    manifest: InputManifest
    objects: Mapping[str, bytes] = field(repr=False)

    def __post_init__(self) -> None:
        if any(hashlib.sha256(data).hexdigest() != sha256 for sha256, data in self.objects.items()):
            raise ValueError('an object is not kept under its own digest')
        named = {(entry.sha256, entry.size) for entry in self.manifest.entries}
        if named != {(sha256, len(data)) for sha256, data in self.objects.items()}:
            raise ValueError('the objects are not the ones the manifest names')


def capture_inputs(
    artifacts: TaskArtifacts, kinds: Collection[InputKind], policy: TransportPolicy,
) -> AttemptInputs:
    """Read every file of *kinds* that *artifacts* has; ``InputsUnusable`` for one that may not be sent.

    Synchronous and blocking: a coroutine calls it on a worker thread. The
    caller holds the task's workflow lease, so nobody else writes these files.
    """
    entries: list[InputEntry] = []
    objects: dict[str, bytes] = {}
    left = policy.max_artifact_bytes
    for kind in InputKind:
        if kind not in kinds:
            continue
        data = _read(artifacts.artifact_path(kind.value), limit=min(policy.max_file_bytes, left))
        if data is None:
            continue
        left -= len(data)
        sha256 = hashlib.sha256(data).hexdigest()
        entries.append(InputEntry(kind=kind, size=len(data), sha256=sha256))
        objects[sha256] = data
    return AttemptInputs(InputManifest(entries=tuple(entries)), objects)


def _read(path: Path, *, limit: int) -> bytes | None:
    """The bytes of the regular file *path*, or None if there is none; at most *limit* of them."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    except OSError as unreadable:
        raise InputsUnusable(f'{path}: {unreadable.strerror}') from unreadable
    try:
        facts = os.fstat(fd)
        if not stat.S_ISREG(facts.st_mode):
            raise InputsUnusable(f'{path}: not a regular file')
        if facts.st_size > limit:
            raise InputsUnusable(f'{path}: {facts.st_size} bytes, over the {limit} that may still be sent')
        with os.fdopen(fd, 'rb', closefd=False) as file:
            return file.read(facts.st_size)
    finally:
        os.close(fd)
