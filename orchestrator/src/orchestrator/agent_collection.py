"""The results of remote attempts on the workstation, whole and verified or not there at all.

A result is what the worker's manifest names, and the journal holds that
manifest's digest, so nothing here trusts a worker, a transfer or a disk: each
byte is matched against that one digest before a ``CollectedAttempt`` exists.

Files are kept under their digests. The path a worker gave one is a label in
the manifest and never a name on this machine.

Synchronous and blocking; a coroutine calls it on a worker thread.

Layout, private to this module, under ``<root>/<request>-g<generation>/``:
``manifest.json`` and ``objects/<sha256>``.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from shared.durability import durable_fsync
from shared.safe_io import atomic_write_text

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_execution import AttemptIdentity
from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import Omission, OutputEntry, OutputKind, SealedManifest
from orchestrator.agent_worker_profiles import ProfileRefused, WorkerProfile, profile_named

__all__ = ['CollectedAttempt', 'CollectedFile', 'ResultRefused', 'ResultStore', 'ResultUnreadable']

_MANIFEST: Final = 'manifest.json'
_OBJECTS: Final = 'objects'
_PRIVATE_DIR: Final = 0o700
_PRIVATE_FILE: Final = 0o600


class ResultRefused(Exception):
    """What the worker sealed is not a result this attempt may have, however often it is sent."""


class ResultUnreadable(Exception):
    """A file of a result is not there, or is not what the worker sealed."""

    def __init__(self, path: Path, why: str) -> None:
        super().__init__(f'{path}: {why}')
        self.path = path


@dataclass(frozen=True)
class CollectedFile:
    """One output of the attempt, and where its verified bytes are."""

    entry: OutputEntry
    path: Path


@dataclass(frozen=True)
class CollectedAttempt:
    """A remote attempt's result: every file of *manifest* is durable under *directory* and matches it."""

    identity: AttemptIdentity
    session_id: str | None
    manifest: SealedManifest
    directory: Path

    def files(self, kind: OutputKind) -> tuple[CollectedFile, ...]:
        return tuple(
            CollectedFile(entry, _object_path(self.directory, entry))
            for entry in self.manifest.outputs if entry.kind is kind)

    def omission(self, kind: OutputKind) -> Omission | None:
        """Why the worker could not capture *kind* completely, or None if it did."""
        return next((omission for omission in self.manifest.omissions if omission.kind is kind), None)


class ResultStore:
    """Every result under *root*, one directory for each attempt.

    ``accept`` and ``finish`` can both be repeated, in this process or after a
    restart, and what has arrived is kept in between.
    """

    def __init__(self, root: Path, *, find_profile: Callable[[str], WorkerProfile] = profile_named) -> None:
        """*find_profile* returns the profile with a name, or raises ``ProfileRefused``."""
        self._root = root
        self._find_profile = find_profile

    def accept(self, record: AttemptRecord, manifest: SealedManifest) -> ObjectStaging:
        """Keep *manifest* as the sealed attempt's, and return where its files go; see ``ResultRefused``."""
        self._require_acceptable(record, manifest)
        directory = self._directory_of(record)
        self._root.parent.mkdir(parents=True, exist_ok=True)
        for private in (self._root, directory, directory / _OBJECTS):
            private.mkdir(mode=_PRIVATE_DIR, exist_ok=True)
        atomic_write_text(
            directory / _MANIFEST, manifest.canonical_json().decode(), mode=_PRIVATE_FILE, fsync=True)
        staging = ObjectStaging(directory / _OBJECTS)
        staging.expect({entry.sha256: entry.size for entry in manifest.outputs})
        return staging

    def finish(self, record: AttemptRecord) -> CollectedAttempt:
        """The result of *record*'s attempt once everything has arrived, durable from here on.

        ``ResultUnreadable`` while something is missing. What went bad here is
        deleted then, so the next ``accept`` expects it from the worker again.
        """
        directory = self._directory_of(record)
        manifest = _sealed_manifest(record, directory)
        unreadable: list[ResultUnreadable] = []
        for bad in _unreadable_objects(manifest, directory):
            bad.path.unlink(missing_ok=True)
            unreadable.append(bad)
        if unreadable:
            raise unreadable[0]
        for changed in (directory / _OBJECTS, directory, self._root, self._root.parent):
            _sync_directory(changed)
        return _collected(record, manifest, directory)

    def load(self, record: AttemptRecord) -> CollectedAttempt:
        """The result the journal says is stored, checked again from the disk, where it changes nothing."""
        if record.stored is None:
            raise ValueError(f'no result of attempt {record.identity.request_id} is stored')
        directory = Path(record.stored.event.location)
        manifest = _sealed_manifest(record, directory)
        for bad in _unreadable_objects(manifest, directory):
            raise bad
        return _collected(record, manifest, directory)

    def _directory_of(self, record: AttemptRecord) -> Path:
        return self._root / f'{record.ref.request_id}-g{record.ref.generation}'

    def _require_acceptable(self, record: AttemptRecord, manifest: SealedManifest) -> None:
        """Refuse *manifest* unless it is the journaled one and accounts for exactly what the profile returns."""
        if (digest := manifest.content_digest()) != _sealed_digest(record):
            raise ResultRefused(f'the manifest is {digest}, but the journal has {_sealed_digest(record)}')
        try:
            returned = self._find_profile(record.pins.profile).outputs
        except ProfileRefused as unknown:
            raise ResultRefused(str(unknown)) from unknown
        accounted = {*manifest.covered, *(omission.kind for omission in manifest.omissions)}
        if accounted != returned:
            raise ResultRefused(
                f'profile {record.pins.profile} returns {sorted(returned)}, '
                f'but the manifest accounts for {sorted(accounted)}')
        if OutputKind.VERDICT in manifest.covered and manifest.head_sha != record.pins.tip_sha:
            raise ResultRefused(
                f'the verdict is about {manifest.head_sha}, not about the dispatched {record.pins.tip_sha}')


def _sealed_manifest(record: AttemptRecord, directory: Path) -> SealedManifest:
    """The manifest in *directory*, if it is the one the journal says the worker sealed."""
    path = directory / _MANIFEST
    if _digest_of(path) != _sealed_digest(record):
        raise ResultUnreadable(path, f'its digest is not the journaled {_sealed_digest(record)}')
    return SealedManifest.model_validate_json(path.read_bytes())


def _unreadable_objects(manifest: SealedManifest, directory: Path) -> Iterator[ResultUnreadable]:
    """What is wrong with each object of *manifest* that is not in *directory* as it was sealed."""
    for entry in {entry.sha256: entry for entry in manifest.outputs}.values():
        path = _object_path(directory, entry)
        try:
            if _digest_of(path) != entry.sha256:
                yield ResultUnreadable(path, f'its content is not that of output {entry.path}')
        except ResultUnreadable as unreadable:
            yield unreadable


def _collected(record: AttemptRecord, manifest: SealedManifest, directory: Path) -> CollectedAttempt:
    return CollectedAttempt(
        identity=record.identity, session_id=record.session_id, manifest=manifest, directory=directory)


def _sealed_digest(record: AttemptRecord) -> str:
    if record.sealed is None:
        raise ValueError(f'attempt {record.identity.request_id} is not sealed')
    return record.sealed.event.manifest_digest


def _object_path(directory: Path, entry: OutputEntry) -> Path:
    return directory / _OBJECTS / entry.sha256


def _digest_of(path: Path) -> str:
    try:
        with path.open('rb') as file:
            return hashlib.file_digest(file, 'sha256').hexdigest()
    except OSError as unreadable:
        raise ResultUnreadable(path, repr(unreadable)) from unreadable


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        durable_fsync(fd)
    finally:
        os.close(fd)
