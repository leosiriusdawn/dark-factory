"""The worker's private spool: the one durable copy of each attempt until the controller holds it.

Worker processes never talk to each other. They meet here: an attempt's record
says how far it got and whether it was cancelled, and a kernel lock says
whether a live process supervises it. The kernel drops that lock when its
holder dies, however it dies, so no process ever judges another by its pid.

A credential is never an argument here, so none can be stored. Everything but
``StoredAttempt.reap`` is synchronous and blocks; a coroutine calls it on a
worker thread.

Layout, private to this module, under ``<root>/attempts/<request>-g<generation>/``:
``attempt.json`` (the record, the only file a reap keeps), ``spec.json``,
``inputs.json``, ``inputs/``, ``workspace/``, ``outputs/``, ``manifest.json``
and ``supervisor.lock``.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import functools
import hashlib
import os
import stat
from collections.abc import Awaitable, Callable, Iterator, Mapping
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final, Self, TypeVar

from pydantic import AwareDatetime, ValidationError, model_validator
from shared.safe_io import atomic_write_text

from orchestrator import file_mutex
from orchestrator.agent_execution import AgentAttemptSpec, ContractRecord, NonBlank, Sha256Hex
from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    FaultCode,
    InputManifest,
    Phase,
    ProtocolViolation,
    RequestRef,
    SealedManifest,
    pins_of,
)
from orchestrator.tree_removal import remove_tree

__all__ = [
    'AttemptAlreadyHeld',
    'AttemptRecord',
    'SpoolUnreadable',
    'StoredAttempt',
    'SupervisedElsewhere',
    'WorkerStore',
    'WrongPhase',
]

_RECORD: Final = 'attempt.json'
_SPEC: Final = 'spec.json'
_INPUT_MANIFEST: Final = 'inputs.json'
_SEALED_MANIFEST: Final = 'manifest.json'
_SUPERVISOR_LOCK: Final = 'supervisor.lock'
_DIRECTORIES: Final = ('inputs', 'workspace', 'outputs')

_PRIVATE_DIR: Final = 0o700
_PRIVATE_FILE: Final = 0o600
_RECORD_LOCK_TIMEOUT_SECS: Final = 60.0

#: The phases each phase may follow.
_PRECEDING: Final[Mapping[Phase, tuple[Phase, ...]]] = MappingProxyType({
    Phase.READY: (Phase.PREPARING,),
    Phase.STARTING: (Phase.READY,),
    Phase.RUNNING: (Phase.STARTING,),
    Phase.SEALED: (Phase.PREPARING, Phase.READY, Phase.STARTING, Phase.RUNNING),
    Phase.ACKNOWLEDGED: (Phase.SEALED,),
    Phase.REAPED: (Phase.ACKNOWLEDGED,),
})


class SpoolUnreadable(Exception):
    """The spool holds this attempt, but not in a form this code can read. It is not an unknown attempt."""

    def __init__(self, path: Path, why: str) -> None:
        super().__init__(f'{path}: {why}')
        self.path = path


class AttemptAlreadyHeld(ProtocolViolation):
    def __init__(self, request: RequestRef) -> None:
        super().__init__(
            FaultCode.BAD_ORDER, f'attempt {request.request_id} generation {request.generation} is already held')


class WrongPhase(ProtocolViolation):
    def __init__(self, held: Phase, to: Phase) -> None:
        super().__init__(FaultCode.BAD_ORDER, f'the attempt is {held}, so it cannot become {to}')


class SupervisedElsewhere(ProtocolViolation):
    def __init__(self) -> None:
        super().__init__(FaultCode.BAD_ORDER, 'another process supervises the attempt')


class AttemptRecord(ContractRecord):
    """How far one attempt has got. It is replaced whole, and it outlives everything else about the attempt."""

    phase: Phase
    spec_digest: Sha256Hex
    manifest_digest: Sha256Hex | None = None
    cancel_reason: NonBlank | None = None
    acknowledged_at: AwareDatetime | None = None

    @model_validator(mode='after')
    def _holds_what_its_phase_needs(self) -> Self:
        if (self.manifest_digest is not None) != (self.phase in ONCE_SEALED):
            raise ValueError(f'phase {self.phase} with manifest_digest={self.manifest_digest}')
        if (self.acknowledged_at is not None) != (self.phase in (Phase.ACKNOWLEDGED, Phase.REAPED)):
            raise ValueError(f'phase {self.phase} with acknowledged_at={self.acknowledged_at}')
        return self


class WorkerStore:
    """Every attempt this worker was given, under one private *root*."""

    def __init__(self, root: Path) -> None:
        self._attempts = root / 'attempts'
        self._record_lock = root / 'records.lock'

    def find(self, request: RequestRef) -> StoredAttempt | None:
        """The attempt *request* names, or None if this worker never took it."""
        attempt = self._attempt(request)
        return attempt if attempt.exists() else None

    def admit(self, spec: AgentAttemptSpec) -> StoredAttempt:
        """Take on *spec* as a new attempt; ``AttemptAlreadyHeld`` if this generation of it was taken before."""
        attempt = self._attempt(RequestRef.of(spec))
        self._attempts.mkdir(mode=_PRIVATE_DIR, parents=True, exist_ok=True)
        self._attempts.parent.chmod(_PRIVATE_DIR)
        os.close(os.open(self._record_lock, os.O_WRONLY | os.O_CREAT, _PRIVATE_FILE))
        attempt.create(spec)
        return attempt

    def _attempt(self, request: RequestRef) -> StoredAttempt:
        directory = self._attempts / f'{request.request_id}-g{request.generation}'
        return StoredAttempt(directory, request, record_lock=self._record_lock)


_R = TypeVar('_R', bound=ContractRecord)


class StoredAttempt:
    """One attempt in the spool. It keeps no copy of what it reads, so two of the same attempt never disagree."""

    def __init__(self, directory: Path, request: RequestRef, *, record_lock: Path) -> None:
        self._directory = directory
        self._record_lock = record_lock
        self.request = request

    @property
    def workspace_dir(self) -> Path:
        return self._directory / 'workspace'

    @property
    def outputs_dir(self) -> Path:
        return self._directory / 'outputs'

    # --- What it is ---

    def exists(self) -> bool:
        record = self._directory / _RECORD
        try:
            record.lstat()
        except FileNotFoundError:
            return False
        except OSError as unreadable:
            raise SpoolUnreadable(record, repr(unreadable)) from unreadable
        self.record()
        return True

    def create(self, spec: AgentAttemptSpec) -> None:
        """Store *spec* as this attempt. One that died before its record was written is created again."""
        with self._exclusive():
            if self.exists():
                raise AttemptAlreadyHeld(self.request)
            for directory in (self._directory, *(self._directory / name for name in _DIRECTORIES)):
                directory.mkdir(mode=_PRIVATE_DIR, exist_ok=True)
            self._write(_SPEC, spec)
            self._write(_RECORD, AttemptRecord(phase=Phase.PREPARING, spec_digest=spec.content_digest()))

    def record(self) -> AttemptRecord:
        path = self._directory / _RECORD
        return _parsed(path, _read(path), AttemptRecord)

    def spec(self) -> AgentAttemptSpec:
        return self._document(_SPEC, AgentAttemptSpec, self.record().spec_digest)

    def manifest(self) -> SealedManifest:
        """What it was sealed as; only while it is sealed or acknowledged."""
        return self._document(_SEALED_MANIFEST, SealedManifest, self.record().manifest_digest)

    # --- What it starts from ---

    def expect_inputs(self, manifest: InputManifest) -> None:
        """Take the objects *manifest* names from now on, through ``inputs``."""
        self._write(_INPUT_MANIFEST, manifest)
        self.inputs.expect(_sizes_in(manifest))

    def input_manifest(self) -> InputManifest | None:
        """The files it starts from, or None while nobody has said."""
        if not (self._directory / _INPUT_MANIFEST).exists():
            return None
        return self._document(_INPUT_MANIFEST, InputManifest, pins_of(self.spec()).input_digest)

    @functools.cached_property
    def inputs(self) -> ObjectStaging:
        staging = ObjectStaging(self._directory / 'inputs')
        if (manifest := self.input_manifest()) is not None:
            staging.expect(_sizes_in(manifest))
        return staging

    # --- How far it gets ---

    def advance(self, to: Phase) -> None:
        """Record that the launch reached *to*: ``READY``, then ``STARTING``, then ``RUNNING``."""
        self._advance(to)

    def request_cancel(self, reason: str) -> None:
        """Ask whoever supervises it to stop. The first reason stands, and a sealed attempt is past stopping."""
        with self._exclusive():
            held = self.record()
            if held.cancel_reason is None and held.phase not in ONCE_SEALED:
                self._write(_RECORD, _changed(held, cancel_reason=reason))

    @contextlib.contextmanager
    def supervision(self) -> Iterator[None]:
        """Be the one process that acts on it; ``SupervisedElsewhere`` while another is. May be held across awaits."""
        fd = os.open(self._directory / _SUPERVISOR_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, _PRIVATE_FILE)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SupervisedElsewhere from None
            yield
        finally:
            os.close(fd)

    def is_supervised(self) -> bool:
        """Whether a live process supervises it. While this looks, another's ``supervision`` can be refused."""
        try:
            with self.supervision():
                return False
        except SupervisedElsewhere:
            return True

    # --- What it leaves ---

    def seal(self, manifest: SealedManifest) -> str:
        """Keep *manifest* as its result for good, and return its digest.

        A ``ValueError`` for one that is about another attempt, or that
        promises an output file ``outputs_dir`` does not hold.
        """
        self._require_own(manifest)
        digest = manifest.content_digest()
        with self._exclusive():
            self._require_may_become(Phase.SEALED)
            self._write(_SEALED_MANIFEST, manifest)
            self._advance(Phase.SEALED, manifest_digest=digest)
        return digest

    def _require_own(self, manifest: SealedManifest) -> None:
        pins = pins_of(self.spec())
        own = {'request': self.request, 'input_digest': pins.input_digest, 'base_sha': pins.base_sha}
        for name, expected in own.items():
            if getattr(manifest, name) != expected:
                raise ValueError(f'the manifest is about {name}={getattr(manifest, name)}, not {expected}')
        for entry in manifest.outputs:
            try:
                kept = (self.outputs_dir / entry.path).lstat()
            except FileNotFoundError:
                raise ValueError(f'output {entry.path} is not in {self.outputs_dir}') from None
            if not stat.S_ISREG(kept.st_mode) or kept.st_size != entry.size:
                raise ValueError(f'output {entry.path} is not a file of {entry.size} bytes')

    def acknowledge(self, digest: str, stored_at: datetime) -> None:
        """Record that the controller holds a durable copy of what *digest* names. A repeat changes nothing."""
        with self._exclusive():
            held = self.record()
            _require_sealed_as(held, digest, Phase.ACKNOWLEDGED)
            if held.phase is not Phase.ACKNOWLEDGED:
                self._advance(Phase.ACKNOWLEDGED, acknowledged_at=stored_at)

    async def reap(self, digest: str, *, release: Callable[[], Awaitable[None]]) -> None:
        """Delete all of it but its record. A repeat changes nothing.

        *release* drops what the workspace holds outside this directory, and
        must tolerate finding it gone: a reap that failed is repeated from there.
        """
        held = await asyncio.to_thread(self.record)
        _require_sealed_as(held, digest, Phase.REAPED)
        if held.phase is Phase.REAPED:
            return
        await asyncio.to_thread(self._require_may_become, Phase.REAPED)
        with self.supervision():
            leftovers = await asyncio.to_thread(self._all_but_the_record)
            # The spec goes last: while it is there, the workspace may still need its release.
            if self._directory / _SPEC in leftovers:
                await release()
            for path in leftovers:
                await remove_tree(path)
            await asyncio.to_thread(self._advance, Phase.REAPED)

    def _all_but_the_record(self) -> list[Path]:
        kept = [path for path in self._directory.iterdir() if path.name != _RECORD]
        return sorted(kept, key=lambda path: path.name == _SPEC)

    # --- The record and its documents ---

    def _exclusive(self) -> contextlib.AbstractContextManager[None]:
        return file_mutex.exclusive(self._record_lock, timeout=_RECORD_LOCK_TIMEOUT_SECS)

    def _advance(self, to: Phase, **changes: Any) -> None:
        with self._exclusive():
            self._require_may_become(to)
            self._write(_RECORD, _changed(self.record(), phase=to, **changes))

    def _require_may_become(self, to: Phase) -> None:
        held = self.record().phase
        if held not in _PRECEDING.get(to, ()):
            raise WrongPhase(held, to)

    def _write(self, name: str, record: ContractRecord) -> None:
        atomic_write_text(
            self._directory / name, record.canonical_json().decode(), mode=_PRIVATE_FILE, fsync=True)

    def _document(self, name: str, kind: type[_R], digest: str | None) -> _R:
        path = self._directory / name
        data = _read(path)
        if hashlib.sha256(data).hexdigest() != digest:
            raise SpoolUnreadable(path, f'its digest is not the recorded {digest}')
        return _parsed(path, data, kind)


def _require_sealed_as(held: AttemptRecord, digest: str, to: Phase) -> None:
    if held.manifest_digest is None:
        raise WrongPhase(held.phase, to)
    if held.manifest_digest != digest:
        raise ProtocolViolation(
            FaultCode.MISMATCHED_IDENTITY, f'manifest_digest is {digest}, expected {held.manifest_digest}')


def _changed(record: AttemptRecord, **changes: Any) -> AttemptRecord:
    return AttemptRecord(**{**dict(record), **changes})


def _sizes_in(manifest: InputManifest) -> dict[str, int]:
    return {entry.sha256: entry.size for entry in manifest.entries}


def _read(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except OSError as unreadable:
        raise SpoolUnreadable(path, repr(unreadable)) from unreadable


def _parsed(path: Path, data: bytes, kind: type[_R]) -> _R:
    try:
        return kind.model_validate_json(data)
    except ValidationError as invalid:
        raise SpoolUnreadable(path, str(invalid)) from None
