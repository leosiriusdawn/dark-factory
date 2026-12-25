"""What a test unit observed, and the answer each observation is stored with: the observation table of
A8.4 in plans/verify-result-cache-prd-a8-recorded-runs.md.

:class:`Asker` asks one question per stored kind, the whole question whatever the program itself
asked, and writes its answer as canonical JSON, so two answers are compared by equality alone and no
answer is ever parsed back. Leaf C2 re-asks a recorded observation through this same
:meth:`Asker.ask` before it replays. Each answer comes with the newest change time of every inode
it was read from: the final one and each symlink met on the way, so a caller can tell whether
anything changed after a unit started. PROGRAM is leaf C2's, with a test program's content identity.
"""
from __future__ import annotations

import errno
import hashlib
import importlib.util
import json
import os
import posixpath
import stat
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, BinaryIO, Protocol

from orchestrator.verify_cache.units.documents import NotRecordedReason, ObservationKind

#: The answer of an ABSENT observation whose path is still absent.
ABSENCE = '{"absent":true}'
_PRESENCE = '{"absent":false}'
_SYMLINK_LIMIT = 40
_CHUNK_BYTES = 1 << 20
_TYPES = (
    (stat.S_ISREG, 'file'), (stat.S_ISDIR, 'directory'), (stat.S_ISLNK, 'symlink'), (stat.S_ISFIFO, 'fifo'),
    (stat.S_ISSOCK, 'socket'), (stat.S_ISCHR, 'character-device'), (stat.S_ISBLK, 'block-device'),
)


class _Hash(Protocol):
    def update(self, data: bytes, /) -> None: ...

    def hexdigest(self) -> str: ...


_Digest = Callable[[str, os.stat_result], str]


@dataclass(frozen=True)
class Asked:
    """One answer, and the newest st_ctime_ns of every inode it was read from (None: none was)."""

    answer: str
    changed_at_ns: int | None


@dataclass(frozen=True)
class NotAskable:
    """A question with no answer that could be stored, the reason the unit is then not recorded,
    and what was missing."""

    reason: NotRecordedReason
    detail: str


@dataclass(frozen=True)
class _Walked:
    """A path with every symlink resolved, as the kernel resolves it, and the change time of
    each symlink met on the way."""

    real: str
    link_ctimes: tuple[int, ...]


class Asker:
    """Asks the questions of every stored kind but PROGRAM. Content digests are kept for this
    instance's life, by the inode, change time and size they were read at: a changed file changes
    its change time, so a kept digest is never stale."""

    def __init__(self, *, object_format: str) -> None:
        self._object_format = object_format
        self._digests: dict[tuple[int, int, int, int, str], str] = {}

    def ask(self, kind: ObservationKind, path: str) -> Asked | NotAskable:
        """The answer *kind*'s question about the absolute *path* gets now."""
        match kind:
            case ObservationKind.TRACKED:
                return self._content(path, self._blob_id)
            case ObservationKind.FILE:
                return self._content(path, self._sha256)
            case ObservationKind.ASKED:
                return _asked(path)
            case ObservationKind.ABSENT:
                return _absent(path)
            case ObservationKind.DIRECTORY:
                return _directory(path)
            case ObservationKind.BYTECODE:
                return self._bytecode(path)
            case ObservationKind.DEVICE:
                return _device(path)
            case ObservationKind.PROGRAM:
                raise ValueError("a test program is asked by its content identity, which is leaf C2's")

    def _content(self, path: str, digest: _Digest) -> Asked:
        """A file's content digest, type, bits and real path; only a regular file's content is
        read, so a pipe is never opened."""
        try:
            walked = _walk(path)
            found = os.stat(walked.real)
            content = digest(walked.real, found) if stat.S_ISREG(found.st_mode) else None
        except OSError as exc:
            return _error_answer(exc)
        fields = {'content': content, 'type': _type(found), 'mode': stat.S_IMODE(found.st_mode), 'real': walked.real}
        return Asked(_canonical(fields), max((*walked.link_ctimes, found.st_ctime_ns)))

    def _bytecode(self, path: str) -> Asked | NotAskable:
        try:
            source = importlib.util.source_from_cache(path)
        except ValueError as exc:
            return NotAskable(NotRecordedReason.NO_BYTECODE_SOURCE, f'{path} names no source: {exc}')
        if not os.path.exists(source):
            return NotAskable(NotRecordedReason.NO_BYTECODE_SOURCE, f'the source {source} of {path} is absent')
        cached = self._content(path, self._sha256)
        compiled_from = self._content(source, self._sha256)
        answer = _canonical({'bytecode': cached.answer, 'source': compiled_from.answer})
        if cached.changed_at_ns is None or compiled_from.changed_at_ns is None:
            return Asked(answer, None)
        return Asked(answer, max(cached.changed_at_ns, compiled_from.changed_at_ns))

    def _sha256(self, real: str, found: os.stat_result) -> str:
        return self._kept(real, found, 'sha256', lambda handle: _hashed(hashlib.sha256(), handle))

    def _blob_id(self, real: str, found: os.stat_result) -> str:
        """The id git gives the file's bytes as a blob, in this repository's object format."""
        def blob(handle: BinaryIO) -> str:
            hashed = hashlib.new(self._object_format)
            hashed.update(b'blob %d\0' % found.st_size)
            return _hashed(hashed, handle)
        return self._kept(real, found, f'blob-{self._object_format}', blob)

    def _kept(self, real: str, found: os.stat_result, what: str, read: Callable[[BinaryIO], str]) -> str:
        key = (found.st_dev, found.st_ino, found.st_ctime_ns, found.st_size, what)
        kept = self._digests.get(key)
        if kept is None:
            with open(real, 'rb') as handle:
                kept = read(handle)
            self._digests[key] = kept
        return kept


def _hashed(hashed: _Hash, handle: BinaryIO) -> str:
    while chunk := handle.read(_CHUNK_BYTES):
        hashed.update(chunk)
    return hashed.hexdigest()


def _asked(path: str) -> Asked:
    """The whole question a probe can ask: the path's own type, bits and link target, and what
    following it finds, its error included."""
    try:
        own = os.lstat(path)
    except OSError as exc:
        return _error_answer(exc)
    fields: dict[str, Any] = {'type': _type(own), 'mode': stat.S_IMODE(own.st_mode), 'link': None}
    ctimes = [own.st_ctime_ns]
    if stat.S_ISLNK(own.st_mode):
        try:
            fields['link'] = os.readlink(path)
            walked = _walk(path)
            followed = os.stat(walked.real)
        except OSError as exc:
            fields['followed'] = {'error': _error_name(exc)}
        else:
            fields['followed'] = {'type': _type(followed), 'mode': stat.S_IMODE(followed.st_mode)}
            ctimes.extend((*walked.link_ctimes, followed.st_ctime_ns))
    return Asked(_canonical(fields), max(ctimes))


def _absent(path: str) -> Asked:
    try:
        found = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return Asked(ABSENCE, None)
    except OSError as exc:
        return _error_answer(exc)
    return Asked(_PRESENCE, found.st_ctime_ns)


def _directory(path: str) -> Asked:
    try:
        walked = _walk(path)
        found = os.stat(walked.real)
        with os.scandir(walked.real) as entries:
            listed = sorted((entry.name, _entry_type(entry)) for entry in entries)
    except OSError as exc:
        return _error_answer(exc)
    entries_digest = hashlib.sha256(_canonical(listed).encode()).hexdigest()
    return Asked(_canonical({'entries': entries_digest}), max((*walked.link_ctimes, found.st_ctime_ns)))


def _device(path: str) -> Asked:
    try:
        walked = _walk(path)
        found = os.stat(walked.real)
    except OSError as exc:
        return _error_answer(exc)
    return Asked(_canonical({'type': _type(found)}), max((*walked.link_ctimes, found.st_ctime_ns)))


def _walk(path: str) -> _Walked:
    """*path* resolved as the kernel resolves it: each component lstat'ed, each symlink replaced
    by its target, and '..' taken from the directory reached so far. A component that is not
    there ends the walk with the rest kept as it is."""
    resolved = '/'
    pending = list(reversed(path.split('/')))
    link_ctimes: list[int] = []
    while pending:
        name = pending.pop()
        if name in ('', '.'):
            continue
        if name == '..':
            resolved = posixpath.dirname(resolved)
            continue
        candidate = posixpath.join(resolved, name)
        try:
            found = os.lstat(candidate)
        except (FileNotFoundError, NotADirectoryError):
            return _Walked(posixpath.join(candidate, *reversed(pending)), tuple(link_ctimes))
        if not stat.S_ISLNK(found.st_mode):
            resolved = candidate
            continue
        if len(link_ctimes) >= _SYMLINK_LIMIT:
            raise OSError(errno.ELOOP, os.strerror(errno.ELOOP), path)
        link_ctimes.append(found.st_ctime_ns)
        target = os.readlink(candidate)
        if target.startswith('/'):
            resolved = '/'
        pending.extend(reversed(target.split('/')))
    return _Walked(resolved, tuple(link_ctimes))


def _type(found: os.stat_result) -> str:
    return next((name for test, name in _TYPES if test(found.st_mode)), 'unknown')


def _entry_type(entry: os.DirEntry[str]) -> str:
    """An entry's type from the directory itself where it says, and from an lstat otherwise."""
    if entry.is_symlink():
        return 'symlink'
    if entry.is_dir(follow_symlinks=False):
        return 'directory'
    if entry.is_file(follow_symlinks=False):
        return 'file'
    return _type(entry.stat(follow_symlinks=False))


def _error_answer(exc: OSError) -> Asked:
    return Asked(_canonical({'error': _error_name(exc)}), None)


def _error_name(exc: OSError) -> str:
    return errno.errorcode.get(exc.errno or 0, f'errno {exc.errno}')


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)
