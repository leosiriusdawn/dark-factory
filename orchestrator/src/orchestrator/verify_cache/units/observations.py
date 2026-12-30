"""What a test unit observed, and the answer each observation is stored with: the observation table of
A8.4 in plans/verify-result-cache-prd-a8-recorded-runs.md.

:func:`observe` turns one finished unit's trace into its observations, its writes outside its own
temporary directory, what made it live, and why it cannot be recorded. df_access_classes.classify
stays the one table of path kinds; this module maps its rows to what A8 stores, which differs from
A7 in hashing host files rather than ignoring them.

:class:`Asker` asks one question per stored kind, the whole question whatever the program itself
asked, and writes its answer as canonical JSON, so two answers are compared by equality alone and no
answer is ever parsed back. Leaf C2 re-asks a recorded observation through this same
:meth:`Asker.ask` before it replays, with the :class:`CheckoutRoots` of the checkout it replays in:
no answer names the checkout's own location, so the same content answers alike in every checkout.
Everyone asks through a :class:`Moment`, which asks each question once and shares its answer.
Each answer comes with the newest change time of every inode it was read from: the final one and
each symlink met on the way, so a caller can tell whether anything changed after a unit started. The
kernel's own files (kernel_files.py) are left out of it, since their change time does not say so.
Every read is made between two lstats of what it reads, and an answer whose stats disagree has no
change time, so a change made while it was read is caught whatever the clock's granularity.
A test program, one a pass the unit ran under built, is observed as PROGRAM and answers by its
content identity (content_identity.py), so a program rebuilt with equal content answers alike. A
build input directory is observed as TREE: every entry beneath it, by name and type.
"""
from __future__ import annotations

import errno
import hashlib
import importlib.util
import os
import posixpath
import stat
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from enum import Enum, StrEnum, auto
from itertools import accumulate
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Final, Generic, Protocol, TypeAlias, TypeVar

from df_access_classes import (
    Connection,
    Layout,
    PathAccess,
    PathAccessKind,
    ProcessTree,
    Row,
    TrackedTree,
    TreeEntry,
    classify,
    enclosing_names,
)
from df_child_trace import GivenAccess, GivenConnection
from df_child_trace_writes import UnitTrace, Write

from orchestrator.verify_cache.units.content_identity import ElfError, content_identity
from orchestrator.verify_cache.units.documents import NotRecordedReason
from orchestrator.verify_cache.units.fields import canonical_json
from orchestrator.verify_cache.units.kernel_files import is_kernel_file, what_lasts
from orchestrator.verify_cache.units.parts import Observation, ObservationKind, ObservationSet
from orchestrator.verify_cache.wire import typed_field, wire_fields

#: The answer of an ABSENT observation whose path is still absent.
ABSENCE = '{"absent":true}'
_PRESENCE = '{"absent":false}'
_SYMLINK_LIMIT = 40
_GIT_REGULAR = '100644'
_GIT_EXECUTABLE = '100755'
_CHUNK_BYTES = 1 << 20
_OPEN_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
#: The type a regular file answers with.
_REGULAR: Final = 'file'
_TYPES = (
    (stat.S_ISREG, _REGULAR), (stat.S_ISDIR, 'directory'), (stat.S_ISLNK, 'symlink'), (stat.S_ISFIFO, 'fifo'),
    (stat.S_ISSOCK, 'socket'), (stat.S_ISCHR, 'character-device'), (stat.S_ISBLK, 'block-device'),
)


class _Hash(Protocol):
    def update(self, data: bytes, /) -> None: ...

    def hexdigest(self) -> str: ...


#: Digests a file from its real path, a handle on it and its lstat.
_Digest = Callable[[str, BinaryIO, os.stat_result], str]
_T = TypeVar('_T')


@dataclass(frozen=True)
class CheckoutRoots:
    """Where one checkout lies: its root, and its second roots, beneath each of which a path names
    what the same path names beneath the root."""

    root: PurePosixPath
    second_roots: tuple[PurePosixPath, ...]

    def onto_root(self, path: str) -> str:
        """*path* with the second root it starts at, if any, replaced by the root."""
        for second in self.second_roots:
            beneath = _beneath(path, str(second))
            if beneath is not None:
                return str(self.root / beneath)
        return path

    def stored(self, path: str) -> str:
        """*path* as it is stored: onto the root, then relative to it ('.' for the root itself);
        a path outside the checkout is kept as it is."""
        on_root = self.onto_root(path)
        beneath = _beneath(on_root, str(self.root))
        return on_root if beneath is None else beneath

    def asked(self, stored: str) -> str:
        """The absolute path a *stored* path is asked at: the inverse of stored."""
        if stored.startswith('/'):
            return stored
        return str(self.root) if stored == '.' else str(self.root / stored)

    def stays_on_its_side(self, stored: str) -> bool:
        """Whether the *stored* path never crosses the checkout's edge by a '..'. Each one in a relative
        path leads to a place in the checkout, with the symlinks before it followed. An absolute path
        goes by its text, symlinks not followed: it must not normalise to one beneath a root. One that
        a symlink takes there passes: a command names it as given, whichever root the unit runs at."""
        if stored.startswith('/'):
            return self._is_outside(posixpath.normpath(stored))
        names = stored.split('/')
        climbed = ('/'.join(names[:depth]) for depth, name in enumerate(names, start=1) if name == '..')
        return not any(self._is_outside(os.path.realpath(self.asked(place))) for place in climbed)

    def _is_outside(self, path: str) -> bool:
        return self.stored(path).startswith('/')


@dataclass(frozen=True)
class Checkout:
    """The checkout a policy names, as observe sees it: its root, the git store it shares, what it
    tracks and in which object format, the policy's ignore rows and the checkout's second roots."""

    root: PurePosixPath
    git_common_dir: PurePosixPath
    tree: TrackedTree
    object_format: str
    ignore: tuple[str, ...]
    second_roots: tuple[PurePosixPath, ...]

    @property
    def roots(self) -> CheckoutRoots:
        return CheckoutRoots(self.root, self.second_roots)


def _beneath(path: str, top: str) -> str | None:
    """*path* relative to *top*, '.' for *top* itself; None when its names do not start with *top*'s.
    Both are absolute."""
    names, top_names = _names(path), _names(top)
    if names[:len(top_names)] != top_names:
        return None
    return '/'.join(names[len(top_names):]) or '.'


def _names(path: str) -> list[str]:
    """What *path* steps through, '..' among them; a repeated '/' and a '.' name nothing."""
    return [name for name in path.split('/') if name not in ('', '.')]


@dataclass(frozen=True)
class Asked:
    """One answer, and the newest change time of every inode it was read from, 0 when all are the
    kernel's own. None means that no inode was read, or that one changed while it was read."""

    answer: str
    changed_at_ns: int | None


@dataclass(frozen=True)
class NotAskable:
    """A question with no answer that could be stored, the reason the unit is then not recorded,
    and what was missing."""

    reason: NotRecordedReason
    detail: str


#: Asks one stored observation again: its kind and its path as stored.
Ask: TypeAlias = Callable[[ObservationKind, str], Asked | NotAskable]


def answers_as_stored(observation: Observation, ask: Ask) -> bool:
    """Whether *observation*, asked again through *ask*, answers as it was stored."""
    asked = ask(observation.kind, observation.path)
    return isinstance(asked, Asked) and asked.answer == observation.answer


def program_answer(identity: str | None, file_type: str = _REGULAR) -> str:
    """What a PROGRAM observation stores: the content identity of what it read, and its type; a
    test program, a regular file, answers program_answer(its identity)."""
    return canonical_json({'identity': identity, 'type': file_type})


@dataclass(frozen=True)
class Reads:
    """The reads an answer is made of, besides its stats: a file's bytes, a directory's sorted
    (name, type) entries and a symlink's target."""

    open_bytes: Callable[[str], BinaryIO]
    list_entries: Callable[[str], list[tuple[str, str]]]
    read_link: Callable[[str], str]


def _open_bytes(path: str) -> BinaryIO:
    """*path* opened to read; a path swapped for a symlink or a pipe after its stat is neither
    followed nor blocked on."""
    return open(path, 'rb', opener=lambda name, _flags: os.open(name, _OPEN_FLAGS))


def _list_entries(path: str) -> list[tuple[str, str]]:
    with os.scandir(path) as entries:
        return sorted((entry.name, _entry_type(entry)) for entry in entries)


def _entry_type(entry: os.DirEntry[str]) -> str:
    """An entry's type from the directory itself where it says, and from an lstat otherwise."""
    if entry.is_symlink():
        return 'symlink'
    if entry.is_dir(follow_symlinks=False):
        return 'directory'
    if entry.is_file(follow_symlinks=False):
        return _REGULAR
    return _type(entry.stat(follow_symlinks=False))


REAL_READS: Final = Reads(_open_bytes, _list_entries, os.readlink)


@dataclass(frozen=True)
class _Read(Generic[_T]):
    """What one read returned, the path's lstat before it, and whether it settled: the path was
    the same inode, unchanged, after it."""

    value: _T
    found: os.stat_result
    settled: bool


def _bracketed(path: str, read: Callable[[os.stat_result], _T]) -> _Read[_T]:
    """*read*, given the first of two lstats of *path* it runs between. It settled when both agree
    on the inode, its type, its change time and its size, so a change made while it read shows
    whatever the clock's granularity."""
    before = os.lstat(path)
    value = read(before)
    return _Read(value, before, _identity(before) == _identity(os.lstat(path)))


def _change_time(path: str, found: os.stat_result) -> int:
    """When the inode *found*, which lies at *path* with every symlink and '..' resolved, last changed;
    a file of the kernel's own counts as never changed."""
    return 0 if is_kernel_file(path) else found.st_ctime_ns


def _identity(found: os.stat_result) -> tuple[int, int, int, int, int]:
    return found.st_dev, found.st_ino, found.st_mode, found.st_ctime_ns, found.st_size


@dataclass(frozen=True)
class _Walked:
    """A path with every symlink resolved, as the kernel resolves it, the change time of each
    symlink met on the way, and whether every link's target was read settled."""

    real: str
    link_ctimes: tuple[int, ...]
    settled: bool


@dataclass(frozen=True)
class _Content:
    """What a content question read: the real path, its lstat, its digest (None unless it is a
    regular file) and the newest change time of every inode on the way, None if a read did not
    settle."""

    real: str
    found: os.stat_result
    digest: str | None
    changed_at_ns: int | None


class Asker:
    """Asks the question of every stored kind, each read between two lstats of what it reads.
    Content digests and program identities are kept for this instance's life, by the inode, change
    time and size a settled read began at: a changed file changes its change time, so a kept digest
    is never stale. The kernel's own files do not, and are read anew each time."""

    def __init__(self, *, object_format: str, reads: Reads = REAL_READS) -> None:
        self._object_format = object_format
        self._reads = reads
        self._digests: dict[tuple[int, int, int, int, str], str] = {}

    def ask(self, kind: ObservationKind, path: str, roots: CheckoutRoots) -> Asked | NotAskable:
        """The answer *kind*'s question about the absolute *path* gets now, in the checkout at *roots*."""
        match kind:
            case ObservationKind.TRACKED:
                return self._tracked(path)
            case ObservationKind.FILE:
                return self._file(path, roots)
            case ObservationKind.ASKED:
                return self._asked(path)
            case ObservationKind.ABSENT:
                return _absent(path)
            case ObservationKind.DIRECTORY:
                return self._directory(path)
            case ObservationKind.BYTECODE:
                return self._bytecode(path, roots)
            case ObservationKind.DEVICE:
                return self._device(path)
            case ObservationKind.PROGRAM:
                return self._program(path)
            case ObservationKind.TREE:
                return self._tree(path)

    def program_identity(self, path: str) -> str:
        """The content identity of the program at *path*, kept with what a PROGRAM question reads.
        ElfError when it is no ELF64 program, OSError when it cannot be read."""
        read = self._content(path, _IDENTITY, _identity_digest)
        if read.digest is None:
            raise ElfError(f'{path}: a {_type(read.found)}, not a regular file')
        return read.digest

    def _tracked(self, path: str) -> Asked:
        """What git would store for the file: its blob id, and its mode as git records it."""
        try:
            read = self._content(path, f'blob-{self._object_format}', self._blob_id)
        except OSError as exc:
            return _error_answer(exc)
        fields = {'content': read.digest, 'type': _type(read.found), 'mode': _git_mode(read.found)}
        return Asked(canonical_json(fields), read.changed_at_ns)

    def _file(self, path: str, roots: CheckoutRoots) -> Asked:
        """The file's content digest, type, permission bits and real path, relative to the checkout
        when it lies there."""
        try:
            read = self._content(path, 'sha256', _sha256)
        except OSError as exc:
            return _error_answer(exc)
        fields = {
            'content': read.digest, 'type': _type(read.found), 'mode': stat.S_IMODE(read.found.st_mode),
            'real': roots.stored(read.real),
        }
        return Asked(canonical_json(fields), read.changed_at_ns)

    def _content(self, path: str, what: str, digest: _Digest) -> _Content:
        """*path* followed to its real path, and its *what* digest read there; only a regular file's
        content is read, so a pipe is never opened. A digest is kept only from a settled read, and
        never of a kernel file."""
        walked = self._walk(path)
        read = _bracketed(walked.real, lambda found: self._digest(walked.real, found, what, digest))
        if read.settled and read.value is not None and not is_kernel_file(walked.real):
            self._digests[_digest_key(read.found, what)] = read.value
        changed_at_ns = _newest(
            (*walked.link_ctimes, _change_time(walked.real, read.found)), settled=walked.settled and read.settled,
        )
        return _Content(walked.real, read.found, read.value, changed_at_ns)

    def _digest(self, real: str, found: os.stat_result, what: str, digest: _Digest) -> str | None:
        """The *what* digest of the regular file *real* as *found*: the kept one, or one read now."""
        if not stat.S_ISREG(found.st_mode):
            return None
        kept = self._digests.get(_digest_key(found, what))
        if kept is not None:
            return kept
        with self._reads.open_bytes(real) as handle:
            return digest(real, handle, found)

    def _program(self, path: str) -> Asked:
        """The program's content identity, and its type, so a file that is no regular file is never opened."""
        try:
            read = self._content(path, _IDENTITY, _identity_digest)
        except OSError as exc:
            return _error_answer(exc)
        except ElfError:
            return Asked(canonical_json({'error': _NOT_A_PROGRAM}), None)
        return Asked(program_answer(read.digest, _type(read.found)), read.changed_at_ns)

    def _tree(self, path: str) -> Asked:
        """Every entry beneath the directory, by its name relative to it and its type, sorted; a
        symlink beneath it is an entry, never followed."""
        try:
            walked = self._walk(path)
            entries: list[tuple[str, str]] = []
            ctimes, settled = list(walked.link_ctimes), walked.settled
            pending = ['']
            while pending:
                relative = pending.pop()
                directory = posixpath.join(walked.real, relative) if relative else walked.real
                listed = self._listed(directory)
                ctimes.append(_change_time(directory, listed.found))
                settled = settled and listed.settled
                for name, kind in listed.value:
                    entry = posixpath.join(relative, name) if relative else name
                    entries.append((entry, kind))
                    if kind == 'directory':
                        pending.append(entry)
        except OSError as exc:
            return _error_answer(exc)
        return Asked(canonical_json({'tree': sorted(entries)}), _newest(ctimes, settled=settled))

    def _listed(self, directory: str) -> _Read[list[tuple[str, str]]]:
        return _bracketed(directory, lambda _found: self._reads.list_entries(directory))

    def _blob_id(self, _real: str, handle: BinaryIO, found: os.stat_result) -> str:
        """The id git gives the file's bytes as a blob, in this repository's object format; the
        header's size is the first stat's, so bytes of another size leave the read unsettled."""
        hashed = hashlib.new(self._object_format)
        hashed.update(b'blob %d\0' % found.st_size)
        return _hashed(hashed, handle)

    def _bytecode(self, path: str, roots: CheckoutRoots) -> Asked | NotAskable:
        try:
            source = importlib.util.source_from_cache(path)
        except ValueError as exc:
            return NotAskable(NotRecordedReason.NO_BYTECODE_SOURCE, f'{path} names no source: {exc}')
        if not os.path.exists(source):
            return NotAskable(NotRecordedReason.NO_BYTECODE_SOURCE, f'the source {source} of {path} is absent')
        cached = self._file(path, roots)
        compiled_from = self._file(source, roots)
        answer = canonical_json({'bytecode': cached.answer, 'source': compiled_from.answer})
        if cached.changed_at_ns is None or compiled_from.changed_at_ns is None:
            return Asked(answer, None)
        return Asked(answer, max(cached.changed_at_ns, compiled_from.changed_at_ns))

    def _asked(self, path: str) -> Asked:
        """The whole question a probe can ask: the path's own type, bits and link target, and what
        following it finds, its error included."""
        try:
            own = _bracketed(path, lambda found: self._reads.read_link(path) if stat.S_ISLNK(found.st_mode) else None)
            lies_at = self._lies_at(path)
        except OSError as exc:
            return _error_answer(exc)
        fields: dict[str, Any] = {'type': _type(own.found), 'mode': stat.S_IMODE(own.found.st_mode), 'link': own.value}
        ctimes = [*lies_at.link_ctimes, _change_time(lies_at.real, own.found)]
        settled = own.settled and lies_at.settled
        if own.value is not None:
            try:
                walked = self._walk(path)
                followed = os.stat(walked.real)
            except OSError as exc:
                fields['followed'] = {'error': _error_name(exc)}
            else:
                fields['followed'] = {'type': _type(followed), 'mode': stat.S_IMODE(followed.st_mode)}
                ctimes.extend((*walked.link_ctimes, _change_time(walked.real, followed)))
                settled = settled and walked.settled
        return Asked(canonical_json(fields), _newest(ctimes, settled=settled))

    def _directory(self, path: str) -> Asked:
        try:
            walked = self._walk(path)
            listed = _bracketed(walked.real, lambda _found: self._reads.list_entries(walked.real))
        except OSError as exc:
            return _error_answer(exc)
        entries_digest = hashlib.sha256(canonical_json(listed.value).encode()).hexdigest()
        changed_at_ns = _newest(
            (*walked.link_ctimes, _change_time(walked.real, listed.found)), settled=walked.settled and listed.settled,
        )
        return Asked(canonical_json({'entries': entries_digest}), changed_at_ns)

    def _device(self, path: str) -> Asked:
        try:
            walked = self._walk(path)
            found = os.stat(walked.real)
        except OSError as exc:
            return _error_answer(exc)
        changed_at_ns = _newest((*walked.link_ctimes, _change_time(walked.real, found)), settled=walked.settled)
        return Asked(canonical_json({'type': _type(found)}), changed_at_ns)

    def _lies_at(self, path: str) -> _Walked:
        """Where the inode an lstat of *path* finds lies: its directory resolved, its last name not followed."""
        directory, name = posixpath.split(path)
        if name in ('', '.', '..'):
            return self._walk(path)
        walked = self._walk(directory)
        return replace(walked, real=posixpath.join(walked.real, name))

    def _walk(self, path: str) -> _Walked:
        """*path* resolved as the kernel resolves it: each component lstat'ed, each symlink replaced
        by its target, read between two lstats, and '..' taken from the directory reached so far. A
        component that is not there ends the walk with the rest kept as it is."""
        resolved = '/'
        pending = list(reversed(path.split('/')))
        link_ctimes: list[int] = []
        settled = True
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
                return _Walked(posixpath.join(candidate, *reversed(pending)), tuple(link_ctimes), settled)
            if not stat.S_ISLNK(found.st_mode):
                resolved = candidate
                continue
            if len(link_ctimes) >= _SYMLINK_LIMIT:
                raise OSError(errno.ELOOP, os.strerror(errno.ELOOP), path)
            link = self._read_link(candidate)
            link_ctimes.append(_change_time(candidate, link.found))
            settled = settled and link.settled
            if link.value.startswith('/'):
                resolved = '/'
            pending.extend(reversed(link.value.split('/')))
        return _Walked(resolved, tuple(link_ctimes), settled)

    def _read_link(self, path: str) -> _Read[str]:
        return _bracketed(path, lambda _found: self._reads.read_link(path))


def new_asker(object_format: str) -> Asker:
    """The asker of a checkout of *object_format*, reading the real files."""
    return Asker(object_format=object_format)


def input_file(path: str, moment: Moment) -> Observation:
    """A file a session names rather than one a trace saw (a launch file, a build input): TRACKED
    when the checkout tracks it, FILE otherwise. *path* is absolute or relative to the root, and is
    stored as observe stores paths."""
    return moment.named_input(path, directory=False)


def input_tree(path: str, moment: Moment) -> Observation:
    """A directory a session names as a build input, as TREE: every entry beneath it."""
    return moment.named_input(path, directory=True)


def _digest_key(found: os.stat_result, what: str) -> tuple[int, int, int, int, str]:
    return found.st_dev, found.st_ino, found.st_ctime_ns, found.st_size, what


_IDENTITY: Final = 'content-identity'
_NOT_A_PROGRAM: Final = 'not_an_elf64_program'


def _identity_digest(real: str, _handle: BinaryIO, _found: os.stat_result) -> str:
    return content_identity(Path(real)).digest


def _sha256(real: str, handle: BinaryIO, _found: os.stat_result) -> str:
    """The digest of the file's bytes, or of a kernel file's lasting part."""
    if is_kernel_file(real):
        return hashlib.sha256(what_lasts(real, handle.read())).hexdigest()
    return _hashed(hashlib.sha256(), handle)


def _hashed(hashed: _Hash, handle: BinaryIO) -> str:
    while chunk := handle.read(_CHUNK_BYTES):
        hashed.update(chunk)
    return hashed.hexdigest()


def _absent(path: str) -> Asked:
    try:
        found = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return Asked(ABSENCE, None)
    except OSError as exc:
        return _error_answer(exc)
    return Asked(_PRESENCE, found.st_ctime_ns)


def _newest(ctimes: Iterable[int], *, settled: bool) -> int | None:
    return max(ctimes) if settled else None


def _type(found: os.stat_result) -> str:
    return next((name for test, name in _TYPES if test(found.st_mode)), 'unknown')


def _git_mode(found: os.stat_result) -> str | None:
    """The mode git records for a regular file, by its owner's exec bit alone; None for anything else."""
    if not stat.S_ISREG(found.st_mode):
        return None
    return _GIT_EXECUTABLE if found.st_mode & stat.S_IXUSR else _GIT_REGULAR


def _error_answer(exc: OSError) -> Asked:
    return Asked(canonical_json({'error': _error_name(exc)}), None)


def _error_name(exc: OSError) -> str:
    return errno.errorcode.get(exc.errno or 0, f'errno {exc.errno}')


# --- the observation table -------------------------------------------------------------------------

#: What nothing is stored for, each entry covering itself and everything beneath it, besides the
#: /proc entries of the unit's own pids and the policy's ignore rows.
DEFAULT_IGNORED: Final = tuple(
    PurePosixPath(entry) for entry in ('/proc/self', '/proc/thread-self', '/sys/fs/cgroup', '/dev/null')
)
#: The temps a Moment's layout names, already ignored: a unit's own is asked about before the layout.
_NO_TEMP: Final = PurePosixPath('/dev/null')
_NO_PROCESS_TREE: Final = ProcessTree(frozenset(), None)
_PROC = 'proc'
_UNNAMED_SOCKET = 'an abstract or unnamed unix socket'
_NO_SOCKET_ERRORS = frozenset({'ENOENT', 'ENOTDIR'})
_BYTECODE_SUFFIX = '.pyc'


class LiveCause(StrEnum):
    """What made a unit live: its answers came from outside its own process tree, so none can be stored."""

    GIT_STORE = 'git_store'
    OTHER_PROCESS = 'other_process'
    CONNECTION = 'connection'


@dataclass(frozen=True)
class Live:
    """One thing that made a unit live; *target* names it for a reader (a stored path, or a peer)
    and is never parsed."""

    cause: LiveCause
    target: str

    def to_wire(self) -> dict[str, Any]:
        return {'cause': self.cause.value, 'target': self.target}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'live') -> Live:
        fields = wire_fields(raw, frozenset({'cause', 'target'}), where)
        return cls(LiveCause(typed_field(fields, 'cause', str, where)), typed_field(fields, 'target', str, where))


@dataclass(frozen=True)
class UnitWrite:
    """A write outside the unit's temporary directory: the call, and the path it changed, stored as
    an observation's path is."""

    call: str
    path: str

    def to_wire(self) -> dict[str, Any]:
        return {'call': self.call, 'path': self.path}

    @classmethod
    def from_wire(cls, raw: object, where: str = 'write') -> UnitWrite:
        fields = wire_fields(raw, frozenset({'call', 'path'}), where)
        return cls(typed_field(fields, 'call', str, where), typed_field(fields, 'path', str, where))


@dataclass(frozen=True)
class UnitContext:
    """What is one unit's own: its temporary directory, the instant it started
    (CLOCK_REALTIME_COARSE, ns), and the paths its --output options name."""

    unit_temp: PurePosixPath
    started_ns: int
    outputs: frozenset[PurePosixPath]

    def owns(self, plain: PurePosixPath) -> bool:
        """Whether *plain* is the unit's temporary directory or lies beneath it."""
        return _beneath(str(plain), str(self.unit_temp)) is not None


@dataclass(frozen=True)
class _Placed:
    """One given path: as stored (relative to the checkout when given there or at a second root),
    as asked (the absolute path a replay in this checkout asks the stored one at), and resolved for
    certain, to classify.
    *askable* is whether the path as given asks the same question at every root and in every
    checkout; when it does not, *stored* and *asked* are where it resolved to."""

    stored: str
    asked: str
    plain: PurePosixPath
    askable: bool

    def wanted(self, kind: ObservationKind) -> _Wanted | _Unstored:
        """*kind*'s question about this path, UNRESOLVED when it is not askable."""
        return _Wanted(kind, self.stored, self.asked) if self.askable else _Unstored.UNRESOLVED


class _Unstored(Enum):
    """What an access comes to when nothing of it is stored."""

    NOTHING = auto()
    UNRESOLVED = auto()
    """Where it went is not certain, or its path would name another file at another root or in
    another checkout: either leaves its unit unresolved."""


@dataclass(frozen=True)
class _InGitStore:
    stored: str


@dataclass(frozen=True)
class _ProcEntry:
    """The /proc entry of *pid*: nothing to store for a unit whose tree holds it, live for any other."""

    pid: int
    stored: str


@dataclass(frozen=True)
class _Wanted:
    """A question to ask, and the path its answer is stored under."""

    kind: ObservationKind
    stored: str
    asked: str


_Sorted: TypeAlias = _Unstored | _InGitStore | _ProcEntry | _Wanted


class Moment:
    """One checkout at one moment. Every question asked at it is asked once, and its answer serves
    everyone who asks: an answer asked after a unit has ended is an answer for that unit, so a Moment
    serves only units that were final before it began. What is a unit's own stays out of it: its
    start, against which it compares each answer's change time, its pids, and its temporary directory.
    *programs*, those the session's passes built (absolute), are observed as test programs."""

    def __init__(self, checkout: Checkout, asker: Asker, programs: frozenset[PurePosixPath] = frozenset()) -> None:
        self.checkout = checkout
        self._roots = checkout.roots
        self._asker = asker
        self._programs = frozenset(PurePosixPath(self._roots.onto_root(str(path))) for path in programs)
        self._layout = Layout(checkout.root, checkout.git_common_dir, checkout.tree, (), _NO_TEMP, _NO_TEMP)
        self._ignored = frozenset(str(checkout.root / row) for row in (*DEFAULT_IGNORED, *checkout.ignore))
        self._answers: dict[tuple[ObservationKind, str], Asked | NotAskable] = {}
        self._inputs: dict[tuple[str, bool], Observation] = {}
        self._modes: dict[str, int | None] = {}
        self._sorted: dict[GivenAccess, tuple[PurePosixPath, _Sorted]] = {}

    def ask(self, kind: ObservationKind, path: str) -> Asked | NotAskable:
        """The answer *kind*'s question about the absolute *path* got at this moment."""
        question = (kind, path)
        answer = self._answers.get(question)
        if answer is None:
            answer = self._answers[question] = self._asker.ask(kind, path, self._roots)
        return answer

    def ask_stored(self, kind: ObservationKind, stored: str) -> Asked | NotAskable:
        """As ask, for a path as an observation stores it: an Ask."""
        return self.ask(kind, self._roots.asked(stored))

    def named_input(self, path: str, *, directory: bool) -> Observation:
        """What input_file and input_tree observe at *path*; ValueError when its question has no answer."""
        named = (path, directory)
        known = self._inputs.get(named)
        if known is None:
            known = self._inputs[named] = self._named_input(path, directory=directory)
        return known

    def _named_input(self, path: str, *, directory: bool) -> Observation:
        absolute = posixpath.normpath(self._roots.asked(path))
        stored = self._roots.stored(absolute)
        kind = ObservationKind.TREE if directory else self._file_kind(stored)
        asked = self.ask(kind, self._roots.onto_root(absolute))
        if isinstance(asked, NotAskable):
            raise ValueError(f'{kind} of {path!r} has no answer to store: {asked.detail}')
        return Observation(kind, stored, asked.answer)

    def _file_kind(self, stored: str) -> ObservationKind:
        tracked = not stored.startswith('/') and self.checkout.tree.entry(PurePosixPath(stored)) is TreeEntry.FILE
        return ObservationKind.TRACKED if tracked else ObservationKind.FILE

    def sort(self, access: GivenAccess, unit: UnitContext) -> _Sorted:
        """What *access*, made by *unit*, comes to, worked out once for every unit that made it. Two
        results are the unit's own and never kept: a path in its temporary directory, and one whose
        resolution rests on when it started."""
        known = self._sorted.get(access)
        if known is not None:
            plain, result = known
            return _Unstored.NOTHING if unit.owns(plain) else result
        placed = self.place(access.given, access.resolved, unit, found=access.found)
        if placed is None:
            return _Unstored.UNRESOLVED
        if unit.owns(placed.plain):
            return _Unstored.NOTHING
        result = self._sort(access, placed)
        if access.resolved is not None or '..' not in access.given.split('/'):
            self._sorted[access] = placed.plain, result
        return result

    def _sort(self, access: GivenAccess, placed: _Placed) -> _Sorted:
        aside = self.set_aside(placed)
        if aside is not None:
            return aside
        row = classify(PathAccess(placed.plain, access.kind, access.found), self._layout, _NO_PROCESS_TREE)
        if row is Row.GIT_STORE:
            return _InGitStore(placed.stored)
        if access.found and access.kind is PathAccessKind.READ and placed.plain in self._programs:
            return placed.wanted(ObservationKind.PROGRAM)
        return placed.wanted(self._access_kind(access, row, placed.asked))

    def place(self, given: str, resolved: str | None, unit: UnitContext, *, found: bool) -> _Placed | None:
        """*given*, which *unit* found or did not, placed: resolved by the kernel's own path for it, or
        else over directories that were real when *unit* started, up to one it found missing; None
        when neither is certain. Only the resolved path stops there: *given* is what is stored and
        asked again, unless a '..' takes it across the checkout's edge, which leaves it not askable."""
        certain = resolved if resolved is not None else _certain_path(given, unit.started_ns, found=found)
        if certain is None:
            return None
        askable = self._roots.stays_on_its_side(self._roots.stored(given))
        stored = self._roots.stored(given if askable else certain)
        return _Placed(
            stored, self._roots.asked(stored), PurePosixPath(self._roots.onto_root(certain)), askable,
        )

    def set_aside(self, placed: _Placed) -> _Unstored | _ProcEntry | None:
        """NOTHING for an ignored path, and a process's /proc entry; None for any other path."""
        if not self._ignored.isdisjoint(enclosing_names(str(placed.plain))):
            return _Unstored.NOTHING
        pid = _proc_pid(placed.plain)
        return None if pid is None else _ProcEntry(pid, placed.stored)

    def is_own_port(self, peer: Connection, bound_ports: frozenset[int]) -> bool:
        """Whether *peer* is a loopback port of a process tree that bound *bound_ports*."""
        return classify(peer, self._layout, ProcessTree(bound_ports, None)) is Row.OWN_LOOPBACK_PORT

    def is_special(self, path: str) -> bool:
        """Whether *path* is a device, pipe, socket or terminal; a path that is not there is not."""
        mode = self._mode(path)
        return mode is not None and not (stat.S_ISREG(mode) or stat.S_ISDIR(mode))

    def _access_kind(self, access: GivenAccess, row: Row, path: str) -> ObservationKind:
        """The stored kind of one access that is neither set aside nor live."""
        if not access.found:
            return ObservationKind.ABSENT
        if access.kind is PathAccessKind.LISTING:
            return ObservationKind.DIRECTORY
        if access.kind is PathAccessKind.PROBE or access.error is not None:
            return ObservationKind.ASKED
        if path.endswith(_BYTECODE_SUFFIX):
            return ObservationKind.BYTECODE
        if self.is_special(path):
            return ObservationKind.DEVICE
        mode = self._mode(path)
        if mode is not None and stat.S_ISDIR(mode):
            return ObservationKind.ASKED
        return ObservationKind.TRACKED if row is Row.TRACKED_FILE else ObservationKind.FILE

    def _mode(self, path: str) -> int | None:
        """What *path* leads to, as st_mode; None when it leads nowhere."""
        if path not in self._modes:
            try:
                self._modes[path] = os.stat(path).st_mode
            except OSError:
                self._modes[path] = None
        return self._modes[path]


@dataclass(frozen=True)
class ObservedUnit:
    """What one unit's trace comes to: each observation once, in a stable order; its writes outside
    its temporary directory; what made it live; and every reason it cannot be recorded."""

    observations: ObservationSet
    writes: tuple[UnitWrite, ...]
    live: tuple[Live, ...]
    reasons: frozenset[NotRecordedReason]


def observe(trace: UnitTrace, unit: UnitContext, moment: Moment) -> ObservedUnit:
    """The observation table of one finished unit. Each access is classified by
    df_access_classes.classify, the one table of path kinds, on its path resolved for certain, and
    stored under the path the program gave, relative to the checkout when it lies there. Every
    answer is the one *moment* has, and counts only if nothing it was read from changed since the
    unit started, as far as change times tell: the kernel's own files count as unchanged."""
    observing = _Observing(trace, unit, moment)
    for access in trace.accesses:
        observing.access(access)
    for connection in trace.connections:
        observing.connection(connection)
    for write in trace.writes:
        observing.write(write)
    return observing.observed(unreadable=bool(trace.unparsed))


class _Observing:
    """observe()'s running state over one trace."""

    def __init__(self, trace: UnitTrace, unit: UnitContext, moment: Moment) -> None:
        self._unit = unit
        self._moment = moment
        self._pids = trace.pids
        self._bound_ports = trace.bound_ports
        self._wanted: dict[_Wanted, None] = {}
        self._writes: set[UnitWrite] = set()
        self._live: set[Live] = set()
        self._reasons: set[NotRecordedReason] = set()

    def access(self, access: GivenAccess) -> None:
        self._apply(self._moment.sort(access, self._unit))

    def connection(self, connection: GivenConnection) -> None:
        peer = connection.peer
        if isinstance(peer, Connection):
            if not self._moment.is_own_port(peer, self._bound_ports):
                self._live.add(Live(LiveCause.CONNECTION, f'{peer.host} port {peer.port}'))
            return
        if peer.given is None:
            self._live.add(Live(LiveCause.CONNECTION, _UNNAMED_SOCKET))
            return
        if not connection.succeeded and connection.error in _NO_SOCKET_ERRORS:
            self.access(GivenAccess(peer.given, PathAccessKind.PROBE, False, None, connection.error, connection.program))
            return
        placed = self._placed(peer.given, None)
        if placed is not None:
            self._live.add(Live(LiveCause.CONNECTION, placed.stored))

    def write(self, write: Write) -> None:
        """A write inside the unit's temporary directory or to an --output is allowed; opening a
        device, pipe or terminal for writing observes its type; any other write is outside."""
        placed = self._placed(write.path, write.resolved)
        if placed is None or placed.plain in self._unit.outputs:
            return
        if write.opened and self._moment.is_special(placed.asked):
            self._apply(placed.wanted(ObservationKind.DEVICE))
            return
        self._writes.add(UnitWrite(write.call, placed.stored))
        self._reasons.add(NotRecordedReason.WROTE_OUTSIDE)

    def observed(self, *, unreadable: bool) -> ObservedUnit:
        stored: set[Observation] = set()
        for wanted in self._wanted:
            asked = self._moment.ask(wanted.kind, wanted.asked)
            if isinstance(asked, NotAskable):
                self._reasons.add(asked.reason)
                continue
            if not _unchanged(wanted.kind, asked, self._unit.started_ns):
                self._reasons.add(NotRecordedReason.CHANGED_SINCE_START)
            stored.add(Observation(wanted.kind, wanted.stored, asked.answer))
        if self._live:
            self._reasons.add(NotRecordedReason.LIVE)
        if unreadable:
            self._reasons.add(NotRecordedReason.UNREADABLE_TRACE)
        return ObservedUnit(
            ObservationSet(sorted(stored, key=lambda item: (item.path, item.kind.value, item.answer))),
            tuple(sorted(self._writes, key=lambda item: (item.path, item.call))),
            tuple(sorted(self._live, key=lambda item: (item.cause.value, item.target))),
            frozenset(self._reasons),
        )

    def _placed(self, given: str, resolved: str | None) -> _Placed | None:
        """Where *given*, the path of a socket the unit found or of a write it made, lies; None, with
        what that means for the unit noted, when it is not certain, set aside, or in the unit's own
        temporary directory."""
        placed = self._moment.place(given, resolved, self._unit, found=True)
        if placed is None:
            self._apply(_Unstored.UNRESOLVED)
            return None
        if self._unit.owns(placed.plain):
            return None
        aside = self._moment.set_aside(placed)
        if aside is not None:
            self._apply(aside)
            return None
        return placed

    def _apply(self, result: _Sorted) -> None:
        match result:
            case _Wanted():
                self._wanted[result] = None
            case _InGitStore(stored):
                self._live.add(Live(LiveCause.GIT_STORE, stored))
            case _ProcEntry(pid, stored):
                if pid not in self._pids:
                    self._live.add(Live(LiveCause.OTHER_PROCESS, stored))
            case _Unstored.UNRESOLVED:
                self._reasons.add(NotRecordedReason.UNRESOLVED_PATH)
            case _Unstored.NOTHING:
                pass


def _certain_path(given: str, started_ns: int, *, found: bool) -> str | None:
    """*given*, which the unit found or did not, without '.' and '..', when that is certain: every
    directory the kernel passed up to the last '..', '/' among them, is a real directory, not a
    symlink, unchanged since the unit started. One that is missing now is the answer itself where the
    unit asked for that directory's own '..', which every directory has, and did not find it: the
    kernel's walk ended there. Missing now does not say so by itself: the kernel's directories come and
    go, and one mounted for the unit alone was never here. None otherwise."""
    names = _names(given)
    if '..' not in names:
        return '/' + '/'.join(names)
    beyond_last_up = len(names) - names[::-1].index('..')
    passed = tuple(accumulate(names[:beyond_last_up], _stepped, initial='/'))
    for depth, directory in enumerate(passed):
        try:
            inode = os.lstat(directory)
        except FileNotFoundError:
            return directory if names[depth:] == ['..'] and not found else None
        except OSError:
            return None
        if not stat.S_ISDIR(inode.st_mode) or _change_time(directory, inode) >= started_ns:
            return None
    return posixpath.join(passed[-1], *names[beyond_last_up:])


def _stepped(directory: str, name: str) -> str:
    """The path one *name* on from the real *directory*."""
    return posixpath.dirname(directory) if name == '..' else posixpath.join(directory, name)


def _proc_pid(path: PurePosixPath) -> int | None:
    parts = path.parts
    if len(parts) < 3 or parts[1] != _PROC or not (parts[2].isascii() and parts[2].isdigit()):
        return None
    return int(parts[2])


def _unchanged(kind: ObservationKind, asked: Asked, started_ns: int) -> bool:
    """An absence counts while the path is still absent; any other answer only if every inode it
    was read from last changed before the unit started."""
    if kind is ObservationKind.ABSENT:
        return asked.answer == ABSENCE
    return asked.changed_at_ns is not None and asked.changed_at_ns < started_ns
