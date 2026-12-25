"""The append-only per-task JSONL index of escalation records filed into, and pruned from, one queue directory.

One file per task, named by :func:`encoded_index_name`.  Each line is one JSON
object with a ``kind`` discriminator, parsed at this boundary into
:class:`IndexEntry` (``'filed'``) or :class:`IndexTombstone` (``'pruned'``).
A record pruned while unparseable gets an id-only :class:`UnparsedTombstone`
(``'pruned_unparsed'``) in its own ``u-`` file, which no task read returns.

The store never names its own location: a :class:`LandingIndex` carries the
directory, and ``escalation/src/escalation/queue.py::landing_index_for`` is
where a queue directory's index lives.

Concurrency: an append takes no lock and is one ``O_APPEND`` ``write()`` per
line on a local filesystem, so appenders never interleave inside a line.  A
crash can still leave a torn last line, so an appender that finds the file not
ending in ``'\\n'`` starts its write with one, and a reader skips a trailing
partial line (DEBUG) and any malformed complete line (WARNING).  Readers
deduplicate by id, first line wins, which absorbs the duplicate a race between
two appenders of the same id can leave.
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
import os
import typing
import urllib.parse
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any, TypeVar

from shared.durability import durable_fsync

from escalation.models import Escalation

logger = logging.getLogger(__name__)

__all__ = [
    'IndexEntry',
    'IndexTombstone',
    'LandingIndex',
    'TaskIndexRead',
    'UnparsedTombstone',
    'encoded_index_name',
]

#: The longest encoded name kept readable; a longer one is hashed, so the
#: file name (plus its suffix) stays well inside a filesystem's 255 bytes.
_MAX_NAME_BYTES = 200
_SUFFIX = '.jsonl'
_TASK_PREFIX = 't-'
_HASHED_PREFIX = 'h-'
_UNPARSED_PREFIX = 'u-'

_FILED = 'filed'
_PRUNED = 'pruned'
_PRUNED_UNPARSED = 'pruned_unparsed'


def _readable_or_hashed(prefix: str, key: str, hashed_prefix: str) -> str:
    name = prefix + urllib.parse.quote(key, safe='')
    if len(name.encode()) > _MAX_NAME_BYTES:
        return hashed_prefix + hashlib.sha256(key.encode()).hexdigest()
    return name


def encoded_index_name(task_id: str) -> str:
    """The file stem of *task_id*'s index: ``'t-'`` + its percent-quoted form, hashed when long.

    ``quote(safe='')`` escapes every ``'/'``, and the prefix makes ``'.'`` and
    ``'..'`` ordinary names, so the file always sits directly in the index
    directory.  A name over 200 bytes is ``'h-'`` + the sha256 of *task_id*;
    every line still carries the real task_id, which a read checks.
    """
    return _readable_or_hashed(_TASK_PREFIX, task_id, _HASHED_PREFIX)


def _task_id_of(esc: Escalation) -> str | None:
    task_id = esc.task_id
    return task_id if isinstance(task_id, str) and task_id else None


T = TypeVar('T')


def _check(key: str, value: object, kind: type[T]) -> T:
    """*value* when it is a *kind*, else a ValueError naming *key*: the one field rule of an index line."""
    # bool is an int subclass; a level of True is a malformed line, not level 1.
    if not isinstance(value, kind) or isinstance(value, bool):
        raise ValueError(f'{key!r} must be {kind.__name__}, got {value!r}')
    return value


def _require(data: Mapping[str, Any], key: str, kind: type[T]) -> T:
    return _check(key, data.get(key), kind)


@functools.cache
def _field_kinds(cls: type) -> tuple[tuple[str, type], ...]:
    hints = typing.get_type_hints(cls)
    return tuple((f.name, hints[f.name]) for f in fields(cls))


def _validate_fields(line: object) -> None:
    """Apply :func:`_check` to every field of *line* against its declared type.

    Construction and :meth:`from_line` thus enforce one definition, so a line
    written from any constructed value reads back: ``of()`` on a record with a
    non-int level or a non-str id raises here, before anything is appended.
    """
    for name, kind in _field_kinds(type(line)):
        _check(name, getattr(line, name), kind)


@dataclass(frozen=True)
class IndexEntry:
    """One record filed into the queue: its id, its task and the facts it was filed with."""

    id: str
    task_id: str
    filed_at: str
    level: int
    category: str
    severity: str

    def __post_init__(self) -> None:
        _validate_fields(self)

    @classmethod
    def of(cls, esc: Escalation) -> IndexEntry | None:
        """The entry for *esc*, or None when it has no task_id (such a record is never indexed).

        A ValueError when a field *esc* carries is not of its declared type.
        """
        task_id = _task_id_of(esc)
        if task_id is None:
            return None
        return cls(
            id=esc.id, task_id=task_id, filed_at=esc.timestamp, level=esc.level,
            category=str(esc.category), severity=str(esc.severity),
        )

    def to_line(self) -> dict[str, Any]:
        return {'kind': _FILED, **asdict(self)}

    @classmethod
    def from_line(cls, data: Mapping[str, Any]) -> IndexEntry:
        return cls(
            id=_require(data, 'id', str), task_id=_require(data, 'task_id', str),
            filed_at=_require(data, 'filed_at', str), level=_require(data, 'level', int),
            category=_require(data, 'category', str), severity=_require(data, 'severity', str),
        )


@dataclass(frozen=True)
class IndexTombstone:
    """One record pruned from the archive, with the facts parsed from it before deletion."""

    id: str
    task_id: str
    pruned_at: str
    filed_at: str
    level: int
    category: str
    severity: str

    def __post_init__(self) -> None:
        _validate_fields(self)

    @classmethod
    def of(cls, esc: Escalation, pruned_at: str) -> IndexTombstone | None:
        """The tombstone for *esc*, or None when it has no task_id; a ValueError as :meth:`IndexEntry.of`."""
        task_id = _task_id_of(esc)
        if task_id is None:
            return None
        return cls(
            id=esc.id, task_id=task_id, pruned_at=pruned_at, filed_at=esc.timestamp,
            level=esc.level, category=str(esc.category), severity=str(esc.severity),
        )

    def to_line(self) -> dict[str, Any]:
        return {'kind': _PRUNED, **asdict(self)}

    @classmethod
    def from_line(cls, data: Mapping[str, Any]) -> IndexTombstone:
        return cls(
            id=_require(data, 'id', str), task_id=_require(data, 'task_id', str),
            pruned_at=_require(data, 'pruned_at', str), filed_at=_require(data, 'filed_at', str),
            level=_require(data, 'level', int), category=_require(data, 'category', str),
            severity=_require(data, 'severity', str),
        )


@dataclass(frozen=True)
class UnparsedTombstone:
    """An id pruned from the archive whose record could not be parsed, so no task is known."""

    id: str
    pruned_at: str

    def __post_init__(self) -> None:
        _validate_fields(self)

    def to_line(self) -> dict[str, Any]:
        return {'kind': _PRUNED_UNPARSED, **asdict(self)}

    @classmethod
    def from_line(cls, data: Mapping[str, Any]) -> UnparsedTombstone:
        return cls(id=_require(data, 'id', str), pruned_at=_require(data, 'pruned_at', str))


IndexLine = IndexEntry | IndexTombstone | UnparsedTombstone

_LINE_TYPES: dict[str, type[IndexEntry] | type[IndexTombstone] | type[UnparsedTombstone]] = {
    _FILED: IndexEntry, _PRUNED: IndexTombstone, _PRUNED_UNPARSED: UnparsedTombstone,
}


def _parse_line(raw: bytes) -> IndexLine:
    """Parse one line; any malformation is a ValueError (JSON and UTF-8 decode errors are ValueErrors)."""
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError(f'a line must be a JSON object, got {type(data).__name__}')
    kind = data.get('kind')
    line_type = _LINE_TYPES.get(kind) if isinstance(kind, str) else None
    if line_type is None:
        raise ValueError(f'unknown kind {kind!r}')
    return line_type.from_line(data)


def _encode(line: IndexLine) -> bytes:
    return json.dumps(line.to_line(), separators=(',', ':')).encode() + b'\n'


def _fsync_dir(directory: Path) -> None:
    dir_fd = os.open(str(directory), os.O_RDONLY)
    try:
        durable_fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _append_lines(path: Path, lines: Iterable[IndexLine], *, durable: bool) -> None:
    """Append each line to *path* with one ``O_APPEND`` ``write()``; fsync file then directory when *durable*.

    A file whose last byte is not ``'\\n'`` ends in a crash-torn line, so the
    first write starts with one: the torn line then reads as one malformed
    line instead of swallowing the new one.  A short write raises OSError.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(path), os.O_RDWR | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        size = os.fstat(fd).st_size
        lead = b'\n' if size and os.pread(fd, 1, size - 1) != b'\n' else b''
        for line in lines:
            data = lead + _encode(line)
            lead = b''
            written = os.write(fd, data)
            if written != len(data):
                raise OSError(f'short write to {path}: {written} of {len(data)} bytes')
        if durable:
            durable_fsync(fd)
    finally:
        os.close(fd)
    if durable:
        _fsync_dir(path.parent)


@dataclass(frozen=True)
class TaskIndexRead:
    """One task's index lines: what was filed, and what was pruned, each deduplicated by id."""

    entries: tuple[IndexEntry, ...]
    tombstones: tuple[IndexTombstone, ...]

    @property
    def tombstoned_ids(self) -> frozenset[str]:
        return frozenset(t.id for t in self.tombstones)


@dataclass(frozen=True)
class LandingIndex:
    """The landing index held in *directory*."""

    directory: Path

    def path_for(self, task_id: str) -> Path:
        return self.directory / (encoded_index_name(task_id) + _SUFFIX)

    def append_entry(self, entry: IndexEntry) -> None:
        """Append *entry* to its task's file, not fsync'd: the startup sweep's pass 0 repairs a lost line."""
        _append_lines(self.path_for(entry.task_id), (entry,), durable=False)

    def append_tombstones(self, tombstones: Iterable[IndexTombstone]) -> None:
        """Append each tombstone to its task's file, durably, before the records they name are deleted."""
        by_path: dict[Path, list[IndexTombstone]] = {}
        for tombstone in tombstones:
            by_path.setdefault(self.path_for(tombstone.task_id), []).append(tombstone)
        for path, group in by_path.items():
            _append_lines(path, group, durable=True)

    def append_unparsed_tombstone(self, escalation_id: str, pruned_at: str) -> None:
        """Durably record that *escalation_id* was pruned unparsed, in its own id-named ``u-`` file."""
        stem = _readable_or_hashed(_UNPARSED_PREFIX, escalation_id, _UNPARSED_PREFIX + _HASHED_PREFIX)
        _append_lines(
            self.directory / (stem + _SUFFIX),
            (UnparsedTombstone(id=escalation_id, pruned_at=pruned_at),),
            durable=True,
        )

    def read(self, task_id: str) -> TaskIndexRead:
        """*task_id*'s entries and tombstones; a task with no file reads empty.

        Lines carrying another task_id are dropped, so a hashed name shared by
        two task ids (or a line written into the wrong file) answers only for
        the task asked.  An OSError other than a missing file propagates.
        """
        entries: dict[str, IndexEntry] = {}
        tombstones: dict[str, IndexTombstone] = {}
        for line in self._lines(self.path_for(task_id)):
            if isinstance(line, UnparsedTombstone) or line.task_id != task_id:
                continue
            if isinstance(line, IndexEntry):
                entries.setdefault(line.id, line)
            else:
                tombstones.setdefault(line.id, line)
        return TaskIndexRead(tuple(entries.values()), tuple(tombstones.values()))

    def indexed_ids(self) -> frozenset[str]:
        """Every id with a filed line in any task's file (``u-`` files hold none); empty when no index exists."""
        try:
            paths = sorted(self.directory.iterdir())
        except FileNotFoundError:
            return frozenset()
        ids: set[str] = set()
        for path in paths:
            if path.suffix != _SUFFIX or not path.name.startswith((_TASK_PREFIX, _HASHED_PREFIX)):
                continue
            ids.update(line.id for line in self._lines(path) if isinstance(line, IndexEntry))
        return frozenset(ids)

    @staticmethod
    def _lines(path: Path) -> Iterator[IndexLine]:
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            return
        *complete, tail = data.split(b'\n')
        for lineno, raw in enumerate(complete, 1):
            if not raw.strip():
                continue
            try:
                yield _parse_line(raw)
            except ValueError as e:
                logger.warning('%s:%d: skipping malformed landing-index line: %s', path, lineno, e)
        if tail.strip():
            try:
                yield _parse_line(tail)
            except ValueError:
                logger.debug(
                    '%s: skipping a trailing partial line (%d bytes, a torn append)', path, len(tail),
                )
