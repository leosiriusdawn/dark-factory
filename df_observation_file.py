"""The observation file: what an observed pytest session recorded of each test and each module
load, A7.14 of plans/verify-result-cache-prd-a7-per-test.md.

One file per worker, ``observations-<worker>.jsonl``, in JSON Lines: a header line first, then one
line per finished test or load, in the order they were drained. Each test, wider-fixture phase and
load carries the child processes it started, with the route each started by, whether its trace was
final, and the classified accesses its traced tree made (format 2). The observer
(df_test_observer.py) writes it between tests and the stage-1 report reads it, both through this
module, which imports only the standard library and df_access_classes.
"""
from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Any, TypeAlias, TypeVar

from df_access_classes import Access, Connection, PathAccess, PathAccessKind, Row, UnixSocket

#: The number every reader checks first: a file of any other format is refused, never guessed at.
FORMAT = 2
_PREFIX = 'observations-'
_SUFFIX = '.jsonl'


@dataclass(frozen=True)
class FunctionId:
    """A first-party function: its repository-relative POSIX path, qualified name and def line."""

    path: str
    qualname: str
    firstlineno: int


class Phase(StrEnum):
    SETUP = 'setup'
    TEARDOWN = 'teardown'


@dataclass(frozen=True)
class FixtureWork:
    """One phase of a fixture scoped wider than a test, by pytest's baseid and argname."""

    baseid: str
    argname: str
    scope: str
    phase: Phase


@dataclass(frozen=True)
class DynamicImport:
    """A module a test imported by name, by the name the module itself carries (``os.path``
    gives ``posixpath``), with its repository path when it is first-party."""

    name: str
    path: str | None


@dataclass(frozen=True)
class ModuleOwner:
    """A first-party module, by its repository-relative POSIX path and git's blob id of its file."""

    path: str
    object_id: str | None


@dataclass(frozen=True)
class PackageOwner:
    """A library package, by its top-level import name."""

    name: str


#: Where an access was made: the innermost first-party function, or the module or package a load was of.
Site: TypeAlias = FunctionId | ModuleOwner | PackageOwner


class Outcome(StrEnum):
    PASSED = 'passed'
    FAILED = 'failed'
    SKIPPED = 'skipped'
    UNREPORTED = 'unreported'


@dataclass(frozen=True)
class ObservedAccess:
    """An access, its site, and the row of A7.3 it was classified under (None when the session's
    layout could not be read)."""

    access: Access
    site: Site | None
    row: Row | None


@dataclass(frozen=True)
class UnplacedAccess:
    """A call that could not be made an access, described, with its site and why."""

    described: str
    site: Site | None
    reason: str


class ChildRoute(StrEnum):
    """How a child process started: through subprocess, wrapped by the tracer at
    ``subprocess._fork_exec``, or by a route the tracer cannot wrap."""

    SUBPROCESS = 'subprocess'
    FORK = 'os.fork'
    EXEC = 'os.exec'
    SYSTEM = 'os.system'
    POSIX_SPAWN = 'os.posix_spawn'
    POSIX_SPAWNP = 'os.posix_spawnp'
    FORK_EXEC = '_posixsubprocess.fork_exec'


class ChildTrace(StrEnum):
    """Whether a child's trace was final when its test ended: FINAL; NOT_FINAL while its tracer
    still ran or a traced process had not ended; MISSING when it was wrapped but left no trace
    file; UNTRACED when its route cannot be wrapped or no tracer was available."""

    FINAL = 'final'
    NOT_FINAL = 'not_final'
    MISSING = 'missing'
    UNTRACED = 'untraced'


@dataclass(frozen=True)
class ChildAccess:
    """An access a traced child tree made, the program its process last executed, and its row
    of A7.3 (None when it could not be classified)."""

    access: Access
    program: str | None
    row: Row | None


@dataclass(frozen=True)
class ChildObservation:
    """One child process: its route, the site that started it, its command, whether its trace
    was final, why it was not traced, the accesses of its traced tree, and the trace lines that
    could not be read as an access."""

    route: ChildRoute
    site: Site | None
    command: tuple[str, ...]
    trace: ChildTrace
    reason: str | None
    accesses: tuple[ChildAccess, ...]
    unparsed: tuple[str, ...]

    def __post_init__(self) -> None:
        """A reason says why a child was not traced, so only an untraced child has one; and only
        a child whose trace was read has accesses or unparsed lines."""
        untraced = self.trace is ChildTrace.UNTRACED
        if (self.reason is not None) != untraced:
            must = 'must' if untraced else 'must not'
            raise ValueError(f'a {self.trace.value} child {must} have a reason, got {self.reason!r}')
        if self.trace in (ChildTrace.UNTRACED, ChildTrace.MISSING) and (self.accesses or self.unparsed):
            raise ValueError(
                f'a {self.trace.value} child has no trace to read, got {len(self.accesses)} accesses '
                f'and {len(self.unparsed)} unparsed lines',
            )


@dataclass(frozen=True)
class FixtureObservation:
    """What one phase of a wider fixture ran, accessed and started during a test."""

    functions: frozenset[FunctionId]
    accesses: tuple[ObservedAccess, ...]
    unplaced: tuple[UnplacedAccess, ...]
    children: tuple[ChildObservation, ...]


@dataclass(frozen=True)
class TestObservation:
    """What one test item ran and accessed, by pytest's rootdir-relative node id: its outcome and
    the seconds its phases reported, its own functions, those on other threads' stacks when it
    started, each wider fixture's work done during it, its own accesses, the modules whose loads
    started during it, on any thread, in start order, its dynamic imports and its children."""

    __test__ = False  # pytest never collects a record imported into a test module

    nodeid: str
    outcome: Outcome
    seconds: float
    functions: frozenset[FunctionId]
    thread_functions: frozenset[FunctionId]
    fixtures: Mapping[FixtureWork, FixtureObservation]
    accesses: tuple[ObservedAccess, ...]
    unplaced: tuple[UnplacedAccess, ...]
    loads_started: tuple[str, ...]
    dynamic_imports: tuple[DynamicImport, ...]
    children: tuple[ChildObservation, ...]


#: The triggered_in of a load that happened at collection, when no test item's protocol was open.
COLLECTION = 'collection'


@dataclass(frozen=True)
class LoadObservation:
    """What one load of a module ran, accessed and started, the item it happened in (or
    COLLECTION), and the xdist worker it happened on."""

    owner: ModuleOwner | PackageOwner
    triggered_in: str
    worker: str
    functions: frozenset[FunctionId]
    accesses: tuple[ObservedAccess, ...]
    unplaced: tuple[UnplacedAccess, ...]
    children: tuple[ChildObservation, ...]


@dataclass(frozen=True)
class Header:
    """The session a file is from: its format, its worker, the first-party modules already loaded
    when observation started, why the layout could not be read, if it could not, and why child
    processes were not traced, if they were not."""

    format: int
    worker: str
    loaded_before: frozenset[str]
    layout_failure: str | None
    tracer_failure: str | None


@dataclass(frozen=True)
class ObservationFile:
    """One worker's file read back; *torn_tail* says its last line was cut short and dropped."""

    header: Header
    tests: tuple[TestObservation, ...]
    loads: tuple[LoadObservation, ...]
    torn_tail: bool


class ObservationFileError(ValueError):
    """A file this reader will not read: another format, no header, or a malformed line."""


Record: TypeAlias = TestObservation | LoadObservation


def observation_path(directory: str | os.PathLike[str], worker: str) -> Path:
    return Path(directory) / f'{_PREFIX}{worker}{_SUFFIX}'


class ObservationWriter:
    """Appends records to one worker's file in *directory*, which a relative path names from the
    working directory at construction. It writes FORMAT and refuses a header of any other.

    The first append creates the file, refusing one already there, and writes the header first.
    Each append opens the file, writes its lines until every byte is down and closes it, so no
    descriptor stays open between appends and a kill tears at most the last line. An OSError
    reaches the caller, and so does a write that makes no progress."""

    def __init__(self, directory: str | os.PathLike[str], header: Header) -> None:
        if header.format != FORMAT:
            raise ValueError(f'a header of format {header.format}, but this writer writes format {FORMAT}')
        self.path = observation_path(os.path.abspath(directory), header.worker)
        self._header = header
        self._created = False

    def append(self, records: Iterable[Record]) -> None:
        lines = [_encode_record(record) for record in records]
        flags = os.O_WRONLY | os.O_APPEND
        if not self._created:
            lines.insert(0, _encode_header(self._header))
            flags |= os.O_CREAT | os.O_EXCL
        if not lines:
            return
        descriptor = os.open(self.path, flags, 0o644)
        self._created = True
        try:
            self._write_all(descriptor, ''.join(json.dumps(line) + '\n' for line in lines).encode())
        finally:
            os.close(descriptor)

    def _write_all(self, descriptor: int, data: bytes) -> None:
        remaining = memoryview(data)
        while remaining:
            written = os.write(descriptor, remaining)
            if written <= 0:
                raise OSError(f'{self.path}: a write made no progress with {len(remaining)} of {len(data)} bytes left')
            remaining = remaining[written:]


def read_observation_dir(directory: str | os.PathLike[str]) -> tuple[ObservationFile, ...]:
    """Every worker's file in *directory*, by file name; other files are ignored."""
    paths = sorted(Path(directory).glob(f'{_PREFIX}*{_SUFFIX}'))
    return tuple(read_observation_file(path) for path in paths)


def read_observation_file(path: str | os.PathLike[str]) -> ObservationFile:
    """Reads one worker's file. A last line without its newline was torn by a kill and is
    dropped; another format number, a missing header or any malformed earlier line is refused."""
    data = Path(path).read_bytes()
    *lines, tail = data.split(b'\n')
    if not lines:
        raise ObservationFileError(f'{path}: no complete header line')
    header = _decode_line(path, 1, lines[0], _decode_header)
    tests: list[TestObservation] = []
    loads: list[LoadObservation] = []
    for number, line in enumerate(lines[1:], start=2):
        record = _decode_line(path, number, line, _decode_record)
        if isinstance(record, TestObservation):
            tests.append(record)
        else:
            loads.append(record)
    return ObservationFile(header, tuple(tests), tuple(loads), torn_tail=bool(tail))


_Decoded = TypeVar('_Decoded')


def _decode_line(path: str | os.PathLike[str], number: int, line: bytes, decode: Callable[[Any], _Decoded]) -> _Decoded:
    try:
        return decode(json.loads(line))
    except ObservationFileError as exc:
        raise ObservationFileError(f'{path}: line {number}: {exc}') from None
    except (ValueError, KeyError, TypeError) as exc:
        raise ObservationFileError(f'{path}: line {number}: malformed: {type(exc).__name__}: {exc}') from exc


def _encode_header(header: Header) -> dict[str, Any]:
    return {
        'record': 'header', 'format': header.format, 'worker': header.worker,
        'loaded_before': sorted(header.loaded_before), 'layout_failure': header.layout_failure,
        'tracer_failure': header.tracer_failure,
    }


def _decode_header(line: Any) -> Header:
    if _field(line, 'record', str) != 'header':
        raise ObservationFileError('the first line is not a header')
    format_number = _field(line, 'format', int)
    if format_number != FORMAT:
        raise ObservationFileError(f'format {format_number}, but this reader reads format {FORMAT}')
    return Header(
        format_number, _field(line, 'worker', str), frozenset(_strings(line, 'loaded_before')),
        _optional(line, 'layout_failure', str), _optional(line, 'tracer_failure', str),
    )


def _encode_record(record: Record) -> dict[str, Any]:
    if isinstance(record, TestObservation):
        return {
            'record': 'test', 'nodeid': record.nodeid, 'outcome': record.outcome.value, 'seconds': record.seconds,
            'functions': _encode_functions(record.functions),
            'thread_functions': _encode_functions(record.thread_functions),
            'fixtures': [[_encode_work(work), _encode_fixture(fixture)] for work, fixture in record.fixtures.items()],
            'accesses': [_encode_observed(access) for access in record.accesses],
            'unplaced': [_encode_unplaced(unplaced) for unplaced in record.unplaced],
            'loads_started': list(record.loads_started),
            'dynamic_imports': [{'name': imported.name, 'path': imported.path} for imported in record.dynamic_imports],
            'children': _encode_children(record.children),
        }
    return {
        'record': 'load', 'owner': _encode_site(record.owner), 'triggered_in': record.triggered_in,
        'worker': record.worker, 'functions': _encode_functions(record.functions),
        'accesses': [_encode_observed(access) for access in record.accesses],
        'unplaced': [_encode_unplaced(unplaced) for unplaced in record.unplaced],
        'children': _encode_children(record.children),
    }


def _decode_record(line: Any) -> Record:
    match _field(line, 'record', str):
        case 'test':
            return TestObservation(
                _field(line, 'nodeid', str), Outcome(_field(line, 'outcome', str)), _seconds(line),
                _decode_functions(line, 'functions'), _decode_functions(line, 'thread_functions'),
                MappingProxyType({
                    _decode_work(work): _decode_fixture(fixture) for work, fixture in _pairs(line, 'fixtures')
                }),
                _decode_accesses(line), _decode_unplaced(line), tuple(_strings(line, 'loads_started')),
                tuple(
                    DynamicImport(_field(imported, 'name', str), _optional(imported, 'path', str))
                    for imported in _field(line, 'dynamic_imports', list)
                ),
                _decode_children(line),
            )
        case 'load':
            owner = _decode_site(_field(line, 'owner', dict))
            if not isinstance(owner, (ModuleOwner, PackageOwner)):
                raise ObservationFileError(f'a load is owned by a module or a package, got {owner!r}')
            return LoadObservation(
                owner, _field(line, 'triggered_in', str), _field(line, 'worker', str),
                _decode_functions(line, 'functions'), _decode_accesses(line), _decode_unplaced(line),
                _decode_children(line),
            )
        case other:
            raise ObservationFileError(f'unknown record {other!r}')


def _encode_functions(functions: frozenset[FunctionId]) -> list[list[Any]]:
    ordered = sorted(functions, key=lambda function: (function.path, function.qualname, function.firstlineno))
    return [[function.path, function.qualname, function.firstlineno] for function in ordered]


def _decode_functions(line: Any, key: str) -> frozenset[FunctionId]:
    return frozenset(_decode_function(function) for function in _field(line, key, list))


def _decode_function(function: Any) -> FunctionId:
    path, qualname, firstlineno = _checked(function, list)
    return FunctionId(_checked(path, str), _checked(qualname, str), _checked(firstlineno, int))


def _encode_work(work: FixtureWork) -> dict[str, Any]:
    return {'baseid': work.baseid, 'argname': work.argname, 'scope': work.scope, 'phase': work.phase.value}


def _decode_work(work: Any) -> FixtureWork:
    return FixtureWork(
        _field(work, 'baseid', str), _field(work, 'argname', str), _field(work, 'scope', str),
        Phase(_field(work, 'phase', str)),
    )


def _encode_fixture(fixture: FixtureObservation) -> dict[str, Any]:
    return {
        'functions': _encode_functions(fixture.functions),
        'accesses': [_encode_observed(access) for access in fixture.accesses],
        'unplaced': [_encode_unplaced(unplaced) for unplaced in fixture.unplaced],
        'children': _encode_children(fixture.children),
    }


def _decode_fixture(fixture: Any) -> FixtureObservation:
    return FixtureObservation(
        _decode_functions(fixture, 'functions'), _decode_accesses(fixture), _decode_unplaced(fixture),
        _decode_children(fixture),
    )


def _encode_children(children: tuple[ChildObservation, ...]) -> list[dict[str, Any]]:
    return [
        {
            'route': child.route.value, 'site': _encode_optional_site(child.site), 'command': list(child.command),
            'trace': child.trace.value, 'reason': child.reason,
            'accesses': [_encode_child_access(access) for access in child.accesses], 'unparsed': list(child.unparsed),
        }
        for child in children
    ]


def _decode_children(holder: Any) -> tuple[ChildObservation, ...]:
    return tuple(_decode_child(child) for child in _field(holder, 'children', list))


def _decode_child(child: Any) -> ChildObservation:
    return ChildObservation(
        _enum(ChildRoute, _field(child, 'route', str)), _decode_optional_site(child), tuple(_strings(child, 'command')),
        _enum(ChildTrace, _field(child, 'trace', str)), _optional(child, 'reason', str),
        tuple(_decode_child_access(access) for access in _field(child, 'accesses', list)),
        tuple(_strings(child, 'unparsed')),
    )


def _encode_child_access(child_access: ChildAccess) -> dict[str, Any]:
    return {
        'access': _encode_access(child_access.access), 'program': child_access.program,
        'row': None if child_access.row is None else child_access.row.name,
    }


def _decode_child_access(child_access: Any) -> ChildAccess:
    row = _optional(child_access, 'row', str)
    return ChildAccess(
        _decode_access(_field(child_access, 'access', dict)), _optional(child_access, 'program', str),
        None if row is None else Row[row],
    )


def _encode_observed(observed: ObservedAccess) -> dict[str, Any]:
    return {
        'access': _encode_access(observed.access), 'site': _encode_optional_site(observed.site),
        'row': None if observed.row is None else observed.row.name,
    }


def _decode_accesses(line: Any) -> tuple[ObservedAccess, ...]:
    return tuple(_decode_observed(observed) for observed in _field(line, 'accesses', list))


def _decode_observed(observed: Any) -> ObservedAccess:
    row = _optional(observed, 'row', str)
    return ObservedAccess(
        _decode_access(_field(observed, 'access', dict)), _decode_optional_site(observed),
        None if row is None else Row[row],
    )


def _encode_access(access: Access) -> dict[str, Any]:
    match access:
        case PathAccess():
            return {'type': 'path', 'path': str(access.path), 'kind': access.kind.value, 'found': access.found}
        case Connection():
            return {'type': 'connection', 'host': access.host, 'port': access.port}
        case UnixSocket():
            return {'type': 'unix', 'path': None if access.path is None else str(access.path)}


def _decode_access(access: Any) -> Access:
    match _field(access, 'type', str):
        case 'path':
            return PathAccess(
                PurePosixPath(_field(access, 'path', str)), PathAccessKind(_field(access, 'kind', str)),
                _field(access, 'found', bool),
            )
        case 'connection':
            return Connection(_field(access, 'host', str), _field(access, 'port', int))
        case 'unix':
            path = _optional(access, 'path', str)
            return UnixSocket(None if path is None else PurePosixPath(path))
        case other:
            raise ObservationFileError(f'unknown access type {other!r}')


def _encode_unplaced(unplaced: UnplacedAccess) -> dict[str, Any]:
    return {'described': unplaced.described, 'site': _encode_optional_site(unplaced.site), 'reason': unplaced.reason}


def _decode_unplaced(line: Any) -> tuple[UnplacedAccess, ...]:
    return tuple(
        UnplacedAccess(_field(unplaced, 'described', str), _decode_optional_site(unplaced), _field(unplaced, 'reason', str))
        for unplaced in _field(line, 'unplaced', list)
    )


def _encode_optional_site(site: Site | None) -> dict[str, Any] | None:
    return None if site is None else _encode_site(site)


def _encode_site(site: Site) -> dict[str, Any]:
    match site:
        case FunctionId():
            return {'type': 'function', 'path': site.path, 'qualname': site.qualname, 'firstlineno': site.firstlineno}
        case ModuleOwner():
            return {'type': 'module', 'path': site.path, 'object_id': site.object_id}
        case PackageOwner():
            return {'type': 'package', 'name': site.name}


def _decode_optional_site(holder: Any) -> Site | None:
    site = _optional(holder, 'site', dict)
    return None if site is None else _decode_site(site)


def _decode_site(site: Any) -> Site:
    match _field(site, 'type', str):
        case 'function':
            return FunctionId(_field(site, 'path', str), _field(site, 'qualname', str), _field(site, 'firstlineno', int))
        case 'module':
            return ModuleOwner(_field(site, 'path', str), _optional(site, 'object_id', str))
        case 'package':
            return PackageOwner(_field(site, 'name', str))
        case other:
            raise ObservationFileError(f'unknown site type {other!r}')


_Value = TypeVar('_Value')
_Member = TypeVar('_Member', bound=StrEnum)


def _enum(kind: type[_Member], value: str) -> _Member:
    try:
        return kind(value)
    except ValueError:
        raise ObservationFileError(f'unknown {kind.__name__} {value!r}') from None


def _checked(value: Any, kind: type[_Value]) -> _Value:
    """*value* when it is a *kind*; a bool is not taken for an int."""
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise ObservationFileError(f'expected {kind.__name__}, got {value!r}')
    return value


def _field(holder: Any, key: str, kind: type[_Value]) -> _Value:
    return _checked(_checked(holder, dict)[key], kind)


def _optional(holder: Any, key: str, kind: type[_Value]) -> _Value | None:
    value = _checked(holder, dict)[key]
    return None if value is None else _checked(value, kind)


def _strings(holder: Any, key: str) -> list[str]:
    return [_checked(value, str) for value in _field(holder, key, list)]


def _pairs(holder: Any, key: str) -> list[tuple[Any, Any]]:
    pairs: list[tuple[Any, Any]] = []
    for pair in _field(holder, key, list):
        first, second = _checked(pair, list)
        pairs.append((first, second))
    return pairs


def _seconds(line: Any) -> float:
    seconds = _checked(line, dict)['seconds']
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        raise ObservationFileError(f'seconds must be a number, got {seconds!r}')
    return float(seconds)
