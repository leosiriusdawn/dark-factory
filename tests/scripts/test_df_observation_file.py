"""The observation file (``df_observation_file``): A7.14 of plans/verify-result-cache-prd-a7-per-test.md.

Every case drives the module's public seam on plain values in a temporary directory: no git,
no subprocess and no pytest session.
"""
from __future__ import annotations

import json
import os
from collections.abc import Callable
from pathlib import Path, PurePosixPath
from types import MappingProxyType

import pytest

from df_access_classes import Connection, PathAccess, PathAccessKind, Row, UnixSocket
from df_observation_file import (
    COLLECTION,
    FORMAT,
    ChildAccess,
    ChildObservation,
    ChildRoute,
    ChildTrace,
    DynamicImport,
    FixtureObservation,
    FixtureWork,
    FunctionId,
    Header,
    LoadObservation,
    ModuleOwner,
    ObservationFileError,
    ObservationWriter,
    ObservedAccess,
    Outcome,
    PackageOwner,
    Phase,
    TestObservation,
    UnplacedAccess,
    observation_path,
    read_observation_dir,
    read_observation_file,
)

P = PurePosixPath

HELPER = FunctionId('pkg/helpers.py', 'read_it', 3)
MODULE = ModuleOwner('pkg/mod.py', 'a' * 40)
UNHASHED_MODULE = ModuleOwner('pkg/gone.py', None)
PACKAGE = PackageOwner('yaml')

EVERY_ACCESS = tuple(
    PathAccess(P('/repo/pkg') / f'{kind.value}-{found}', kind, found)
    for kind in PathAccessKind
    for found in (True, False)
) + (Connection('127.0.0.1', 8080), UnixSocket(P('/tmp/x/socket')), UnixSocket(None))

ACCESSES = tuple(
    ObservedAccess(access, site, row)
    for access, site, row in zip(
        EVERY_ACCESS,
        (HELPER, MODULE, PACKAGE, None, HELPER, UNHASHED_MODULE, HELPER, None, MODULE),
        (Row.TRACKED_FILE, None, Row.TRACKED_DIRECTORY_LISTING, Row.ABSENT_IN_CHECKOUT, None, Row.SCRATCH,
         Row.OWN_LOOPBACK_PORT, Row.OWN_UNIX_SOCKET, Row.OTHER_CONNECTION),
        strict=True,
    )
)
UNPLACED = (
    UnplacedAccess('Read relative path data.txt', HELPER, 'FileNotFoundError: no working directory'),
    UnplacedAccess('Connect family AF_PACKET', None, 'not a path or an internet or unix address'),
)

CHILDREN = (
    ChildObservation(
        route=ChildRoute.SUBPROCESS, site=HELPER, command=('sh', 'run.sh', 'data.txt'), trace=ChildTrace.FINAL,
        reason=None,
        accesses=(
            ChildAccess(PathAccess(P('/repo/data.txt'), PathAccessKind.READ, True), '/usr/bin/cat', Row.TRACKED_FILE),
            ChildAccess(Connection('127.0.0.1', 5432), None, None),
        ),
        unparsed=('12 openat(AT_FDCWD, "/repo/tru"..., O_RDONLY) = 3',),
    ),
    ChildObservation(
        route=ChildRoute.FORK, site=MODULE, command=(), trace=ChildTrace.UNTRACED,
        reason='route os.fork cannot be wrapped by the tracer', accesses=(), unparsed=(),
    ),
    ChildObservation(
        route=ChildRoute.SUBPROCESS, site=None, command=('sleep', '30'), trace=ChildTrace.NOT_FINAL, reason=None,
        accesses=(ChildAccess(UnixSocket(None), '/usr/bin/sleep', Row.OTHER_CONNECTION),), unparsed=(),
    ),
    ChildObservation(
        route=ChildRoute.SUBPROCESS, site=HELPER, command=('true',), trace=ChildTrace.MISSING, reason=None,
        accesses=(), unparsed=(),
    ),
)

SETUP = FixtureWork('tests/conftest.py', 'database', 'session', Phase.SETUP)
TEARDOWN = FixtureWork('tests/conftest.py', 'database', 'session', Phase.TEARDOWN)

TESTS = tuple(
    TestObservation(
        nodeid=f'tests/test_a.py::test_{outcome.value}',
        outcome=outcome,
        seconds=0.125 + index,
        functions=frozenset({HELPER, FunctionId('tests/test_a.py', f'test_{outcome.value}', 10 + index)}),
        thread_functions=frozenset({FunctionId('pkg/worker.py', 'Worker.run', 7)}),
        fixtures=MappingProxyType({
            SETUP: FixtureObservation(frozenset({FunctionId('tests/conftest.py', 'database', 5)}), ACCESSES[:2],
                                      UNPLACED[:1], CHILDREN[2:]),
            TEARDOWN: FixtureObservation(frozenset(), ACCESSES[2:3], (), ()),
        }),
        accesses=ACCESSES,
        unplaced=UNPLACED,
        loads_started=('pkg.mod', 'yaml'),
        dynamic_imports=(DynamicImport('pkg.plugin', 'pkg/plugin.py'), DynamicImport('posixpath', None)),
        children=CHILDREN[index % 2:],
    )
    for index, outcome in enumerate(Outcome)
)
LOADS = (
    LoadObservation(MODULE, COLLECTION, 'gw0', frozenset({FunctionId('pkg/mod.py', '<module>', 1)}),
                    (ObservedAccess(EVERY_ACCESS[2], MODULE, Row.TRACKED_DIRECTORY_LISTING),), (), CHILDREN[1:2]),
    LoadObservation(UNHASHED_MODULE, TESTS[0].nodeid, 'gw0', frozenset(), (), UNPLACED[1:], ()),
    LoadObservation(PACKAGE, TESTS[1].nodeid, 'gw0', frozenset(), (ObservedAccess(EVERY_ACCESS[0], PACKAGE, None),),
                    (), CHILDREN[:1]),
)
HEADER = Header(
    FORMAT, 'gw0', frozenset({'conftest.py', 'pkg/__init__.py'}), 'git ls-files exited 128',
    'strace -DD --seccomp-bpf exited 1: ptrace(PTRACE_TRACEME): Operation not permitted',
)


def _write(directory: Path, header: Header = HEADER) -> Path:
    writer = ObservationWriter(directory, header)
    writer.append((LOADS[0], TESTS[0], TESTS[1]))
    writer.append((*TESTS[2:], *LOADS[1:]))
    return observation_path(directory, header.worker)


def test_a_written_file_reads_back_equal_and_in_order(tmp_path: Path) -> None:
    observed = read_observation_file(_write(tmp_path))

    assert observed.header == HEADER
    assert observed.header.format == FORMAT
    assert observed.tests == TESTS
    assert observed.loads == LOADS
    assert observed.torn_tail is False


def test_a_header_without_a_layout_or_tracer_failure_reads_back(tmp_path: Path) -> None:
    header = Header(FORMAT, 'master', frozenset(), None, None)

    observed = read_observation_file(_write(tmp_path, header))

    assert observed.header == header


def test_every_child_reads_back_with_its_route_site_command_trace_and_unparsed_lines(tmp_path: Path) -> None:
    observed = read_observation_file(_write(tmp_path))

    children = [
        *(child for test in observed.tests for child in test.children),
        *(child for test in observed.tests for fixture in test.fixtures.values() for child in fixture.children),
        *(child for load in observed.loads for child in load.children),
    ]
    assert set(children) == set(CHILDREN)
    assert {child.trace for child in children} == set(ChildTrace)
    assert [child.command for child in observed.tests[0].children] == [child.command for child in CHILDREN]
    assert observed.tests[0].children[0].unparsed == CHILDREN[0].unparsed
    assert observed.header.tracer_failure == HEADER.tracer_failure


def test_a_file_of_the_format_before_children_is_refused_naming_both_formats(tmp_path: Path) -> None:
    path = _write(tmp_path)
    lines = path.read_text(encoding='utf-8').splitlines(keepends=True)
    header = json.loads(lines[0])
    header['format'] = 1
    path.write_text(json.dumps(header) + '\n' + ''.join(lines[1:]), encoding='utf-8')

    with pytest.raises(ObservationFileError) as refused:
        read_observation_file(path)

    assert FORMAT == 2
    assert 'format 1' in str(refused.value) and 'format 2' in str(refused.value)


@pytest.mark.parametrize(('key', 'value'), [('route', 'os.vfork'), ('trace', 'half_final')])
def test_an_unknown_child_route_or_trace_is_refused_naming_its_line(tmp_path: Path, key: str, value: str) -> None:
    path = observation_path(tmp_path, HEADER.worker)
    ObservationWriter(tmp_path, HEADER).append(LOADS[2:])
    header, load = (json.loads(line) for line in path.read_text(encoding='utf-8').splitlines())
    load['children'][0][key] = value
    path.write_text(_lines(header, load), encoding='utf-8')

    with pytest.raises(ObservationFileError, match='line 2') as refused:
        read_observation_file(path)

    assert value in str(refused.value)


_READ_ACCESS = ChildAccess(PathAccess(P('/repo/data.txt'), PathAccessKind.READ, True), '/usr/bin/cat', None)


@pytest.mark.parametrize(('trace', 'reason', 'accesses', 'unparsed', 'refusal'), [
    (ChildTrace.UNTRACED, None, (), (), 'must have a reason'),
    (ChildTrace.FINAL, 'why', (), (), 'must not have a reason'),
    (ChildTrace.MISSING, 'why', (), (), 'must not have a reason'),
    (ChildTrace.UNTRACED, 'why', (_READ_ACCESS,), (), 'no trace to read'),
    (ChildTrace.MISSING, None, (), ('1 openat(',), 'no trace to read'),
], ids=['untraced-without-reason', 'final-with-reason', 'missing-with-reason', 'untraced-with-accesses',
        'missing-with-unparsed'])
def test_a_child_whose_trace_reason_and_accesses_disagree_is_refused_naming_them(
    trace: ChildTrace, reason: str | None, accesses: tuple[ChildAccess, ...], unparsed: tuple[str, ...], refusal: str,
) -> None:
    with pytest.raises(ValueError, match=refusal) as refused:
        ChildObservation(ChildRoute.SUBPROCESS, None, ('true',), trace, reason, accesses, unparsed)

    assert trace.value in str(refused.value)


def test_a_child_whose_reason_disagrees_with_its_trace_is_refused_on_reading_naming_its_line(tmp_path: Path) -> None:
    path = observation_path(tmp_path, HEADER.worker)
    ObservationWriter(tmp_path, HEADER).append(LOADS[2:])
    header, load = (json.loads(line) for line in path.read_text(encoding='utf-8').splitlines())
    assert load['children'][0]['trace'] == ChildTrace.FINAL.value
    load['children'][0]['reason'] = 'why'
    path.write_text(_lines(header, load), encoding='utf-8')

    with pytest.raises(ObservationFileError, match='line 2') as refused:
        read_observation_file(path)

    assert 'must not have a reason' in str(refused.value)


def test_the_file_is_named_for_its_worker(tmp_path: Path) -> None:
    assert observation_path(tmp_path, 'gw3') == tmp_path / 'observations-gw3.jsonl'


def test_a_load_at_collection_is_written_with_the_collection_sentinel(tmp_path: Path) -> None:
    path = _write(tmp_path)
    lines = path.read_text(encoding='utf-8').splitlines()

    assert json.loads(lines[1])['triggered_in'] == 'collection'
    assert read_observation_file(path).loads[0].triggered_in == COLLECTION


def test_another_format_number_is_refused_naming_the_file_and_both_numbers(tmp_path: Path) -> None:
    path = _write(tmp_path)
    lines = path.read_text(encoding='utf-8').splitlines(keepends=True)
    header = json.loads(lines[0])
    header['format'] = FORMAT + 41
    path.write_text(json.dumps(header) + '\n' + ''.join(lines[1:]), encoding='utf-8')

    with pytest.raises(ObservationFileError) as refused:
        read_observation_file(path)

    message = str(refused.value)
    assert str(path) in message
    assert str(FORMAT + 41) in message and str(FORMAT) in message


def test_a_torn_last_line_loses_that_record_only(tmp_path: Path) -> None:
    path = _write(tmp_path)
    whole = path.read_bytes()
    with path.open('ab') as torn:
        torn.write(b'{"record": "test", "nodeid": "tests/test_a.py::test_kil')

    observed = read_observation_file(path)

    assert observed.torn_tail is True
    assert observed.tests == TESTS
    assert observed.loads == LOADS
    assert path.read_bytes().startswith(whole)


def test_a_malformed_line_before_a_good_one_is_refused_naming_its_line(tmp_path: Path) -> None:
    path = _write(tmp_path)
    lines = path.read_text(encoding='utf-8').splitlines(keepends=True)
    path.write_text(''.join([lines[0], lines[1], '{"record": "test", "nodeid": 7}\n', *lines[2:]]), encoding='utf-8')

    with pytest.raises(ObservationFileError, match='line 3'):
        read_observation_file(path)


def _one_load_lines(directory: Path) -> tuple[dict[str, object], dict[str, object]]:
    path = observation_path(directory, HEADER.worker)
    ObservationWriter(directory, HEADER).append(LOADS[:1])
    header, load = (json.loads(line) for line in path.read_text(encoding='utf-8').splitlines())
    path.unlink()
    return header, load


def _lines(*lines: dict[str, object]) -> str:
    return ''.join(json.dumps(line) + '\n' for line in lines)


@pytest.mark.parametrize(('shape', 'named'), [
    pytest.param(lambda header, load: '', 'no complete header line', id='empty'),
    pytest.param(lambda header, load: json.dumps(header), 'no complete header line', id='torn-header'),
    pytest.param(lambda header, load: _lines(load), 'not a header', id='first-line-not-a-header'),
    pytest.param(lambda header, load: _lines(header, {**load, 'record': 'teardown'}), 'unknown record',
                 id='unknown-record'),
    pytest.param(
        lambda header, load: _lines(header, {**load, 'owner': {
            'type': 'function', 'path': 'pkg/mod.py', 'qualname': 'f', 'firstlineno': 1,
        }}),
        'owned by a module or a package', id='load-owned-by-a-function',
    ),
])
def test_a_malformed_shape_is_refused_naming_the_file(
    tmp_path: Path, shape: Callable[[dict[str, object], dict[str, object]], str], named: str,
) -> None:
    path = tmp_path / 'observations-gw0.jsonl'
    path.write_text(shape(*_one_load_lines(tmp_path)), encoding='utf-8')

    with pytest.raises(ObservationFileError) as refused:
        read_observation_file(path)

    assert str(path) in str(refused.value)
    assert named in str(refused.value)


def test_a_writer_refuses_a_header_of_another_format_and_writes_nothing(tmp_path: Path) -> None:
    with pytest.raises(ValueError) as refused:
        ObservationWriter(tmp_path, Header(FORMAT + 41, 'gw0', frozenset(), None, None))

    assert str(FORMAT + 41) in str(refused.value) and str(FORMAT) in str(refused.value)
    assert list(tmp_path.iterdir()) == []


def test_a_relative_directory_stays_where_it_was_when_the_working_directory_moves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / 'observations').mkdir()
    (tmp_path / 'elsewhere').mkdir()
    monkeypatch.chdir(tmp_path)
    writer = ObservationWriter(Path('observations'), HEADER)
    writer.append(TESTS[:1])
    monkeypatch.chdir(tmp_path / 'elsewhere')
    writer.append(TESTS[1:2])

    assert writer.path.is_absolute()
    assert read_observation_file(observation_path(tmp_path / 'observations', HEADER.worker)).tests == TESTS[:2]
    assert list((tmp_path / 'elsewhere').iterdir()) == []


def _writes_into(path: Path, write: Callable[[int, bytes], int]) -> Callable[[int, bytes], int]:
    """os.write, except that a write into *path* goes through *write*."""
    real_write = os.write

    def writing(descriptor: int, data: bytes) -> int:
        if path.exists() and os.path.samestat(os.fstat(descriptor), os.stat(path)):
            return write(descriptor, data)
        return real_write(descriptor, data)

    return writing


def test_short_writes_still_append_every_line_whole(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real_write = os.write
    sizes: list[int] = []

    def seven_bytes_at_a_time(descriptor: int, data: bytes) -> int:
        written = real_write(descriptor, bytes(data[:7]))
        sizes.append(written)
        return written

    path = observation_path(tmp_path, HEADER.worker)
    monkeypatch.setattr(os, 'write', _writes_into(path, seven_bytes_at_a_time))
    _write(tmp_path)
    monkeypatch.undo()

    assert len(sizes) > 2
    observed = read_observation_file(path)
    assert (observed.tests, observed.loads, observed.torn_tail) == (TESTS, LOADS, False)


def test_a_write_that_makes_no_progress_raises_naming_the_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = observation_path(tmp_path, HEADER.worker)
    monkeypatch.setattr(os, 'write', _writes_into(path, lambda descriptor, data: 0))

    with pytest.raises(OSError) as refused:
        ObservationWriter(tmp_path, HEADER).append(TESTS[:1])

    monkeypatch.undo()
    assert str(path) in str(refused.value)


def test_a_second_writer_for_the_same_worker_refuses_and_leaves_the_first_file(tmp_path: Path) -> None:
    path = _write(tmp_path)
    first = path.read_bytes()

    with pytest.raises(FileExistsError):
        ObservationWriter(tmp_path, HEADER).append(TESTS[:1])

    assert path.read_bytes() == first


def test_a_directory_reads_as_one_file_per_worker_ignoring_other_files(tmp_path: Path) -> None:
    for worker in ('gw0', 'gw1'):
        ObservationWriter(tmp_path, Header(FORMAT, worker, frozenset(), None, None)).append(TESTS[:1])
    (tmp_path / 'notes.txt').write_text('not an observation file\n', encoding='utf-8')
    (tmp_path / 'observations-gw2.json').write_text('{}\n', encoding='utf-8')

    observed = read_observation_dir(tmp_path)

    assert sorted(file.header.worker for file in observed) == ['gw0', 'gw1']
    assert all(file.tests == TESTS[:1] for file in observed)
