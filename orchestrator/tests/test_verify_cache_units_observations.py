"""The test-unit cache's observations (``verify_cache.units.observations``): the observation table of A8.4 in
plans/verify-result-cache-prd-a8-recorded-runs.md, and the answer each of its kinds is stored with.

Small cases on tmp_path only: the askers read real files there, and no process is spawned. observe()
is given UnitTrace values built here, over a checkout that is a plain directory with its TrackedTree
written in the test, so no git is needed.
"""
from __future__ import annotations

import importlib.util
import os
import py_compile
import time
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from df_access_classes import Connection, PathAccessKind, TrackedTree
from df_child_trace import GivenAccess, GivenConnection, GivenSocket
from df_child_trace_writes import UnitTrace, Write

from orchestrator.verify_cache.units import observations
from orchestrator.verify_cache.units.documents import (
    NotRecordedReason,
    Observation,
    ObservationKind,
)

K = ObservationKind


def _asked(kind: ObservationKind, path: Path, asker: observations.Asker | None = None) -> observations.Asked:
    asked = (asker or observations.Asker(object_format='sha1')).ask(kind, str(path))
    assert isinstance(asked, observations.Asked), asked
    return asked


def _answer(kind: ObservationKind, path: Path) -> str:
    return _asked(kind, path).answer


def _file(path: Path, content: bytes, mode: int = 0o644) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    path.chmod(mode)
    return path


class TestTracked:
    def test_the_answer_carries_the_git_blob_id_of_the_bytes(self, tmp_path: Path) -> None:
        tracked = _file(tmp_path / 'hello.txt', b'hello\n')

        assert 'ce013625030ba8dba906f756967f9e9ca394464a' in _answer(K.TRACKED, tracked)

    def test_the_exec_bit_alone_changes_the_answer(self, tmp_path: Path) -> None:
        tracked = _file(tmp_path / 'run.sh', b'hello\n')
        before = _answer(K.TRACKED, tracked)

        tracked.chmod(0o755)

        assert _answer(K.TRACKED, tracked) != before


class TestFile:
    def test_content_and_permission_bits_each_change_the_answer(self, tmp_path: Path) -> None:
        host = _file(tmp_path / 'lib.so', b'one')
        first = _answer(K.FILE, host)
        host.chmod(0o600)
        second = _answer(K.FILE, host)
        host.write_bytes(b'two')

        assert len({first, second, _answer(K.FILE, host)}) == 3

    def test_the_same_content_behind_a_retargeted_link_is_another_answer(self, tmp_path: Path) -> None:
        _file(tmp_path / 'a.so', b'same')
        _file(tmp_path / 'b.so', b'same')
        link = tmp_path / 'lib.so'
        link.symlink_to('a.so')
        before = _answer(K.FILE, link)

        link.unlink()
        link.symlink_to('b.so')

        assert _answer(K.FILE, link) != before

    def test_its_change_time_is_the_newest_of_the_link_and_the_target(self, tmp_path: Path) -> None:
        target = _file(tmp_path / 'a.so', b'same')
        link = tmp_path / 'lib.so'
        link.symlink_to('a.so')
        target.chmod(0o600)

        asked = _asked(K.FILE, link)

        assert asked.changed_at_ns == max(os.lstat(link).st_ctime_ns, os.stat(target).st_ctime_ns)


class TestAsked:
    def test_of_a_probed_file_only_its_type_and_bits_count_not_its_content(self, tmp_path: Path) -> None:
        probed = _file(tmp_path / 'tool', b'one')
        before = _answer(K.ASKED, probed)
        probed.write_bytes(b'two, longer')
        rewritten = _answer(K.ASKED, probed)

        probed.chmod(0o755)

        assert rewritten == before
        assert _answer(K.ASKED, probed) != before

    def test_a_dangling_link_answers_its_target_and_the_followed_error(self, tmp_path: Path) -> None:
        link = tmp_path / 'link'
        link.symlink_to('nowhere-at-all')

        answer = _answer(K.ASKED, link)

        assert 'nowhere-at-all' in answer and 'ENOENT' in answer


class TestAbsent:
    def test_an_absent_path_answers_absence_and_a_present_one_does_not(self, tmp_path: Path) -> None:
        path = tmp_path / 'later'
        absent = _asked(K.ABSENT, path)

        _file(path, b'')

        assert absent.answer == observations.ABSENCE
        assert _answer(K.ABSENT, path) != observations.ABSENCE


class TestDirectory:
    def test_a_new_entry_changes_the_answer(self, tmp_path: Path) -> None:
        listed = tmp_path / 'dir'
        _file(listed / 'a', b'')
        before = _answer(K.DIRECTORY, listed)

        _file(listed / 'b', b'')

        assert _answer(K.DIRECTORY, listed) != before

    def test_an_entry_changing_type_changes_the_answer(self, tmp_path: Path) -> None:
        listed = tmp_path / 'dir'
        _file(listed / 'a', b'')
        before = _answer(K.DIRECTORY, listed)

        (listed / 'a').unlink()
        (listed / 'a').mkdir()

        assert _answer(K.DIRECTORY, listed) != before


def _compiled(source: Path) -> Path:
    cached = Path(importlib.util.cache_from_source(str(source)))
    py_compile.compile(str(source), cfile=str(cached), doraise=True)
    return cached


class TestBytecode:
    def test_the_answer_covers_the_bytecode_and_its_source(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        before = _answer(K.BYTECODE, cached)

        cached.write_bytes(cached.read_bytes() + b'\0')

        assert _answer(K.BYTECODE, cached) != before

    def test_a_source_edited_to_the_same_size_and_time_changes_the_answer(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        before = _answer(K.BYTECODE, cached)
        times = os.stat(source)

        source.write_bytes(b'VALUE = 2\n')
        os.utime(source, ns=(times.st_atime_ns, times.st_mtime_ns))

        assert os.stat(source).st_mtime_ns == times.st_mtime_ns and os.stat(source).st_size == times.st_size
        assert _answer(K.BYTECODE, cached) != before

    def test_bytecode_without_its_source_is_not_askable_naming_the_source(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        source.unlink()

        asked = observations.Asker(object_format='sha1').ask(K.BYTECODE, str(cached))

        assert isinstance(asked, observations.NotAskable), asked
        assert asked.reason is NotRecordedReason.NO_BYTECODE_SOURCE
        assert str(source) in asked.detail


class TestDevice:
    def test_a_fifo_answers_its_type(self, tmp_path: Path) -> None:
        fifo = tmp_path / 'pipe'
        os.mkfifo(fifo)

        assert 'fifo' in _answer(K.DEVICE, fifo)


class TestMemo:
    def test_a_file_rewritten_between_two_asks_gets_a_new_answer(self, tmp_path: Path) -> None:
        asker = observations.Asker(object_format='sha1')
        host = _file(tmp_path / 'lib.so', b'aaaa')
        before = _asked(K.FILE, host, asker).answer

        host.write_bytes(b'bbbb')

        assert _asked(K.FILE, host, asker).answer != before

    def test_two_names_of_one_inode_keep_their_own_real_paths(self, tmp_path: Path) -> None:
        asker = observations.Asker(object_format='sha1')
        first = _file(tmp_path / 'one.so', b'shared')
        second = tmp_path / 'two.so'
        os.link(first, second)

        assert _asked(K.FILE, first, asker).answer != _asked(K.FILE, second, asker).answer


# --- the observation table: observe() over one unit's trace ----------------------------------------

R = NotRecordedReason
_TRACED_PID = 100


@dataclass(frozen=True)
class _Scene:
    """A checkout (a plain directory, its TrackedTree written here), a host directory outside it,
    a git store and the unit's temp dir, all made before the unit started."""

    root: Path
    host: Path
    git_store: Path
    unit_temp: Path
    tree: TrackedTree
    started_ns: int


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    root = tmp_path / 'w'
    for tracked in ('data.txt', 'sub/f2', 'listed/a', 'pkg/mod.py'):
        _file(root / tracked, b'VALUE = 1\n')
    _compiled(root / 'pkg' / 'mod.py')
    _file(root / 'untracked.txt', b'mine')
    _file(root / 'target' / 'out.bin', b'\x7fELF')
    host = tmp_path / 'host'
    _file(host / 'tool', b'#!/bin/sh\n', 0o755)
    git_store = tmp_path / 'main.git'
    _file(git_store / 'HEAD', b'ref: refs/heads/main\n')
    unit_temp = tmp_path / 'unit-tmp'
    _file(unit_temp / 'scratch', b'')
    tree = TrackedTree(frozenset(PurePosixPath(p) for p in ('data.txt', 'sub/f2', 'listed/a', 'pkg/mod.py')), frozenset())
    return _Scene(root, host, git_store, unit_temp, tree, time.time_ns())


def _access(kind: PathAccessKind, path: Path | str, *, found: bool = True, resolved: Path | str | None = None,
            error: str | None = None) -> GivenAccess:
    return GivenAccess(str(path), kind, found, None if resolved is None else str(resolved), error, None)


def _read(path: Path | str, **given: Any) -> GivenAccess:
    return _access(PathAccessKind.READ, path, **given)


def _probe(path: Path | str, **given: Any) -> GivenAccess:
    return _access(PathAccessKind.PROBE, path, **given)


def _absent(path: Path | str) -> GivenAccess:
    return _probe(path, found=False, error='ENOENT')


def _trace(*accesses: GivenAccess, connections: tuple[GivenConnection, ...] = (), writes: tuple[Write, ...] = (),
           bound_ports: frozenset[int] = frozenset(), unparsed: tuple[str, ...] = ()) -> UnitTrace:
    pids = frozenset({_TRACED_PID})
    return UnitTrace(accesses, connections, writes, bound_ports, pids, pids, unparsed)


def _observe(scene: _Scene, trace: UnitTrace, **context: Any) -> observations.ObservedUnit:
    fields: dict[str, Any] = {
        'root': PurePosixPath(scene.root), 'git_common_dir': PurePosixPath(scene.git_store), 'tree': scene.tree,
        'unit_temp': PurePosixPath(scene.unit_temp), 'started_ns': scene.started_ns, 'outputs': frozenset(),
        'ignore': (), 'second_roots': (),
    }
    fields.update(context)
    return observations.observe(trace, observations.UnitContext(**fields), observations.Asker(object_format='sha1'))


def _stored(observed: observations.ObservedUnit) -> list[tuple[ObservationKind, str]]:
    return [(observation.kind, observation.path) for observation in observed.observations]


def _recordable(observed: observations.ObservedUnit) -> None:
    assert observed.reasons == frozenset(), observed
    assert observed.live == () and observed.writes == (), observed


class TestObservedKinds:
    def test_a_tracked_read_is_tracked_under_its_repo_relative_path_with_the_askers_answer(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.root / 'data.txt')))

        _recordable(observed)
        assert observed.observations == (
            Observation(K.TRACKED, 'data.txt', _answer(K.TRACKED, scene.root / 'data.txt')),
        )

    def test_an_untracked_read_and_a_target_read_are_files(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.root / 'untracked.txt'), _read(scene.root / 'target/out.bin')))

        _recordable(observed)
        assert _stored(observed) == [(K.FILE, 'target/out.bin'), (K.FILE, 'untracked.txt')]

    def test_a_host_read_or_exec_is_a_file_under_its_absolute_path(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.host / 'tool')))

        _recordable(observed)
        assert _stored(observed) == [(K.FILE, str(scene.host / 'tool'))]

    def test_a_found_probe_is_asked(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_probe(scene.root / 'data.txt'), _probe(scene.host / 'tool')))

        _recordable(observed)
        assert _stored(observed) == [(K.ASKED, str(scene.host / 'tool')), (K.ASKED, 'data.txt')]

    def test_an_enoent_probe_is_absent_inside_and_outside_the_checkout(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_absent(scene.root / 'nope'), _absent(scene.host / 'nope')))

        _recordable(observed)
        assert _stored(observed) == [(K.ABSENT, str(scene.host / 'nope')), (K.ABSENT, 'nope')]
        assert {observation.answer for observation in observed.observations} == {observations.ABSENCE}

    def test_a_listing_is_a_directory(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_access(PathAccessKind.LISTING, scene.root / 'listed')))

        _recordable(observed)
        assert _stored(observed) == [(K.DIRECTORY, 'listed')]

    def test_a_bytecode_read_is_bytecode(self, scene: _Scene) -> None:
        cached = Path(importlib.util.cache_from_source(str(scene.root / 'pkg' / 'mod.py')))

        observed = _observe(scene, _trace(_read(cached)))

        _recordable(observed)
        assert _stored(observed) == [(K.BYTECODE, str(cached.relative_to(scene.root)))]

    def test_bytecode_without_its_source_is_not_recorded(self, scene: _Scene) -> None:
        cached = Path(importlib.util.cache_from_source(str(scene.root / 'pkg' / 'mod.py')))
        (scene.root / 'pkg' / 'mod.py').unlink()

        observed = _observe(scene, _trace(_read(cached)))

        assert observed.reasons == {R.NO_BYTECODE_SOURCE}
        assert observed.observations == ()


class TestNothingStored:
    @pytest.mark.parametrize('where', [
        'unit temp', '/dev/null', '/proc/self', '/proc/<traced pid>', 'cgroup', 'policy ignore row',
    ])
    def test_an_ignored_access_stores_nothing(self, scene: _Scene, where: str) -> None:
        path = {
            'unit temp': str(scene.unit_temp / 'scratch'),
            '/dev/null': '/dev/null',
            '/proc/self': '/proc/self/status',
            '/proc/<traced pid>': f'/proc/{_TRACED_PID}/status',
            'cgroup': '/sys/fs/cgroup/cpu.max',
            'policy ignore row': str(scene.host / 'tool'),
        }[where]

        observed = _observe(scene, _trace(_read(path)), ignore=(str(scene.host),))

        _recordable(observed)
        assert observed.observations == ()

    def test_a_connection_to_an_own_loopback_port_stores_nothing(self, scene: _Scene) -> None:
        own = GivenConnection(Connection('127.0.0.1', 4000), True, None, None)

        observed = _observe(scene, _trace(connections=(own,), bound_ports=frozenset({4000})))

        _recordable(observed)
        assert observed.observations == ()

    def test_a_unix_socket_inside_the_unit_temp_stores_nothing(self, scene: _Scene) -> None:
        own = GivenConnection(GivenSocket(str(scene.unit_temp / 'server.sock')), True, None, None)

        observed = _observe(scene, _trace(connections=(own,)))

        _recordable(observed)
        assert observed.observations == ()


class TestLive:
    def test_an_access_inside_the_git_store_is_live(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.git_store / 'HEAD')))

        assert observed.reasons == {R.LIVE}
        assert [item.cause for item in observed.live] == [observations.LiveCause.GIT_STORE]

    def test_another_processes_proc_is_live(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(f'/proc/{_TRACED_PID + 1}/cmdline')))

        assert observed.reasons == {R.LIVE}
        assert [item.cause for item in observed.live] == [observations.LiveCause.OTHER_PROCESS]

    def test_a_successful_connection_to_another_host_is_live(self, scene: _Scene) -> None:
        outside = GivenConnection(Connection('192.0.2.1', 443), True, None, None)

        observed = _observe(scene, _trace(connections=(outside,)))

        assert observed.reasons == {R.LIVE}
        assert [item.cause for item in observed.live] == [observations.LiveCause.CONNECTION]

    def test_a_connect_that_found_no_socket_is_the_absence_of_its_path(self, scene: _Scene) -> None:
        socket = scene.host / 'nscd' / 'socket'
        missing = GivenConnection(GivenSocket(str(socket)), False, 'ENOENT', None)

        observed = _observe(scene, _trace(connections=(missing,)))

        _recordable(observed)
        assert _stored(observed) == [(K.ABSENT, str(socket))]


class TestWrites:
    def test_a_rename_from_the_unit_temp_into_the_checkout_wrote_outside(self, scene: _Scene) -> None:
        rename = (
            Write('renameat2', str(scene.unit_temp / 'part'), None, _TRACED_PID),
            Write('renameat2', str(scene.root / 'made.txt'), None, _TRACED_PID),
        )

        observed = _observe(scene, _trace(writes=rename))

        assert observed.reasons == {R.WROTE_OUTSIDE}
        assert observed.writes == (observations.UnitWrite('renameat2', 'made.txt'),)

    def test_writes_to_an_output_or_inside_the_unit_temp_are_allowed(self, scene: _Scene) -> None:
        count = scene.host / 'count'
        writes = (
            Write('openat', str(count), str(count), _TRACED_PID),
            Write('mkdir', str(scene.unit_temp / 'made'), None, _TRACED_PID),
        )

        observed = _observe(scene, _trace(writes=writes), outputs=frozenset({PurePosixPath(count)}))

        _recordable(observed)

    def test_a_write_open_of_a_fifo_is_a_device_observation_and_no_write(self, scene: _Scene) -> None:
        fifo = scene.host / 'pipe'
        os.mkfifo(fifo)
        started = os.stat(fifo).st_ctime_ns + 1

        observed = _observe(
            scene, _trace(writes=(Write('openat', str(fifo), str(fifo), _TRACED_PID),)), started_ns=started,
        )

        _recordable(observed)
        assert _stored(observed) == [(K.DEVICE, str(fifo))]


class TestPaths:
    def test_a_dotdot_path_resolves_through_its_decoration_and_keeps_the_given_path(self, scene: _Scene) -> None:
        (scene.root / 'sub' / 'link').symlink_to(scene.root / 'listed')
        given = f'{scene.root}/sub/link/../data.txt'

        observed = _observe(scene, _trace(_read(given, resolved=scene.root / 'data.txt')), started_ns=time.time_ns())

        _recordable(observed)
        assert _stored(observed) == [(K.TRACKED, 'sub/link/../data.txt')]

    def test_a_dotdot_path_resolves_over_real_directories_older_than_the_start(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(f'{scene.root}/sub/../data.txt')))

        _recordable(observed)
        assert _stored(observed) == [(K.TRACKED, 'sub/../data.txt')]

    def test_a_dotdot_path_behind_a_symlink_without_a_decoration_is_unresolved(self, scene: _Scene) -> None:
        (scene.root / 'link').symlink_to(scene.host)

        observed = _observe(scene, _trace(_read(f'{scene.root}/link/../data.txt')))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    def test_a_dotdot_path_over_a_directory_changed_since_the_start_is_unresolved(self, scene: _Scene) -> None:
        started = os.stat(scene.root / 'sub').st_ctime_ns

        observed = _observe(scene, _trace(_read(f'{scene.root}/sub/../data.txt')), started_ns=started)

        assert R.UNRESOLVED_PATH in observed.reasons

    def test_a_second_root_maps_to_the_same_relative_path_as_the_root(self, scene: _Scene, tmp_path: Path) -> None:
        canon = tmp_path / 'canon'
        canon.symlink_to(scene.root)
        through_root = _observe(scene, _trace(_read(scene.root / 'data.txt')))

        observed = _observe(scene, _trace(_read(canon / 'data.txt')), second_roots=(PurePosixPath(canon),))

        _recordable(observed)
        assert observed.observations == through_root.observations


class TestChangeTime:
    def test_a_file_changed_at_or_after_the_start_is_changed_since_start(self, scene: _Scene) -> None:
        started = os.stat(scene.host / 'tool').st_ctime_ns

        observed = _observe(scene, _trace(_read(scene.host / 'tool')), started_ns=started)

        assert observed.reasons == {R.CHANGED_SINCE_START}

    def test_an_absent_path_that_exists_now_is_changed_since_start(self, scene: _Scene) -> None:
        trace = _trace(_absent(scene.host / 'later'))
        _file(scene.host / 'later', b'')

        observed = _observe(scene, trace)

        assert observed.reasons == {R.CHANGED_SINCE_START}


class TestTheTrace:
    def test_an_unparsed_line_makes_the_trace_unreadable(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.root / 'data.txt'), unparsed=('100 openat(AT_FDCWD, "x',)))

        assert observed.reasons == {R.UNREADABLE_TRACE}

    def test_observations_come_out_once_each_in_a_stable_order(self, scene: _Scene) -> None:
        accesses = (
            _read(scene.root / 'untracked.txt'), _read(scene.root / 'data.txt'), _probe(scene.host / 'tool'),
            _read(scene.root / 'data.txt'), _absent(scene.root / 'nope'),
        )

        forward = _observe(scene, _trace(*accesses))
        backward = _observe(scene, _trace(*reversed(accesses)))

        assert forward.observations == backward.observations
        assert len(forward.observations) == len(set(forward.observations)) == 4
