"""The test-unit cache's observations (``verify_cache.units.observations``): the observation table of A8.4 in
plans/verify-result-cache-prd-a8-recorded-runs.md, and the answer each of its kinds is stored with.

Small cases on tmp_path only: the askers read real files there, and no process is spawned. observe()
is given UnitTrace values built here, over a checkout that is a plain directory with its TrackedTree
written in the test, so no git is needed.
"""
from __future__ import annotations

import importlib.util
import io
import json
import os
import py_compile
import shutil
import stat
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

import pytest
from df_access_classes import Connection, PathAccessKind, TrackedTree
from df_child_trace import GivenAccess, GivenConnection, GivenSocket
from df_child_trace_writes import UnitTrace, Write

from orchestrator.verify_cache.units import content_identity, observations
from orchestrator.verify_cache.units.documents import NotRecordedReason
from orchestrator.verify_cache.units.parts import Observation, ObservationKind

K = ObservationKind


def _roots(root: Path, *second_roots: Path) -> observations.CheckoutRoots:
    return observations.CheckoutRoots(PurePosixPath(root), tuple(PurePosixPath(second) for second in second_roots))


def _asked(kind: ObservationKind, path: Path, roots: observations.CheckoutRoots,
           asker: observations.Asker | None = None) -> observations.Asked:
    asked = (asker or observations.Asker(object_format='sha1')).ask(kind, str(path), roots)
    assert isinstance(asked, observations.Asked), asked
    return asked


def _answer(kind: ObservationKind, path: Path, roots: observations.CheckoutRoots) -> str:
    return _asked(kind, path, roots).answer


def _file(path: Path, content: bytes, mode: int = 0o644) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    path.chmod(mode)
    return path


class TestTracked:
    def test_the_answer_carries_the_git_blob_id_of_the_bytes(self, tmp_path: Path) -> None:
        tracked = _file(tmp_path / 'hello.txt', b'hello\n')

        assert 'ce013625030ba8dba906f756967f9e9ca394464a' in _answer(K.TRACKED, tracked, _roots(tmp_path))

    def test_the_exec_bit_alone_changes_the_answer(self, tmp_path: Path) -> None:
        tracked = _file(tmp_path / 'run.sh', b'hello\n')
        before = _answer(K.TRACKED, tracked, _roots(tmp_path))

        tracked.chmod(0o755)

        assert _answer(K.TRACKED, tracked, _roots(tmp_path)) != before


class TestFile:
    def test_content_and_permission_bits_each_change_the_answer(self, tmp_path: Path) -> None:
        host = _file(tmp_path / 'lib.so', b'one')
        first = _answer(K.FILE, host, _roots(tmp_path))
        host.chmod(0o600)
        second = _answer(K.FILE, host, _roots(tmp_path))
        host.write_bytes(b'two')

        assert len({first, second, _answer(K.FILE, host, _roots(tmp_path))}) == 3

    def test_the_same_content_behind_a_retargeted_link_is_another_answer(self, tmp_path: Path) -> None:
        _file(tmp_path / 'a.so', b'same')
        _file(tmp_path / 'b.so', b'same')
        link = tmp_path / 'lib.so'
        link.symlink_to('a.so')
        before = _answer(K.FILE, link, _roots(tmp_path))

        link.unlink()
        link.symlink_to('b.so')

        assert _answer(K.FILE, link, _roots(tmp_path)) != before

    def test_its_change_time_is_the_newest_of_the_link_and_the_target(self, tmp_path: Path) -> None:
        target = _file(tmp_path / 'a.so', b'same')
        link = tmp_path / 'lib.so'
        link.symlink_to('a.so')
        target.chmod(0o600)

        asked = _asked(K.FILE, link, _roots(tmp_path))

        assert asked.changed_at_ns == max(os.lstat(link).st_ctime_ns, os.stat(target).st_ctime_ns)


class TestAsked:
    def test_of_a_probed_file_only_its_type_and_bits_count_not_its_content(self, tmp_path: Path) -> None:
        probed = _file(tmp_path / 'tool', b'one')
        before = _answer(K.ASKED, probed, _roots(tmp_path))
        probed.write_bytes(b'two, longer')
        rewritten = _answer(K.ASKED, probed, _roots(tmp_path))

        probed.chmod(0o755)

        assert rewritten == before
        assert _answer(K.ASKED, probed, _roots(tmp_path)) != before

    def test_a_dangling_link_answers_its_target_and_the_followed_error(self, tmp_path: Path) -> None:
        link = tmp_path / 'link'
        link.symlink_to('nowhere-at-all')

        answer = _answer(K.ASKED, link, _roots(tmp_path))

        assert 'nowhere-at-all' in answer and 'ENOENT' in answer


class TestAbsent:
    def test_an_absent_path_answers_absence_and_a_present_one_does_not(self, tmp_path: Path) -> None:
        path = tmp_path / 'later'
        absent = _asked(K.ABSENT, path, _roots(tmp_path))

        _file(path, b'')

        assert absent.answer == observations.ABSENCE
        assert _answer(K.ABSENT, path, _roots(tmp_path)) != observations.ABSENCE


class TestDirectory:
    def test_a_new_entry_changes_the_answer(self, tmp_path: Path) -> None:
        listed = tmp_path / 'dir'
        _file(listed / 'a', b'')
        before = _answer(K.DIRECTORY, listed, _roots(tmp_path))

        _file(listed / 'b', b'')

        assert _answer(K.DIRECTORY, listed, _roots(tmp_path)) != before

    def test_an_entry_changing_type_changes_the_answer(self, tmp_path: Path) -> None:
        listed = tmp_path / 'dir'
        _file(listed / 'a', b'')
        before = _answer(K.DIRECTORY, listed, _roots(tmp_path))

        (listed / 'a').unlink()
        (listed / 'a').mkdir()

        assert _answer(K.DIRECTORY, listed, _roots(tmp_path)) != before


def _compiled(source: Path) -> Path:
    """*source* compiled beside itself, to bytes that name neither where it lies nor when it was written."""
    cached = Path(importlib.util.cache_from_source(str(source)))
    py_compile.compile(
        str(source), cfile=str(cached), dfile=source.name, doraise=True,
        invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH,
    )
    return cached


class TestBytecode:
    def test_the_answer_covers_the_bytecode_and_its_source(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        before = _answer(K.BYTECODE, cached, _roots(tmp_path))

        cached.write_bytes(cached.read_bytes() + b'\0')

        assert _answer(K.BYTECODE, cached, _roots(tmp_path)) != before

    def test_a_source_edited_to_the_same_size_and_time_changes_the_answer(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        before = _answer(K.BYTECODE, cached, _roots(tmp_path))
        times = os.stat(source)

        source.write_bytes(b'VALUE = 2\n')
        os.utime(source, ns=(times.st_atime_ns, times.st_mtime_ns))

        assert os.stat(source).st_mtime_ns == times.st_mtime_ns and os.stat(source).st_size == times.st_size
        assert _answer(K.BYTECODE, cached, _roots(tmp_path)) != before

    def test_bytecode_without_its_source_is_not_askable_naming_the_source(self, tmp_path: Path) -> None:
        source = _file(tmp_path / 'pkg' / 'mod.py', b'VALUE = 1\n')
        cached = _compiled(source)
        source.unlink()

        asked = observations.Asker(object_format='sha1').ask(K.BYTECODE, str(cached), _roots(tmp_path))

        assert isinstance(asked, observations.NotAskable), asked
        assert asked.reason is NotRecordedReason.NO_BYTECODE_SOURCE
        assert str(source) in asked.detail


class TestDevice:
    def test_a_fifo_answers_its_type(self, tmp_path: Path) -> None:
        fifo = tmp_path / 'pipe'
        os.mkfifo(fifo)

        assert 'fifo' in _answer(K.DEVICE, fifo, _roots(tmp_path))


class TestMemo:
    def test_a_file_rewritten_between_two_asks_gets_a_new_answer(self, tmp_path: Path) -> None:
        asker = observations.Asker(object_format='sha1')
        host = _file(tmp_path / 'lib.so', b'aaaa')
        before = _asked(K.FILE, host, _roots(tmp_path), asker).answer

        host.write_bytes(b'bbbb')

        assert _asked(K.FILE, host, _roots(tmp_path), asker).answer != before

    def test_two_names_of_one_inode_keep_their_own_real_paths(self, tmp_path: Path) -> None:
        asker = observations.Asker(object_format='sha1')
        first = _file(tmp_path / 'one.so', b'shared')
        second = tmp_path / 'two.so'
        os.link(first, second)

        roots = _roots(tmp_path)

        assert _asked(K.FILE, first, roots, asker).answer != _asked(K.FILE, second, roots, asker).answer


class TestNoAnswerNamesTheCheckoutsLocation:
    """Leaf C2 re-asks in the checkout it replays in, so an answer read in one checkout must equal
    the answer the same content gets in another."""

    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_the_same_tracked_bytes_in_two_checkouts_give_one_answer(self, tmp_path: Path) -> None:
        first = _file(tmp_path / 'w1' / 'data.txt', b'same\n', 0o644)
        second = _file(tmp_path / 'w2' / 'data.txt', b'same\n', 0o664)

        answer = _answer(K.TRACKED, first, _roots(tmp_path / 'w1'))

        assert answer == _answer(K.TRACKED, second, _roots(tmp_path / 'w2'))
        assert str(tmp_path) not in answer

    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_the_same_bytecode_and_source_in_two_checkouts_give_one_answer(self, tmp_path: Path) -> None:
        compiled = _compiled(_file(tmp_path / 'w1' / 'pkg' / 'mod.py', b'VALUE = 1\n'))
        copied_source = _file(tmp_path / 'w2' / 'pkg' / 'mod.py', b'VALUE = 1\n')
        copied = _file(
            Path(importlib.util.cache_from_source(str(copied_source))), compiled.read_bytes(),
            stat.S_IMODE(os.stat(compiled).st_mode),
        )

        answer = _answer(K.BYTECODE, compiled, _roots(tmp_path / 'w1'))

        assert answer == _answer(K.BYTECODE, copied, _roots(tmp_path / 'w2'))
        assert str(tmp_path) not in answer

    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_the_same_untracked_bytes_in_two_checkouts_give_one_answer(self, tmp_path: Path) -> None:
        first = _file(tmp_path / 'w1' / 'untracked.txt', b'mine')
        second = _file(tmp_path / 'w2' / 'untracked.txt', b'mine')

        answer = _answer(K.FILE, first, _roots(tmp_path / 'w1'))

        assert answer == _answer(K.FILE, second, _roots(tmp_path / 'w2'))
        assert str(tmp_path) not in answer

    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_a_file_under_a_real_second_root_answers_as_it_does_under_the_root(self, tmp_path: Path) -> None:
        """A second root that is a real directory, not a symlink, as a bind mount's view is; a copy stands in for it."""
        at_root = _file(tmp_path / 'w1' / 'untracked.txt', b'mine')
        at_second_root = _file(tmp_path / 'w2' / 'untracked.txt', b'mine')
        roots = _roots(tmp_path / 'w1', tmp_path / 'w2')

        assert _answer(K.FILE, at_second_root, roots) == _answer(K.FILE, at_root, roots)

    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_a_host_file_still_answers_with_its_absolute_real_path(self, tmp_path: Path) -> None:
        host = _file(tmp_path / 'host' / 'lib.so', b'shared')

        assert str(host) in _answer(K.FILE, host, _roots(tmp_path / 'w1'))


def _appending_first(path: str) -> BinaryIO:
    """An open_bytes that grows the file through another handle before it reads it."""
    with open(path, 'ab') as other:
        other.write(b'more')
    return observations.REAL_READS.open_bytes(path)


def _asker_reading(**reads: Any) -> observations.Asker:
    return observations.Asker(object_format='sha1', reads=replace(observations.REAL_READS, **reads))


class TestAChangeWhileReading:
    """Each read an answer is made of is bracketed by its stats, so a change that falls between them
    leaves the answer without a change time, whatever the clock's granularity."""

    @pytest.mark.defect('review:15445:1bf45ae5872d')
    @pytest.mark.parametrize('kind', [K.FILE, K.TRACKED])
    def test_a_file_grown_while_its_content_is_read_has_no_change_time(self, tmp_path: Path, kind: ObservationKind) -> None:
        grown = _file(tmp_path / 'data.txt', b'same\n')

        asked = _asked(kind, grown, _roots(tmp_path), _asker_reading(open_bytes=_appending_first))

        assert asked.changed_at_ns is None

    @pytest.mark.defect('review:15445:1bf45ae5872d')
    def test_a_directory_replaced_while_it_is_listed_has_no_change_time(self, tmp_path: Path) -> None:
        listed = _file(tmp_path / 'dir' / 'a', b'').parent

        def replacing_first(path: str) -> list[tuple[str, str]]:
            fresh = tmp_path / 'fresh'
            _file(fresh / 'a', b'')
            _file(fresh / 'b', b'')
            os.rename(path, tmp_path / 'aside')
            os.rename(fresh, path)
            return observations.REAL_READS.list_entries(path)

        asked = _asked(K.DIRECTORY, listed, _roots(tmp_path), _asker_reading(list_entries=replacing_first))

        assert asked.changed_at_ns is None

    @pytest.mark.defect('review:15445:1bf45ae5872d')
    @pytest.mark.parametrize('kind', [K.FILE, K.ASKED])
    def test_a_link_replaced_while_it_is_read_has_no_change_time(self, tmp_path: Path, kind: ObservationKind) -> None:
        _file(tmp_path / 'a.so', b'same')
        link = tmp_path / 'lib.so'
        link.symlink_to('a.so')

        def replacing_first(path: str) -> str:
            replacement = f'{path}.new'
            os.symlink(os.readlink(path), replacement)
            os.rename(replacement, path)
            return observations.REAL_READS.read_link(path)

        asked = _asked(kind, link, _roots(tmp_path), _asker_reading(read_link=replacing_first))

        assert asked.changed_at_ns is None

    @pytest.mark.defect('review:15445:1bf45ae5872d')
    def test_an_unchanged_directory_keeps_its_change_time(self, tmp_path: Path) -> None:
        listed = _file(tmp_path / 'dir' / 'a', b'').parent
        asker = observations.Asker(object_format='sha1', reads=observations.REAL_READS)

        assert _asked(K.DIRECTORY, listed, _roots(tmp_path), asker).changed_at_ns == os.stat(listed).st_ctime_ns


# --- the observation table: observe() over one unit's trace ----------------------------------------

R = NotRecordedReason
_TRACED_PID = 100
#: One above the kernel's limit for pid_max: no process has it, as none has a unit's own pid once the unit ended.
_ENDED_PID = 4194305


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


def _built_scene(base: Path) -> _Scene:
    root = base / 'w'
    for tracked in ('data.txt', 'sub/f2', 'listed/a', 'pkg/mod.py'):
        _file(root / tracked, b'VALUE = 1\n')
    _compiled(root / 'pkg' / 'mod.py')
    _file(root / 'untracked.txt', b'mine')
    _file(root / 'target' / 'out.bin', b'\x7fELF')
    host = base / 'host'
    _file(host / 'tool', b'#!/bin/sh\n', 0o755)
    git_store = base / 'main.git'
    _file(git_store / 'HEAD', b'ref: refs/heads/main\n')
    unit_temp = base / 'unit-tmp'
    _file(unit_temp / 'scratch', b'')
    tree = TrackedTree(frozenset(PurePosixPath(p) for p in ('data.txt', 'sub/f2', 'listed/a', 'pkg/mod.py')), frozenset())
    return _Scene(root, host, git_store, unit_temp, tree, time.time_ns())


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _built_scene(tmp_path)


def _access(kind: PathAccessKind, path: Path | str, *, found: bool = True, resolved: Path | str | None = None,
            error: str | None = None) -> GivenAccess:
    return GivenAccess(str(path), kind, found, None if resolved is None else str(resolved), error, None)


def _read(path: Path | str, **given: Any) -> GivenAccess:
    return _access(PathAccessKind.READ, path, **given)


def _probe(path: Path | str, **given: Any) -> GivenAccess:
    return _access(PathAccessKind.PROBE, path, **given)


def _absent(path: Path | str) -> GivenAccess:
    return _probe(path, found=False, error='ENOENT')


def _listing(path: Path | str) -> GivenAccess:
    return _access(PathAccessKind.LISTING, path)


def _trace(*accesses: GivenAccess, connections: tuple[GivenConnection, ...] = (), writes: tuple[Write, ...] = (),
           bound_ports: frozenset[int] = frozenset(), unparsed: tuple[str, ...] = ()) -> UnitTrace:
    pids = frozenset({_TRACED_PID})
    return UnitTrace(accesses, connections, writes, bound_ports, pids, pids, unparsed)


def _of_an_ended_process(trace: UnitTrace) -> UnitTrace:
    """*trace* as made by the one process _ENDED_PID, whose /proc entry is gone when it is observed."""
    pids = frozenset({_ENDED_PID})
    return replace(trace, pids=pids, ended=pids)


def _moment(
    scene: _Scene, *, asker: observations.Asker | None = None, ignore: tuple[str, ...] = (),
    second_roots: tuple[PurePosixPath, ...] = (), programs: frozenset[PurePosixPath] = frozenset(),
) -> observations.Moment:
    checkout = observations.Checkout(
        root=PurePosixPath(scene.root), git_common_dir=PurePosixPath(scene.git_store), tree=scene.tree,
        object_format='sha1', ignore=ignore, second_roots=second_roots,
    )
    return observations.Moment(checkout, asker or observations.Asker(object_format='sha1'), programs)


def _unit(scene: _Scene, **changes: Any) -> observations.UnitContext:
    fields: dict[str, Any] = {
        'unit_temp': PurePosixPath(scene.unit_temp), 'started_ns': scene.started_ns, 'outputs': frozenset(),
    }
    fields.update(changes)
    return observations.UnitContext(**fields)


def _observe(
    scene: _Scene, trace: UnitTrace, *, started_ns: int | None = None,
    outputs: frozenset[PurePosixPath] = frozenset(), **moment: Any,
) -> observations.ObservedUnit:
    """*trace* observed as the one unit of a moment of its own."""
    started = scene.started_ns if started_ns is None else started_ns
    return observations.observe(trace, _unit(scene, started_ns=started, outputs=outputs), _moment(scene, **moment))


def _a_second_root_seen_empty(scene: _Scene) -> PurePosixPath:
    """A second root bound to the checkout in the unit's mount namespace alone: outside it, an empty directory."""
    canon = scene.host / 'canon' / 'ws'
    canon.mkdir(parents=True)
    return PurePosixPath(canon)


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
            Observation(K.TRACKED, 'data.txt', _answer(K.TRACKED, scene.root / 'data.txt', _roots(scene.root))),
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
        observed = _observe(scene, _trace(_listing(scene.root / 'listed')))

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

    @pytest.mark.parametrize('place', ['/dev/null', '/proc/self', 'policy ignore row'])
    def test_an_ignored_place_covers_itself_and_what_is_beneath_it_and_no_sibling_sharing_its_name_prefix(
        self, scene: _Scene, place: str,
    ) -> None:
        ignored = str(scene.host) if place == 'policy ignore row' else place
        sibling = f'{ignored}-not'

        observed = _observe(scene, _trace(_absent(ignored), _absent(f'{ignored}/x/y'), _absent(sibling)),
                            ignore=(str(scene.host),))

        assert _stored(observed) == [(K.ABSENT, sibling)]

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

    @pytest.mark.parametrize(('given', 'stored'), [
        pytest.param('{root}/gone/..', 'gone/..', id='in-the-checkout'),
        pytest.param('/proc/sys/df-missing/..', '/proc/sys/df-missing/..', id='of-the-kernels'),
    ])
    def test_a_missing_directory_asked_for_its_own_dotdot_is_the_absence_it_was(
        self, scene: _Scene, given: str, stored: str,
    ) -> None:
        observed = _observe(scene, _trace(_absent(given.format(root=scene.root))))

        _recordable(observed)
        assert observed.observations == (Observation(K.ABSENT, stored, observations.ABSENCE),)

    def test_a_missing_directory_asked_for_its_own_dotdot_is_classified_where_the_walk_stopped(
        self, scene: _Scene,
    ) -> None:
        observed = _observe(scene, _trace(_absent(f'{scene.git_store}/gone/..')))

        assert observed.reasons == {R.LIVE}
        assert [item.cause for item in observed.live] == [observations.LiveCause.GIT_STORE]

    def test_a_directory_missing_from_one_changed_since_the_start_leaves_a_dotdot_path_unresolved(
        self, scene: _Scene,
    ) -> None:
        started = os.stat(scene.root).st_ctime_ns

        observed = _observe(scene, _trace(_absent(f'{scene.root}/gone/..')), started_ns=started)

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    def test_a_directory_missing_from_a_root_directory_changed_since_the_start_is_no_exception(
        self, scene: _Scene,
    ) -> None:
        observed = _observe(scene, _trace(_absent('/df-missing/..')), started_ns=os.stat('/').st_ctime_ns)

        assert observed.reasons == {R.UNRESOLVED_PATH}

    @pytest.mark.defect('review:15603:ce3aef007e30')
    @pytest.mark.parametrize(('access', 'given', 'ignore'), [
        pytest.param(_absent, f'/proc/{_ENDED_PID}/cwd/../flag', (), id='own-process-absent'),
        pytest.param(_probe, f'/proc/{_ENDED_PID}/cwd/../flag', (), id='own-process-found'),
        pytest.param(_absent, f'/proc/{_ENDED_PID}/cwd/gone/..', (), id='own-process-another-directorys-dotdot'),
        pytest.param(_listing, f'/proc/{_ENDED_PID}/..', (), id='own-process-its-dotdot-found'),
        pytest.param(_absent, '/sys/fs/cgroup/df-missing/../../../..{root}/flag', (), id='cgroup'),
        pytest.param(_absent, '/proc/sys/df-missing/../../..{root}/flag', ('/proc/sys',), id='policy-ignore-row'),
        pytest.param(_absent, '/proc/sys/df-missing/../../..{root}/flag', (), id='no-ignore-row'),
    ])
    def test_a_directory_of_the_kernels_missing_now_does_not_say_where_a_dotdot_path_led(
        self, scene: _Scene, access: Callable[[str], GivenAccess], given: str, ignore: tuple[str, ...],
    ) -> None:
        observed = _observe(scene, _of_an_ended_process(_trace(access(given.format(root=scene.root)))), ignore=ignore)

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    @pytest.mark.defect('review:15603:ce3aef007e30')
    def test_a_write_through_the_entry_of_an_ended_process_is_unresolved(self, scene: _Scene) -> None:
        unlink = Write('unlink', f'/proc/{_ENDED_PID}/cwd/../flag', None, _ENDED_PID)

        observed = _observe(scene, _of_an_ended_process(_trace(writes=(unlink,))))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.writes == ()

    @pytest.mark.defect('review:15603:696feeeaf54d')
    @pytest.mark.parametrize(('access', 'given', 'ignore'), [
        pytest.param(_absent, 'crates/x/../../../../sys/flag', (), id='absent-outside-the-checkout'),
        pytest.param(_absent, 'crates/x/../../data.txt', (), id='absent-inside-the-checkout'),
        pytest.param(_absent, 'cache/../flag', ('cache',), id='absent-through-an-ignored-directory'),
        pytest.param(_probe, 'cache/../flag', ('cache',), id='found-through-an-ignored-directory'),
        pytest.param(_listing, 'cache/..', ('cache',), id='an-ignored-directorys-dotdot-found'),
    ])
    def test_a_directory_missing_at_a_second_root_only_the_unit_saw_does_not_say_where_a_dotdot_path_led(
        self, scene: _Scene, access: Callable[[str], GivenAccess], given: str, ignore: tuple[str, ...],
    ) -> None:
        canon = _a_second_root_seen_empty(scene)

        observed = _observe(
            scene, _trace(access(f'{canon}/{given}')), started_ns=time.time_ns(), ignore=ignore, second_roots=(canon,),
        )

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    @pytest.mark.defect('review:15603:696feeeaf54d')
    def test_a_write_through_a_directory_missing_at_a_second_root_only_the_unit_saw_is_unresolved(
        self, scene: _Scene,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        unlink = Write('unlink', f'{canon}/cache/../flag', None, _TRACED_PID)

        observed = _observe(
            scene, _trace(writes=(unlink,)), started_ns=time.time_ns(), ignore=('cache',), second_roots=(canon,),
        )

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.writes == ()

    @pytest.mark.defect('review:15603:696feeeaf54d')
    def test_an_ordinary_directory_missing_now_does_not_say_where_a_dotdot_path_led(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_absent(f'{scene.root}/gone/../x')))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    def test_a_dotdot_path_over_a_directory_of_the_kernels_that_is_there_is_certain(self, scene: _Scene) -> None:
        given = '/proc/sys/kernel/../df-missing'

        observed = _observe(scene, _trace(_absent(given)), started_ns=os.stat('/proc/sys/kernel').st_ctime_ns)

        _recordable(observed)
        assert observed.observations == (Observation(K.ABSENT, given, observations.ABSENCE),)

    def test_a_second_root_maps_to_the_same_relative_path_as_the_root(self, scene: _Scene, tmp_path: Path) -> None:
        canon = tmp_path / 'canon'
        canon.symlink_to(scene.root)
        through_root = _observe(scene, _trace(_read(scene.root / 'data.txt')))

        observed = _observe(scene, _trace(_read(canon / 'data.txt')), second_roots=(PurePosixPath(canon),))

        _recordable(observed)
        assert observed.observations == through_root.observations

    @pytest.mark.defect('followup:15603:5290500775e2e0fe')
    @pytest.mark.parametrize(('access', 'given'), [
        pytest.param(_absent, '{canon}/../flag', id='absent-beside-a-second-root'),
        pytest.param(_absent, '{canon}/../ws/flag', id='absent-out-and-back-by-the-second-roots-own-name'),
        pytest.param(_absent, '{root}/../flag', id='absent-beside-the-root'),
        pytest.param(_absent, '{root}/sub/../../flag', id='absent-beside-the-root-through-a-directory-of-it'),
        pytest.param(_probe, '{canon}/../../tool', id='found'),
    ])
    def test_a_dotdot_path_that_climbs_out_of_the_checkout_is_unresolved(
        self, scene: _Scene, access: Callable[[str], GivenAccess], given: str,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        path = given.format(canon=canon, root=scene.root)

        observed = _observe(scene, _trace(access(path)), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    @pytest.mark.defect('review:15614:1fbc0c951f7c')
    @pytest.mark.parametrize('given', [
        pytest.param('{canon}//../flag', id='second-root-slash-after'),
        pytest.param('{root}//../flag', id='root-slash-after'),
        pytest.param('/{canon}/../flag', id='second-root-slash-before'),
        pytest.param('/{root}/../flag', id='root-slash-before'),
        pytest.param('{canon_parent}/./ws/../flag', id='second-root-dot-within'),
    ])
    def test_a_dotdot_path_that_climbs_out_is_unresolved_however_the_root_is_spelled(
        self, scene: _Scene, given: str,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        path = given.format(canon=canon, root=scene.root, canon_parent=canon.parent)

        observed = _observe(scene, _trace(_absent(path)), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    @pytest.mark.defect('review:15614:1fbc0c951f7c')
    @pytest.mark.parametrize('given', [
        pytest.param('{root}//flag', id='root-slash-after'),
        pytest.param('{canon}//flag', id='second-root-slash-after'),
        pytest.param('/{root}/flag', id='root-slash-before'),
        pytest.param('/{canon}/flag', id='second-root-slash-before'),
        pytest.param('{root}/./flag', id='root-dot-after'),
        pytest.param('{canon_parent}/./ws/flag', id='second-root-dot-within'),
    ])
    def test_a_path_in_the_checkout_is_stored_by_its_names_however_the_root_is_spelled(
        self, scene: _Scene, given: str,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        path = given.format(canon=canon, root=scene.root, canon_parent=canon.parent)

        observed = _observe(scene, _trace(_absent(path)), started_ns=time.time_ns(), second_roots=(canon,))

        _recordable(observed)
        assert _stored(observed) == [(K.ABSENT, 'flag')]

    @pytest.mark.parametrize('given', [
        pytest.param('{root}/', id='root'), pytest.param('{canon}//', id='second-root'),
    ])
    def test_a_root_itself_with_a_trailing_slash_is_stored_as_the_root(self, scene: _Scene, given: str) -> None:
        canon = _a_second_root_seen_empty(scene)
        path = given.format(canon=canon, root=scene.root)

        observed = _observe(scene, _trace(_probe(path)), started_ns=time.time_ns(), second_roots=(canon,))

        _recordable(observed)
        assert _stored(observed) == [(K.ASKED, '.')]

    def test_a_link_probed_with_and_without_a_trailing_slash_has_the_one_answer_a_replay_gets(
        self, scene: _Scene,
    ) -> None:
        (scene.root / 'link').symlink_to('sub')
        accesses = _probe(f'{scene.root}/link'), _probe(f'{scene.root}/link/')

        observed = _observe(scene, _trace(*accesses), started_ns=time.time_ns())

        _recordable(observed)
        assert _stored(observed) == [(K.ASKED, 'link')]
        assert all(
            observations.answers_as_stored(observation, _moment(scene).ask_stored)
            for observation in observed.observations
        )

    @pytest.mark.defect('followup:15603:5290500775e2e0fe')
    def test_a_dotdot_path_that_climbs_out_is_unresolved_even_with_the_kernels_own_path_for_it(
        self, scene: _Scene,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        read = _read(f'{canon}/../../tool', resolved=scene.host / 'tool')

        observed = _observe(scene, _trace(read), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    @pytest.mark.defect('followup:15603:5290500775e2e0fe')
    @pytest.mark.parametrize(('beneath_the_second_root', 'read_beside_it'), [
        pytest.param('deep/er/pkg/../../package.json', 'package.json', id='above-the-root'),
        pytest.param('deep/er/pkg/../../ws/data.txt', 'ws/data.txt', id='out-and-back-by-the-second-roots-own-name'),
    ])
    def test_a_dotdot_path_that_climbs_out_behind_a_link_to_a_shallower_directory_is_unresolved(
        self, scene: _Scene, beneath_the_second_root: str, read_beside_it: str,
    ) -> None:
        canon = _a_second_root_seen_empty(scene)
        (scene.root / 'deep' / 'er').mkdir(parents=True)
        (scene.root / 'deep' / 'er' / 'pkg').symlink_to('../../sub')
        (scene.root.parent / 'package.json').write_text('beside the root')
        read = _read(f'{canon}/{beneath_the_second_root}', resolved=canon.parent / read_beside_it)

        observed = _observe(scene, _trace(read), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    def test_a_dotdot_path_behind_a_link_that_stays_in_the_checkout_is_stored_as_given(self, scene: _Scene) -> None:
        (scene.root / 'deep' / 'er').mkdir(parents=True)
        (scene.root / 'deep' / 'er' / 'up').symlink_to('../../sub')
        (scene.root / 'down').symlink_to('deep/er')
        accesses = (
            _read(f'{scene.root}/deep/er/up/../data.txt', resolved=scene.root / 'data.txt'),
            _read(f'{scene.root}/down/../../data.txt', resolved=scene.root / 'data.txt'),
        )

        observed = _observe(scene, _trace(*accesses), started_ns=time.time_ns())

        _recordable(observed)
        assert [path for _, path in _stored(observed)] == ['deep/er/up/../data.txt', 'down/../../data.txt']

    @pytest.mark.defect('followup:15603:5290500775e2e0fe')
    def test_a_write_through_a_dotdot_path_that_climbs_out_names_the_file_it_touched(self, scene: _Scene) -> None:
        canon = _a_second_root_seen_empty(scene)
        unlink = Write('unlink', f'{canon}/../flag', None, _TRACED_PID)

        observed = _observe(scene, _trace(writes=(unlink,)), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.WROTE_OUTSIDE}
        assert observed.writes == (observations.UnitWrite('unlink', str(canon.parent / 'flag')),)

    @pytest.mark.defect('followup:15603:5290500775e2e0fe')
    def test_a_write_open_of_a_fifo_through_a_dotdot_path_that_climbs_out_is_unresolved(self, scene: _Scene) -> None:
        fifo = scene.host / 'pipe'
        os.mkfifo(fifo)
        started = max(scene.started_ns, os.stat(fifo).st_ctime_ns + 1)
        opened = Write('openat', f'{scene.root}/../host/pipe', str(fifo), _TRACED_PID)

        observed = _observe(scene, _trace(writes=(opened,)), started_ns=started)

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()
        assert observed.writes == ()

    @pytest.mark.parametrize('given', [
        pytest.param('{canon_parent}/../canon/ws/flag', id='into-a-second-root'),
        pytest.param('{host}/../w/flag', id='into-the-root'),
    ])
    def test_a_dotdot_path_that_climbs_into_the_checkout_is_unresolved(self, scene: _Scene, given: str) -> None:
        canon = _a_second_root_seen_empty(scene)
        path = given.format(canon_parent=canon.parent, host=scene.host)

        observed = _observe(scene, _trace(_absent(path)), started_ns=time.time_ns(), second_roots=(canon,))

        assert observed.reasons == {R.UNRESOLVED_PATH}
        assert observed.observations == ()

    def test_a_dotdot_path_that_stays_outside_the_checkout_is_stored_as_given(self, scene: _Scene) -> None:
        given = f'{scene.host}/../host/tool'

        observed = _observe(scene, _trace(_read(given)))

        _recordable(observed)
        assert _stored(observed) == [(K.FILE, given)]

    def test_a_path_through_a_symlink_that_leads_out_of_the_checkout_is_stored_as_given(self, scene: _Scene) -> None:
        (scene.root / 'link').symlink_to(scene.host)
        (scene.root / 'out').symlink_to(scene.host / 'tool')
        accesses = (
            _absent(f'{scene.root}/link/flag'), _read(f'{scene.root}/sub/../out', resolved=scene.host / 'tool'),
        )

        observed = _observe(scene, _trace(*accesses), started_ns=time.time_ns())

        _recordable(observed)
        assert _stored(observed) == [(K.ABSENT, 'link/flag'), (K.FILE, 'sub/../out')]

    def test_a_dotdot_path_that_climbs_out_to_where_nothing_is_stored_leaves_the_unit_recordable(
        self, scene: _Scene,
    ) -> None:
        accesses = _read(f'{scene.root}/../unit-tmp/scratch'), _read(f'{scene.root}/../host/tool')

        observed = _observe(scene, _trace(*accesses), ignore=(str(scene.host),))

        _recordable(observed)
        assert observed.observations == ()

    def test_a_dotdot_path_that_climbs_out_into_the_git_store_is_live(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(f'{scene.root}/../main.git/HEAD')))

        assert observed.reasons == {R.LIVE}
        assert [item.cause for item in observed.live] == [observations.LiveCause.GIT_STORE]

    def test_a_write_to_an_output_through_a_dotdot_path_that_climbs_out_is_allowed(self, scene: _Scene) -> None:
        count = scene.host / 'count'
        write = Write('openat', f'{scene.root}/../host/count', str(count), _TRACED_PID)

        observed = _observe(scene, _trace(writes=(write,)), outputs=frozenset({PurePosixPath(count)}))

        _recordable(observed)


def _counting_listings(listed: list[str]) -> observations.Asker:
    """An asker that notes each directory it lists in *listed*."""
    def list_entries(path: str) -> list[tuple[str, str]]:
        listed.append(path)
        return observations.REAL_READS.list_entries(path)
    return _asker_reading(list_entries=list_entries)


_IN_ORDER = pytest.mark.parametrize('order', [(0, 1), (1, 0)], ids=['first-then-second', 'second-then-first'])


def _observe_each(
    moment: observations.Moment, units: tuple[tuple[UnitTrace, observations.UnitContext], ...], order: tuple[int, int],
) -> list[observations.ObservedUnit]:
    """Each of *units* observed at *moment*, in *order*; the results in the units' own order."""
    observed = {index: observations.observe(*units[index], moment) for index in order}
    return [observed[index] for index in range(len(units))]


class TestMoment:
    """The units observed at one Moment share each answer, and each keeps what is its own."""

    def test_a_directory_two_units_listed_is_listed_once_and_once_more_at_a_later_moment(self, scene: _Scene) -> None:
        listed: list[str] = []
        asker = _counting_listings(listed)
        trace = _trace(_listing(scene.root / 'listed'))
        moment = _moment(scene, asker=asker)

        first = observations.observe(trace, _unit(scene), moment)
        second = observations.observe(trace, _unit(scene, unit_temp=PurePosixPath('/tmp/df-unit-2')), moment)
        at_one_moment = list(listed)
        later = observations.observe(trace, _unit(scene), _moment(scene, asker=asker))

        _recordable(first)
        assert first == second == later and _stored(first) == [(K.DIRECTORY, 'listed')]
        assert at_one_moment == [str(scene.root / 'listed')]
        assert listed == at_one_moment * 2

    @_IN_ORDER
    def test_each_unit_is_judged_by_its_own_start(self, scene: _Scene, order: tuple[int, int]) -> None:
        changed_at = os.stat(scene.host / 'tool').st_ctime_ns
        trace = _trace(_read(scene.host / 'tool'))
        units = ((trace, _unit(scene, started_ns=changed_at)), (trace, _unit(scene, started_ns=changed_at + 1)))

        before, after = _observe_each(_moment(scene), units, order)

        assert before.reasons == {R.CHANGED_SINCE_START}
        _recordable(after)

    @_IN_ORDER
    def test_a_units_own_temporary_directory_stores_nothing_for_it_and_is_stored_for_another(
        self, scene: _Scene, order: tuple[int, int],
    ) -> None:
        scratch = scene.unit_temp / 'scratch'
        trace = _trace(_read(scratch))
        units = ((trace, _unit(scene)), (trace, _unit(scene, unit_temp=PurePosixPath('/tmp/df-unit-2'))))

        own, another = _observe_each(_moment(scene), units, order)

        assert _stored(own) == []
        assert _stored(another) == [(K.FILE, str(scratch))]
        _recordable(own)
        _recordable(another)

    @_IN_ORDER
    def test_a_proc_entry_is_ignored_for_the_unit_whose_tree_holds_the_pid_and_live_for_another(
        self, scene: _Scene, order: tuple[int, int],
    ) -> None:
        holding = _trace(_read(f'/proc/{_TRACED_PID}/status'))
        other_pids = frozenset({_TRACED_PID + 1})
        units = ((holding, _unit(scene)), (replace(holding, pids=other_pids, ended=other_pids), _unit(scene)))

        own, another = _observe_each(_moment(scene), units, order)

        _recordable(own)
        assert another.reasons == {R.LIVE}
        assert [item.cause for item in another.live] == [observations.LiveCause.OTHER_PROCESS]

    @_IN_ORDER
    def test_a_dotdot_path_is_certain_only_for_the_unit_started_after_its_directories_changed(
        self, scene: _Scene, order: tuple[int, int],
    ) -> None:
        trace = _trace(_read(f'{scene.root}/sub/../data.txt'))
        changed_at = os.stat(scene.root / 'sub').st_ctime_ns
        units = ((trace, _unit(scene)), (trace, _unit(scene, started_ns=changed_at)))

        after, before = _observe_each(_moment(scene), units, order)

        _recordable(after)
        assert _stored(after) == [(K.TRACKED, 'sub/../data.txt')]
        assert R.UNRESOLVED_PATH in before.reasons and before.observations == ()


class TestTwoCheckouts:
    @pytest.mark.defect('review:15445:cc021ebd9da6')
    def test_the_same_content_at_two_roots_gives_the_same_observations(self, tmp_path: Path) -> None:
        def reads(scene: _Scene) -> UnitTrace:
            cached = importlib.util.cache_from_source(str(scene.root / 'pkg' / 'mod.py'))
            return _trace(*(
                _read(path) for path in (
                    scene.root / 'data.txt', scene.root / 'untracked.txt', scene.root / 'target' / 'out.bin', cached,
                )
            ))
        first, second = (_built_scene(tmp_path / base) for base in ('one', 'two'))

        observed = _observe(first, reads(first))

        _recordable(observed)
        assert len(observed.observations) == 4
        assert observed.observations == _observe(second, reads(second)).observations


class TestChangeTime:
    def test_a_file_changed_at_or_after_the_start_is_changed_since_start(self, scene: _Scene) -> None:
        started = os.stat(scene.host / 'tool').st_ctime_ns

        observed = _observe(scene, _trace(_read(scene.host / 'tool')), started_ns=started)

        assert observed.reasons == {R.CHANGED_SINCE_START}

    @pytest.mark.defect('review:15445:1bf45ae5872d')
    @pytest.mark.parametrize('read', ['data.txt', 'untracked.txt'])
    def test_a_file_grown_while_its_answer_is_read_is_changed_since_start(self, scene: _Scene, read: str) -> None:
        grown = scene.root / read
        started = os.stat(grown).st_ctime_ns + 1

        observed = _observe(
            scene, _trace(_read(grown)), started_ns=started, asker=_asker_reading(open_bytes=_appending_first),
        )

        assert observed.reasons == {R.CHANGED_SINCE_START}

    def test_a_probe_through_a_directory_link_changed_since_the_start_is_changed_since_start(
        self, scene: _Scene,
    ) -> None:
        link = scene.root / 'link'
        link.symlink_to(scene.root / 'sub')

        observed = _observe(scene, _trace(_probe(link / 'f2')), started_ns=os.lstat(link).st_ctime_ns)

        assert observed.reasons == {R.CHANGED_SINCE_START}

    def test_an_absent_path_that_exists_now_is_changed_since_start(self, scene: _Scene) -> None:
        trace = _trace(_absent(scene.host / 'later'))
        _file(scene.host / 'later', b'')

        observed = _observe(scene, trace)

        assert observed.reasons == {R.CHANGED_SINCE_START}


def _asker_giving(*contents: bytes) -> observations.Asker:
    """An asker that reads the next of *contents* at each file it opens."""
    given = iter(contents)
    return _asker_reading(open_bytes=lambda path: io.BytesIO(next(given)))


class TestKernelFiles:
    """Files of /proc and /sys: the kernel's own, whose change time is when it made the inode, so it is
    not looked at, and of whose content only what describes the machine is stored."""

    @pytest.mark.parametrize(('access', 'path', 'kind'), [
        (PathAccessKind.READ, '/proc/version', K.FILE),
        (PathAccessKind.LISTING, '/proc/sys/kernel', K.DIRECTORY),
        (PathAccessKind.PROBE, '/sys/devices/system/cpu', K.ASKED),
    ])
    def test_an_inode_made_since_the_start_is_stored_all_the_same(
        self, scene: _Scene, access: PathAccessKind, path: str, kind: ObservationKind,
    ) -> None:
        observed = _observe(scene, _trace(_access(access, path)), started_ns=os.stat(path).st_ctime_ns)

        _recordable(observed)
        assert _stored(observed) == [(kind, path)]

    @pytest.mark.parametrize(('access', 'path', 'kind'), [
        (PathAccessKind.PROBE, '/sys/class/net/lo', K.ASKED),
        (PathAccessKind.LISTING, '/sys/class/net/lo', K.DIRECTORY),
        (PathAccessKind.READ, '/sys/class/net/lo/mtu', K.FILE),
    ])
    def test_a_link_and_its_target_both_made_since_the_start_are_stored_all_the_same(
        self, scene: _Scene, access: PathAccessKind, path: str, kind: ObservationKind,
    ) -> None:
        link = '/sys/class/net/lo'
        assert os.path.islink(link)
        older_of_the_two = min(os.lstat(link).st_ctime_ns, os.stat(link).st_ctime_ns)

        observed = _observe(scene, _trace(_access(access, path)), started_ns=older_of_the_two)

        _recordable(observed)
        assert _stored(observed) == [(kind, path)]

    def test_the_question_asked_of_a_device_leaves_out_when_the_kernel_made_it(self, tmp_path: Path) -> None:
        path = Path('/proc/version')
        made_ns = os.stat(path).st_ctime_ns

        asked = _asked(K.DEVICE, path, _roots(tmp_path))

        assert asked.changed_at_ns is not None and asked.changed_at_ns < made_ns

    def test_a_dotdot_path_over_a_directory_made_since_the_start_is_certain(self, scene: _Scene) -> None:
        given = '/proc/sys/kernel/../kernel/ostype'

        observed = _observe(scene, _trace(_read(given)), started_ns=os.stat('/proc/sys/kernel').st_ctime_ns)

        _recordable(observed)
        assert _stored(observed) == [(K.FILE, given)]

    def test_an_ordinary_link_to_one_still_counts_by_its_own_change_time(self, scene: _Scene) -> None:
        link = scene.host / 'version'
        link.symlink_to('/proc/version')

        observed = _observe(scene, _trace(_read(link)), started_ns=os.lstat(link).st_ctime_ns)

        assert observed.reasons == {R.CHANGED_SINCE_START}

    @pytest.mark.parametrize('access', [PathAccessKind.PROBE, PathAccessKind.READ])
    def test_an_ordinary_file_named_through_sys_still_counts_by_its_change_time(
        self, scene: _Scene, access: PathAccessKind,
    ) -> None:
        tool = scene.host / 'tool'

        observed = _observe(scene, _trace(_access(access, f'/sys/..{tool}')), started_ns=os.stat(tool).st_ctime_ns)

        assert observed.reasons == {R.CHANGED_SINCE_START}

    @pytest.mark.parametrize(('later', 'same'), [
        (b'model name\t: A\ncpu MHz\t\t: 2200.000\n', True), (b'model name\t: B\ncpu MHz\t\t: 3945.788\n', False),
    ], ids=['another-speed', 'another-processor'])
    def test_cpuinfo_answers_by_what_the_processor_is_not_by_its_speed_now(
        self, scene: _Scene, later: bytes, same: bool,
    ) -> None:
        asker = _asker_giving(b'model name\t: A\ncpu MHz\t\t: 3945.788\n', later)

        first, second = (_asked(K.FILE, Path('/proc/cpuinfo'), _roots(scene.root), asker).answer for _ in range(2))

        assert (first == second) is same

    def test_one_asker_reads_the_content_anew_each_time(self, scene: _Scene) -> None:
        asker = _asker_giving(b'one', b'two')

        first, second = (_asked(K.FILE, Path('/proc/version'), _roots(scene.root), asker).answer for _ in range(2))

        assert first != second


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


def _a_real_program() -> Path:
    """An ELF64 program of this host: the interpreter running the tests."""
    return Path(os.path.realpath(sys.executable))


class TestProgram:
    def test_two_copies_of_one_program_answer_alike_and_another_program_differently(self, tmp_path: Path) -> None:
        first, second = tmp_path / 'a' / 'app', tmp_path / 'b' / 'app'
        for copy in (first, second):
            copy.parent.mkdir()
            shutil.copyfile(_a_real_program(), copy)
        other = tmp_path / 'c' / 'app'
        other.parent.mkdir()
        shutil.copyfile(os.path.realpath(shutil.which('sh') or '/bin/sh'), other)
        roots = _roots(tmp_path)

        answer = _answer(K.PROGRAM, first, roots)

        assert answer == _answer(K.PROGRAM, second, roots)
        assert content_identity.content_identity(first).digest in answer
        assert _answer(K.PROGRAM, other, roots) != answer

    def test_a_file_that_is_no_elf64_program_answers_an_error_equal_to_no_identity(self, tmp_path: Path) -> None:
        script = _file(tmp_path / 'run.sh', b'#!/bin/sh\n', 0o755)
        program = tmp_path / 'app'
        shutil.copyfile(_a_real_program(), program)
        roots = _roots(tmp_path)

        answer = _asked(K.PROGRAM, script, roots)

        assert 'error' in answer.answer and answer.changed_at_ns is None
        assert answer.answer != _answer(K.PROGRAM, program, roots)
        assert _answer(K.PROGRAM, tmp_path / 'missing', roots) != answer.answer

    def test_a_program_answers_as_program_answer_of_its_content_identity(self, tmp_path: Path) -> None:
        program = tmp_path / 'app'
        shutil.copyfile(_a_real_program(), program)

        answer = _answer(K.PROGRAM, program, _roots(tmp_path))

        assert answer == observations.program_answer(content_identity.content_identity(program).digest)
        assert answer != observations.program_answer('another-identity')


class TestProgramIdentity:
    def test_it_is_the_content_identity_read_once_until_the_program_changes(self, tmp_path: Path) -> None:
        program = tmp_path / 'app'
        shutil.copyfile(_a_real_program(), program)
        opened: list[str] = []

        def open_bytes(path: str) -> BinaryIO:
            opened.append(path)
            return observations.REAL_READS.open_bytes(path)

        asker = _asker_reading(open_bytes=open_bytes)
        first = asker.program_identity(str(program))
        answered = _asked(K.PROGRAM, program, _roots(tmp_path), asker).answer
        read_once = list(opened)
        shutil.copyfile(os.path.realpath(shutil.which('sh') or '/bin/sh'), program)
        changed = asker.program_identity(str(program))

        assert first == content_identity.content_identity(_a_real_program()).digest
        assert answered == observations.program_answer(first)
        assert read_once == [str(program)] and opened == [str(program)] * 2
        assert changed == content_identity.content_identity(program).digest != first

    @pytest.mark.parametrize('what', ['script', 'directory', 'missing'])
    def test_what_is_no_program_raises_as_its_content_identity_does(self, tmp_path: Path, what: str) -> None:
        path = tmp_path / what
        if what == 'script':
            _file(path, b'#!/bin/sh\n', 0o755)
        elif what == 'directory':
            path.mkdir()
        refusals = (OSError, content_identity.ElfError)

        with pytest.raises(refusals):
            content_identity.content_identity(path)
        with pytest.raises(refusals):
            observations.Asker(object_format='sha1').program_identity(str(path))


class TestAnswersAsStored:
    def test_an_observation_answers_as_stored_until_what_it_read_changes(self, tmp_path: Path) -> None:
        data = _file(tmp_path / 'data.json', b'{"span": 3}\n')
        roots = _roots(tmp_path)
        asker = observations.Asker(object_format='sha1')
        stored = Observation(K.FILE, 'data.json', _answer(K.FILE, data, roots))

        def ask(kind: ObservationKind, path: str) -> observations.Asked | observations.NotAskable:
            return asker.ask(kind, roots.asked(path), roots)

        assert observations.answers_as_stored(stored, ask)
        data.write_bytes(b'{"span": 4}\n')
        assert not observations.answers_as_stored(stored, ask)

    def test_a_question_with_no_answer_does_not_answer_as_stored(self) -> None:
        stored = Observation(K.BYTECODE, 'x.pyc', 'any')

        assert not observations.answers_as_stored(
            stored, lambda _kind, _path: observations.NotAskable(NotRecordedReason.NO_BYTECODE_SOURCE, 'gone'),
        )


class TestTree:
    def test_a_tree_answers_every_entry_beneath_it_by_relative_name_and_type_sorted(self, tmp_path: Path) -> None:
        _file(tmp_path / 'src' / 'lib.rs', b'fn a() {}\n')
        _file(tmp_path / 'src' / 'b' / 'mod.rs', b'')
        os.symlink('lib.rs', tmp_path / 'src' / 'link')

        answer = _answer(K.TREE, tmp_path / 'src', _roots(tmp_path))

        assert json.loads(answer) == {'tree': [['b', 'directory'], ['b/mod.rs', 'file'], ['lib.rs', 'file'],
                                               ['link', 'symlink']]}

    def test_a_file_added_two_levels_down_changes_the_answer_and_content_does_not(self, tmp_path: Path) -> None:
        lib = _file(tmp_path / 'src' / 'lib.rs', b'fn a() {}\n')
        (tmp_path / 'src' / 'b' / 'c').mkdir(parents=True)
        roots = _roots(tmp_path)
        before = _answer(K.TREE, tmp_path / 'src', roots)

        lib.write_bytes(b'fn b() {}\n')
        same = _answer(K.TREE, tmp_path / 'src', roots)
        _file(tmp_path / 'src' / 'b' / 'c' / 'new.rs', b'')

        assert same == before
        assert _answer(K.TREE, tmp_path / 'src', roots) != before

    def test_a_tree_is_never_followed_through_a_symlink_beneath_it(self, tmp_path: Path) -> None:
        _file(tmp_path / 'elsewhere' / 'big.rs', b'')
        (tmp_path / 'src').mkdir()
        os.symlink(tmp_path / 'elsewhere', tmp_path / 'src' / 'away')

        answer = _answer(K.TREE, tmp_path / 'src', _roots(tmp_path))

        assert json.loads(answer) == {'tree': [['away', 'symlink']]}


class TestAskedAgain:
    def test_a_stored_path_is_asked_where_it_lies(self, tmp_path: Path) -> None:
        roots = _roots(tmp_path / 'w')

        assert roots.asked('.') == str(tmp_path / 'w')
        assert roots.asked('sub/a.txt') == str(tmp_path / 'w' / 'sub' / 'a.txt')
        assert roots.asked('/usr/bin/sh') == '/usr/bin/sh'
        for path in (str(tmp_path / 'w'), str(tmp_path / 'w' / 'sub' / 'a.txt'), '/usr/bin/sh'):
            assert roots.asked(roots.stored(path)) == path


class TestObservedPrograms:
    def test_a_read_or_execution_of_a_named_program_is_its_content_identity(self, scene: _Scene) -> None:
        program = scene.root / 'target' / 'debug' / 'app'
        program.parent.mkdir()
        shutil.copyfile(_a_real_program(), program)
        named = frozenset({PurePosixPath(program)})

        observed = _observe(scene, _trace(_read(program), _read(scene.host / 'tool')), programs=named)

        assert _stored(observed) == [(K.FILE, str(scene.host / 'tool')), (K.PROGRAM, 'target/debug/app')]
        [stored] = [item for item in observed.observations if item.kind is K.PROGRAM]
        assert stored.answer == _answer(K.PROGRAM, program, _roots(scene.root))

    def test_an_executed_file_no_pass_names_stays_a_file(self, scene: _Scene) -> None:
        observed = _observe(scene, _trace(_read(scene.root / 'target' / 'out.bin')),
                            programs=frozenset({PurePosixPath(scene.root / 'target' / 'other')}))

        assert _stored(observed) == [(K.FILE, 'target/out.bin')]
