"""The test-unit cache's observations (``verify_cache.units.observations``): the observation table of A8.4 in
plans/verify-result-cache-prd-a8-recorded-runs.md, and the answer each of its kinds is stored with.

Small cases on tmp_path only: the askers read real files there, and no process is spawned.
"""
from __future__ import annotations

import importlib.util
import os
import py_compile
from pathlib import Path

from orchestrator.verify_cache.units import observations
from orchestrator.verify_cache.units.documents import NotRecordedReason, ObservationKind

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
