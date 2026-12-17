"""The scratch temp root: where a test session's temp files go, and the root's lifecycle.

``df_pytest_scratch_temp`` puts a session's temp root on tmpfs when the host's
readings clear every floor, and on disk otherwise. These tests drive its public
API over stand-in host files and a stand-in mount under tmp_path; nothing is
created under the real tmpfs mount.
"""

from __future__ import annotations

import errno
import fcntl
import os
import stat
from pathlib import Path

import pytest

from df_pytest_scratch_temp import (
    CGROUP_HEADROOM_FLOOR_BYTES,
    MEM_AVAILABLE_FLOOR_BYTES,
    SWITCH_ENV,
    TMPFS_FREE_FLOOR_BYTES,
    TMPFS_MOUNT,
    Fallback,
    Host,
    HostReadings,
    allocate_root,
    choose,
    new_root_path,
    read_host,
    release,
)

AF_UNIX_PATH_LIMIT_BYTES = 108
SOCKET_HEADROOM_BYTES = 10
GIB = 1024 ** 3

CLEAR = HostReadings(
    mount_is_tmpfs=True,
    tmpfs_free_bytes=TMPFS_FREE_FLOOR_BYTES,
    mem_available_bytes=MEM_AVAILABLE_FLOOR_BYTES,
    cgroup_headroom_bytes=CGROUP_HEADROOM_FLOOR_BYTES,
)


class TestChoose:
    def test_tmpfs_is_chosen_when_every_reading_is_exactly_at_its_floor(self) -> None:
        choice = choose(CLEAR, {})
        assert choice.fallback is None

    def test_the_switch_on_chooses_tmpfs(self) -> None:
        assert choose(CLEAR, {SWITCH_ENV: '1'}).fallback is None

    def test_the_switch_off_falls_back_to_disk_naming_the_switch(self) -> None:
        choice = choose(CLEAR, {SWITCH_ENV: '0'})
        assert choice.fallback is Fallback.SWITCH_OFF
        assert choice.root is None
        assert SWITCH_ENV in choice.detail

    @pytest.mark.parametrize('value', ['', 'yes', 'true', '2', ' 1'])
    def test_any_other_switch_value_is_a_usage_error_naming_the_variable(self, value: str) -> None:
        with pytest.raises(pytest.UsageError, match=SWITCH_ENV):
            choose(CLEAR, {SWITCH_ENV: value})

    def test_a_mount_that_is_not_tmpfs_falls_back(self) -> None:
        choice = choose(HostReadings(False, CLEAR.tmpfs_free_bytes, None, None), {})
        assert choice.fallback is Fallback.MOUNT_NOT_TMPFS
        assert choice.root is None

    @pytest.mark.parametrize(('field', 'floor', 'fallback'), [
        ('tmpfs_free_bytes', TMPFS_FREE_FLOOR_BYTES, Fallback.TMPFS_FREE_BELOW_FLOOR),
        ('mem_available_bytes', MEM_AVAILABLE_FLOOR_BYTES, Fallback.MEM_AVAILABLE_BELOW_FLOOR),
        ('cgroup_headroom_bytes', CGROUP_HEADROOM_FLOOR_BYTES, Fallback.CGROUP_HEADROOM_BELOW_FLOOR),
    ])
    def test_a_reading_one_byte_below_its_floor_falls_back_naming_the_value_and_the_floor(
        self, field: str, floor: int, fallback: Fallback,
    ) -> None:
        readings = HostReadings(**{**CLEAR.__dict__, field: floor - 1})
        choice = choose(readings, {})
        assert choice.fallback is fallback
        assert choice.root is None
        assert str(floor - 1) in choice.detail
        assert str(floor) in choice.detail

    def test_unknown_memory_and_cgroup_readings_do_not_block(self) -> None:
        readings = HostReadings(True, TMPFS_FREE_FLOOR_BYTES, None, None)
        assert choose(readings, {}).fallback is None


def _host(tmp_path: Path, *, mounts: str = '', meminfo: str = '', cgroup: str = '') -> Host:
    mount = tmp_path / 'shm'
    mount.mkdir(exist_ok=True)
    files = {'mounts': mounts, 'meminfo': meminfo, 'cgroup': cgroup}
    for name, text in files.items():
        (tmp_path / name).write_text(text, encoding='utf-8')
    cgroup_root = tmp_path / 'cgroupfs'
    cgroup_root.mkdir(exist_ok=True)
    return Host(
        mount=mount, mounts_file=tmp_path / 'mounts', meminfo_file=tmp_path / 'meminfo',
        cgroup_file=tmp_path / 'cgroup', cgroup_root=cgroup_root,
    )


def _cgroup(root: Path, relative: str, **files: str) -> None:
    directory = root / relative if relative else root
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in files.items():
        (directory / name.replace('_', '.')).write_text(text + '\n', encoding='utf-8')


class TestReadHost:
    def test_a_tmpfs_mounts_line_for_the_mount_reads_as_tmpfs(self, tmp_path: Path) -> None:
        host = _host(tmp_path)
        host.mounts_file.write_text(
            f'/dev/sda1 / ext4 rw 0 0\ntmpfs {host.mount} tmpfs rw,nosuid,nodev 0 0\n', encoding='utf-8',
        )
        assert read_host(host).mount_is_tmpfs is True

    def test_an_ext4_line_for_the_mount_does_not_read_as_tmpfs(self, tmp_path: Path) -> None:
        host = _host(tmp_path)
        host.mounts_file.write_text(f'/dev/sda2 {host.mount} ext4 rw 0 0\n', encoding='utf-8')
        assert read_host(host).mount_is_tmpfs is False

    def test_a_mount_with_no_mounts_line_does_not_read_as_tmpfs(self, tmp_path: Path) -> None:
        host = _host(tmp_path, mounts='tmpfs /run tmpfs rw 0 0\n')
        assert read_host(host).mount_is_tmpfs is False

    def test_mem_available_in_kb_reads_as_bytes(self, tmp_path: Path) -> None:
        host = _host(tmp_path, meminfo='MemTotal:       131072000 kB\nMemAvailable:   47185920 kB\n')
        assert read_host(host).mem_available_bytes == 47185920 * 1024

    def test_no_mem_available_line_reads_as_unknown(self, tmp_path: Path) -> None:
        host = _host(tmp_path, meminfo='MemTotal:       131072000 kB\n')
        assert read_host(host).mem_available_bytes is None

    def test_tmpfs_free_comes_from_statvfs_of_the_mount(self, tmp_path: Path) -> None:
        host = _host(tmp_path)
        before = os.statvfs(host.mount)
        free = read_host(host).tmpfs_free_bytes
        after = os.statvfs(host.mount)
        # Other writers share the filesystem, so the reading is bracketed rather than matched.
        bracket = sorted(s.f_bavail * s.f_frsize for s in (before, after))
        slack = 64 * 1024 * 1024
        assert free % before.f_frsize == 0
        assert bracket[0] - slack <= free <= bracket[1] + slack

    def test_cgroup_headroom_is_the_least_over_the_cgroup_and_its_ancestors(self, tmp_path: Path) -> None:
        host = _host(tmp_path, cgroup='0::/system.slice/leg.scope\n')
        _cgroup(host.cgroup_root, '', memory_current=str(90 * GIB))
        _cgroup(host.cgroup_root, 'system.slice', memory_max=str(40 * GIB), memory_high='max',
                memory_current=str(30 * GIB))
        _cgroup(host.cgroup_root, 'system.slice/leg.scope', memory_max=str(32 * GIB),
                memory_high=str(20 * GIB), memory_current=str(5 * GIB))
        # leg.scope: min(32, 20) - 5 = 15 GiB; system.slice: 40 - 30 = 10 GiB; the root is unlimited.
        assert read_host(host).cgroup_headroom_bytes == 10 * GIB

    def test_memory_high_is_the_limit_when_it_is_the_lower(self, tmp_path: Path) -> None:
        host = _host(tmp_path, cgroup='0::/leg.scope\n')
        _cgroup(host.cgroup_root, 'leg.scope', memory_max=str(32 * GIB), memory_high=str(20 * GIB),
                memory_current=str(5 * GIB))
        assert read_host(host).cgroup_headroom_bytes == 15 * GIB

    def test_no_limited_cgroup_reads_as_unlimited(self, tmp_path: Path) -> None:
        host = _host(tmp_path, cgroup='0::/user.slice/session.scope\n')
        _cgroup(host.cgroup_root, 'user.slice', memory_max='max', memory_high='max', memory_current='1')
        _cgroup(host.cgroup_root, 'user.slice/session.scope', memory_max='max', memory_current='1')
        assert read_host(host).cgroup_headroom_bytes is None

    def test_no_cgroup_v2_line_reads_as_unlimited(self, tmp_path: Path) -> None:
        host = _host(tmp_path, cgroup='12:memory:/user.slice\n')
        assert read_host(host).cgroup_headroom_bytes is None


def _lock_is_held(lock: Path) -> bool:
    fd = os.open(lock, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


class TestRootLifecycle:
    @pytest.fixture
    def mount(self, tmp_path: Path) -> Path:
        directory = tmp_path / 'shm'
        directory.mkdir()
        return directory

    def test_allocate_gives_a_fresh_0700_root_and_holds_its_lock(self, mount: Path) -> None:
        held = allocate_root(mount)
        try:
            status = held.root.lstat()
            assert stat.S_ISDIR(status.st_mode)
            assert stat.S_IMODE(status.st_mode) == 0o700
            assert status.st_uid == os.getuid()
            assert list(held.root.iterdir()) == []
            assert held.root.is_relative_to(mount)
            assert _lock_is_held(held.lock)
        finally:
            release(held)

    def test_a_second_allocation_leaves_a_held_root_alone(self, mount: Path) -> None:
        first = allocate_root(mount)
        (first.root / 'kept').write_text('x', encoding='utf-8')
        second = allocate_root(mount)
        try:
            assert second.root != first.root
            assert (first.root / 'kept').read_text(encoding='utf-8') == 'x'
            assert _lock_is_held(first.lock)
        finally:
            release(second)
            release(first)

    def test_the_next_allocation_reaps_a_killed_sessions_root(self, mount: Path) -> None:
        killed = allocate_root(mount)
        (killed.root / 'b' / 'test_x0').mkdir(parents=True)
        (killed.root / 'b' / 'test_x0' / 'file').write_text('x', encoding='utf-8')
        os.close(killed.lock_fd)

        survivor = allocate_root(mount)
        try:
            assert not killed.root.exists()
            assert not killed.lock.exists()
        finally:
            release(survivor)

    def test_release_removes_the_root_and_the_lock_and_closes_the_fd(self, mount: Path) -> None:
        held = allocate_root(mount)
        read_only = held.root / 'read-only'
        read_only.mkdir()
        (read_only / 'file').write_text('x', encoding='utf-8')
        read_only.chmod(0o500)

        release(held)

        assert not held.root.exists()
        assert not held.lock.exists()
        with pytest.raises(OSError) as closed:
            os.fstat(held.lock_fd)
        assert closed.value.errno == errno.EBADF

    def test_allocate_refuses_a_private_parent_open_to_other_users(self, mount: Path) -> None:
        probe = allocate_root(mount)
        parent = probe.root.parent
        release(probe)
        parent.chmod(0o777)
        try:
            with pytest.raises(PermissionError):
                allocate_root(mount)
        finally:
            parent.chmod(0o700)


@pytest.mark.parametrize('below_the_root', [
    pytest.param(('b',), id='controller-basetemp'),
    pytest.param(('pytest-of-leo', 'pytest-0'), id='nested-session-default'),
])
def test_a_socket_in_a_tests_tmp_path_under_the_tmpfs_root_leaves_10_bytes_under_the_af_unix_limit(
    below_the_root: tuple[str, ...],
) -> None:
    root = new_root_path(TMPFS_MOUNT, uid=1000)
    tmp_path_name_truncated_by_pytest = 't' * 30 + '0'
    socket_path = root.joinpath(*below_the_root, 'popen-gw3', tmp_path_name_truncated_by_pytest, 'daemon.sock')
    socket_path_bytes = len(os.fsencode(socket_path))
    headroom = AF_UNIX_PATH_LIMIT_BYTES - socket_path_bytes
    assert headroom >= SOCKET_HEADROOM_BYTES, (
        f'{socket_path} is {socket_path_bytes} bytes, leaving {headroom} under the '
        f'{AF_UNIX_PATH_LIMIT_BYTES}-byte AF_UNIX limit; at least {SOCKET_HEADROOM_BYTES} are required'
    )
