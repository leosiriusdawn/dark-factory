"""The scratch temp root: where a test session's temp files go, and the root's lifecycle.

``df_pytest_scratch_temp`` puts a session's temp root on tmpfs when the host's
readings clear every floor, and on disk otherwise. These tests drive its public
API over stand-in host files and a stand-in mount under tmp_path; nothing is
created under the real tmpfs mount.
"""

from __future__ import annotations

import errno
import fcntl
import fnmatch
import os
import stat
import tempfile
from pathlib import Path

import pytest

from df_pytest_cost_class import CENSUS_ENV, MODE_ENV, VERIFY_ROLE_ENV
from df_pytest_scratch_temp import (
    CGROUP_HEADROOM_FLOOR_BYTES,
    MEM_AVAILABLE_FLOOR_BYTES,
    ROOT_ENV,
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
    reap_dead_roots,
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

    def test_reaping_removes_a_killed_sessions_root_and_its_lock(self, mount: Path) -> None:
        killed = allocate_root(mount)
        (killed.root / 'b' / 'test_x0').mkdir(parents=True)
        (killed.root / 'b' / 'test_x0' / 'file').write_text('x', encoding='utf-8')
        os.close(killed.lock_fd)

        reap_dead_roots(mount)

        assert not killed.root.exists()
        assert not killed.lock.exists()

    def test_reaping_leaves_a_held_root_and_its_lock_alone(self, mount: Path) -> None:
        held = allocate_root(mount)
        try:
            (held.root / 'kept').write_text('x', encoding='utf-8')

            reap_dead_roots(mount)

            assert (held.root / 'kept').read_text(encoding='utf-8') == 'x'
            assert _lock_is_held(held.lock)
        finally:
            release(held)

    def test_reaping_with_no_private_parent_creates_nothing(self, mount: Path) -> None:
        assert reap_dead_roots(mount) is None
        assert not os.path.lexists(mount / f'df{os.getuid()}')

    def test_reaping_a_missing_mount_does_not_raise(self, tmp_path: Path) -> None:
        reap_dead_roots(tmp_path / 'absent')

    def test_reaping_leaves_a_parent_open_to_other_users_alone_without_raising(self, mount: Path) -> None:
        dead = allocate_root(mount)
        os.close(dead.lock_fd)
        parent = dead.root.parent
        parent.chmod(0o777)
        try:
            reap_dead_roots(mount)

            assert dead.root.exists()
            assert dead.lock.exists()
        finally:
            parent.chmod(0o700)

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


# ---------------------------------------------------------------------------
# arm_scratch_temp_root, through in-process inner sessions
# ---------------------------------------------------------------------------

_TEMP_ENV = ('TMPDIR', 'PYTEST_DEBUG_TEMPROOT', ROOT_ENV)


def _clearing_host(tmp_path: Path, *, fstype: str = 'tmpfs') -> Host:
    """A stand-in host whose mount is a tmp dir listed as *fstype*, with memory and cgroup readings that clear."""
    (tmp_path / 'host').mkdir()
    host = _host(
        tmp_path / 'host', meminfo=f'MemAvailable:   {MEM_AVAILABLE_FLOOR_BYTES // 1024} kB\n', cgroup='0::/\n',
    )
    host.mounts_file.write_text(f'{fstype} {host.mount} {fstype} rw 0 0\n', encoding='utf-8')
    return host


def _arming_conftest(host: Host, *, keep_basetemp: bool = False, worker: bool = False, cost_class: bool = False) -> str:
    lines = [
        'from pathlib import Path',
        '',
        'import df_pytest_cost_class',
        'import df_pytest_scratch_temp',
        '',
        'HOST = df_pytest_scratch_temp.Host(',
        f'    mount=Path({str(host.mount)!r}),',
        f'    mounts_file=Path({str(host.mounts_file)!r}),',
        f'    meminfo_file=Path({str(host.meminfo_file)!r}),',
        f'    cgroup_file=Path({str(host.cgroup_file)!r}),',
        f'    cgroup_root=Path({str(host.cgroup_root)!r}),',
        ')',
        '',
        '',
        'def pytest_configure(config):',
    ]
    if not keep_basetemp:
        lines.append('    config.option.basetemp = None  # a plain session gives none, whatever pytester passes')
    if worker:
        lines.append("    config.workerinput = {'workerid': 'gw0'}")
    lines.append('    df_pytest_scratch_temp.arm_scratch_temp_root(config, host=HOST)')
    if worker:
        lines.append('    del config.workerinput')
    if cost_class:
        lines.append('    df_pytest_cost_class.arm_cost_class_enforcement(config)')
    return '\n'.join(lines) + '\n'


def _environment() -> dict[str, str | None]:
    return {name: os.environ.get(name) for name in _TEMP_ENV}


def _private_parent_of(host: Host) -> Path:
    return host.mount / f'df{os.getuid()}'


def _allocated(host: Host) -> list[Path]:
    parent = _private_parent_of(host)
    return sorted(parent.iterdir()) if parent.exists() else []


class TestArming:
    @pytest.fixture
    def inner(self, pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> pytest.Pytester:
        """Absent TMPDIR and ROOT_ENV, and a private PYTEST_DEBUG_TEMPROOT, so a disk fallback stays in tmp_path."""
        for name in ('TMPDIR', ROOT_ENV, MODE_ENV, VERIFY_ROLE_ENV, CENSUS_ENV, SWITCH_ENV):
            monkeypatch.delenv(name, raising=False)
        debug_temproot = tmp_path / 'debug-temproot'
        debug_temproot.mkdir()
        monkeypatch.setenv('PYTEST_DEBUG_TEMPROOT', str(debug_temproot))
        pytester.makeini('[pytest]\nasyncio_default_fixture_loop_scope = function\n')
        return pytester

    def test_a_session_runs_under_its_tmpfs_root(self, inner: pytest.Pytester, tmp_path: Path) -> None:
        host = _clearing_host(tmp_path)
        parent = _private_parent_of(host).resolve()
        inner.makeconftest(_arming_conftest(host))
        inner.makepyfile(test_inner=(
            'import os\nimport tempfile\nfrom pathlib import Path\n\n'
            'from df_pytest_scratch_temp import ROOT_ENV, scratch_temp_choice\n\n\n'
            'def test_runs_under_the_root(tmp_path, request):\n'
            '    root = Path(os.environ[ROOT_ENV])\n'
            f'    assert root.parent == Path({str(parent)!r})\n'
            '    assert tmp_path.is_relative_to(root)\n'
            '    assert tempfile.gettempdir() == str(root)\n'
            "    assert os.environ['TMPDIR'] == str(root)\n"
            "    assert os.environ['PYTEST_DEBUG_TEMPROOT'] == str(root)\n"
            '    assert scratch_temp_choice(request.config).root == root\n'
            '    assert scratch_temp_choice(request.config).fallback is None\n'
        ))
        environment, tempdir = _environment(), tempfile.tempdir

        result = inner.runpytest_inprocess()

        result.assert_outcomes(passed=1)
        assert _allocated(host) == []
        assert _environment() == environment
        assert tempfile.tempdir == tempdir
        summary = [line for line in result.outlines if 'df-scratch-temp:' in line]
        assert len(summary) == 1, result.outlines
        assert fnmatch.fnmatch(summary[0], f'*df-scratch-temp: tmpfs root {parent}/* held *MiB at session end*')

    def test_a_given_basetemp_allocates_nothing_and_leaves_the_environment(
        self, inner: pytest.Pytester, tmp_path: Path,
    ) -> None:
        host = _clearing_host(tmp_path)
        inner.makeconftest(_arming_conftest(host, keep_basetemp=True))
        environment, tempdir = _environment(), tempfile.gettempdir()
        inner.makepyfile(test_inner=(
            'import os\nimport tempfile\n\n'
            'from df_pytest_scratch_temp import Fallback, scratch_temp_choice\n\n\n'
            'def test_keeps_the_given_basetemp(request):\n'
            '    choice = scratch_temp_choice(request.config)\n'
            '    assert choice.fallback is Fallback.BASETEMP_GIVEN\n'
            '    assert choice.root is None\n'
            f'    assert {{name: os.environ.get(name) for name in {_TEMP_ENV!r}}} == {environment!r}\n'
            f'    assert tempfile.gettempdir() == {tempdir!r}\n'
        ))

        inner.runpytest_inprocess(f'--basetemp={tmp_path / "given-basetemp"}').assert_outcomes(passed=1)

        assert not _private_parent_of(host).exists()
        assert _environment() == environment

    def test_a_nested_session_keeps_the_root_it_inherits(
        self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        host = _clearing_host(tmp_path)
        inherited = tmp_path / 'inherited-root'
        inherited.mkdir()
        for name in _TEMP_ENV:
            monkeypatch.setenv(name, str(inherited))
        monkeypatch.setattr(tempfile, 'tempdir', str(inherited))
        inner.makeconftest(_arming_conftest(host))
        inner.makepyfile(test_inner=(
            'from pathlib import Path\n\n'
            'from df_pytest_scratch_temp import scratch_temp_choice\n\n\n'
            'def test_inherits(tmp_path, request):\n'
            '    choice = scratch_temp_choice(request.config)\n'
            f'    assert choice.root == Path({str(inherited.resolve())!r})\n'
            '    assert choice.fallback is None\n'
            '    assert tmp_path.is_relative_to(choice.root)\n'
        ))

        inner.runpytest_inprocess().assert_outcomes(passed=1)

        assert not _private_parent_of(host).exists()
        assert inherited.is_dir()

    def test_a_mount_that_is_not_tmpfs_keeps_the_session_on_disk(self, inner: pytest.Pytester, tmp_path: Path) -> None:
        host = _clearing_host(tmp_path, fstype='ext4')
        inner.makeconftest(_arming_conftest(host))
        environment = _environment()
        inner.makepyfile(test_inner=(
            'import os\n\n'
            'from df_pytest_scratch_temp import Fallback, scratch_temp_choice\n\n\n'
            'def test_on_disk(request):\n'
            '    choice = scratch_temp_choice(request.config)\n'
            '    assert choice.fallback is Fallback.MOUNT_NOT_TMPFS\n'
            '    assert choice.root is None\n'
            f'    assert {{name: os.environ.get(name) for name in {_TEMP_ENV!r}}} == {environment!r}\n'
        ))

        result = inner.runpytest_inprocess()

        result.assert_outcomes(passed=1)
        assert not _private_parent_of(host).exists()
        result.stdout.fnmatch_lines([f'*df-scratch-temp: disk ({Fallback.MOUNT_NOT_TMPFS.value}: *)*'])

    @pytest.mark.defect('review:13893:539ebfe3bf42')
    def test_a_session_below_a_floor_still_reaps_a_dead_sessions_root(
        self, inner: pytest.Pytester, tmp_path: Path,
    ) -> None:
        host = _clearing_host(tmp_path)
        dead = allocate_root(host.mount)
        (dead.root / 'b').mkdir()
        (dead.root / 'b' / 'file').write_text('x', encoding='utf-8')
        os.close(dead.lock_fd)
        host.meminfo_file.write_text(f'MemAvailable:   {MEM_AVAILABLE_FLOOR_BYTES // 1024 - 1} kB\n', encoding='utf-8')
        inner.makeconftest(_arming_conftest(host))
        inner.makepyfile(test_inner='def test_trivial():\n    pass\n')

        result = inner.runpytest_inprocess()

        result.assert_outcomes(passed=1)
        assert not dead.root.exists()
        assert not dead.lock.exists()
        result.stdout.fnmatch_lines([f'*df-scratch-temp: disk ({Fallback.MEM_AVAILABLE_BELOW_FLOOR.value}: *)*'])

    def test_a_given_basetemp_leaves_even_a_dead_root_alone(self, inner: pytest.Pytester, tmp_path: Path) -> None:
        host = _clearing_host(tmp_path)
        dead = allocate_root(host.mount)
        (dead.root / 'b').mkdir()
        (dead.root / 'b' / 'file').write_text('x', encoding='utf-8')
        os.close(dead.lock_fd)
        inner.makeconftest(_arming_conftest(host, keep_basetemp=True))
        inner.makepyfile(test_inner='def test_trivial():\n    pass\n')

        inner.runpytest_inprocess(f'--basetemp={tmp_path / "given-basetemp"}').assert_outcomes(passed=1)

        assert dead.root.exists()
        assert dead.lock.exists()

    def test_cost_class_enforcement_armed_after_it_treats_tmp_path_as_temp(
        self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        monkeypatch.setenv(MODE_ENV, 'raise')
        host = _clearing_host(tmp_path)
        inner.makeconftest(_arming_conftest(host, cost_class=True))
        inner.makepyfile(test_inner='import os\n\n\ndef test_walks_tmp_path(tmp_path):\n    os.walk(tmp_path)\n')

        inner.runpytest_inprocess().assert_outcomes(passed=1)

    def test_an_xdist_worker_reports_the_root_its_controller_allocated(
        self, inner: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        host = _clearing_host(tmp_path)
        controller_root = tmp_path / 'controller-root'
        controller_root.mkdir()
        monkeypatch.setenv(ROOT_ENV, str(controller_root))
        inner.makeconftest(_arming_conftest(host, worker=True))
        inner.makepyfile(test_inner=(
            'from pathlib import Path\n\n'
            'from df_pytest_scratch_temp import scratch_temp_choice\n\n\n'
            'def test_worker(request):\n'
            '    choice = scratch_temp_choice(request.config)\n'
            f'    assert choice.root == Path({str(controller_root.resolve())!r})\n'
            '    assert choice.fallback is None\n'
        ))

        inner.runpytest_inprocess().assert_outcomes(passed=1)

        assert not _private_parent_of(host).exists()
        assert controller_root.is_dir()

    def test_an_xdist_worker_of_a_disk_session_allocates_nothing_and_says_so(
        self, inner: pytest.Pytester, tmp_path: Path,
    ) -> None:
        host = _clearing_host(tmp_path)
        inner.makeconftest(_arming_conftest(host, worker=True))
        inner.makepyfile(test_inner=(
            'from df_pytest_scratch_temp import Fallback, scratch_temp_choice\n\n\n'
            'def test_worker(request):\n'
            '    choice = scratch_temp_choice(request.config)\n'
            '    assert choice.root is None\n'
            '    assert choice.fallback is Fallback.WORKER_OF_A_DISK_SESSION\n'
        ))

        inner.runpytest_inprocess().assert_outcomes(passed=1)

        assert not _private_parent_of(host).exists()
