"""Where a test session's temp files go: a private root on tmpfs when the host can afford it, else disk.

A session armed from its test root's ``pytest_configure`` puts its temp root on
the tmpfs at ``TMPFS_MOUNT`` only when that mount is a tmpfs, fewer than
``LIVE_ROOTS_CAP`` other sessions' roots are live there, and every reading
clears its floor: tmpfs free space net of ``ROOT_FOOTPRINT_BYTES`` per live
root, ``MemAvailable``, and the cgroup v2 memory headroom of this process's
cgroup and its ancestors, because tmpfs pages are RAM charged to the writer's
cgroup. Otherwise it stays on disk and says why.
``DF_TEST_SCRATCH_TMPFS=0`` keeps a session on disk. Each root is held by a
flock, removed when its session ends, and reaped by the next controlling
session once no live process holds its lock. STDLIB + PYTEST ONLY, like
``df_pytest_isolation.py``: test-root conftests import this module.
"""
from __future__ import annotations

import contextlib
import enum
import fcntl
import os
import secrets
import shutil
import stat
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

__all__ = [
    'CGROUP_HEADROOM_FLOOR_BYTES',
    'LIVE_ROOTS_CAP',
    'MEM_AVAILABLE_FLOOR_BYTES',
    'ROOT_ENV',
    'ROOT_FOOTPRINT_BYTES',
    'SWITCH_ENV',
    'TMPFS_FREE_FLOOR_BYTES',
    'TMPFS_MOUNT',
    'Fallback',
    'HeldRoot',
    'Host',
    'HostReadings',
    'REAL_HOST',
    'ScratchTempChoice',
    'allocate_root',
    'arm_scratch_temp_root',
    'choose',
    'new_root_path',
    'read_host',
    'reap_dead_roots',
    'release',
    'scratch_temp_choice',
]

TMPFS_MOUNT = Path('/dev/shm')
SWITCH_ENV = 'DF_TEST_SCRATCH_TMPFS'
ROOT_ENV = 'DF_TEST_SCRATCH_ROOT'

_GIB = 1024 ** 3
TMPFS_FREE_FLOOR_BYTES = 8 * _GIB
MEM_AVAILABLE_FLOOR_BYTES = 32 * _GIB
CGROUP_HEADROOM_FLOOR_BYTES = 16 * _GIB
#: What one session's root may grow to: a full orchestrator suite's held 2,522 MiB on 2026-12-17, rounded up.
ROOT_FOOTPRINT_BYTES = 5 * _GIB // 2
#: The most roots live at once, this session's included. The floors see only what live roots hold so far,
#: so this bounds what roots that have not grown yet can still take to half the MemAvailable floor.
LIVE_ROOTS_CAP = MEM_AVAILABLE_FLOOR_BYTES // 2 // ROOT_FOOTPRINT_BYTES

_SWITCH_VALUES = ('0', '1')
_ROOT_NAME_BYTES = 2
_ROOT_NAME_ATTEMPTS = 16
_LOCK_SUFFIX = '.lock'
_UNLIMITED = 'max'


@dataclass(frozen=True)
class HostReadings:
    """What the choice reads off the host. None means unknown or unlimited, which never blocks.

    *live_roots* counts other sessions' roots of this uid under the mount whose lock a live process holds.
    """

    mount_is_tmpfs: bool
    tmpfs_free_bytes: int
    mem_available_bytes: int | None
    cgroup_headroom_bytes: int | None
    live_roots: int = 0


@dataclass(frozen=True)
class Host:
    """Where the readings come from: the real host by default, stand-in files in tests."""

    mount: Path = TMPFS_MOUNT
    mounts_file: Path = Path('/proc/self/mounts')
    meminfo_file: Path = Path('/proc/meminfo')
    cgroup_file: Path = Path('/proc/self/cgroup')
    cgroup_root: Path = Path('/sys/fs/cgroup')


REAL_HOST = Host()


class Fallback(enum.Enum):
    """Why a session's temp root stays on disk."""

    SWITCH_OFF = 'switch off'
    MOUNT_NOT_TMPFS = 'mount not tmpfs'
    LIVE_ROOTS_AT_CAP = 'live roots at cap'
    TMPFS_FREE_BELOW_FLOOR = 'tmpfs free below floor'
    MEM_AVAILABLE_BELOW_FLOOR = 'MemAvailable below floor'
    CGROUP_HEADROOM_BELOW_FLOOR = 'cgroup headroom below floor'
    BASETEMP_GIVEN = 'basetemp given'
    WORKER_OF_A_DISK_SESSION = 'xdist worker of a disk session'
    ALLOCATION_FAILED = 'allocation failed'


@dataclass(frozen=True)
class ScratchTempChoice:
    """A session's temp root: on tmpfs when *fallback* is None, with *root* once one is allocated."""

    root: Path | None
    fallback: Fallback | None
    detail: str


def _gib(n: int) -> str:
    return f'{n / _GIB:.1f} GiB'


def _below(fallback: Fallback, what: str, value: int, floor: int) -> ScratchTempChoice:
    return ScratchTempChoice(
        None, fallback, f'{what} is {value} bytes ({_gib(value)}), below the floor of {floor} bytes ({_gib(floor)})',
    )


def _switch_on(environ: Mapping[str, str]) -> bool:
    value = environ.get(SWITCH_ENV, '1')
    if value not in _SWITCH_VALUES:
        raise pytest.UsageError(f'{SWITCH_ENV} must be 0 or 1, got {value!r}')
    return value == '1'


def choose(readings: HostReadings, environ: Mapping[str, str]) -> ScratchTempChoice:
    """Tmpfs when the switch is on, the live roots leave room under the cap and every known reading is at or above its floor.

    Otherwise the first reason not. Tmpfs free space is read net of ``ROOT_FOOTPRINT_BYTES`` per live root, as
    their growth is written to the same mount this session's is.
    """
    if not _switch_on(environ):
        return ScratchTempChoice(None, Fallback.SWITCH_OFF, f'{SWITCH_ENV}=0')
    if not readings.mount_is_tmpfs:
        return ScratchTempChoice(None, Fallback.MOUNT_NOT_TMPFS, f'{TMPFS_MOUNT} is not a tmpfs mount')
    if readings.live_roots >= LIVE_ROOTS_CAP:
        return ScratchTempChoice(
            None, Fallback.LIVE_ROOTS_AT_CAP,
            f'{readings.live_roots} other sessions hold live roots; the cap is {LIVE_ROOTS_CAP} roots, this one included',
        )
    reserved = readings.live_roots * ROOT_FOOTPRINT_BYTES
    if readings.tmpfs_free_bytes - reserved < TMPFS_FREE_FLOOR_BYTES:
        what = 'tmpfs free space'
        if reserved:
            what += f' net of {reserved} bytes reserved for {readings.live_roots} live roots'
        return _below(Fallback.TMPFS_FREE_BELOW_FLOOR, what, readings.tmpfs_free_bytes - reserved,
                      TMPFS_FREE_FLOOR_BYTES)
    if readings.mem_available_bytes is not None and readings.mem_available_bytes < MEM_AVAILABLE_FLOOR_BYTES:
        return _below(Fallback.MEM_AVAILABLE_BELOW_FLOOR, 'MemAvailable', readings.mem_available_bytes,
                      MEM_AVAILABLE_FLOOR_BYTES)
    if readings.cgroup_headroom_bytes is not None and readings.cgroup_headroom_bytes < CGROUP_HEADROOM_FLOOR_BYTES:
        return _below(Fallback.CGROUP_HEADROOM_BELOW_FLOOR, 'cgroup memory headroom', readings.cgroup_headroom_bytes,
                      CGROUP_HEADROOM_FLOOR_BYTES)
    return ScratchTempChoice(None, None, 'every reading clears its floor')


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding='utf-8')
    except OSError:
        return None


def _int_or_none(text: str, scale: int) -> int | None:
    """*text* as an integer times *scale*; None for anything unreadable, which counts as unknown."""
    try:
        return int(text) * scale
    except ValueError:
        return None


def _mount_is_tmpfs(host: Host) -> bool:
    """The last mounts line for the mount point wins, as a later mount shadows an earlier one."""
    fstype = None
    for line in (_read_text(host.mounts_file) or '').splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[1] == str(host.mount):
            fstype = fields[2]
    return fstype == 'tmpfs'


def _tmpfs_free_bytes(mount: Path) -> int:
    try:
        status = os.statvfs(mount)
    except OSError:
        return 0
    return status.f_bavail * status.f_frsize


def _mem_available_bytes(meminfo_file: Path) -> int | None:
    for line in (_read_text(meminfo_file) or '').splitlines():
        name, _, rest = line.partition(':')
        if name == 'MemAvailable':
            amount, _, unit = rest.strip().partition(' ')
            return _int_or_none(amount, 1024 if unit == 'kB' else 1)
    return None


def _cgroup_value(directory: Path, name: str) -> int | None:
    """A cgroup memory file's value; None for 'max' or a file this cgroup lacks."""
    text = _read_text(directory / name)
    if text is None or text.strip() == _UNLIMITED:
        return None
    return _int_or_none(text.strip(), 1)


def _cgroup_headroom_bytes(host: Host) -> int | None:
    relative = None
    for line in (_read_text(host.cgroup_file) or '').splitlines():
        if line.startswith('0::'):
            relative = line[len('0::'):].strip().lstrip('/')
    if relative is None:
        return None
    directory = host.cgroup_root / relative if relative else host.cgroup_root
    headrooms = []
    while True:
        limits = [v for v in (_cgroup_value(directory, 'memory.max'), _cgroup_value(directory, 'memory.high'))
                  if v is not None]
        if limits:
            headrooms.append(min(limits) - (_cgroup_value(directory, 'memory.current') or 0))
        if directory == host.cgroup_root or not directory.is_relative_to(host.cgroup_root):
            break
        directory = directory.parent
    return min(headrooms) if headrooms else None


def _held_by_a_live_process(lock: Path) -> bool:
    """Whether some open file holds *lock*'s flock; a shared probe lock, dropped at once, never reaps or blocks."""
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    except OSError:
        return False
    finally:
        os.close(fd)
    return False


def _live_roots(mount: Path) -> int:
    try:
        locks = list(_private_parent(mount, os.getuid()).glob(f'*{_LOCK_SUFFIX}'))
    except OSError:
        return 0
    return sum(1 for lock in locks if _held_by_a_live_process(lock))


def read_host(host: Host = REAL_HOST) -> HostReadings:
    return HostReadings(
        mount_is_tmpfs=_mount_is_tmpfs(host),
        tmpfs_free_bytes=_tmpfs_free_bytes(host.mount),
        mem_available_bytes=_mem_available_bytes(host.meminfo_file),
        cgroup_headroom_bytes=_cgroup_headroom_bytes(host),
        live_roots=_live_roots(host.mount),
    )


@dataclass(frozen=True)
class HeldRoot:
    """A root this process allocated, and the flock'ed lock beside it that marks its session alive."""

    root: Path
    lock: Path
    lock_fd: int


def _private_parent(mount: Path, uid: int) -> Path:
    return mount / f'df{uid}'


def new_root_path(mount: Path, *, uid: int) -> Path:
    """A fresh candidate root under *mount* for *uid*, kept short for AF_UNIX socket paths; nothing is created."""
    return _private_parent(mount, uid) / secrets.token_hex(_ROOT_NAME_BYTES)


def _lock_for(root: Path) -> Path:
    return root.with_name(root.name + _LOCK_SUFFIX)


def _require_private_dir(directory: Path) -> None:
    """Refuse *directory* unless it is a real directory that only this uid can enter."""
    status = directory.lstat()
    if not stat.S_ISDIR(status.st_mode):
        raise NotADirectoryError(f'{directory} is not a real directory')
    if status.st_uid != os.getuid():
        raise PermissionError(f'{directory} is owned by uid {status.st_uid}, not {os.getuid()}')
    if status.st_mode & 0o077:
        raise PermissionError(f'{directory} is open to other users (mode {stat.S_IMODE(status.st_mode):o})')


def _same_file(fd: int, path: Path) -> bool:
    try:
        status = path.lstat()
    except OSError:
        return False
    held = os.fstat(fd)
    return (status.st_dev, status.st_ino) == (held.st_dev, held.st_ino)


def _reap_dead_roots(parent: Path) -> None:
    """Remove every root in *parent* whose lock no live process holds, and that lock."""
    for lock in parent.glob(f'*{_LOCK_SUFFIX}'):
        try:
            fd = os.open(lock, os.O_RDWR | os.O_NOFOLLOW)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            continue
        if _same_file(fd, lock):
            release(HeldRoot(lock.with_name(lock.name[:-len(_LOCK_SUFFIX)]), lock, fd))
        else:
            os.close(fd)


def reap_dead_roots(mount: Path) -> None:
    """Remove every root of this uid under *mount* whose lock no live process holds, and its lock; never raises."""
    parent = _private_parent(mount, os.getuid())
    with contextlib.suppress(OSError):
        _require_private_dir(parent)
        _reap_dead_roots(parent)


def _take_lock(lock: Path) -> int | None:
    """A new lock file at *lock*, flock'ed; None when the name is taken or a reaper got to it first.

    A reaper that flocks the file before this does unlinks it, so the name is checked again once held.
    """
    try:
        fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    if not _same_file(fd, lock):
        os.close(fd)
        return None
    return fd


def allocate_root(mount: Path) -> HeldRoot:
    """A fresh private root under *mount*; its lock is taken before it exists."""
    uid = os.getuid()
    parent = _private_parent(mount, uid)
    with contextlib.suppress(FileExistsError):
        os.mkdir(parent, 0o700)
    _require_private_dir(parent)
    for _ in range(_ROOT_NAME_ATTEMPTS):
        root = new_root_path(mount, uid=uid)
        lock = _lock_for(root)
        fd = _take_lock(lock)
        if fd is None:
            continue
        try:
            os.mkdir(root, 0o700)
            _require_private_dir(root)
        except BaseException:
            with contextlib.suppress(OSError):
                lock.unlink()
            os.close(fd)
            raise
        return HeldRoot(root, lock, fd)
    raise FileExistsError(f'all {_ROOT_NAME_ATTEMPTS} root names tried in {parent} were taken')


def _make_dirs_user_writable(root: Path) -> None:
    """Make every real directory under *root* user-rwx; symlinks are never followed."""
    with contextlib.suppress(OSError):
        os.chmod(root, 0o700)
    for parent, dirnames, _ in os.walk(root):
        for name in dirnames:
            directory = os.path.join(parent, name)
            if not os.path.islink(directory):
                with contextlib.suppress(OSError):
                    os.chmod(directory, 0o700)


def release(held: HeldRoot) -> None:
    """Remove *held*'s root, retrying once with its directories made writable, then its lock; never raises.

    A root that survives keeps its lock file, unheld once the fd closes, so the next controlling session's
    reap retries it: the reap finds roots only through their locks.
    """
    shutil.rmtree(held.root, ignore_errors=True)
    if os.path.lexists(held.root):
        _make_dirs_user_writable(held.root)
        shutil.rmtree(held.root, ignore_errors=True)
    if not os.path.lexists(held.root):
        with contextlib.suppress(OSError):
            held.lock.unlink()
    with contextlib.suppress(OSError):
        os.close(held.lock_fd)


#: The variables a tmpfs session re-points at its root; children inherit them.
_POINTED_ENV = ('TMPDIR', 'PYTEST_DEBUG_TEMPROOT', ROOT_ENV)
_BASETEMP_NAME = 'b'
_CHOICE = pytest.StashKey[ScratchTempChoice]()
_SUMMARY_PREFIX = 'df-scratch-temp:'
_MIB = 1024 ** 2


def scratch_temp_choice(config: pytest.Config) -> ScratchTempChoice | None:
    """The temp root *config*'s session armed with, or None when it never armed one."""
    return config.stash.get(_CHOICE, None)


def _inherited(config: pytest.Config) -> ScratchTempChoice | None:
    """The root a controlling session allocated, for an xdist worker or a nested session; else None."""
    named = os.environ.get(ROOT_ENV)
    root = Path(named).resolve() if named else None
    if root is not None and root.is_dir():
        return ScratchTempChoice(root, None, 'inherited from the controlling session')
    if hasattr(config, 'workerinput'):
        return ScratchTempChoice(None, Fallback.WORKER_OF_A_DISK_SESSION, 'the controller keeps its temp root on disk')
    return None


def _point_at(root: Path) -> Callable[[], None]:
    """Point the temp variables and ``tempfile.tempdir`` at *root*; the returned callable restores them."""
    previous_env = {name: os.environ.get(name) for name in _POINTED_ENV}
    previous_tempdir = tempfile.tempdir
    for name in _POINTED_ENV:
        os.environ[name] = str(root)
    tempfile.tempdir = str(root)

    def restore() -> None:
        for name, value in previous_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        tempfile.tempdir = previous_tempdir

    return restore


def _decide(config: pytest.Config, host: Host) -> tuple[ScratchTempChoice, bool]:
    """This session's choice, and whether this session allocated its root."""
    inherited = _inherited(config)
    if inherited is not None:
        return inherited, False
    if config.option.basetemp:
        return ScratchTempChoice(None, Fallback.BASETEMP_GIVEN, f'--basetemp={config.option.basetemp}'), False
    # Before the readings: a dead root's tmpfs pages lower MemAvailable and the cgroup headroom.
    reap_dead_roots(host.mount)
    choice = choose(read_host(host), os.environ)
    if choice.fallback is not None:
        return choice, False
    try:
        held = allocate_root(host.mount)
    except OSError as exc:
        return ScratchTempChoice(None, Fallback.ALLOCATION_FAILED, f'{type(exc).__name__}: {exc}'), False
    root = held.root.resolve()
    restore = _point_at(root)
    config.option.basetemp = str(root / _BASETEMP_NAME)

    def cleanup() -> None:
        release(held)
        restore()

    config.add_cleanup(cleanup)
    return ScratchTempChoice(root, None, choice.detail), True


def _bytes_held(root: Path) -> int:
    total = 0
    for parent, dirnames, filenames in os.walk(root):
        for name in (*dirnames, *filenames):
            with contextlib.suppress(OSError):
                total += os.lstat(os.path.join(parent, name)).st_blocks * 512
    return total


class _Summary:
    """One terminal-summary line: where this session's temp root went, and why or how much."""

    def __init__(self, choice: ScratchTempChoice, allocated: bool) -> None:
        self.choice = choice
        self.allocated = allocated

    def line(self) -> str:
        choice = self.choice
        if choice.root is None:
            reason = choice.fallback.value if choice.fallback is not None else 'no reason recorded'
            return f'{_SUMMARY_PREFIX} disk ({reason}: {choice.detail})'
        if not self.allocated:
            return f'{_SUMMARY_PREFIX} tmpfs root {choice.root} ({choice.detail})'
        held = _bytes_held(choice.root) / _MIB
        return (
            f'{_SUMMARY_PREFIX} tmpfs root {choice.root} held {held:.1f} MiB at session end '
            f'(tmpfs free floor {TMPFS_FREE_FLOOR_BYTES / _MIB:.0f} MiB)'
        )

    def pytest_terminal_summary(self, terminalreporter: pytest.TerminalReporter) -> None:
        terminalreporter.write_line(self.line())


def arm_scratch_temp_root(config: pytest.Config, host: Host = REAL_HOST) -> None:
    """Choose this session's temp root, from ``pytest_configure``, before anything reads the basetemp or temp dir.

    Call it before ``reject_unsafe_basetemp`` and ``arm_cost_class_enforcement``,
    so both see the chosen basetemp and temp root. An xdist worker or a nested
    session keeps the root its controller allocated; a given ``--basetemp`` is
    kept. A tmpfs root is released, and every variable restored, when the
    session's config is cleaned up.
    """
    if _CHOICE in config.stash:
        return
    choice, allocated = _decide(config, host)
    config.stash[_CHOICE] = choice
    config.pluginmanager.register(_Summary(choice, allocated), 'df-scratch-temp-summary')
