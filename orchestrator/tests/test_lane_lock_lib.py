"""Contract for ``orchestrator/scripts/warm-lane/lib_lane_lock.sh``.

The lib owns the per-lane mutex ``<lane_dir>.lock`` for ``warm-lane-gc.sh``: the
path, the exclusive acquire on one fixed descriptor, and the release.  These
cases source the SHIPPED lib in a fresh bash, under the ``set -euo pipefail``
its caller runs with.  What gc does with each answer is the bash suites'
(``warm-lane/test_warm_lane_gc.sh`` F-lockdir, ``_gc_native.sh`` Block L), which
run post-merge only.

Ported from reify's ``tests/infra/test_lane_lock_probe.py``, whose case labels
(L, A, R) are kept.  Its probe and held-assertion classes are not here, because
the shipped lib does not carry those two functions (README "Delta 23").

A holder is taken in this process with ``fcntl.flock``: flock is per open file
description, so the driven shell contends with it for real and there is no
background holder to wait for.
"""
from __future__ import annotations

import fcntl
import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple

import pytest
from shared.testing_own_time import run_on_own_time
from test_warm_lane_scripts_shipped import _BASH, WARM_LANE_SCRIPT_DIR, _sanitized_env

from orchestrator.verify_cancel import lane_lock_path

pytestmark = pytest.mark.medium

LIB = WARM_LANE_SCRIPT_DIR / 'lib_lane_lock.sh'

_CHILD_OWN_TIME_BUDGET_SECS = 60.0

#: The lock is observed WHILE the driving shell holds it, so from inside it.
#: ``ofd_probe`` asks a separate process, on its own open file description and
#: with the driver's FD 8 closed; ``held`` comes only from flock's conflict
#: status, so a broken probe reads ``errorN``.  ``fd_target`` names what the
#: driver's LANE_LOCK_FD points at (``$$`` is the driver even inside ``$( )``).
_SHELL_HELPERS = r"""
ofd_probe() {
    local r=0
    bash -c 'exec 7<"$1" || exit 3; flock -n -x -E 124 7' _ "$1" 8>&- 2>/dev/null || r=$?
    case "$r" in 0) echo free ;; 124) echo held ;; *) echo "error$r" ;; esac
}
fd_target() { readlink "/proc/$$/fd/$LANE_LOCK_FD" 2>/dev/null || echo closed; }
"""

_OBSERVE = 'echo "fd=$(fd_target)"; echo "probe=$(ofd_probe "$3")"'
#: Builtins only, for a PATH whose flock is a stub or absent.
_OBSERVE_FD_ONLY = (
    'if [ -e "/proc/$$/fd/8" ]; then echo fd=open; else echo fd=closed; fi'
)


class Lane(NamedTuple):
    """A lane path and its lock; the lane itself is never created."""

    path: Path
    lock: Path


class Driven(NamedTuple):
    """The ``key=value`` lines a driver script printed, and its stderr."""

    values: dict[str, str]
    stderr: str

    @property
    def contended_lines(self) -> list[str]:
        return [ln for ln in self.stderr.splitlines() if 'LANE_LOCK_CONTENDED:' in ln]


@pytest.fixture
def lane(tmp_path: Path) -> Lane:
    return Lane(tmp_path / '_lane-3', tmp_path / '_lane-3.lock')


def _run_lib(
    script: str, *args: object, env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run *script* in a bash that has sourced the lib; *args* are ``$2``, ``$3``..."""
    done = run_on_own_time(
        [
            _BASH, '-c', f'set -euo pipefail; source "$1"; {_SHELL_HELPERS} {script}',
            '_', str(LIB), *(str(arg) for arg in args),
        ],
        budget=_CHILD_OWN_TIME_BUDGET_SECS,
        env=_sanitized_env() if env is None else env,
    )
    assert done.returncode == 0, f'the driver aborted: {done.stderr!r}'
    return done


def _drive(
    lane: Lane, script: str, *extra: object, env: dict[str, str] | None = None,
) -> Driven:
    """Run *script* with ``$2`` the lane, ``$3`` its lock and *extra* after them."""
    done = _run_lib(script, lane.path, lane.lock, *extra, env=env)
    values = dict(ln.split('=', 1) for ln in done.stdout.splitlines() if '=' in ln)
    return Driven(values, done.stderr)


def _acquire(
    lane: Lane, wait: str, *, env: dict[str, str] | None = None, observe: str = _OBSERVE,
) -> Driven:
    return _drive(
        lane,
        f'rc=0; lane_lock_acquire "$2" "$4" || rc=$?; echo "rc=$rc"; {observe}',
        wait,
        env=env,
    )


@contextmanager
def _exclusive_holder(lock: Path) -> Iterator[None]:
    """Hold *lock* exclusively, and require that the hold outlived the body."""
    lock.touch()
    with lock.open() as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
        with lock.open() as other, pytest.raises(BlockingIOError):
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


class FlockStub(NamedTuple):
    """An environment whose ``flock`` logs its argv and exits a fixed status."""

    env: dict[str, str]
    argv_log: Path


def _flock_stub(tmp_path: Path, exit_code: int) -> FlockStub:
    stub_dir = tmp_path / f'stub-flock-{exit_code}'
    stub_dir.mkdir()
    argv_log = stub_dir / 'argv'
    stub = stub_dir / 'flock'
    stub.write_text(
        f'#!{_BASH}\nprintf "%s\\n" "$*" >> "$TEST_FLOCK_ARGV_LOG"\nexit {exit_code}\n'
    )
    stub.chmod(0o755)
    env = _sanitized_env(extra={
        'PATH': f'{stub_dir}{os.pathsep}{os.environ["PATH"]}',
        'TEST_FLOCK_ARGV_LOG': str(argv_log),
    })
    return FlockStub(env, argv_log)


class TestLaneLockPath:
    """``lane_lock_path``, and LANE_LOCK_FD, the one FD the lock is held on."""

    def test_l1_the_lock_is_the_lanes_sibling(self) -> None:
        assert _run_lib('lane_lock_path "$2"', '/x/y/_lane-3').stdout == '/x/y/_lane-3.lock\n'

    def test_l2_a_trailing_slash_still_names_the_sibling(self) -> None:
        """Never ``<lane>/.lock``: a reset would delete the lock it runs under."""
        assert _run_lib('lane_lock_path "$2"', '/x/y/_lane-3/').stdout == '/x/y/_lane-3.lock\n'

    @pytest.mark.parametrize(
        'lane_dir',
        [
            '/home/u/src/warm-lanes/worktrees/_lane-37',
            '/srv/pool/_merge-verify',
            '/srv/pool/lane.v2',
            'rel/worktrees/_lane-9',
        ],
    )
    def test_l3_names_the_same_file_as_the_orchestrator(self, lane_dir: str) -> None:
        """Two spellings of the path would be two mutexes, and no exclusion."""
        assert _run_lib('lane_lock_path "$2"', lane_dir).stdout == (
            f'{lane_lock_path(Path(lane_dir))}\n'
        )

    def test_l4_the_published_fd_is_8(self) -> None:
        assert _run_lib('printf "%s" "$LANE_LOCK_FD"').stdout == '8'


class TestLaneLockAcquire:
    """0 held, 75 contended, 64 bad wait, 1 any other failure."""

    def test_a1_a_free_lane_without_a_lock_file_is_acquired_on_fd_8(self, lane: Lane) -> None:
        assert not lane.lock.exists()
        driven = _acquire(lane, '0')
        assert driven.values == {'rc': '0', 'fd': str(lane.lock), 'probe': 'held'}

    def test_a2_contention_without_a_wait_is_75_with_one_line(self, lane: Lane) -> None:
        with _exclusive_holder(lane.lock):
            driven = _acquire(lane, '0')
        assert (driven.values['rc'], driven.values['fd']) == ('75', 'closed')
        assert len(driven.contended_lines) == 1, driven.stderr
        assert str(lane.lock) in driven.contended_lines[0]

    def test_a3_a_bounded_wait_dispatches_flock_w_and_names_the_wait(
        self, lane: Lane, tmp_path: Path,
    ) -> None:
        stub = _flock_stub(tmp_path, 124)
        driven = _acquire(lane, '1', env=stub.env, observe=_OBSERVE_FD_ONLY)
        assert driven.values == {'rc': '75', 'fd': 'closed'}
        assert stub.argv_log.read_text().splitlines() == ['-x -w 1 -E 124 8']
        assert len(driven.contended_lines) == 1, driven.stderr
        assert 'waiting 1s' in driven.contended_lines[0]
        assert str(lane.lock) in driven.contended_lines[0]

    @pytest.mark.timing(reason='an expired flock -w deadline is the behaviour under test')
    def test_a3b_a_real_holder_outlasts_a_bounded_wait(self, lane: Lane) -> None:
        with _exclusive_holder(lane.lock):
            driven = _acquire(lane, '1')
        assert (driven.values['rc'], driven.values['fd']) == ('75', 'closed')
        assert len(driven.contended_lines) == 1, driven.stderr

    def test_a4_an_unlimited_wait_on_a_free_lane_is_acquired(self, lane: Lane) -> None:
        driven = _acquire(lane, 'unlimited')
        assert (driven.values['rc'], driven.values['probe']) == ('0', 'held')

    @pytest.mark.parametrize('wait', ['-1', 'abc', '1.5', '', 'UNLIMITED'])
    def test_a5_a_bad_wait_is_64_and_touches_nothing(self, lane: Lane, wait: str) -> None:
        driven = _acquire(lane, wait, observe=_OBSERVE_FD_ONLY)
        assert driven.values == {'rc': '64', 'fd': 'closed'}
        assert driven.stderr.strip()
        assert not lane.lock.exists()

    def test_a6_a_lock_that_cannot_be_opened_is_1_not_contention(self, lane: Lane) -> None:
        lane.lock.mkdir()
        driven = _acquire(lane, '0', observe=_OBSERVE_FD_ONLY)
        assert driven.values == {'rc': '1', 'fd': 'closed'}
        assert driven.contended_lines == []

    def test_a7_a_missing_flock_is_1_and_creates_nothing(
        self, lane: Lane, tmp_path: Path,
    ) -> None:
        empty_bin = tmp_path / 'empty-bin'
        empty_bin.mkdir()
        driven = _acquire(lane, '0', env={'PATH': str(empty_bin)}, observe=_OBSERVE_FD_ONLY)
        assert driven.values == {'rc': '1', 'fd': 'closed'}
        assert driven.contended_lines == []
        assert not lane.lock.exists()

    @pytest.mark.parametrize(
        ('flock_status', 'rc', 'contended'), [(1, '1', 0), (124, '75', 1)],
    )
    def test_a8_only_the_conflict_status_reads_as_contention(
        self, lane: Lane, tmp_path: Path, flock_status: int, rc: str, contended: int,
    ) -> None:
        """``flock -n`` exits a bare 1 for contention AND for its own failure."""
        stub = _flock_stub(tmp_path, flock_status)
        driven = _acquire(lane, '0', env=stub.env, observe=_OBSERVE_FD_ONLY)
        assert driven.values == {'rc': rc, 'fd': 'closed'}
        assert len(driven.contended_lines) == contended, driven.stderr

    def test_a9_a_second_acquire_in_the_same_shell_is_refused(
        self, lane: Lane, tmp_path: Path,
    ) -> None:
        """Re-opening FD 8 would close, and so release, the first lane's lock."""
        other = tmp_path / '_lane-4'
        driven = _drive(
            lane,
            'lane_lock_acquire "$2" 0; '
            f'rc=0; lane_lock_acquire "$4" 0 || rc=$?; echo "rc=$rc"; {_OBSERVE}',
            other,
        )
        assert driven.values == {'rc': '1', 'fd': str(lane.lock), 'probe': 'held'}
        assert str(lane.lock) in driven.stderr
        assert not lane_lock_path(other).exists()


class TestLaneLockRelease:
    """Drops only a lock acquired in this very shell, and for every dup of it."""

    def test_r1_release_frees_the_lock_and_closes_fd_8(self, lane: Lane) -> None:
        driven = _drive(
            lane,
            'lane_lock_acquire "$2" 0; '
            f'rc=0; lane_lock_release || rc=$?; echo "rc=$rc"; {_OBSERVE}',
        )
        assert driven.values == {'rc': '0', 'fd': 'closed', 'probe': 'free'}

    def test_r2_a_child_still_holding_fd_8_does_not_keep_the_lane_locked(
        self, lane: Lane,
    ) -> None:
        """The defect: closing FD 8 alone leaves the lock with the child's dup."""
        driven = _drive(
            lane,
            'lane_lock_acquire "$2" 0; '
            'sleep 300 </dev/null >/dev/null 2>&1 & squatter=$!; '
            "trap 'kill \"$squatter\" 2>/dev/null || true' EXIT; "
            'echo "squatter_fd=$(readlink "/proc/$squatter/fd/8" || echo closed)"; '
            'rc=0; lane_lock_release || rc=$?; echo "rc=$rc"; '
            'if kill -0 "$squatter"; then echo squatter=alive; else echo squatter=gone; fi; '
            'echo "probe=$(ofd_probe "$3")"',
        )
        assert driven.values == {
            'squatter_fd': str(lane.lock), 'rc': '0', 'squatter': 'alive', 'probe': 'free',
        }

    def test_r3_a_lock_inherited_from_a_caller_survives_release(self, lane: Lane) -> None:
        """The ``--assume-lane-lock-held`` shape: FD 8 is held, but not by the lib."""
        driven = _drive(
            lane,
            'exec 8>"$3"; flock -x 8; '
            f'rc=0; lane_lock_release || rc=$?; echo "rc=$rc"; {_OBSERVE}',
        )
        assert driven.values == {'rc': '0', 'fd': str(lane.lock), 'probe': 'held'}

    def test_r4_a_subshell_does_not_release_its_parents_lock(self, lane: Lane) -> None:
        driven = _drive(
            lane,
            'lane_lock_acquire "$2" 0; '
            'rc=0; ( lane_lock_release ) || rc=$?; echo "sub_rc=$rc"; '
            'echo "after_sub=$(ofd_probe "$3")"; '
            'lane_lock_release; echo "after_parent=$(ofd_probe "$3")"',
        )
        assert driven.values == {'sub_rc': '0', 'after_sub': 'held', 'after_parent': 'free'}

    def test_r5_release_without_a_held_lock_is_a_silent_no_op(self, lane: Lane) -> None:
        driven = _drive(
            lane,
            'never=0; lane_lock_release || never=$?; lane_lock_acquire "$2" 0; '
            'first=0; lane_lock_release || first=$?; '
            'twice=0; lane_lock_release || twice=$?; '
            'echo "never=$never"; echo "first=$first"; echo "twice=$twice"',
        )
        assert driven == Driven({'never': '0', 'first': '0', 'twice': '0'}, '')

    def test_r6_a_shell_can_acquire_again_after_a_release(self, lane: Lane) -> None:
        driven = _drive(
            lane,
            'lane_lock_acquire "$2" 0; lane_lock_release; '
            f'rc=0; lane_lock_acquire "$2" 0 || rc=$?; echo "rc=$rc"; {_OBSERVE}',
        )
        assert driven.values == {'rc': '0', 'fd': str(lane.lock), 'probe': 'held'}
