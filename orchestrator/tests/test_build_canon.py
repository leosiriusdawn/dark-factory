"""How legs and agent sessions start under the canonical build path (PRD C8)."""

from __future__ import annotations

import asyncio
import fcntl
import logging
import os
import shlex
import signal
import sys
from pathlib import Path

import pytest
from _interrupt_points import wait_until_exists
from shared.testing_own_time import OwnTimeExceeded, WallLimitExceeded, run_on_own_time

from orchestrator.build_canon import (
    BWRAP,
    CLAIMS_DIR,
    UNPREFIXED,
    LegLauncher,
    agent_path,
    resolve_leg_launcher_reaping_stamped,
    session_bind_prefix,
    with_canon_path,
)
from orchestrator.build_canon_config import BuildCanonConfig

pytestmark = pytest.mark.medium

CANON = '/opt/reify-canon/ws'
LOGGER = 'orchestrator.build_canon'


@pytest.fixture
def wt(tmp_path: Path) -> Path:
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    return worktree


@pytest.fixture
def primitive(wt: Path) -> Path:
    script = wt / 'scripts' / 'canon_run.py'
    script.parent.mkdir()
    script.write_text('# stub primitive\n')
    return script


def _stamped_target(wt: Path) -> Path:
    target = wt / 'target'
    (target / 'debug').mkdir(parents=True)
    (target / 'debug' / 'x').write_text('artifact')
    (target / '.reify-build-root').write_text(CANON)
    return target


async def _prefixed(wt: Path) -> LegLauncher:
    return await resolve_leg_launcher_reaping_stamped(BuildCanonConfig(root=CANON), wt, ['target'])


async def _unset(wt: Path) -> LegLauncher:
    return await resolve_leg_launcher_reaping_stamped(BuildCanonConfig(), wt, ['target'])


class TestResolution:
    @pytest.mark.asyncio
    async def test_root_and_primitive_give_the_primitive_prefix(self, wt, primitive):
        launcher = await _prefixed(wt)
        assert launcher.prefix == (str(primitive), 'exec', '--')

    @pytest.mark.asyncio
    async def test_the_primitive_runs_under_its_own_shebang_interpreter(self, wt, primitive):
        primitive.write_text('#!/bin/sh\necho "shebang-ran: $*"\n')
        primitive.chmod(0o755)
        launcher = await _prefixed(wt)
        proc = await asyncio.create_subprocess_exec(
            *launcher.argv(['leg', 'arg'], nice=[]), stdout=asyncio.subprocess.PIPE,
        )
        out, _ = await proc.communicate()
        assert (proc.returncode, out.decode()) == (0, 'shebang-ran: exec -- leg arg\n')

    @pytest.mark.asyncio
    async def test_root_without_primitive_is_unprefixed(self, wt):
        assert await _prefixed(wt) == UNPREFIXED

    @pytest.mark.asyncio
    async def test_unset_root_is_unprefixed_even_with_primitive(self, wt, primitive):
        assert await _unset(wt) == UNPREFIXED


class TestShellCommand:
    CMD = 'cd a && pytest -q "x y"'

    def test_unprefixed_without_nice_is_the_identical_command(self):
        assert UNPREFIXED.shell_command(self.CMD, nice=[]) is self.CMD

    def test_unprefixed_with_nice_is_todays_string(self):
        nice = ['nice', '-n', '10']
        expected = f'{shlex.join(nice)} /bin/bash -c {shlex.quote(self.CMD)}'
        assert UNPREFIXED.shell_command(self.CMD, nice=nice) == expected

    @pytest.mark.asyncio
    async def test_prefixed_without_nice_runs_bash_under_the_primitive(self, wt, primitive):
        launcher = await _prefixed(wt)
        assert shlex.split(launcher.shell_command(self.CMD, nice=[])) == [
            str(primitive), 'exec', '--', '/bin/bash', '-c', self.CMD,
        ]

    @pytest.mark.asyncio
    async def test_prefixed_with_nice_keeps_nice_outermost(self, wt, primitive):
        launcher = await _prefixed(wt)
        nice = ['nice', '-n', '10']
        assert shlex.split(launcher.shell_command(self.CMD, nice=nice)) == [
            *nice, str(primitive), 'exec', '--', '/bin/bash', '-c', self.CMD,
        ]


class TestArgv:
    COMMAND = ['sh', '-c', 'x']
    NICE = ['nice', '-n', '19']

    def test_unprefixed_argv_is_the_nice_tier_then_the_command(self):
        assert UNPREFIXED.argv(self.COMMAND, self.NICE) == [*self.NICE, *self.COMMAND]
        assert UNPREFIXED.argv(self.COMMAND, ()) == self.COMMAND

    @pytest.mark.asyncio
    async def test_prefixed_argv_keeps_the_primitive_inside_the_nice_tier(self, wt, primitive):
        launcher = await _prefixed(wt)
        assert launcher.argv(self.COMMAND, self.NICE) == [*self.NICE, *launcher.prefix, *self.COMMAND]


class TestReap:
    @pytest.mark.asyncio
    async def test_unset_root_removes_a_stamped_build_dir_loudly(self, wt, caplog):
        target = _stamped_target(wt)
        caplog.set_level(logging.WARNING, logger=LOGGER)
        assert await _unset(wt) == UNPREFIXED
        assert not target.exists()
        assert list(wt.iterdir()) == []
        assert list(wt.parent.iterdir()) == [wt]
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert str(target) in message
        assert 'unprefixed' in message

    @pytest.mark.asyncio
    async def test_a_link_to_a_stamped_generation_is_unlinked_loudly(self, wt, caplog):
        generation = wt / '.gen.1'
        (generation / 'debug').mkdir(parents=True)
        (generation / '.reify-build-root').write_text(CANON)
        target = wt / 'target'
        target.symlink_to('.gen.1')
        caplog.set_level(logging.WARNING, logger=LOGGER)
        assert await _unset(wt) == UNPREFIXED
        assert not os.path.lexists(target)
        assert (generation / '.reify-build-root').is_file()
        assert list(wt.parent.iterdir()) == [wt]
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert str(target) in warnings[0].getMessage()

    @pytest.mark.asyncio
    async def test_a_stamped_dir_it_cannot_claim_is_named_in_a_warning(self, wt, caplog):
        target = _stamped_target(wt)
        caplog.set_level(logging.WARNING, logger=LOGGER)
        fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            assert await _unset(wt) == UNPREFIXED
        finally:
            os.close(fd)
        assert (target / '.reify-build-root').is_file()
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert str(target) in message
        assert 'unprefixed in it' in message

    @pytest.mark.asyncio
    async def test_unstamped_or_unlisted_dirs_are_left_alone(self, wt):
        plain = wt / 'target'
        (plain / 'debug').mkdir(parents=True)
        other = wt / 'build'
        other.mkdir()
        (other / '.reify-build-root').write_text(CANON)
        await _unset(wt)
        assert (plain / 'debug').is_dir()
        assert (other / '.reify-build-root').is_file()

    @pytest.mark.asyncio
    async def test_prefixed_launch_keeps_the_stamped_dir(self, wt, primitive):
        target = _stamped_target(wt)
        assert await _prefixed(wt) != UNPREFIXED
        assert (target / '.reify-build-root').is_file()

    @pytest.mark.asyncio
    async def test_missing_build_dir_is_fine(self, wt):
        assert await resolve_leg_launcher_reaping_stamped(
            BuildCanonConfig(), wt, ['target', 'absent'],
        ) == UNPREFIXED

    @pytest.mark.asyncio
    async def test_concurrent_resolvers_reap_once(self, wt, caplog):
        target = _stamped_target(wt)
        caplog.set_level(logging.WARNING, logger=LOGGER)
        results = await asyncio.gather(
            _unset(wt),
            _unset(wt),
        )
        assert results == [UNPREFIXED, UNPREFIXED]
        assert not target.exists()
        assert list(wt.iterdir()) == []
        assert list(wt.parent.iterdir()) == [wt]
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1

    @pytest.mark.asyncio
    async def test_a_failed_removal_is_finished_by_a_later_resolution(self, wt):
        if os.geteuid() == 0:
            pytest.skip('root removes a read-only dir regardless')
        locked = _stamped_target(wt) / 'debug'
        locked.chmod(0o500)
        try:
            assert await _unset(wt) == UNPREFIXED
            assert list(wt.iterdir()) == []
            assert list(wt.parent.iterdir()) != [wt]
        finally:
            for leftover in wt.parent.rglob('debug'):
                leftover.chmod(0o700)

        assert await _unset(wt) == UNPREFIXED

        assert list(wt.parent.iterdir()) == [wt]

    @pytest.mark.asyncio
    async def test_a_cancelled_removal_is_finished_by_a_later_resolution(self, wt, tmp_path, monkeypatch):
        _stamped_target(wt)
        started = tmp_path / 'rm-started'
        path = os.environ['PATH']
        _put_hanging_rm_on_path(tmp_path / 'bin', started, monkeypatch)
        resolution = asyncio.create_task(_unset(wt))
        await wait_until_exists(started)
        resolution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await resolution
        assert list(wt.iterdir()) == []
        monkeypatch.setenv('PATH', path)

        assert await _unset(wt) == UNPREFIXED

        assert sorted(tmp_path.iterdir()) == sorted([wt, tmp_path / 'bin', started])

    @pytest.mark.asyncio
    async def test_another_worktrees_abandoned_claim_is_removed_too(self, wt, tmp_path):
        other = tmp_path / 'other'
        other.mkdir()
        abandoned = tmp_path / CLAIMS_DIR / 'other-target-0000'
        (abandoned / 'debug').mkdir(parents=True)

        assert await _unset(wt) == UNPREFIXED

        assert sorted(tmp_path.iterdir()) == sorted([wt, other])


def _put_hanging_rm_on_path(bin_dir: Path, started: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An ``rm`` that announces itself and never finishes, ahead of the real one on PATH."""
    bin_dir.mkdir()
    rm = bin_dir / 'rm'
    rm.write_text(f'#!/bin/sh\n: > {shlex.quote(str(started))}\nexec sleep 600\n')
    rm.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')


_BWRAP_PROBE_BUDGET_SECS = 10


def _bwrap_can_bind() -> bool:
    if not Path(BWRAP).exists():
        return False
    try:
        probe = run_on_own_time(
            [BWRAP, '--dev-bind', '/', '/', 'true'], budget=_BWRAP_PROBE_BUDGET_SECS,
        )
    except (OSError, OwnTimeExceeded, WallLimitExceeded):
        return False
    return probe.returncode == 0


_FORBIDDEN_BWRAP_FLAGS = ('--die-with-parent', '--new-session', '--unshare-pid', '--as-pid-1')


class TestSessionBindPrefix:
    def test_unset_root_binds_nothing(self, tmp_path):
        assert session_bind_prefix('', tmp_path) == []

    def test_root_binds_the_resolved_lane_at_canon(self, tmp_path):
        lane = tmp_path / 'lane'
        lane.mkdir()
        assert session_bind_prefix(CANON, lane) == [
            '/usr/bin/bwrap', '--dev-bind', '/', '/', '--bind', str(lane.resolve()), CANON,
        ]

    def test_bwrap_stays_in_the_sessions_process_group(self, tmp_path):
        prefix = session_bind_prefix(CANON, tmp_path)
        for flag in _FORBIDDEN_BWRAP_FLAGS:
            assert flag not in prefix


@pytest.mark.large
class TestSessionBindRealBwrap:
    @pytest.fixture
    def lane_and_canon(self, tmp_path: Path) -> tuple[Path, Path]:
        if not _bwrap_can_bind():
            pytest.skip('bwrap cannot create a mount namespace here')
        lane = tmp_path / 'lane'
        lane.mkdir()
        (lane / 'marker').write_text('here')
        canon = tmp_path / 'canon'
        canon.mkdir()
        return lane, canon

    @pytest.mark.asyncio
    async def test_bwrap_leads_the_group_and_binds_the_lane(self, lane_and_canon):
        lane, canon = lane_and_canon
        probe = (
            'import os, sys; '
            'print(os.getpgrp(), os.getsid(0), os.path.exists(sys.argv[1]))'
        )
        proc = await asyncio.create_subprocess_exec(
            *session_bind_prefix(str(canon), lane),
            sys.executable, '-c', probe, str(canon / 'marker'),
            stdout=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        out, _ = await proc.communicate()
        pgrp, sid, visible = out.decode().split()
        assert int(pgrp) == proc.pid
        assert int(sid) == proc.pid
        assert visible == 'True'

    @pytest.mark.asyncio
    async def test_session_receives_term_directly(self, lane_and_canon):
        lane, canon = lane_and_canon
        script = 'trap "echo got-term; exit 0" TERM; echo ready; while :; do sleep 0.05; done'
        proc = await asyncio.create_subprocess_exec(
            *session_bind_prefix(str(canon), lane),
            'sh', '-c', script,
            stdout=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        assert proc.stdout is not None
        ready = await proc.stdout.readline()
        assert ready.strip() == b'ready'
        os.killpg(proc.pid, signal.SIGTERM)
        rest, _ = await proc.communicate()
        assert b'got-term' in rest


class TestAgentPath:
    def test_unset_shim_dir_leaves_path_alone(self):
        assert agent_path('', Path('/h'), '/usr/bin') is None

    def test_shim_then_cargo_bin_then_the_rest(self):
        assert agent_path('/s', Path('/h'), '/usr/bin:/bin') == '/s:/h/.cargo/bin:/usr/bin:/bin'

    def test_empty_rest_is_omitted(self):
        assert agent_path('/s', Path('/h'), '') == '/s:/h/.cargo/bin'


class TestWithCanonPath:
    @pytest.fixture
    def home(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
        home = tmp_path / 'home'
        home.mkdir()
        monkeypatch.setenv('HOME', str(home))
        return home

    def test_unset_shim_dir_returns_a_copy_of_the_env(self, home: Path):
        env = {'A': '1', 'PATH': '/p'}
        result = with_canon_path(BuildCanonConfig(), env)
        assert result == {'A': '1', 'PATH': '/p'}
        assert result is not env

    def test_the_envs_own_path_is_the_remainder(self, home: Path):
        env = {'X': 'y', 'PATH': '/role/bin'}
        result = with_canon_path(BuildCanonConfig(shim_dir='/s'), env)
        assert result == {'X': 'y', 'PATH': f'/s:{home}/.cargo/bin:/role/bin'}
        assert env == {'X': 'y', 'PATH': '/role/bin'}

    def test_without_a_path_the_scrubbed_process_path_is_the_remainder(
        self, home: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setenv('VIRTUAL_ENV', '/venv')
        monkeypatch.setenv('PATH', '/venv/bin:/usr/bin')
        result = with_canon_path(BuildCanonConfig(shim_dir='/s'), {'K': 'v'})
        assert result['PATH'] == f'/s:{home}/.cargo/bin:/usr/bin'
