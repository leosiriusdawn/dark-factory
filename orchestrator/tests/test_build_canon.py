"""How legs and agent sessions start under the canonical build path (PRD C8)."""

from __future__ import annotations

import asyncio
import logging
import os
import shlex
import signal
import sys
from pathlib import Path

import pytest
from shared.testing_own_time import OwnTimeExceeded, WallLimitExceeded, run_on_own_time

from orchestrator.build_canon import (
    BWRAP,
    UNPREFIXED,
    LegLauncher,
    agent_path,
    leg_launcher,
    session_bind_prefix,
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
    return await leg_launcher(BuildCanonConfig(root=CANON), wt, ['target'])


class TestResolution:
    @pytest.mark.asyncio
    async def test_root_and_primitive_give_the_primitive_prefix(self, wt, primitive):
        launcher = await _prefixed(wt)
        assert launcher.prefix == (sys.executable, '-I', str(primitive), 'exec', '--')

    @pytest.mark.asyncio
    async def test_root_without_primitive_is_unprefixed(self, wt):
        assert await _prefixed(wt) == UNPREFIXED

    @pytest.mark.asyncio
    async def test_unset_root_is_unprefixed_even_with_primitive(self, wt, primitive):
        assert await leg_launcher(BuildCanonConfig(), wt, ['target']) == UNPREFIXED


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
            sys.executable, '-I', str(primitive), 'exec', '--', '/bin/bash', '-c', self.CMD,
        ]

    @pytest.mark.asyncio
    async def test_prefixed_with_nice_keeps_nice_outermost(self, wt, primitive):
        launcher = await _prefixed(wt)
        nice = ['nice', '-n', '10']
        assert shlex.split(launcher.shell_command(self.CMD, nice=nice)) == [
            *nice, sys.executable, '-I', str(primitive), 'exec', '--', '/bin/bash', '-c', self.CMD,
        ]


class TestArgv:
    BACKGROUND = ['nice', '-n', '19']

    def test_unprefixed_argv_is_unchanged(self):
        assert UNPREFIXED.argv(['sh', '-c', 'x'], background=self.BACKGROUND) == ['sh', '-c', 'x']

    @pytest.mark.asyncio
    async def test_prefixed_argv_runs_the_primitive_in_the_background_tier(self, wt, primitive):
        launcher = await _prefixed(wt)
        assert launcher.argv(['sh', '-c', 'x'], background=self.BACKGROUND) == [
            *self.BACKGROUND, *launcher.prefix, 'sh', '-c', 'x',
        ]


class TestReap:
    @pytest.mark.asyncio
    async def test_unset_root_removes_a_stamped_build_dir_loudly(self, wt, caplog):
        target = _stamped_target(wt)
        caplog.set_level(logging.WARNING, logger=LOGGER)
        assert await leg_launcher(BuildCanonConfig(), wt, ['target']) == UNPREFIXED
        assert not target.exists()
        assert list(wt.iterdir()) == []
        assert list(wt.parent.iterdir()) == [wt]
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert str(target) in message
        assert 'unprefixed' in message

    @pytest.mark.asyncio
    async def test_unstamped_or_unlisted_dirs_are_left_alone(self, wt):
        plain = wt / 'target'
        (plain / 'debug').mkdir(parents=True)
        other = wt / 'build'
        other.mkdir()
        (other / '.reify-build-root').write_text(CANON)
        await leg_launcher(BuildCanonConfig(), wt, ['target'])
        assert (plain / 'debug').is_dir()
        assert (other / '.reify-build-root').is_file()

    @pytest.mark.asyncio
    async def test_prefixed_launch_keeps_the_stamped_dir(self, wt, primitive):
        target = _stamped_target(wt)
        assert await _prefixed(wt) != UNPREFIXED
        assert (target / '.reify-build-root').is_file()

    @pytest.mark.asyncio
    async def test_missing_build_dir_is_fine(self, wt):
        assert await leg_launcher(BuildCanonConfig(), wt, ['target', 'absent']) == UNPREFIXED

    @pytest.mark.asyncio
    async def test_concurrent_resolvers_reap_once(self, wt, caplog):
        target = _stamped_target(wt)
        caplog.set_level(logging.WARNING, logger=LOGGER)
        results = await asyncio.gather(
            leg_launcher(BuildCanonConfig(), wt, ['target']),
            leg_launcher(BuildCanonConfig(), wt, ['target']),
        )
        assert results == [UNPREFIXED, UNPREFIXED]
        assert not target.exists()
        assert list(wt.iterdir()) == []
        assert list(wt.parent.iterdir()) == [wt]
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1

    @pytest.mark.asyncio
    async def test_an_unfinished_removal_leaves_nothing_in_the_worktree(self, wt, monkeypatch):
        _stamped_target(wt)

        async def removal_never_finishes(path: Path, *, ignore_errors: bool = False) -> None:
            return None

        monkeypatch.setattr('orchestrator.build_canon.remove_tree', removal_never_finishes)
        assert await leg_launcher(BuildCanonConfig(), wt, ['target']) == UNPREFIXED
        assert list(wt.iterdir()) == []


_BWRAP_PROBE_BUDGET_SECS = 10
# Inside pytest-timeout's per-test budget, so a wedged child is named by the
# TimeoutError below rather than by an os._exit of the xdist worker.
_CHILD_TIMEOUT_SECS = 30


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
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=_CHILD_TIMEOUT_SECS)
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
        ready = await asyncio.wait_for(proc.stdout.readline(), timeout=_CHILD_TIMEOUT_SECS)
        assert ready.strip() == b'ready'
        os.killpg(proc.pid, signal.SIGTERM)
        rest, _ = await asyncio.wait_for(proc.communicate(), timeout=_CHILD_TIMEOUT_SECS)
        assert b'got-term' in rest


class TestAgentPath:
    def test_unset_shim_dir_leaves_path_alone(self):
        assert agent_path('', Path('/h'), '/usr/bin') is None

    def test_shim_then_cargo_bin_then_the_rest(self):
        assert agent_path('/s', Path('/h'), '/usr/bin:/bin') == '/s:/h/.cargo/bin:/usr/bin:/bin'

    def test_empty_rest_is_omitted(self):
        assert agent_path('/s', Path('/h'), '') == '/s:/h/.cargo/bin'
