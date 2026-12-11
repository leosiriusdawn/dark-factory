"""How legs and agent sessions start under the canonical build path (PRD C8)."""

from __future__ import annotations

import asyncio
import logging
import shlex
import sys
from pathlib import Path

import pytest

from orchestrator.build_canon import UNPREFIXED, leg_launcher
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


async def _prefixed(wt: Path) -> object:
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
        warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.WARNING]
        assert len(warnings) == 1
