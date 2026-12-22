"""The subset replay's leg runner: plan a replayed selection on one tree, run its scheduled test legs (task 12428).

The fixture tree's modules run through a `uv` shim (tests/_pytest_ignore_fixtures.py), so each leg is
a real pytest session executing the rendered command, ``--ignore`` included.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import _pytest_ignore_fixtures as fixtures
import pytest
import yaml

from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.verify_cache.modes import VERIFY_CACHE_ENV
from orchestrator.verify_evidence import Leg
from orchestrator.verify_exclusion import LeftOutFiles
from orchestrator.verify_plan import ScopeKind, derive_verify_plan, planned_run_leg

pytestmark = pytest.mark.medium

_RECORD = '''\
import os


def _record(node):
    with open(os.environ[{marker!r}], 'a', encoding='utf-8') as marker:
        marker.write(node + '\\n')
'''

_NEEDS_B = _RECORD.format(marker=fixtures.MARKER_ENV) + '''
import builtins


def test_a():
    _record('alpha/tests/test_a.py::test_a')
    assert getattr(builtins, '_df_fixture_b_imported', False), 'test_b.py was not collected'
'''

_SETS_FLAG = _RECORD.format(marker=fixtures.MARKER_ENV) + '''
import builtins

builtins._df_fixture_b_imported = True


def test_b():
    _record('alpha/tests/test_b.py::test_b')
'''

_RECORDS_CACHE_MODE = _RECORD.format(marker=fixtures.MARKER_ENV) + f'''

def test_env():
    _record('{VERIFY_CACHE_ENV}=' + os.environ.get('{VERIFY_CACHE_ENV}', '<unset>'))
'''

ENUMERATION = (
    'alpha/tests/test_a.py',
    'alpha/tests/test_b.py',
    'alpha/tests/test_c.py',
    'beta/tests/test_d.py',
    'beta/tests/test_env.py',
    'gamma/tests/test_g.py',
)

T0 = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)


class _Tree:
    """Modules alpha, beta and gamma, each `uv run --directory <m> pytest tests/ -q`, at ``root``."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.root = tmp_path / 'tree'
        self.marker = tmp_path / 'marker.txt'
        self.sessions_path = tmp_path / 'sessions.txt'
        self.log_dir = tmp_path / 'logs'
        self.log_dir.mkdir()
        bin_dir = tmp_path / 'bin'
        fixtures.write_uv_shim(bin_dir)
        env = fixtures.fixture_env(bin_dir, self.marker)
        monkeypatch.setenv('PATH', env['PATH'])
        monkeypatch.setenv(fixtures.MARKER_ENV, env[fixtures.MARKER_ENV])
        for name in [name for name in os.environ if name.startswith('PYTEST_XDIST')]:
            monkeypatch.delenv(name)
        monkeypatch.setenv(fixtures.SESSIONS_ENV, str(self.sessions_path))
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(self.root))
        for module in ('alpha', 'beta', 'gamma'):
            self._module(module)
        fixtures.write_test(self.root, 'alpha/tests/test_a.py', _NEEDS_B)
        fixtures.write_test(self.root, 'alpha/tests/test_b.py', _SETS_FLAG)
        fixtures.write_recording_tests(self.root, ['alpha/tests/test_c.py', 'beta/tests/test_d.py', 'gamma/tests/test_g.py'])
        fixtures.write_test(self.root, 'beta/tests/test_env.py', _RECORDS_CACHE_MODE)
        self.config_path = self.root / 'dark-factory-orchestrator.yaml'
        self.config_path.write_text(yaml.safe_dump({'project_root': str(self.root), 'merge_verify_breadth': 'full'}))

    def _module(self, prefix: str) -> None:
        directory = self.root / prefix
        directory.mkdir(parents=True)
        (directory / 'orchestrator.yaml').write_text(
            yaml.safe_dump({'test_command': f'uv run --directory {prefix} pytest tests/ -q'}),
        )
        fixtures.write_session_recorder(self.root, f'{prefix}/tests')

    def config(self) -> OrchestratorConfig:
        config = load_config(self.config_path)
        assert config.verify_cold_preprovision_command == ''
        return config

    def recorded(self) -> set[str]:
        return fixtures.recorded(self.marker)


@pytest.fixture
def tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Tree:
    return _Tree(tmp_path, monkeypatch)


class _StepClock:
    """A clock that advances *step* on every reading."""

    def __init__(self, step: timedelta) -> None:
        self.now = T0
        self.step = step

    def __call__(self) -> datetime:
        self.now += self.step
        return self.now


def _absent(_path: str) -> str | None:
    return None


class TestScheduledTestRuns:
    def test_one_scheduled_test_leg_per_module_in_prefix_order(self, tree):
        from orchestrator.merge_test_schedule.replay_run import scheduled_test_runs

        config = tree.config()
        left_out = LeftOutFiles(left_out_seconds={'alpha/tests/test_b.py': 1.0, 'gamma/tests/test_g.py': 2.0})

        legs = scheduled_test_runs(tree.root, config, ENUMERATION, left_out)

        assert isinstance(legs, tuple)
        modules = sorted(config.module_configs_or_empty.values(), key=lambda mc: mc.prefix)
        plan = derive_verify_plan(list(ENUMERATION), modules, config, _absent, role='merge', selection=left_out)
        assert [leg.mc for leg in legs] == modules
        assert [leg.run for leg in legs] == [run for run in plan.runs if planned_run_leg(run) is Leg.TEST]
        assert all(leg.run.scope_kind is ScopeKind.SCHEDULED for leg in legs)
        assert {leg.mc.prefix: leg.run.excluded_targets for leg in legs} == {
            'alpha': ('alpha/tests/test_b.py',), 'beta': (), 'gamma': ('gamma/tests/test_g.py',),
        }

    def test_a_config_without_full_merge_breadth_is_not_replayable(self, tree):
        from orchestrator.merge_test_schedule.replay_run import NotReplayable, scheduled_test_runs

        config = tree.config().model_copy(update={'merge_verify_breadth': 'scoped'})

        result = scheduled_test_runs(tree.root, config, ENUMERATION, LeftOutFiles(left_out_seconds={}))

        assert isinstance(result, NotReplayable)
        assert 'merge_verify_breadth' in result.reason


async def _replayed(tree: _Tree, left_out: dict[str, float], clock=None):
    from orchestrator.merge_test_schedule.replay_run import run_legs, scheduled_test_runs

    config = tree.config()
    legs = scheduled_test_runs(tree.root, config, ENUMERATION, LeftOutFiles(left_out_seconds=left_out))
    assert isinstance(legs, tuple)
    clock = clock or _StepClock(timedelta(seconds=1))
    return await run_legs(tree.root, config, legs, clock=clock, log_dir=tree.log_dir)


@pytest.mark.asyncio
class TestRunLegs:
    @pytest.mark.large
    async def test_legs_run_one_at_a_time_in_the_gate_environment_with_the_files_out(self, tree):
        replayed = await _replayed(tree, {'alpha/tests/test_c.py': 1.0, 'beta/tests/test_d.py': 1.0})

        assert [leg.module_run.module for leg in replayed] == ['alpha', 'beta', 'gamma']
        spans = fixtures.sessions(tree.sessions_path)
        assert [module for module, _, _ in spans] == ['alpha', 'beta', 'gamma']
        assert all(earlier[2] <= later[1] for earlier, later in zip(spans, spans[1:], strict=False))
        assert tree.recorded() == {
            'alpha/tests/test_a.py::test_a',
            'alpha/tests/test_b.py::test_b',
            f'{VERIFY_CACHE_ENV}=off',
            'gamma/tests/test_g.py::test_g',
        }
        assert [leg.excluded for leg in replayed] == [('alpha/tests/test_c.py',), ('beta/tests/test_d.py',), ()]

    @pytest.mark.large
    async def test_wall_seconds_come_from_the_clock_and_cpu_from_the_run(self, tree):
        replayed = await _replayed(tree, {}, clock=_StepClock(timedelta(seconds=2.5)))

        assert [leg.wall_seconds for leg in replayed] == [2.5, 2.5, 2.5]
        for leg in replayed:
            assert leg.cpu_seconds == leg.module_run.cpu.user + leg.module_run.cpu.system

    @pytest.mark.large
    async def test_a_subset_only_failure_is_a_failure_of_its_module(self, tree):
        replayed = await _replayed(tree, {'alpha/tests/test_b.py': 1.0})

        alpha = replayed[0].module_run
        assert alpha.module == 'alpha'
        assert alpha.completed
        assert [failure.node_id for failure in alpha.failures] == ['tests/test_a.py::test_a']
        assert replayed[0].collected_nothing is False

    @pytest.mark.large
    async def test_the_full_set_passes(self, tree):
        replayed = await _replayed(tree, {})

        assert [leg.module_run.returncode for leg in replayed] == [0, 0, 0]
        assert all(leg.module_run.failures == () for leg in replayed)

    @pytest.mark.large
    async def test_a_module_with_every_file_left_out_collected_nothing(self, tree):
        from orchestrator.merge_test_schedule.replay_run import PYTEST_NO_TESTS_COLLECTED

        replayed = await _replayed(tree, {'gamma/tests/test_g.py': 1.0})

        gamma = replayed[2]
        assert gamma.module_run.module == 'gamma'
        assert gamma.module_run.returncode == PYTEST_NO_TESTS_COLLECTED == 5
        assert gamma.module_run.failures == ()
        assert gamma.collected_nothing is True
        assert replayed[0].collected_nothing is False
