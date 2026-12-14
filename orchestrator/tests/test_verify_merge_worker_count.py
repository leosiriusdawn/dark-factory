"""The merge leg's explicit worker-count re-pin over an ini-literal ``-n`` (task 3589).

Section 1 drives the pure transform ``verify_cmd.override_ini_literal_worker_count``
and its predicate ``verify_cmd.positive_worker_count`` through verify_cmd's
public seam only. Section 2 drives the wiring through ``run_verification``
with ``_run_cmd`` spied, against a fixture worktree whose ``pyproject.toml``
addopts each case chooses: at the unsegmented and the segmented test-leg
site, and through ``merge_lane.history_leg.HistoryLegRunner`` for the
history leg, an unsegmented ``&&`` chain re-pinned per segment. Assertions
read argv TOKENS (``_verify_leg_argv``), never substrings.
"""

from __future__ import annotations

import shlex
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import pytest
from _orch_helpers import admission_leg_for_cmd, admission_module_config
from _serial_recovery_helpers import pyproject_with_addopts
from _verify_leg_argv import inner_command, inner_pytest_argv

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.merge_lane.history_leg import HistoryLegRunner
from orchestrator.verify import run_verification
from orchestrator.verify_cmd import (
    applied_worker_count,
    override_ini_literal_worker_count,
    parse_config_command,
    positive_worker_count,
    render,
    split_and_chain_segments,
    worker_count_values,
)
from orchestrator.verify_runner import build_merge_verify_spec

pytestmark = pytest.mark.medium

LITERAL_INI = ('-n', '8', '--dist', 'loadgroup')


def _argv(rendered: str) -> list[str]:
    return shlex.split(rendered)


class TestOverrideIniLiteralWorkerCount:
    def test_an_ini_literal_is_overridden_on_argv(self):
        cmd = parse_config_command('pytest tests/ --tb=short')

        rewritten = override_ini_literal_worker_count(cmd, LITERAL_INI, '16')

        tokens = _argv(render(rewritten))
        assert applied_worker_count(tokens) == '16'
        assert 'tests/' in tokens
        assert '--tb=short' in tokens

    @pytest.mark.parametrize(
        ('command', 'ini_addopts', 'n'),
        [
            pytest.param('pytest tests/', ('-n', 'auto', '--dist', 'loadgroup'), '16', id='ini-auto'),
            pytest.param('pytest tests/', ('-m', 'not slow'), '16', id='ini-no-worker-count'),
            pytest.param('pytest tests/', (), '16', id='ini-empty'),
            pytest.param('pytest tests/', ('-n', '0'), '16', id='ini-zero'),
            pytest.param('pytest -n 4 tests/', LITERAL_INI, '16', id='argv-n-4'),
            pytest.param('pytest -n auto tests/', LITERAL_INI, '16', id='argv-n-auto'),
            pytest.param('pytest --numprocesses=4 tests/', LITERAL_INI, '16', id='argv-numprocesses-eq'),
            pytest.param('pytest -n4 tests/', LITERAL_INI, '16', id='argv-n-attached'),
            pytest.param('pytest -p no:xdist tests/', LITERAL_INI, '16', id='argv-forced-serial'),
            pytest.param('ruff check .', LITERAL_INI, '16', id='not-pytest'),
            pytest.param('pytest tests/', LITERAL_INI, '', id='n-empty'),
            pytest.param('pytest tests/', LITERAL_INI, 'auto', id='n-auto'),
            pytest.param('pytest tests/', ('-n', '8', '-n', 'auto'), '16', id='ini-last-wins-auto'),
        ],
    )
    def test_returns_the_command_itself_when_no_ini_literal_governs(
        self, command, ini_addopts, n
    ):
        cmd = parse_config_command(command)

        assert override_ini_literal_worker_count(cmd, ini_addopts, n) is cmd

    def test_a_chain_is_never_blanket_pinned(self):
        """One addopts set cannot describe a chain, and a blanket append would parallelise its ruled-serial segments; chains are re-pinned per segment by orchestrator/src/orchestrator/verify_worker_pin.py::pin_ini_literal_worker_count."""
        cmd = parse_config_command('cd a && pytest tests/ && cd b && pytest tests/')

        assert override_ini_literal_worker_count(cmd, LITERAL_INI, '16') is cmd


class TestPositiveWorkerCount:
    @pytest.mark.parametrize('value', ['1', '8', '16'])
    def test_a_positive_literal_is_returned(self, value):
        assert positive_worker_count(value) == value

    @pytest.mark.parametrize('value', [None, '', 'auto', 'logical', '0', '-1', '8.0', 'banana'])
    def test_anything_else_is_none(self, value):
        assert positive_worker_count(value) is None


_ENV_KEY = 'PYTEST_XDIST_AUTO_NUM_WORKERS'
_MERGE_KNOB = {_ENV_KEY: '16'}
_LITERAL_ADDOPTS = ('-n', '8', '--dist', 'loadgroup')
_AUTO_ADDOPTS = ('-n', 'auto', '--dist', 'loadgroup')
_SERIAL_ADDOPTS = ('-m', 'not slow')
_SEGMENTED_CHAIN = 'cd a && pytest tests/ && cd ../b && pytest tests/'


def _admission_config(worktree: Path, verify_env: dict[str, str]) -> OrchestratorConfig:
    return OrchestratorConfig(
        verify_admission_enabled=True,
        verify_admission_slots_dir=str(worktree.parent / 'slots'),
        verify_admission_task_slots=1,
        verify_admission_pytest_n='8',
        verify_env=verify_env,
    )


@contextmanager
def _spawned_test_legs() -> Iterator[list[tuple[str, Path]]]:
    """Each test-leg subprocess verify spawns inside the block: its whole command and cwd."""
    spawned: list[tuple[str, Path]] = []

    async def spy_run_cmd(cmd, cwd, timeout, env=None, log_path=None, **kwargs):
        if admission_leg_for_cmd(cmd) == 'test':
            spawned.append((cmd, Path(cwd)))
        return 0, '', False

    with patch('orchestrator.verify._run_cmd', side_effect=spy_run_cmd):
        yield spawned


async def _captured_test_legs(
    worktree: Path,
    *,
    role: Literal['merge', 'task'],
    verify_env: dict[str, str],
    module_config: ModuleConfig,
    **run_kwargs: Any,
) -> list[tuple[Path, list[str]]]:
    """Each test-leg subprocess ``run_verification`` spawns: its cwd and inner pytest argv."""
    with _spawned_test_legs() as spawned:
        await run_verification(
            worktree=worktree,
            config=_admission_config(worktree, verify_env),
            module_config=module_config,
            role=role,
            attempt_id=None,
            **run_kwargs,
        )
    assert spawned, f'no test leg captured for role={role!r}'
    return [(cwd, inner_pytest_argv(cmd)) for cmd, cwd in spawned]


async def _test_leg_argv(
    tmp_path: Path,
    *,
    addopts: tuple[str, ...],
    role: Literal['merge', 'task'],
    verify_env: dict[str, str],
) -> list[str]:
    worktree = tmp_path / 'wt'
    worktree.mkdir()
    (worktree / 'pyproject.toml').write_text(pyproject_with_addopts(addopts))
    [(_, tokens)] = await _captured_test_legs(
        worktree, role=role, verify_env=verify_env, module_config=admission_module_config(),
    )
    return tokens


@pytest.fixture
def _only_the_case_sets_the_knob(monkeypatch, tmp_path):
    """Neither the ambient env nor the operational yaml supplies the knob.

    The settings layer deep-merges a constructor ``verify_env`` dict into the
    yaml's, so the yaml's own ``PYTEST_XDIST_AUTO_NUM_WORKERS`` would survive
    a case's ``verify_env={}``.
    """
    monkeypatch.delenv(_ENV_KEY, raising=False)
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'no-such-config.yaml'))


@pytest.mark.real_verify_admission
@pytest.mark.asyncio
@pytest.mark.usefixtures('_only_the_case_sets_the_knob')
class TestMergeReEnforcesTheKnobOverAnIniLiteral:
    async def test_merge_runs_an_ini_literal_leg_at_the_knob(self, tmp_path):
        tokens = await _test_leg_argv(
            tmp_path, addopts=_LITERAL_ADDOPTS, role='merge', verify_env=_MERGE_KNOB,
        )

        assert applied_worker_count(tokens) == '16', tokens

    async def test_task_role_keeps_the_cap_and_never_sees_the_merge_knob(self, tmp_path):
        tokens = await _test_leg_argv(
            tmp_path, addopts=_LITERAL_ADDOPTS, role='task', verify_env=_MERGE_KNOB,
        )

        assert applied_worker_count(tokens) == '8', tokens
        assert '16' not in worker_count_values(tokens), tokens

    @pytest.mark.parametrize(
        ('addopts', 'verify_env'),
        [
            pytest.param(_AUTO_ADDOPTS, _MERGE_KNOB, id='ini-auto-already-follows-the-knob'),
            pytest.param(_SERIAL_ADDOPTS, _MERGE_KNOB, id='ruled-serial-stays-serial'),
            pytest.param(_LITERAL_ADDOPTS, {}, id='knob-unset'),
            pytest.param(_LITERAL_ADDOPTS, {_ENV_KEY: 'banana'}, id='knob-not-a-count'),
        ],
    )
    async def test_merge_leaves_argv_without_a_worker_count(self, tmp_path, addopts, verify_env):
        tokens = await _test_leg_argv(
            tmp_path, addopts=addopts, role='merge', verify_env=verify_env,
        )

        assert worker_count_values(tokens) == [], tokens

    async def test_merge_follows_the_value_the_leg_subprocess_resolves(
        self, tmp_path, monkeypatch,
    ):
        monkeypatch.setenv(_ENV_KEY, '12')

        tokens = await _test_leg_argv(
            tmp_path, addopts=_LITERAL_ADDOPTS, role='merge', verify_env={},
        )

        assert applied_worker_count(tokens) == '12', tokens

    async def test_merge_re_pins_each_segment_of_a_segmented_leg(self, tmp_path):
        worktree = tmp_path / 'wt'
        for segment in ('a', 'b'):
            (worktree / segment).mkdir(parents=True)
            (worktree / segment / 'pyproject.toml').write_text(
                pyproject_with_addopts(_LITERAL_ADDOPTS),
            )

        legs = await _captured_test_legs(
            worktree,
            role='merge',
            verify_env=_MERGE_KNOB,
            module_config=admission_module_config(test_command=_SEGMENTED_CHAIN),
            segment_chained_test=True,
        )

        assert sorted(cwd.name for cwd, _ in legs) == ['a', 'b'], legs
        for cwd, tokens in legs:
            assert applied_worker_count(tokens) == '16', (cwd, tokens)

    @pytest.mark.defect('review:3589:f1ca18d5b478')
    async def test_merge_history_leg_re_pins_each_ini_literal_segment(self, tmp_path):
        worktree = tmp_path / 'wt'
        members = {'lit': _LITERAL_ADDOPTS, 'auto': _AUTO_ADDOPTS, 'serial': _SERIAL_ADDOPTS}
        for member, addopts in members.items():
            (worktree / member).mkdir(parents=True)
            (worktree / member / 'pyproject.toml').write_text(pyproject_with_addopts(addopts))
        chain = ' && '.join(
            f"uv run --directory {member} pytest tests/ -m 'reads_git_history and not large' "
            '--tb=short -q --timeout=300'
            for member in members
        )
        config = _admission_config(worktree, _MERGE_KNOB)
        runner = HistoryLegRunner(
            worktree, config, chain, task_id='t-3589', archive_root=tmp_path / 'logs',
        )

        with _spawned_test_legs() as spawned:
            await runner.run_merge_verify('a' * 40, build_merge_verify_spec(config, [], None))

        [(spawned_cmd, _)] = spawned
        segments = split_and_chain_segments(inner_command(spawned_cmd))
        original = split_and_chain_segments(chain)
        assert segments is not None and original is not None, spawned_cmd
        assert len(segments) == 3, segments
        lit, auto, serial = segments
        assert applied_worker_count(shlex.split(lit.command)) == '16', lit.command
        assert auto.command == original[1].command, auto.command
        assert serial.command == original[2].command, serial.command
