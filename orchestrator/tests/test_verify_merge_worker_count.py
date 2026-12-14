"""The merge leg's explicit worker-count re-pin over an ini-literal ``-n`` (task 3589).

Section 1 drives the pure transform ``verify_cmd.override_ini_literal_worker_count``
through verify_cmd's public seam only. Section 2 drives the wiring through
``run_verification`` with ``_run_cmd`` spied, against a fixture worktree whose
``pyproject.toml`` addopts each case chooses. Assertions read argv TOKENS,
never substrings: the test leg carries a ``--junitxml`` path and a nice tier
(``nice -n 5``) whose text is outside these tests' control.
"""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from _orch_helpers import admission_leg_for_cmd, admission_module_config
from _serial_recovery_helpers import pyproject_with_addopts

from orchestrator.config import OrchestratorConfig
from orchestrator.verify import run_verification
from orchestrator.verify_cmd import (
    applied_worker_count,
    override_ini_literal_worker_count,
    parse_config_command,
    render,
    worker_count_values,
)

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
            pytest.param(
                'cd a && pytest tests/ && cd b && pytest tests/', LITERAL_INI, '16', id='raw-chain'
            ),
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


_ENV_KEY = 'PYTEST_XDIST_AUTO_NUM_WORKERS'
_MERGE_KNOB = {_ENV_KEY: '16'}
_LITERAL_ADDOPTS = ('-n', '8', '--dist', 'loadgroup')
_AUTO_ADDOPTS = ('-n', 'auto', '--dist', 'loadgroup')
_SERIAL_ADDOPTS = ('-m', 'not slow')
_MAX_UNWRAP_DEPTH = 8


def _inner_pytest_argv(cmd: str) -> list[str]:
    """The pytest argv inside verify's ``<wrapper> /bin/bash -c '<cmd>'`` layers."""
    for _ in range(_MAX_UNWRAP_DEPTH):
        if '/bin/bash -c ' not in cmd:
            break
        inner = shlex.split(cmd)[-1]
        if inner == cmd:
            break
        cmd = inner
    tokens = shlex.split(cmd)
    assert 'pytest' in tokens and 'tests/' in tokens, (
        f'unwrap did not recover the pytest argv: {tokens!r}. Without this '
        'positive control a "no -n" assertion passes vacuously on a wrapper.'
    )
    return tokens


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
    config = OrchestratorConfig(
        verify_admission_enabled=True,
        verify_admission_slots_dir=str(tmp_path / 'slots'),
        verify_admission_task_slots=1,
        verify_admission_pytest_n='8',
        verify_env=verify_env,
    )
    captured: list[str] = []

    async def spy_run_cmd(cmd, cwd, timeout, env=None, log_path=None, **kwargs):
        captured.append(cmd)
        return 0, '', False

    with patch('orchestrator.verify._run_cmd', side_effect=spy_run_cmd):
        await run_verification(
            worktree=worktree,
            config=config,
            module_config=admission_module_config(),
            role=role,
            attempt_id=None,
        )
    test_cmd = next((c for c in captured if admission_leg_for_cmd(c) == 'test'), None)
    assert test_cmd is not None, f'no test leg captured for role={role!r}: {captured!r}'
    return _inner_pytest_argv(test_cmd)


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
