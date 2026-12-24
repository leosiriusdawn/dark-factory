"""Pins scripts/tests' arming of the suite-wide private tempdir (tasks 11128, 9882; esc-5296-7).

It is ``df_pytest_isolation.py::private_tempdir``, armed by
``df_pytest_isolation.py::arm_private_tempdir``: decision D15's mechanism in
plans/review-all-s20-cli-invocation-and-usage-gate-prd.md. The full contract is
``shared/tests/test_private_tempdir.py``.
"""
from __future__ import annotations

import os
import tempfile
from pathlib import Path

from legibility import account_pool
from legibility.session_runner import SessionRunner
from shared.config_dir import CONFIG_DIR_PREFIX, reset_sweep_once_state
from shared.config_models import AccountConfig, UsageCapConfig
from shared.usage_gate import UsageGate

_SESSION_PREFIX = CONFIG_DIR_PREFIX + 'legibility-session-'
_PROBE_PREFIX = CONFIG_DIR_PREFIX + 'usage-gate-probe-'


def test_every_test_gets_a_private_empty_tempdir_outside_tmp_path(
    tmp_path, tmp_path_factory,
):
    tempdir = Path(tempfile.gettempdir())
    assert tempdir.is_relative_to(tmp_path_factory.getbasetemp()), (
        f'tempfile.gettempdir() is {tempdir}, outside pytest\'s basetemp '
        f'{tmp_path_factory.getbasetemp()}, in a test that never asks for '
        f'private_tempdir: the fixture is no longer autouse'
    )
    assert not tempdir.is_relative_to(tmp_path), (
        f'{tempdir} lies inside tmp_path {tmp_path}, adding an entry to every '
        f'test\'s tmp_path'
    )
    assert list(tempdir.iterdir()) == [], (
        f'{tempdir} is not empty: {sorted(tempdir.iterdir())}'
    )


def test_a_session_runner_sweeps_and_keeps_its_config_dir_inside_the_private_tempdir(
    private_tempdir, plant_dead_pid_dir, pool_roster, sentinel_login,
):
    assert Path(tempfile.gettempdir()) == private_tempdir, (
        f'tempfile.gettempdir() is {tempfile.gettempdir()}, not {private_tempdir}; '
        f'refusing to build a SessionRunner that would sweep it'
    )
    ghost = plant_dead_pid_dir(private_tempdir, _SESSION_PREFIX)
    reset_sweep_once_state(_SESSION_PREFIX)
    accounts_file, env_file = pool_roster('a')
    gate = account_pool.build_pool(accounts_file=accounts_file, env_file=env_file)

    with SessionRunner(gate, label='tempdir-confinement'):
        config_dir = private_tempdir / f'{_SESSION_PREFIX}{os.getpid()}'
        assert config_dir.is_dir(), (
            f'the SessionRunner\'s config dir {config_dir} is not in the private '
            f'tempdir; it holds {sorted(private_tempdir.iterdir())}'
        )

    assert not ghost.exists(), (
        f'the dead-PID ghost {ghost} survived: either the SessionRunner\'s sweep '
        f'did not run under the private tempdir, or _SESSION_PREFIX no longer '
        f'matches the prefix scripts/legibility/session_runner.py sweeps'
    )


def test_a_real_gate_sweeps_and_keeps_its_probe_dir_in_the_private_tempdir(
    monkeypatch, private_tempdir, plant_dead_pid_dir,
):
    assert Path(tempfile.gettempdir()) == private_tempdir
    ghost = plant_dead_pid_dir(private_tempdir, _PROBE_PREFIX)
    monkeypatch.setenv('DF_TASK_6275_TOKEN_WORK', 'fake-token-work')
    reset_sweep_once_state(_PROBE_PREFIX)

    UsageGate(
        UsageCapConfig(
            accounts=[AccountConfig(name='work', oauth_token_env='DF_TASK_6275_TOKEN_WORK')],
            wait_for_reset=False,
        )
    )

    assert not ghost.exists(), (
        f'{ghost.name} survived in private_tempdir; the gate sweep must reclaim '
        f'dead-PID dirs under the per-test tempdir'
    )
    assert (private_tempdir / f'{_PROBE_PREFIX}work-{os.getpid()}').is_dir()
