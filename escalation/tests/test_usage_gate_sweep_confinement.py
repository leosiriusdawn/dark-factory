"""Pins escalation/tests' arming of the suite-wide private tempdir (task 11171, D15).

It is armed by ``df_pytest_isolation.py::arm_private_tempdir``; the full contract
is ``shared/tests/test_usage_gate_sweep_confinement.py``.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from shared.config_dir import CONFIG_DIR_PREFIX, reset_sweep_once_state
from shared.config_models import AccountConfig, UsageCapConfig
from shared.usage_gate import UsageGate

_PROBE_PREFIX = CONFIG_DIR_PREFIX + 'usage-gate-probe-'


def test_a_real_gate_sweeps_and_keeps_its_probe_dir_in_the_private_tempdir(
    monkeypatch, private_tempdir, plant_dead_pid_dir,
):
    assert Path(tempfile.gettempdir()) == private_tempdir
    ghost = plant_dead_pid_dir(private_tempdir, _PROBE_PREFIX)
    monkeypatch.setenv('DF_TASK_11171_TOKEN_WORK', 'fake-token-work')
    reset_sweep_once_state(_PROBE_PREFIX)

    UsageGate(
        UsageCapConfig(
            accounts=[AccountConfig(name='work', oauth_token_env='DF_TASK_11171_TOKEN_WORK')],
            wait_for_reset=False,
        )
    )

    assert not ghost.exists(), (
        f'{ghost.name} survived in private_tempdir; the gate sweep must reclaim '
        f'dead-PID dirs under the per-test tempdir'
    )
    assert (private_tempdir / f'{_PROBE_PREFIX}work-{os.getpid()}').is_dir()
