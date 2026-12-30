"""Contract for the suite-wide private tempdir every test runs under (D15).

``conftest.py`` arms it via ``df_pytest_isolation.py::arm_private_tempdir``.

Every in-process scratch-root owner (``UsageGate`` among them) resolves its root
through ``shared.config_dir.default_scratch_root()``, which reads
``tempfile.gettempdir()`` at call time. Re-pointing ``tempfile.tempdir`` at a
fresh per-test dir therefore confines every owner's scratch dirs and dead-PID
sweeps at once, with no module-name patch. These tests pin that effect from
inside the suite it guards, so neither the hazard nor the check can ever reach
the real system tempdir.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest
from _usage_gate_test_helpers import make_gate
from df_pytest_isolation import arm_private_tempdir
from test_config_dir import PROBE_PREFIX, plant

from shared.config_dir import reset_sweep_once_state


@pytest.fixture(autouse=True)
def _fresh_usage_gate_sweep_mark():
    """Make each test's gate genuinely sweep, whichever test marked the prefix first."""
    reset_sweep_once_state(PROBE_PREFIX)
    yield
    reset_sweep_once_state(PROBE_PREFIX)


def test_a_test_that_never_asks_for_it_still_gets_a_fresh_private_tempdir_beside_tmp_path(
    tmp_path, tmp_path_factory,
):
    tempdir = Path(tempfile.gettempdir())
    assert tempdir.is_relative_to(tmp_path_factory.getbasetemp()), (
        f'tempfile.gettempdir() is {tempdir}, outside pytest\'s basetemp, in a test '
        f'that never asks for private_tempdir: the fixture is no longer autouse'
    )
    assert not tempdir.is_relative_to(tmp_path)
    assert list(tempdir.iterdir()) == []


def test_a_mid_test_monkeypatch_undo_cannot_lift_the_confinement(monkeypatch, private_tempdir):
    monkeypatch.setattr(tempfile, 'tempdir', None)
    monkeypatch.undo()

    assert Path(tempfile.gettempdir()) == private_tempdir


def test_a_gate_with_no_scratch_root_sweeps_and_keeps_its_probe_dir_in_the_private_tempdir(
    private_tempdir, plant_dead_pid_dir,
):
    ghost = plant_dead_pid_dir(private_tempdir, PROBE_PREFIX)
    live_sibling = plant(private_tempdir, f'{PROBE_PREFIX}alive-{os.getpid()}')

    make_gate(['work'])

    assert not ghost.exists(), f'{ghost.name} should have been reclaimed by the gate sweep'
    assert live_sibling.exists()
    assert (live_sibling / '.credentials.json').exists()
    assert (private_tempdir / f'{PROBE_PREFIX}work-{os.getpid()}').is_dir()


def test_re_arming_is_a_no_op(pytestconfig, private_tempdir):
    arm_private_tempdir(pytestconfig)

    assert Path(tempfile.gettempdir()) == private_tempdir
