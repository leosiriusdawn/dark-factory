"""The escalation suite's autouse config pin keeps the operator's orchestrator yaml out.

Escalation tests build OrchestratorConfig and drive merge_request, whose intake
reads git to pick a lane when the config enables the narrow merge gate. Verify
scrubs ORCH_CONFIG_PATH, so these tests see only the package defaults there;
conftest.py::_isolate_orch_config gives every other shell the same view, and
those package defaults must leave the gate off.
"""

import os
from pathlib import Path

import pytest

config = pytest.importorskip('orchestrator.config')
narrow_gate_config = pytest.importorskip('orchestrator.narrow_gate_config')


def test_the_autouse_pin_keeps_the_ambient_orchestrator_config_out() -> None:
    path = os.environ.get('ORCH_CONFIG_PATH')

    assert path is not None and not Path(path).exists(), (
        'autouse _isolate_orch_config must point ORCH_CONFIG_PATH at an absent file, '
        f'got {path!r}'
    )


def test_the_package_defaults_leave_the_narrow_merge_gate_off(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / 'absent.yaml'))

    gate = config.OrchestratorConfig(project_root=tmp_path).narrow_merge_gate

    assert gate == narrow_gate_config.NarrowMergeGateConfig(), (
        'package defaults must leave the narrow merge gate off, '
        'or merge_request tests spawn git and are not small'
    )
