"""Tests for the carried-probe scaffolding in _config_fidelity_probe.py."""
from __future__ import annotations

from pathlib import Path

import pytest
from _config_fidelity_probe import CarriedProbe, load_host_config, on_every_route


def _probe_of(host: dict[str, object], field: str) -> CarriedProbe:
    return CarriedProbe(
        dispatcher={}, host=host, observe=lambda cfg: getattr(cfg, field), expected=on_every_route(None)
    )


# Each field here is one the suite's conftest.py::_isolate_orch_config pins through an ORCH_ env var.
@pytest.mark.parametrize(
    ('field', 'stated'),
    [
        ('verify_cold_preprovision_command', 'echo host'),
        ('verify_use_cgroup_scope', True),
    ],
)
def test_host_holds_the_value_its_probe_states_over_an_env_pin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, field: str, stated: object
) -> None:
    probe = _probe_of({field: stated}, field)
    assert probe.observe(load_host_config(tmp_path, probe, monkeypatch)) == stated


def test_host_keeps_the_suites_env_pin_on_a_field_its_probe_does_not_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = _probe_of({}, 'verify_cold_preprovision_command')
    assert probe.observe(load_host_config(tmp_path, probe, monkeypatch)) == ''
