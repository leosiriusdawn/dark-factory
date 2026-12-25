"""The ``agent_cgroups:`` config section (plans/per-consumer-resource-recording-prd.md D10).

No project yaml needs the key: the field defaults are its one home.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.agent_cgroups_config import AgentCgroupsConfig
from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, apply_reload

pytestmark = pytest.mark.usefixtures('code_default_config')


def test_with_no_key_set_the_switch_is_on_and_the_sweep_runs_every_ten_minutes(tmp_path):
    section = OrchestratorConfig(project_root=tmp_path).agent_cgroups

    assert section.enabled is True
    assert section.sweep_interval_secs == 600.0


@pytest.mark.parametrize('interval', [0, -1.0])
def test_a_non_positive_sweep_interval_is_refused(interval):
    with pytest.raises(ValidationError, match='sweep_interval_secs'):
        AgentCgroupsConfig(sweep_interval_secs=interval)


def test_an_unknown_key_is_refused():
    with pytest.raises(ValidationError, match='enable'):
        AgentCgroupsConfig.model_validate({'enable': True})


def test_only_the_switch_is_hot_reloadable():
    assert 'agent_cgroups.enabled' in RELOADABLE_FIELDS
    assert 'agent_cgroups.sweep_interval_secs' not in RELOADABLE_FIELDS


def test_a_reload_turns_the_switch_on_in_the_live_config(tmp_path):
    live = OrchestratorConfig(project_root=tmp_path, agent_cgroups=AgentCgroupsConfig(enabled=False))
    fresh = OrchestratorConfig(project_root=tmp_path, agent_cgroups=AgentCgroupsConfig(enabled=True))

    report = apply_reload(live, fresh)

    assert report['reloaded'] is True
    assert 'agent_cgroups.enabled' in report['applied']
    assert live.agent_cgroups.enabled is True
