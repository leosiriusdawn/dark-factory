"""The green-tier knob that sets the growth-triggered revalidation threshold (task 5732).

Fixtures are kept MODULE-LOCAL (not conftest.py) for the reason stated in
test_config_pre_merge_reverify_reload.py: a conftest.py edit forces the
merge-time verify to run the full owning-package suite.
"""

from __future__ import annotations

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    census_config_keys,
    diff_config,
)


@pytest.mark.usefixtures("code_default_config")
class TestConfigKnob:
    def test_code_default_is_twenty_commits(self):
        assert OrchestratorConfig().plan_growth_revalidation_commits == 20

    def test_zero_is_the_off_switch_and_is_accepted(self):
        config = OrchestratorConfig.model_validate({'plan_growth_revalidation_commits': 0})
        assert config.plan_growth_revalidation_commits == 0

    def test_a_negative_value_is_rejected_naming_the_field(self):
        with pytest.raises(ValidationError) as excinfo:
            OrchestratorConfig.model_validate({'plan_growth_revalidation_commits': -1})
        assert 'plan_growth_revalidation_commits' in str(excinfo.value)


@pytest.mark.usefixtures("code_default_config")
class TestGreenTier:
    def test_field_is_reloadable(self):
        assert 'plan_growth_revalidation_commits' in RELOADABLE_FIELDS

    def test_edit_lands_in_applied_candidates_not_restart_required(self):
        diff = diff_config(OrchestratorConfig(), OrchestratorConfig(plan_growth_revalidation_commits=35))
        assert 'plan_growth_revalidation_commits' in diff.applied_candidates
        assert 'plan_growth_revalidation_commits' not in diff.restart_required

    def test_apply_reload_flips_the_live_object_in_place(self):
        live = OrchestratorConfig()
        report = apply_reload(live, OrchestratorConfig(plan_growth_revalidation_commits=35))
        assert report['reloaded'] is True
        assert report['applied'] == {'plan_growth_revalidation_commits': {'old': 20, 'new': 35}}
        assert report['restart_required'] == {}
        assert live.plan_growth_revalidation_commits == 35


def test_check_config_census_knows_the_key(tmp_path):
    path = tmp_path / 'orchestrator.yaml'
    path.write_text(yaml.safe_dump({'plan_growth_revalidation_commits': 35}))
    unknown_paths = [key.path for key in census_config_keys(path).unknown]
    assert 'plan_growth_revalidation_commits' not in unknown_paths
