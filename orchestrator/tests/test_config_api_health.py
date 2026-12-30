"""The ``api_health:`` config group (plans/server-side-api-error-handling-prd.md C4).

Task 3327.  The four trip thresholds have one home, shared.api_health's
DEFAULT_* constants; this block mounts them, plus the orchestrator-side
``enabled`` kill switch and the ``max_open_before_l2_hours`` escape clock.

Fixtures stay module-local, following test_config_defect_tests.py: a
conftest.py edit would widen the merge-time verify to the whole owning package.
"""

from __future__ import annotations

import pytest
import yaml
from pydantic import ValidationError
from shared.api_health import (
    DEFAULT_FAILURE_RATE_THRESHOLD,
    DEFAULT_MIN_DISTINCT_TASKS,
    DEFAULT_MIN_FAILURES,
    DEFAULT_WINDOW_SECS,
)

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    load_config,
)


@pytest.mark.usefixtures('code_default_config')
class TestDefaults:
    def test_bare_config_carries_the_prd_c4_defaults(self):
        group = OrchestratorConfig().api_health
        assert group.enabled is True
        assert group.window_secs == 600.0
        assert group.min_failures == 8
        assert group.min_distinct_tasks == 3
        assert group.failure_rate_threshold == 0.5
        assert group.max_open_before_l2_hours == 2.0

    def test_thresholds_come_from_the_gate_module(self):
        """One home for the C4 numbers: the config cannot drift from the gate."""
        group = OrchestratorConfig().api_health
        assert group.window_secs == DEFAULT_WINDOW_SECS
        assert group.min_failures == DEFAULT_MIN_FAILURES
        assert group.min_distinct_tasks == DEFAULT_MIN_DISTINCT_TASKS
        assert group.failure_rate_threshold == DEFAULT_FAILURE_RATE_THRESHOLD

    def test_retired_park_stop_keys_are_not_built(self):
        """Task 4688 retired PRD decision 11's park-stop auto-resume."""
        fields = set(ApiHealthConfig.model_fields)
        assert 'park_stop_auto_resume' not in fields
        assert 'park_stop_resume_settle_secs' not in fields


class TestLoad:
    def test_project_yaml_stanza_loads_through(self, tmp_path):
        project_cfg = tmp_path / 'orchestrator.yaml'
        project_cfg.write_text(
            yaml.dump(
                {
                    'api_health': {
                        'enabled': False,
                        'min_failures': 12,
                        'max_open_before_l2_hours': 0.5,
                    }
                }
            )
        )
        group = load_config(project_cfg).api_health
        assert group.enabled is False
        assert group.min_failures == 12
        assert group.max_open_before_l2_hours == 0.5
        # Unset leaves keep their defaults.
        assert group.min_distinct_tasks == DEFAULT_MIN_DISTINCT_TASKS

    @pytest.mark.parametrize(
        'stanza',
        [
            {'window_secs': 0},
            {'window_secs': -5},
            {'min_failures': 0},
            {'min_distinct_tasks': 0},
            {'failure_rate_threshold': 0},
            {'failure_rate_threshold': 1.5},
            {'max_open_before_l2_hours': 0},
            {'max_open_before_l2_hours': -1},
        ],
    )
    def test_out_of_bounds_leaf_is_refused_at_load(self, tmp_path, stanza):
        project_cfg = tmp_path / 'orchestrator.yaml'
        project_cfg.write_text(yaml.dump({'api_health': stanza}))
        with pytest.raises(ValidationError) as excinfo:
            load_config(project_cfg)
        (leaf,) = stanza
        assert leaf in str(excinfo.value)

    def test_failure_rate_threshold_of_one_is_strict_not_invalid(self):
        assert ApiHealthConfig(failure_rate_threshold=1.0).failure_rate_threshold == 1.0


class TestReloadTier:
    @pytest.mark.parametrize('leaf', list(ApiHealthConfig.model_fields))
    def test_every_leaf_is_green_tier(self, leaf):
        assert f'api_health.{leaf}' in RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_threshold_edit_applies_live(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(api_health=ApiHealthConfig(min_failures=4))
        report = apply_reload(live, fresh)
        assert report['reloaded'] is True
        assert report['applied']['api_health.min_failures'] == {'old': 8, 'new': 4}
        assert 'api_health.min_failures' not in report['restart_required']
        assert live.api_health.min_failures == 4
