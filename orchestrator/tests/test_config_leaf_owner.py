"""Config for the LEAF_OWNER role, the leaf-owner path switch and the per-role absolute cap (task 5372).

Fixtures stay module-local, following test_config_defect_tests.py: a
conftest.py edit would widen the merge-time verify to the whole owning package.
"""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError
from shared.roles import DISPATCHABLE_ROLES, RoleName

from orchestrator.config import (
    RELOADABLE_FIELDS,
    BackendsConfig,
    BudgetsConfig,
    EffortConfig,
    ModelsConfig,
    OrchestratorConfig,
    ShadowEvalConfig,
    TimeoutsConfig,
    TurnsConfig,
    _production_work_limits,
    production_work_limit_secs,
    stuck_limit_shortfall,
)
from orchestrator.leaf_owner_path_config import LeafOwnerPathConfig, TrialArms
from orchestrator.routing import RoleDefaults, RouteInputs, resolve_route

_SENTINEL_ROLE_DEFAULTS = RoleDefaults(
    model='role-default-sentinel', effort='role-default-sentinel',
    budget_usd=-1.0, max_turns=-1,
)


def _with_caps(caps: dict[str, Any]) -> OrchestratorConfig:
    """A config whose ``invocation_timeout_by_role`` is *caps*, keyed by plain strings as YAML spells it."""
    raw: dict[str, Any] = {'invocation_timeout_by_role': caps}
    return OrchestratorConfig(**raw)


class TestRoleSubmodelDefaults:
    def test_each_role_submodel_carries_the_leaf_owner_default(self):
        assert ModelsConfig().leaf_owner == 'opus'
        assert BudgetsConfig().leaf_owner == 25.0
        assert TurnsConfig().leaf_owner == 200
        assert EffortConfig().leaf_owner == 'max'
        assert TimeoutsConfig().leaf_owner == 2400.0
        assert BackendsConfig().leaf_owner == 'claude'


@pytest.mark.usefixtures('code_default_config')
class TestAbsoluteCap:
    def test_leaf_owner_gets_four_hours(self):
        assert OrchestratorConfig().absolute_cap_secs('leaf_owner') == 14400.0

    @pytest.mark.parametrize('role_name', ['architect', 'simple_task'])
    def test_a_role_without_an_override_gets_invocation_timeout(self, role_name):
        config = OrchestratorConfig()
        assert config.absolute_cap_secs(role_name) == config.invocation_timeout

    def test_a_configured_mapping_naming_other_roles_keeps_the_leaf_owner_default(self):
        config = _with_caps({'architect': 3600.0})

        assert config.absolute_cap_secs('architect') == 3600.0
        assert config.absolute_cap_secs('leaf_owner') == 14400.0

    def test_an_empty_mapping_keeps_the_leaf_owner_default(self):
        assert _with_caps({}).absolute_cap_secs('leaf_owner') == 14400.0

    def test_restating_leaf_owner_overrides_its_default(self):
        config = _with_caps({'leaf_owner': 7200.0})

        assert config.absolute_cap_secs('leaf_owner') == 7200.0

    def test_the_keys_parse_into_role_names(self):
        config = _with_caps({'architect': 3600.0})

        assert set(config.invocation_timeout_by_role) == {RoleName.ARCHITECT, RoleName.LEAF_OWNER}
        assert all(isinstance(key, RoleName) for key in config.invocation_timeout_by_role)


class TestAbsoluteCapValidation:
    def test_an_unknown_role_key_is_refused_naming_it_and_the_dispatchable_roles(self):
        with pytest.raises(ValidationError) as excinfo:
            _with_caps({'leaf_ownr': 1.0})
        message = str(excinfo.value)
        assert 'leaf_ownr' in message
        for role in DISPATCHABLE_ROLES:
            assert role.value in message

    @pytest.mark.parametrize('value', [0.0, -5.0])
    def test_a_non_positive_cap_is_refused_naming_the_value(self, value):
        with pytest.raises(ValidationError) as excinfo:
            _with_caps({'leaf_owner': value})
        assert str(value) in str(excinfo.value)


class TestLeafOwnerPathConfig:
    def test_defaults(self):
        group = LeafOwnerPathConfig()
        assert group.enabled is True
        assert group.trial_arms is TrialArms.OFF

    def test_task_id_parity_parses(self):
        group = LeafOwnerPathConfig.model_validate({'trial_arms': 'task_id_parity'})
        assert group.trial_arms is TrialArms.TASK_ID_PARITY

    def test_an_unknown_arm_scheme_is_refused(self):
        with pytest.raises(ValidationError):
            LeafOwnerPathConfig.model_validate({'trial_arms': 'parity'})

    def test_an_unknown_key_is_refused(self):
        with pytest.raises(ValidationError):
            LeafOwnerPathConfig.model_validate({'enabld': False})


class TestReloadTier:
    def test_every_leaf_owner_path_leaf_is_hot_reloadable(self):
        for leaf in LeafOwnerPathConfig.model_fields:
            assert f'leaf_owner_path.{leaf}' in RELOADABLE_FIELDS

    def test_the_per_role_cap_shares_invocation_timeouts_tier(self):
        assert ('invocation_timeout_by_role' in RELOADABLE_FIELDS) == (
            'invocation_timeout' in RELOADABLE_FIELDS
        )


@pytest.mark.usefixtures('code_default_config')
class TestProductionWorkLimits:
    def test_the_per_role_cap_is_a_production_work_limit(self):
        config = OrchestratorConfig()
        assert _production_work_limits(config)['invocation_timeout_by_role.leaf_owner'] == 14400.0
        assert production_work_limit_secs(config) >= 14400.0

    def test_a_three_hour_stuck_limit_is_refused_naming_the_leaf_owner_cap(self):
        with pytest.raises(ValueError) as excinfo:
            OrchestratorConfig(shadow_eval=ShadowEvalConfig(stuck_active_hours=3.0))
        assert 'invocation_timeout_by_role.leaf_owner' in str(excinfo.value)

    def test_the_shortfall_names_the_leaf_owner_cap(self):
        config = OrchestratorConfig().model_copy(
            update={'shadow_eval': ShadowEvalConfig(stuck_active_hours=3.0)}
        )
        shortfall = stuck_limit_shortfall(config)
        assert shortfall is not None
        assert 'invocation_timeout_by_role.leaf_owner' in shortfall


@pytest.mark.usefixtures('code_default_config')
class TestRouting:
    def test_resolve_route_reads_the_leaf_owner_config_row(self):
        decision = resolve_route(
            RouteInputs(
                role_name='leaf_owner',
                task_id='1',
                task_metadata={},
                plan_shape=None,
                routing_tier=0,
                dispatch_count=0,
                role_defaults=_SENTINEL_ROLE_DEFAULTS,
            ),
            OrchestratorConfig(),
        )
        assert (decision.model, decision.effort, decision.budget_usd, decision.max_turns) == (
            'opus', 'max', 25.0, 200,
        )
        assert decision.source_layer == 'config'
