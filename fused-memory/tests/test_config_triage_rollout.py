"""The rollout controller's config section: inert by default, the PRD §6 bounds, and two green-tier leaves."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from fused_memory.config.reload import RELOADABLE_FIELDS, apply_reload, diff_config
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.config.triage_rollout import TriageRolloutConfig

# scripts/orchestrator-watchdog.py::FM_RESTART_MIN_INTERVAL_SECS, the fused-memory deploy cadence.
_FM_DEPLOY_INTERVAL_HOURS = 8


class TestDefaults:
    def test_the_section_is_reachable_and_inert(self):
        section = FusedMemoryConfig().triage_rollout

        assert section == TriageRolloutConfig()
        assert section.enabled is False
        assert section.suspend_overrides is False
        assert section.suspend_related_notes is False
        assert section.release_id is None
        assert section.operator_project_root is None

    def test_the_defaults_carry_the_prd_bounds(self):
        section = TriageRolloutConfig()

        assert section.heartbeat_seconds == 30
        assert section.heartbeat_expiry_seconds == 120
        # The watchdog's watch rewrites the renderer witness every ~5 min, not every 30 s heartbeat.
        assert section.renderer_witness_expiry_seconds == 900
        assert section.evaluation_interval_seconds == 3600
        assert section.throttle_floor_seconds == 60
        assert section.failure_latch == 5
        assert section.saturation_latch_seconds == 300
        assert 1 <= section.pass_page <= 256
        assert section.audit_interval_seconds > 0
        assert section.alert_reminder_hours == 24
        assert section.alert_retry_max_seconds > 60
        assert section.store_deadline_seconds > 0
        assert section.evaluation_timeout_seconds > 0

    def test_the_commissioning_deadline_is_the_deploy_interval_plus_grace(self):
        assert TriageRolloutConfig().commissioning_deadline_hours > _FM_DEPLOY_INTERVAL_HOURS

    def test_extra_keys_are_refused(self):
        with pytest.raises(ValidationError, match='surprise'):
            TriageRolloutConfig.model_validate({'surprise': 1})


class TestBounds:
    @pytest.mark.parametrize('expiry', [30, 10])
    def test_an_expiry_no_longer_than_the_heartbeat_is_refused(self, expiry: int):
        with pytest.raises(ValidationError, match='heartbeat_expiry_seconds'):
            TriageRolloutConfig(heartbeat_seconds=30, heartbeat_expiry_seconds=expiry)

    @pytest.mark.parametrize('value', [0, 257])
    def test_a_page_outside_one_to_256_is_refused(self, value: int):
        with pytest.raises(ValidationError, match='pass_page'):
            TriageRolloutConfig(pass_page=value)

    @pytest.mark.parametrize('field', [
        'heartbeat_seconds', 'evaluation_interval_seconds', 'throttle_floor_seconds',
        'failure_latch', 'saturation_latch_seconds', 'audit_interval_seconds',
        'alert_reminder_hours', 'alert_retry_max_seconds', 'commissioning_deadline_hours',
        'store_deadline_seconds', 'evaluation_timeout_seconds',
    ])
    def test_a_non_positive_bound_is_refused_naming_its_field(self, field: str):
        with pytest.raises(ValidationError, match=field):
            TriageRolloutConfig.model_validate({field: 0})

    def test_a_restart_only_leaf_cannot_be_assigned_in_process(self):
        section = TriageRolloutConfig()
        for leaf, value in (('enabled', True), ('release_id', 'v1')):
            with pytest.raises(ValidationError, match='frozen'):
                setattr(section, leaf, value)


class TestReloadTiers:
    def test_the_two_emergency_switches_are_the_only_reloadable_leaves(self):
        rollout_leaves = {path for path in RELOADABLE_FIELDS if path.startswith('triage_rollout')}
        assert rollout_leaves == {
            'triage_rollout.suspend_overrides', 'triage_rollout.suspend_related_notes',
        }

    def test_an_edited_restart_only_leaf_reports_restart_required_and_changes_nothing(self):
        live = FusedMemoryConfig()
        held = live.triage_rollout
        fresh = FusedMemoryConfig(
            triage_rollout=TriageRolloutConfig(enabled=True, release_id='write-triage-v1'),
        )

        assert set(diff_config(live, fresh).restart_required) >= {
            'triage_rollout.enabled', 'triage_rollout.release_id',
        }
        report = apply_reload(live, fresh)

        assert report['reloaded'] is True
        assert set(report['restart_required']) == {
            'triage_rollout.enabled', 'triage_rollout.release_id',
        }
        assert report['applied'] == {}
        assert live.triage_rollout is held
        assert held.enabled is False
        assert held.release_id is None

    @pytest.mark.parametrize('switch', ['suspend_overrides', 'suspend_related_notes'])
    def test_an_emergency_switch_applies_in_place_on_the_shared_object(self, switch: str):
        live = FusedMemoryConfig()
        held = live.triage_rollout
        fresh = FusedMemoryConfig(triage_rollout=TriageRolloutConfig.model_validate({switch: True}))

        report = apply_reload(live, fresh)

        assert report['reloaded'] is True
        assert report['applied'] == {
            f'triage_rollout.{switch}': {'old': False, 'new': True},
        }
        assert live.triage_rollout is held
        assert getattr(held, switch) is True

        apply_reload(live, FusedMemoryConfig())
        assert getattr(held, switch) is False
