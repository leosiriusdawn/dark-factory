"""The orchestrator's claimant lease and the liveness rule its config defaults derive from (task 10941)."""

from __future__ import annotations

from shared.task_claimant import CLAIMANT_LIVENESS

from orchestrator.config import OrchestratorConfig


class TestConfigDefaultsDeriveFromTheLivenessRule:
    def test_heartbeat_interval_default_is_the_rule_interval(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path)
        assert config.claimant_heartbeat_interval_secs == CLAIMANT_LIVENESS.heartbeat_interval.total_seconds()

    def test_dispatch_ttl_default_is_the_rule_dispatch_ttl(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path)
        assert config.claimant_liveness_ttl_secs == CLAIMANT_LIVENESS.dispatch_ttl.total_seconds()
