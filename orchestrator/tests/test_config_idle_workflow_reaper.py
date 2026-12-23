"""The ``idle_workflow_reaper`` submodel: code defaults, bounds and reload tier (task 5153).

Defaults are asserted under the ``code_default_config`` fixture, so the shipped
dark-factory-orchestrator.yaml never leaks into them.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.config import RELOADABLE_FIELDS, IdleWorkflowReaperConfig, OrchestratorConfig

_FLOAT_LEAVES = ('evict_grace_secs', 'soft_cancel_grace_secs', 'hard_cancel_grace_secs')
_ALL_LEAVES = ('enabled', *_FLOAT_LEAVES, 'retries_before_hold')


@pytest.mark.usefixtures('code_default_config')
class TestDefaults:
    def test_the_code_defaults(self, tmp_path):
        reaper = OrchestratorConfig(project_root=tmp_path).idle_workflow_reaper

        assert reaper.enabled is True
        assert reaper.evict_grace_secs == 21600.0
        assert reaper.soft_cancel_grace_secs == 30.0
        assert reaper.hard_cancel_grace_secs == 30.0
        assert reaper.retries_before_hold == 1


class TestBounds:
    @pytest.mark.parametrize('leaf', _FLOAT_LEAVES)
    @pytest.mark.parametrize('bad_value', [0, -1.0])
    def test_a_non_positive_number_is_rejected(self, leaf, bad_value):
        with pytest.raises(ValidationError, match=leaf):
            IdleWorkflowReaperConfig(**{leaf: bad_value})

    def test_a_negative_retry_count_is_rejected(self):
        with pytest.raises(ValidationError, match='retries_before_hold'):
            IdleWorkflowReaperConfig(retries_before_hold=-1)

    def test_zero_retries_holds_at_once(self):
        assert IdleWorkflowReaperConfig(retries_before_hold=0).retries_before_hold == 0


class TestReloadTier:
    @pytest.mark.parametrize('leaf', _ALL_LEAVES)
    def test_every_leaf_reloads(self, leaf):
        assert f'idle_workflow_reaper.{leaf}' in RELOADABLE_FIELDS
