"""The ``progress_age`` submodel: code defaults, bounds and reload tier (task 3171).

Defaults are asserted under the ``code_default_config`` fixture, so the shipped
dark-factory-orchestrator.yaml never leaks into them.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, ProgressAgeConfig

_NUMERIC_LEAVES = ('interval_secs', 'threshold_secs', 'escalated_threshold_secs', 'queue_wait_threshold_secs')


@pytest.mark.usefixtures('code_default_config')
class TestDefaults:
    def test_the_code_defaults(self, tmp_path):
        progress_age = OrchestratorConfig(project_root=tmp_path).progress_age

        assert progress_age.enabled is True
        assert progress_age.interval_secs == 900.0
        assert progress_age.threshold_secs == 43200.0
        assert progress_age.escalated_threshold_secs == 21600.0
        assert progress_age.queue_wait_threshold_secs == 259200.0


class TestBounds:
    @pytest.mark.parametrize('leaf', _NUMERIC_LEAVES)
    @pytest.mark.parametrize('bad_value', [0, -1.0])
    def test_a_non_positive_number_is_rejected(self, leaf, bad_value):
        with pytest.raises(ValidationError, match=leaf):
            ProgressAgeConfig(**{leaf: bad_value})


class TestReloadTier:
    @pytest.mark.parametrize(
        'path',
        [
            'progress_age.enabled',
            'progress_age.threshold_secs',
            'progress_age.escalated_threshold_secs',
            'progress_age.queue_wait_threshold_secs',
        ],
    )
    def test_every_per_pass_leaf_reloads(self, path):
        assert path in RELOADABLE_FIELDS

    def test_the_interval_is_read_only_at_registration(self):
        assert 'progress_age.interval_secs' not in RELOADABLE_FIELDS
