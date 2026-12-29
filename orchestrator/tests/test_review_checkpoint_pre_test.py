"""review.pre_test_commands: the config knobs."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.config import OrchestratorConfig, ReviewConfig, apply_reload

pytestmark = pytest.mark.medium


class TestReviewPreTestConfig:
    def test_defaults(self):
        cfg = ReviewConfig()
        assert cfg.pre_test_commands == []
        assert cfg.pre_test_timeout_secs == 1800.0

    @pytest.mark.usefixtures('code_default_config')
    def test_commands_preserve_order(self):
        cfg = OrchestratorConfig(review=ReviewConfig(pre_test_commands=['a', 'b']))
        assert cfg.review.pre_test_commands == ['a', 'b']

    @pytest.mark.parametrize('bad', [0, -1])
    def test_non_positive_timeout_rejected(self, bad):
        with pytest.raises(ValidationError):
            ReviewConfig(pre_test_timeout_secs=bad)

    @pytest.mark.usefixtures('code_default_config')
    def test_apply_reload_hot_applies_pre_test_knobs(self):
        live = OrchestratorConfig()
        fresh = OrchestratorConfig(review=ReviewConfig(
            pre_test_commands=['npm run build'], pre_test_timeout_secs=600.0,
        ))

        report = apply_reload(live, fresh)

        assert report['reloaded'] is True
        for path in ('review.pre_test_commands', 'review.pre_test_timeout_secs'):
            assert path in report['applied']
            assert path not in report['restart_required']
        assert live.review.pre_test_commands == ['npm run build']
        assert live.review.pre_test_timeout_secs == 600.0
