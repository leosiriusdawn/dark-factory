"""Default, values and green-tier reload disposition of ``verify_task_tests_only_selection``, the task 8400 knob."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from orchestrator.config import RELOADABLE_FIELDS, OrchestratorConfig, diff_config
from orchestrator.verify_selection import SelectorMode


@pytest.mark.usefixtures('code_default_config')
class TestVerifyTaskTestsOnlySelectionValues:
    def test_defaults_to_off(self):
        assert OrchestratorConfig().verify_task_tests_only_selection is SelectorMode.OFF

    @pytest.mark.parametrize(('raw', 'mode'), [('log', SelectorMode.LOG), ('on', SelectorMode.ON)])
    def test_string_values_coerce_to_the_selector_mode(self, raw, mode):
        config = OrchestratorConfig.model_validate({'verify_task_tests_only_selection': raw})
        assert config.verify_task_tests_only_selection is mode

    def test_an_unknown_value_is_refused(self):
        with pytest.raises(ValidationError):
            OrchestratorConfig.model_validate({'verify_task_tests_only_selection': 'maybe'})


class TestVerifyTaskTestsOnlySelectionReload:
    def test_field_is_reloadable(self):
        assert 'verify_task_tests_only_selection' in RELOADABLE_FIELDS

    @pytest.mark.usefixtures('code_default_config')
    def test_edit_lands_in_applied_candidates_not_restart_required(self):
        live = OrchestratorConfig(verify_task_tests_only_selection=SelectorMode.OFF)
        fresh = OrchestratorConfig(verify_task_tests_only_selection=SelectorMode.ON)

        diff = diff_config(live, fresh)

        assert 'verify_task_tests_only_selection' in diff.applied_candidates
        assert 'verify_task_tests_only_selection' not in diff.restart_required
