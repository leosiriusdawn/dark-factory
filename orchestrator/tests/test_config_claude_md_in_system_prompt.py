"""The claude_md_in_system_prompt knob: the dispatch roles whose system prompt carries CLAUDE.md (task 10454).

Fixtures are kept MODULE-LOCAL (not conftest.py) for the reason stated in
test_config_pre_merge_reverify_reload.py: a conftest.py edit forces the
merge-time verify to run the full owning-package suite.
"""

from __future__ import annotations

import logging

import pytest
import yaml
from _shipped_config import shipped_config

from orchestrator.agents.blocker_severity_checker import BLOCKER_SEVERITY_CHECKER
from orchestrator.agents.invocation_scope import invocation_scope
from orchestrator.agents.resettled_adjudicator import RESETTLED_ADJUDICATOR
from orchestrator.agents.roles import ROLES, reviewers_for
from orchestrator.config import (
    RELOADABLE_FIELDS,
    OrchestratorConfig,
    apply_reload,
    census_config_keys,
    diff_config,
)

_FIELD = 'claude_md_in_system_prompt'


def _field_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.WARNING and _FIELD in record.getMessage()
    ]


@pytest.mark.usefixtures("code_default_config")
class TestConfigKnob:
    def test_code_default_is_no_role(self):
        assert OrchestratorConfig().claude_md_in_system_prompt == []

    def test_the_stored_list_is_kept(self):
        config = OrchestratorConfig.model_validate({_FIELD: ['steward', 'implementer']})
        assert config.claude_md_in_system_prompt == ['steward', 'implementer']

    def test_live_role_names_log_no_warning(self, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.config')
        OrchestratorConfig.model_validate({_FIELD: ['steward', 'deep_reviewer', 'implementer']})
        assert _field_warnings(caplog) == []

    def test_an_unknown_role_name_warns_naming_the_field_and_the_name(self, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.config')

        config = OrchestratorConfig.model_validate({_FIELD: ['stewart']})

        assert config.claude_md_in_system_prompt == ['stewart']
        [message] = _field_warnings(caplog)
        assert "'stewart'" in message

    def test_a_retired_role_name_warns_as_retired(self, caplog):
        caplog.set_level(logging.WARNING, logger='orchestrator.config')

        config = OrchestratorConfig.model_validate({_FIELD: ['module_tagger']})

        assert config.claude_md_in_system_prompt == ['module_tagger']
        [message] = _field_warnings(caplog)
        assert "'module_tagger'" in message
        assert 'retired' in message


@pytest.mark.usefixtures("code_default_config")
class TestGreenTier:
    def test_field_is_reloadable(self):
        assert _FIELD in RELOADABLE_FIELDS

    def test_edit_lands_in_applied_candidates_not_restart_required(self):
        diff = diff_config(
            OrchestratorConfig(), OrchestratorConfig(claude_md_in_system_prompt=['steward']),
        )
        assert _FIELD in diff.applied_candidates
        assert _FIELD not in diff.restart_required

    def test_apply_reload_flips_the_live_object_in_place(self):
        live = OrchestratorConfig()
        report = apply_reload(live, OrchestratorConfig(claude_md_in_system_prompt=['steward']))
        assert report['reloaded'] is True
        assert report['applied'] == {_FIELD: {'old': [], 'new': ['steward']}}
        assert report['restart_required'] == {}
        assert live.claude_md_in_system_prompt == ['steward']


def test_check_config_census_knows_the_key(tmp_path):
    path = tmp_path / 'orchestrator.yaml'
    path.write_text(yaml.safe_dump({_FIELD: ['steward']}))
    unknown_paths = [key.path for key in census_config_keys(path).unknown]
    assert _FIELD not in unknown_paths


_RULED_CARRIERS = {'reviewer_comprehensive', 'architect', 'implementer', 'debugger', 'steward', 'simple_task'}


@pytest.mark.medium
def test_the_shipped_config_carries_claude_md_for_the_ruled_roles_alone(monkeypatch):
    """Gates 10455 and 13884 as dispatch reads them: the live reviewers and the five ruled roles; merger and the rest stay off."""
    shipped = shipped_config(monkeypatch)

    live_reviewers = reviewers_for(shipped.review.reviewer_briefing)
    dispatched_roles = [*ROLES.values(), RESETTLED_ADJUDICATOR, BLOCKER_SEVERITY_CHECKER]
    carrying = {role.name for role in dispatched_roles if invocation_scope(shipped, role).claude_md_in_system_prompt}

    assert set(shipped.claude_md_in_system_prompt) == _RULED_CARRIERS
    assert live_reviewers
    assert all(invocation_scope(shipped, role).claude_md_in_system_prompt for role in live_reviewers)
    assert carrying == _RULED_CARRIERS
    assert 'merger' not in carrying
