"""The LEAF_OWNER role: one opus session owns a band leaf end to end (task 5372).

Containment checks name the spliced constants only, never prose literals
(orchestrator/tests/_role_splice_contract.py's standing rule).
"""

from __future__ import annotations

import os

import pytest

from orchestrator.agents.harness_guidance import BASH_CAPABLE_ROLE_PREAMBLE
from orchestrator.agents.roles import (
    ARCHITECT,
    ARCHITECT_CODE_QUALITY_ADDENDUM,
    ARCHITECT_PREMISE_RECORDING,
    CODE_QUALITY_GUIDANCE,
    DEFECT_TEST_RULE,
    ESCALATE_BLOCKER_TOOL,
    ESCALATE_INFO_TOOL,
    ESCALATION_LADDER_CORE,
    FIXING_ROLE_PROMPT_BUILDERS,
    LEAF_OWNER,
    LEAF_OWNER_PREMISE_RECORDING,
    RED_TEST_PREMISE_VALIDATION,
    ROLES,
    SCOPE_BOUNDARY_GUIDANCE,
    SCOPE_BOUNDARY_GUIDANCE_LEAF_OWNER,
    SCOPE_BOUNDARY_GUIDANCE_SIMPLE,
    SESSION_GIT_STAGING_RULES,
    SIMPLE_TASK,
    plan_premise_exits,
)
from orchestrator.defect_record_writes import DECLARE_DEFECT_TOOL, RECORD_DEFECT_OUTCOME_TOOL


class TestRoleShape:
    def test_registered_under_its_name(self):
        assert ROLES['leaf_owner'] is LEAF_OWNER

    def test_invocation_defaults_and_capabilities(self):
        assert LEAF_OWNER.name == 'leaf_owner'
        assert LEAF_OWNER.default_model == 'opus'
        assert LEAF_OWNER.default_budget == 25.0
        assert LEAF_OWNER.default_max_turns == 200
        assert LEAF_OWNER.mcp_families == frozenset({'orchestrator', 'plan_tools'})
        assert LEAF_OWNER.sandboxed is True
        assert LEAF_OWNER.prompt_spec is None


_PLAN_TOOLS_PREFIX = 'mcp__plan-tools__'
_WITHHELD_PLAN_TOOLS = [
    _PLAN_TOOLS_PREFIX + 'accept_rider',
    _PLAN_TOOLS_PREFIX + 'decline_rider',
    _PLAN_TOOLS_PREFIX + 'record_premise_correction',
    _PLAN_TOOLS_PREFIX + 'record_step_deviation',
    _PLAN_TOOLS_PREFIX + 'report_missing_plan_file',
]


class TestToolGrants:
    def test_holds_every_plan_tools_grant_the_architect_holds_but_the_withheld_ones(self):
        architect_plan_tools = {t for t in ARCHITECT.allowed_tools if t.startswith(_PLAN_TOOLS_PREFIX)}

        assert architect_plan_tools - set(_WITHHELD_PLAN_TOOLS) <= set(LEAF_OWNER.allowed_tools)

    @pytest.mark.parametrize(
        'tool',
        [
            'Edit',
            'Write',
            'Bash',
            'mcp__plan-tools__mark_step_done',
            ESCALATE_INFO_TOOL,
            ESCALATE_BLOCKER_TOOL,
            'mcp__fused-memory__submit_task',
            'mcp__fused-memory__' + DECLARE_DEFECT_TOOL,
        ],
    )
    def test_holds(self, tool):
        assert tool in LEAF_OWNER.allowed_tools

    @pytest.mark.parametrize('tool', _WITHHELD_PLAN_TOOLS)
    def test_does_not_hold(self, tool):
        assert tool not in LEAF_OWNER.allowed_tools

    @pytest.mark.parametrize('tool', _WITHHELD_PLAN_TOOLS)
    def test_the_prompt_never_names_a_plan_tool_it_does_not_hold(self, tool):
        assert tool.removeprefix(_PLAN_TOOLS_PREFIX) not in LEAF_OWNER.system_prompt

    @pytest.mark.parametrize(
        'tool',
        ['mcp__fused-memory__set_task_status', 'mcp__fused-memory__' + RECORD_DEFECT_OUTCOME_TOOL],
    )
    def test_is_denied(self, tool):
        assert tool in LEAF_OWNER.disallowed_tools


class TestSplices:
    @pytest.mark.parametrize(
        'constant',
        [
            pytest.param(CODE_QUALITY_GUIDANCE, id='CODE_QUALITY_GUIDANCE'),
            pytest.param(ARCHITECT_CODE_QUALITY_ADDENDUM, id='ARCHITECT_CODE_QUALITY_ADDENDUM'),
            pytest.param(plan_premise_exits(LEAF_OWNER_PREMISE_RECORDING), id='plan_premise_exits'),
            pytest.param(RED_TEST_PREMISE_VALIDATION, id='RED_TEST_PREMISE_VALIDATION'),
            pytest.param(SESSION_GIT_STAGING_RULES, id='SESSION_GIT_STAGING_RULES'),
            pytest.param(SCOPE_BOUNDARY_GUIDANCE_LEAF_OWNER, id='SCOPE_BOUNDARY_GUIDANCE_LEAF_OWNER'),
            pytest.param(DEFECT_TEST_RULE, id='DEFECT_TEST_RULE'),
            pytest.param(ESCALATION_LADDER_CORE, id='ESCALATION_LADDER_CORE'),
            pytest.param(BASH_CAPABLE_ROLE_PREAMBLE, id='BASH_CAPABLE_ROLE_PREAMBLE'),
        ],
    )
    def test_each_shared_block_is_spliced_exactly_once(self, constant):
        assert LEAF_OWNER.system_prompt.count(constant) == 1

    def test_the_scope_boundary_variant_opens_with_the_facts_the_other_variants_share(self):
        shared_facts = os.path.commonprefix([SCOPE_BOUNDARY_GUIDANCE, SCOPE_BOUNDARY_GUIDANCE_SIMPLE])

        assert shared_facts.strip()
        assert SCOPE_BOUNDARY_GUIDANCE_LEAF_OWNER.startswith(shared_facts)


class TestExtractionIsASpliceNotAFork:
    @pytest.mark.parametrize(
        'constant',
        [
            pytest.param(plan_premise_exits(ARCHITECT_PREMISE_RECORDING), id='plan_premise_exits'),
            pytest.param(RED_TEST_PREMISE_VALIDATION, id='RED_TEST_PREMISE_VALIDATION'),
        ],
    )
    def test_the_architect_still_carries_its_extracted_blocks(self, constant):
        assert constant in ARCHITECT.system_prompt

    def test_simple_task_still_carries_its_staging_rules(self):
        assert SESSION_GIT_STAGING_RULES in SIMPLE_TASK.system_prompt


def test_the_fixing_role_builder_rebuilds_the_shipped_prompt():
    assert FIXING_ROLE_PROMPT_BUILDERS['leaf_owner'](DEFECT_TEST_RULE) == LEAF_OWNER.system_prompt
