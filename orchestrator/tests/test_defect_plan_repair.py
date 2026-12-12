"""The architect's defect plan-repair section (plans/defect-tests-prd.md leaf ε, decision 11)."""

from __future__ import annotations

import re
from datetime import UTC, datetime

import pytest
from _prompt_action_items import action_items
from shared.defects import PlanCheck, PlanCheckOutcome, mint_human_ref

from orchestrator.agents.defect_plan_repair import render_defect_plan_repair

REF = mint_human_ref(datetime(2026, 12, 1, 11, 0, tzinfo=UTC), 'farewell crashes')
SECOND_REF = mint_human_ref(datetime(2026, 12, 1, 11, 30, tzinfo=UTC), 'greeting drops a comma')

_FAILING_OUTCOMES = [outcome for outcome in PlanCheckOutcome if outcome is not PlanCheckOutcome.OK]

_REMEDY_TOOLS = {
    PlanCheckOutcome.MISSING: ('add_plan_step', 'declare_not_reproducible', 'declare_withdrawn'),
    PlanCheckOutcome.REPRODUCES_AFTER_FIX: ('replace_plan_step', 'remove_plan_step'),
    PlanCheckOutcome.UNKNOWN_REF: ('replace_plan_step',),
}


def _section(outcome: PlanCheckOutcome) -> str:
    return render_defect_plan_repair(PlanCheck(outcome=outcome, defect_refs=(REF, SECOND_REF)))


def _names_tool(section: str, tool: str) -> bool:
    return re.search(rf'`{re.escape(tool)}\b', section) is not None


@pytest.mark.parametrize('outcome', _FAILING_OUTCOMES, ids=str)
class TestRenderDefectPlanRepair:
    def test_opens_with_its_own_heading(self, outcome: PlanCheckOutcome):
        assert _section(outcome).lstrip('\n').startswith('# ')

    def test_names_every_ref_and_the_outcome(self, outcome: PlanCheckOutcome):
        section = _section(outcome)
        assert REF in section
        assert SECOND_REF in section
        assert outcome.value in section

    def test_carries_the_outcome_remedy(self, outcome: PlanCheckOutcome):
        section = _section(outcome)
        assert '`reproduces`' in section
        missing = [tool for tool in _REMEDY_TOOLS[outcome] if not _names_tool(section, tool)]
        assert not missing, f'the {outcome} remedy does not name {missing}'

    def test_keeps_the_plan_and_finishes_by_confirming_it(self, outcome: PlanCheckOutcome):
        items = action_items(_section(outcome))
        assert any(_names_tool(item, 'create_plan') for item in items[:-1]), items
        assert 'confirm_plan()' in items[-1], items

    def test_spells_no_tool_with_a_parameter_list(self, outcome: PlanCheckOutcome):
        called = re.findall(r'`(\w+)\(([^)`]*)\)', _section(outcome))
        assert set(called) <= {('confirm_plan', '')}


def test_rendering_an_ok_check_raises():
    with pytest.raises(ValueError):
        render_defect_plan_repair(PlanCheck(outcome=PlanCheckOutcome.OK))
