"""Recon prompt guidance: an edge missing from get_entity is not a duplicate node (task 5451).

Pins WIRING and WIRE IDENTIFIERS only, never prose.
EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE is one constant interpolated into
every stage prompt exactly once, surviving both branches of
``build_stage2_system_prompt``. Every fused-memory tool it names is registered
and denied to no stage, so a stage told to look an edge up can.

The constant is imported LOCALLY in each test, so its absence fails only the
tests that need it.
"""

from __future__ import annotations

import pytest
from _fused_memory_tool_surface import (
    FUSED_MEMORY_TOOL_PREFIX,
    denied_fused_memory_tool_names,
    fused_memory_tool_names_mentioned,
    registered_fused_memory_tools,
)

from fused_memory.reconciliation.cli_stage_runner import (
    STAGE1_DISALLOWED,
    STAGE2_DISALLOWED,
    STAGE3_DISALLOWED,
)
from fused_memory.reconciliation.prompts.stage1 import STAGE1_SYSTEM_PROMPT
from fused_memory.reconciliation.prompts.stage2 import (
    STAGE2_SYSTEM_PROMPT,
    build_stage2_system_prompt,
)
from fused_memory.reconciliation.prompts.stage3 import STAGE3_SYSTEM_PROMPT


class TestEdgeAbsenceGuidanceIsWired:
    @pytest.mark.parametrize(
        'prompt',
        [STAGE1_SYSTEM_PROMPT, STAGE2_SYSTEM_PROMPT, STAGE3_SYSTEM_PROMPT],
        ids=['stage1', 'stage2', 'stage3'],
    )
    def test_embedded_exactly_once_in_each_stage_prompt(self, prompt: str):
        from fused_memory.reconciliation.prompts import EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE

        assert prompt.count(EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE) == 1

    @pytest.mark.parametrize('project_id', ['dark_factory', 'autopilot_video'])
    def test_survives_build_stage2_system_prompt(self, project_id: str):
        from fused_memory.reconciliation.prompts import EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE

        built = build_stage2_system_prompt(project_id)

        assert built.count(EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE) == 1

    def test_every_tool_it_names_is_registered_and_held_by_every_stage(self):
        from fused_memory.reconciliation.prompts import EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE

        registered = {
            name.removeprefix(FUSED_MEMORY_TOOL_PREFIX)
            for name in registered_fused_memory_tools()
        }
        named = fused_memory_tool_names_mentioned(EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE) & registered
        denied = denied_fused_memory_tool_names(STAGE1_DISALLOWED, STAGE2_DISALLOWED, STAGE3_DISALLOWED)

        assert {'get_edge_by_uuid', 'get_entity'} <= named
        assert not named & denied

    def test_it_does_not_carry_the_stage2_tools_sentinel(self):
        """build_stage2_system_prompt requires '## Available Tools' exactly once."""
        from fused_memory.reconciliation.prompts import EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE

        assert '## Available Tools' not in EDGE_ABSENCE_IS_NOT_NODE_PATHOLOGY_GUIDANCE
