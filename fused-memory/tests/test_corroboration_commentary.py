"""Tests for fused_memory.services.corroboration_commentary.

Positive cases are live minted edges that comment on whether one of the
system's own premises or findings is corroborated; negatives are live domain
facts that use the same lexeme or nouns. Each case id is the live edge's uuid
prefix.
"""

import pytest

from fused_memory.services.corroboration_commentary import is_corroboration_commentary

AUTOPILOT_COMMENTARY = [
    pytest.param(
        "Task 652's open migration premise is corroborated by Task 655's fragmentation premise.",
        id='0611fb33',
    ),
    pytest.param(
        "Task 651's dangling edge premise is corroborated by the absence of entity 0ae4e6ec "
        'referenced from Task 452.',
        id='9459aa43',
    ),
    pytest.param(
        "Task 655's fragmentation premise is corroborated by the edges held by the "
        'autopilot_video task 452 node.',
        id='8e4ea1c0',
    ),
    pytest.param(
        "Task 655's fragmentation premise is corroborated by the duplicate node "
        "'autopilot_video task 452'.",
        id='8aafae39',
    ),
    pytest.param(
        "Task 652's migration premise is corroborated by the unscoped suppression records "
        'b9572e24 and 8c0a64b8.',
        id='c2e81d2c',
    ),
]

DARK_FACTORY_COMMENTARY = [
    pytest.param(
        "The task_id '3105' corroborates the finding related to task_id '5080'.",
        id='7eee653d',
    ),
    pytest.param(
        'The findings from the Stage 1 memory_consolidator provide corroborating evidence '
        'for open task 2092 regarding the invocation of reconciliation Stage 1.',
        id='7e9dd2a3',
    ),
    pytest.param(
        'Task 3142 should include task 3802 as corroborating evidence due to the recurring '
        'premature completion narration pattern.',
        id='28a22322',
    ),
]

DARK_FACTORY_DOMAIN_FACTS = [
    pytest.param(
        'There is nothing for the guard to corroborate when the selection is empty.',
        id='ffa75042',
    ),
    pytest.param(
        'corroboration_for_task takes an explicit reference instant, which is related to '
        'task 4115.',
        id='333c7e21',
    ),
    pytest.param(
        'INV-3 corroborates that resolve_debt only stamps resolved_at from a live get_task '
        'read showing owner 6291 done.',
        id='5c6b0eb0',
    ),
    pytest.param(
        'Task 1637 was filed on a false premise regarding PRD async-merge-request β7.',
        id='2b0507b2',
    ),
    pytest.param(
        'Task 655 has a fragmentation premise that is accurately tracked.',
        id='cbb2be47',
    ),
    pytest.param(
        'Task 3301 cited commit 0ae3f655ca1d9a11a542e4aec903c50ba8e24064 as corroborating '
        "evidence for its status 'done'.",
        id='07debc2c',
    ),
]

CONSTRUCTED_NON_COMMENTARY = [
    pytest.param(
        'Stage 1 corroborates each finding against the live task store before filing.',
        id='process-description-without-task-reference',
    ),
    pytest.param(
        "Task 7's premise was recorded. The audit corroborated the census.",
        id='markers-in-different-sentences',
    ),
    pytest.param(None, id='none'),
    pytest.param('', id='empty'),
]


class TestIsCorroborationCommentary:
    @pytest.mark.parametrize('fact', AUTOPILOT_COMMENTARY + DARK_FACTORY_COMMENTARY)
    def test_commentary_on_a_premise_or_finding_is_recognised(self, fact: str) -> None:
        assert is_corroboration_commentary(fact) is True

    @pytest.mark.parametrize('fact', DARK_FACTORY_DOMAIN_FACTS + CONSTRUCTED_NON_COMMENTARY)
    def test_a_domain_fact_is_not_commentary(self, fact: str | None) -> None:
        assert is_corroboration_commentary(fact) is False
