"""Tests for fused_memory.services.corroboration_commentary.

Positive cases are live minted edges that comment on whether one of the
system's own premises or findings is corroborated; negatives are live domain
facts that use the same lexeme or nouns. Each case id is the live edge's uuid
prefix.
"""

import logging
from unittest.mock import AsyncMock

import pytest
from _fm_helpers import MockEdge

from fused_memory.services.corroboration_commentary import (
    is_corroboration_commentary,
    remove_corroboration_commentary_edges,
)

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


COMMENTARY_FACT = (
    "Task 652's open migration premise is corroborated by Task 655's fragmentation premise."
)
DUPLICATE_COMMENTARY_FACT = (
    "Task 655's fragmentation premise is corroborated by the duplicate node "
    "'autopilot_video task 452'."
)
HOLDING_FACT = 'Task 655 merges the task 452 duplicate into the canonical node.'


class RecordingEdgeRemover:
    def __init__(self, **bulk_remove_edges_kwargs) -> None:
        self.bulk_remove_edges = AsyncMock(return_value=1, **bulk_remove_edges_kwargs)


def edge_remover(**bulk_remove_edges_kwargs) -> RecordingEdgeRemover:
    return RecordingEdgeRemover(**bulk_remove_edges_kwargs)


class TestRemoveCorroborationCommentaryEdges:
    @pytest.mark.asyncio
    async def test_only_the_commentary_edge_is_removed(self) -> None:
        graphiti = edge_remover()
        minted = [
            MockEdge(fact=COMMENTARY_FACT, uuid='e-corr'),
            MockEdge(fact=HOLDING_FACT, uuid='e-hold'),
        ]

        removed = await remove_corroboration_commentary_edges(
            graphiti, minted, group_id='g', episode_uuid='ep-1'
        )

        graphiti.bulk_remove_edges.assert_awaited_once_with(['e-corr'], group_id='g')
        assert removed == ('e-corr',)

    @pytest.mark.asyncio
    async def test_an_exact_duplicate_commentary_pair_goes_in_one_call(self) -> None:
        graphiti = edge_remover()
        minted = [
            MockEdge(fact=DUPLICATE_COMMENTARY_FACT, uuid='8aafae39'),
            MockEdge(fact=DUPLICATE_COMMENTARY_FACT, uuid='28b95c1a'),
        ]

        removed = await remove_corroboration_commentary_edges(
            graphiti, minted, group_id='g', episode_uuid='ep-1'
        )

        graphiti.bulk_remove_edges.assert_awaited_once_with(
            ['8aafae39', '28b95c1a'], group_id='g'
        )
        assert removed == ('8aafae39', '28b95c1a')

    @pytest.mark.asyncio
    async def test_a_write_without_commentary_makes_no_backend_call(self) -> None:
        graphiti = edge_remover()

        removed = await remove_corroboration_commentary_edges(
            graphiti, [MockEdge(fact=HOLDING_FACT, uuid='e-hold')], group_id='g', episode_uuid='ep-1'
        )

        graphiti.bulk_remove_edges.assert_not_awaited()
        assert removed == ()

    @pytest.mark.asyncio
    async def test_a_commentary_edge_without_a_uuid_is_skipped(self) -> None:
        graphiti = edge_remover()

        removed = await remove_corroboration_commentary_edges(
            graphiti, [MockEdge(fact=COMMENTARY_FACT, uuid='')], group_id='g', episode_uuid='ep-1'
        )

        graphiti.bulk_remove_edges.assert_not_awaited()
        assert removed == ()

    @pytest.mark.asyncio
    async def test_each_removal_is_logged_with_its_fact(self, caplog) -> None:
        graphiti = edge_remover()
        minted = [
            MockEdge(fact=COMMENTARY_FACT, uuid='e-corr'),
            MockEdge(fact=DUPLICATE_COMMENTARY_FACT, uuid='e-dup'),
            MockEdge(fact=HOLDING_FACT, uuid='e-hold'),
        ]

        with caplog.at_level(
            logging.INFO, logger='fused_memory.services.corroboration_commentary'
        ):
            await remove_corroboration_commentary_edges(
                graphiti, minted, group_id='g-audit', episode_uuid='ep-audit'
            )

        messages = [
            record.getMessage()
            for record in caplog.records
            if record.name == 'fused_memory.services.corroboration_commentary'
        ]
        assert len(messages) == 2, messages
        for message, (uuid, fact) in zip(
            messages,
            [('e-corr', COMMENTARY_FACT), ('e-dup', DUPLICATE_COMMENTARY_FACT)],
            strict=True,
        ):
            for expected in (uuid, 'ep-audit', 'g-audit', fact):
                assert expected in message, (expected, message)

    @pytest.mark.asyncio
    async def test_a_backend_failure_propagates(self) -> None:
        graphiti = edge_remover(side_effect=RuntimeError('falkor down'))

        with pytest.raises(RuntimeError, match='falkor down'):
            await remove_corroboration_commentary_edges(
                graphiti,
                [MockEdge(fact=COMMENTARY_FACT, uuid='e-corr')],
                group_id='g',
                episode_uuid='ep-1',
            )
