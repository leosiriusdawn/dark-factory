"""``TaskWorkflow._execute_verify_review_loop`` tallies every decided review on
``WorkflowMetrics.review_rounds``, one ``ReviewRoundCounts`` per round, in order, so a
round-1 blocker leaves a trace after a later round passes (task 9921). Each round
records the tree it reviewed, so a reader can tell whether a pass vouches for the
final tree (task 11768).
"""

from __future__ import annotations

from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock

import pytest
from _review_fixtures import review_aggregation, review_issue
from _review_loop_harness import review_loop_workflow

from orchestrator.evals.metrics import EvalMetrics, review_round_records
from orchestrator.review_outcome import ReviewRoundCounts
from orchestrator.workflow import WorkflowOutcome

_HARNESS_TREE = 'TREE1'


@pytest.mark.asyncio
async def test_a_suggestion_amendment_tallies_the_review_and_its_re_review(tmp_path: Path):
    wf = review_loop_workflow(tmp_path, modules=['src/foo'], max_amendment_rounds=1)
    in_scope = {**review_issue('s1'), 'location': 'src/foo/s1.py:2'}
    wf._review = AsyncMock(side_effect=[
        review_aggregation([], [in_scope]),
        review_aggregation([], []),
    ])

    outcome = await wf._execute_verify_review_loop()

    assert outcome == WorkflowOutcome.DONE
    cast(AsyncMock, wf._amend).assert_awaited_once()
    assert wf.metrics.review_rounds == (
        ReviewRoundCounts(blocking=0, suggestions=1, tree=_HARNESS_TREE),
        ReviewRoundCounts(blocking=0, suggestions=0, tree=_HARNESS_TREE),
    )


@pytest.mark.asyncio
async def test_a_blocking_review_below_the_cap_tallies_both_rounds(tmp_path: Path):
    wf = review_loop_workflow(tmp_path, max_review_cycles=2)
    wf._review = AsyncMock(side_effect=[
        review_aggregation([review_issue('b1', 'blocking')], [review_issue('s1')]),
        review_aggregation([], []),
    ])

    outcome = await wf._execute_verify_review_loop()

    assert outcome == WorkflowOutcome.DONE
    cast(AsyncMock, wf._replan).assert_awaited_once()
    assert wf.metrics.review_rounds == (
        ReviewRoundCounts(blocking=1, suggestions=1, tree=_HARNESS_TREE),
        ReviewRoundCounts(blocking=0, suggestions=0, tree=_HARNESS_TREE),
    )


@pytest.mark.asyncio
async def test_a_decided_round_records_the_tree_it_reviewed(tmp_path: Path):
    wf = review_loop_workflow(tmp_path)
    cast(AsyncMock, wf.git_ops.get_head_tree_hash).return_value = 'tree-1'
    wf._review = AsyncMock(return_value=review_aggregation([], [review_issue('s1')]))

    await wf._execute_verify_review_loop()

    assert wf.metrics.review_rounds[0] == ReviewRoundCounts(blocking=0, suggestions=1, tree='tree-1')


@pytest.mark.asyncio
async def test_a_round_whose_tree_lookup_raised_records_no_tree(tmp_path: Path):
    wf = review_loop_workflow(tmp_path)
    wf.git_ops.get_head_tree_hash = AsyncMock(side_effect=OSError('git failed'))
    wf._review = AsyncMock(return_value=review_aggregation([], []))

    await wf._execute_verify_review_loop()

    assert wf.metrics.review_rounds == (ReviewRoundCounts(blocking=0, suggestions=0, tree=None),)


def test_a_round_record_persists_its_tree() -> None:
    rounds = (ReviewRoundCounts(1, 2, tree='tree-1'), ReviewRoundCounts(0, 0))

    assert review_round_records(rounds) == [
        {'blocking': 1, 'suggestions': 2, 'tree': 'tree-1'},
        {'blocking': 0, 'suggestions': 0, 'tree': None},
    ]


def test_a_legacy_round_record_without_a_tree_reads_no_tree() -> None:
    restored = EvalMetrics.from_dict({'review_rounds': [{'blocking': 0, 'suggestions': 1}]})

    assert restored.review_rounds is not None
    assert restored.review_rounds[0].get('tree') is None
