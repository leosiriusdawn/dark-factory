"""TaskWorkflow wires the blocker severity check into the review loop (task 12182).

The policy itself is covered by test_blocker_severity_check.py; this file
covers only the wiring: the config switch, the trigger, the admission gate,
the dispatch and the review_severity_check event row.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _review_fixtures import review_issue
from _review_loop_harness import review_loop_workflow
from shared.cli_result import AgentResult
from shared.run_events import EventType

from orchestrator.agents.blocker_severity_checker import BLOCKER_SEVERITY_CHECKER, VERIFIER_SCHEMA
from orchestrator.artifacts import ReviewAggregation
from orchestrator.blocker_severity_check import DEMOTION_KEY
from orchestrator.event_store import EventStore
from orchestrator.review_suggestions.disposition import SuggestionDisposition
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.asyncio


def _aggregation(blocking: list[dict], suggestions: list[dict]) -> ReviewAggregation:
    return ReviewAggregation(
        has_blocking_issues=bool(blocking),
        blocking_issues=list(blocking),
        suggestions=list(suggestions),
        reviews={'reviewer_a': {}},
    )


def _demoting_result() -> AgentResult:
    verdicts = [
        {'id': 'F0', 'verdict': 'not_real', 'introduced_by_change': 'no',
         'severity_opinion': 'n/a', 'confidence': 'high', 'evidence': 'src/b0.py:2 handles it.'},
        {'id': 'F1', 'verdict': 'real', 'introduced_by_change': 'yes',
         'severity_opinion': 'suggestion', 'confidence': 'medium', 'evidence': 'src/b1.py:2 is style.'},
        {'id': 'F2', 'verdict': 'real', 'introduced_by_change': 'yes',
         'severity_opinion': 'suggestion', 'confidence': 'low', 'evidence': 'src/s0.py:2.'},
    ]
    return AgentResult(
        success=True, output='', cost_usd=0.84, structured_output={'verdicts': verdicts},
    )


@dataclass(frozen=True)
class _Spies:
    invoke: AsyncMock
    own_work_base: AsyncMock
    replan: AsyncMock
    defer: AsyncMock


def _workflow(
    tmp_path: Path, *, switch: bool = True, blocking: bool = True,
) -> tuple[TaskWorkflow, _Spies]:
    wf = review_loop_workflow(
        tmp_path,
        event_store=EventStore(tmp_path / 'runs.db', run_id='r'),
        max_amendment_rounds=0,
    )
    wf.config.review_blocker_severity_check = switch
    wf.config.routing.allowed_models = ['opus', 'claude-fable-5-2']
    wf.config.routing.per_model_daily_ceiling_usd = {}
    wf.usage_gate = None
    spies = _Spies(
        invoke=AsyncMock(return_value=_demoting_result()),
        own_work_base=AsyncMock(return_value='base0sha'),
        replan=AsyncMock(),
        defer=AsyncMock(return_value=SuggestionDisposition.DEFERRED),
    )
    wf._own_work_base = spies.own_work_base
    wf._replan = spies.replan
    wf._invoke = spies.invoke
    wf._defer_review_suggestions = spies.defer
    blockers = [review_issue('b0', 'blocking'), review_issue('b1', 'blocking')] if blocking else []
    # A blocked first review replans and re-reviews; the re-review comes back clean.
    wf._review = AsyncMock(side_effect=[
        _aggregation(blockers, [review_issue('s0')]),
        _aggregation([], []),
    ])
    return wf, spies


def _rows(wf: TaskWorkflow) -> list[dict]:
    assert wf.event_store is not None
    return wf.event_store.fetch_events_by_type(EventType.review_severity_check)


async def test_check_demotes_both_blockers_and_records_one_row(tmp_path: Path):
    wf, spies = _workflow(tmp_path)

    outcome = await wf._execute_verify_review_loop()

    assert outcome == WorkflowOutcome.DONE
    spies.replan.assert_not_awaited()
    spies.invoke.assert_awaited_once()
    call = spies.invoke.await_args
    assert call is not None
    role, build_prompt, cwd = call.args[:3]
    assert role is BLOCKER_SEVERITY_CHECKER
    assert cwd == wf.worktree
    assert call.kwargs['output_schema'] == VERIFIER_SCHEMA
    prompt = await build_prompt()
    assert '`git diff base0sha...HEAD`' in prompt

    [row] = _rows(wf)
    assert row['role'] == 'blocker_severity_checker'
    assert row['phase'] == 'review'
    assert row['cost_usd'] == 0.84
    data = row['data']
    assert data['checked'] is True
    assert data['demoted'] == 2
    assert [d['description'] for d in data['demotions']] == ['description-b0', 'description-b1']
    assert [d['evidence'] for d in data['demotions']] == [
        'src/b0.py:2 handles it.', 'src/b1.py:2 is style.',
    ]

    # Never-drop through the loop: the deferral receives all three findings,
    # the two demoted ones as marked suggestions.
    defer_call = spies.defer.await_args
    assert defer_call is not None
    [deferred] = defer_call.args
    assert [i['description'] for i in deferred.suggestions] == [
        'description-s0', 'description-b0', 'description-b1',
    ]
    assert [i['severity'] for i in deferred.suggestions] == ['suggestion'] * 3
    assert [DEMOTION_KEY in i for i in deferred.suggestions] == [False, True, True]
    assert deferred.blocking_issues == []

    # review_completed is emitted after the check, so it records the demoted counts.
    assert wf.event_store is not None
    [completed] = wf.event_store.fetch_events_by_type(EventType.review_completed)
    assert completed['data']['blocking_count'] == 0
    assert completed['data']['has_blocking_issues'] is False
    assert completed['data']['suggestion_count'] == 3


async def test_switch_off_never_calls_and_records_nothing(tmp_path: Path):
    wf, spies = _workflow(tmp_path, switch=False)

    await wf._execute_verify_review_loop()

    spies.invoke.assert_not_awaited()
    spies.own_work_base.assert_not_awaited()
    spies.replan.assert_awaited()
    assert _rows(wf) == []


async def test_no_blocking_findings_records_a_skip_without_a_call(tmp_path: Path):
    wf, spies = _workflow(tmp_path, blocking=False)

    await wf._execute_verify_review_loop()

    spies.invoke.assert_not_awaited()
    spies.own_work_base.assert_not_awaited()
    [row] = _rows(wf)
    assert row['data']['checked'] is False
    assert row['data']['skip_reason'] == 'no_blocking_findings'


async def test_unadmitted_model_keeps_the_blockers(tmp_path: Path):
    wf, spies = _workflow(tmp_path)
    wf.config.routing.allowed_models = ['opus']

    await wf._execute_verify_review_loop()

    spies.invoke.assert_not_awaited()
    spies.replan.assert_awaited()
    first, second = _rows(wf)
    assert first['data']['skip_reason'] == 'model_not_admitted'
    assert first['data']['skip_detail'] == 'model-not-in-allowlist'
    assert second['data']['skip_reason'] == 'no_blocking_findings'
