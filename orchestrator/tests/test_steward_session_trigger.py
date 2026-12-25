"""The steward, the merger and the dry-run investigator record what triggered their sessions (task 12339).

Driven through their real entry points by
orchestrator/tests/_session_trigger_scene.py: a real TaskSteward over the
scene's EscalationQueue and runs.db, the merge phase's handling of a blocked
and of a conflicting outcome, and ``run_dry_run_unblock``. Triggers are read
back through shared/src/shared/runs_read/session_triggers.py and the scene's
EventStore rows.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _session_trigger_scene import (
    SOURCE_FILE,
    TASK_ID,
    SessionTriggerScene,
    Spend,
    Step,
    blocked_merge,
    green,
    implement,
    merge_conflict,
    no_change,
    resolve_escalations,
)
from _steward_helpers import _make_escalation
from shared.runs_read.session_triggers import (
    SessionTokens,
    SpendTotals,
    sessions_caused_by_escalation,
    sessions_caused_by_merge_request,
    task_spend_by_trigger,
)
from shared.session_trigger import SessionCause, SpawnSite, TriggerKind

from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium


@pytest.fixture
def scene(tmp_path: Path, make_steward) -> SessionTriggerScene:
    return SessionTriggerScene(tmp_path, make_steward=make_steward)


def _tokens(spend: Spend) -> dict[str, int]:
    return {
        'input_tokens': spend.input_tokens,
        'output_tokens': spend.output_tokens,
        'cache_read_tokens': spend.cache_read_tokens,
        'cache_create_tokens': spend.cache_create_tokens,
    }


class TestStewardSession:
    @pytest.mark.asyncio
    async def test_a_steward_session_records_the_escalation_it_handles(
        self, scene: SessionTriggerScene,
    ) -> None:
        escalation = _make_escalation(
            id=scene.escalation_queue.make_id(TASK_ID), task_id=TASK_ID,
            agent_role='implementer', category='design_concern',
        )

        handled = await scene.steward_handles(escalation, [resolve_escalations])

        [session] = scene.sessions()
        [spend] = handled.spends
        assert session.role == 'steward'
        assert session.trigger == SessionCause(
            TriggerKind.ESCALATION, escalation_ids=(escalation.id,),
        ).at(SpawnSite.STEWARD)
        assert {
            key: session.data[key]
            for key in ('escalation_id', 'category', 'retry_count', 'timed_out', 'cost_basis')
        } == {
            'escalation_id': escalation.id, 'category': 'design_concern', 'retry_count': 0,
            'timed_out': False, 'cost_basis': 'reported',
        }
        assert {key: session.data[key] for key in _tokens(spend)} == _tokens(spend)
        [caused] = await scene.read(sessions_caused_by_escalation(escalation.id))
        assert caused.event_id == session.row_id
        assert (caused.cost_usd, caused.duration_ms, caused.tokens) == (
            spend.cost_usd, spend.duration_ms, SessionTokens(**_tokens(spend)),
        )


class TestBlockedMerge:
    @pytest.mark.asyncio
    async def test_the_steward_fixing_a_blocked_merge_records_merge_red(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])

        handled = await scene.handle_blocked_merge(
            blocked_merge('post-merge verify failed: tests/test_app.py::test_app'),
            request_id='req-1', actions=[resolve_escalations],
        )

        assert handled.outcome is WorkflowOutcome.REQUEUED
        [blocked] = scene.merge_blocks()
        [filed] = scene.escalations()
        [steward] = scene.sessions()
        merge_red = SessionCause(TriggerKind.MERGE_RED, event_id=blocked.id, merge_request_id='req-1')
        assert steward.role == 'steward'
        assert steward.trigger == merge_red.at(SpawnSite.STEWARD)
        assert steward.data['escalation_id'] == filed.id
        [caused] = await scene.read(sessions_caused_by_merge_request('req-1'))
        assert caused.event_id == steward.row_id

    @pytest.mark.asyncio
    async def test_the_next_dispatch_after_a_blocked_merge_carries_merge_red(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])
        await scene.handle_blocked_merge(
            blocked_merge('post-merge verify failed: tests/test_app.py::test_app'),
            request_id='req-1', actions=[resolve_escalations],
        )

        done = await scene.dispatch([green()], [implement('step-1', {SOURCE_FILE: 'one\n'})])

        assert done.outcome is WorkflowOutcome.DONE
        [blocked] = scene.merge_blocks()
        _steward, implementer = scene.sessions()
        assert implementer.role == 'implementer'
        assert implementer.trigger == SessionCause(
            TriggerKind.MERGE_RED, event_id=blocked.id, merge_request_id='req-1',
        ).at(SpawnSite.IMPLEMENTER_ITERATION)


class TestMergeConflict:
    @pytest.mark.asyncio
    async def test_the_merger_records_the_conflicting_request(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])

        await scene.resolve_conflict(merge_conflict(SOURCE_FILE), request_id='req-2', actions=[no_change])

        [merger] = scene.sessions()
        assert merger.role == 'merger'
        assert merger.trigger == SessionCause(
            TriggerKind.CONFLICT, merge_request_id='req-2',
        ).at(SpawnSite.MERGER_CONFLICT)
        [caused] = await scene.read(sessions_caused_by_merge_request('req-2'))
        assert caused.event_id == merger.row_id


class TestDryRunUnblock:
    @pytest.mark.asyncio
    async def test_an_investigation_records_unclassified_at_its_site(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])

        investigated = await scene.investigate_block([no_change])

        [session] = scene.sessions()
        [spend] = investigated.spends
        assert session.role == 'unblock_auto'
        assert session.trigger == SessionCause(TriggerKind.UNCLASSIFIED).at(SpawnSite.DRY_RUN_UNBLOCK)
        by_trigger = await scene.read(task_spend_by_trigger(TASK_ID))
        assert dict(by_trigger.by_kind) == {
            TriggerKind.UNCLASSIFIED: SpendTotals(
                sessions=1, cost_usd=spend.cost_usd, duration_ms=spend.duration_ms,
                **_tokens(spend),
            ),
        }
