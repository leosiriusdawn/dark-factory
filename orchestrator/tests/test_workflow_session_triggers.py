"""Every TaskWorkflow agent session records what triggered it (task 12339).

Driven through the real EXECUTE / VERIFY / REVIEW loop by
orchestrator/tests/_session_trigger_scene.py, and through the plan
revalidation passes by orchestrator/tests/_amendment_delivery_scene.py;
triggers are read back only through
shared/src/shared/runs_read/session_triggers.py and the scenes' EventStore rows.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _amendment_delivery_scene import PLAN_FILE, AmendmentScene, confirm, wipe_to
from _amendment_delivery_scene import TASK_ID as AMENDMENT_TASK_ID
from _amendment_delivery_scene import Step as PlanStep
from _session_trigger_scene import (
    SOURCE_FILE,
    Restart,
    SessionTriggerScene,
    Spend,
    Step,
    amend,
    blocking_review,
    fix,
    green,
    implement,
    interrupt,
    killed_at_ceiling,
    losing_mcp_server,
    no_change,
    passing_review,
    red,
    replan_adding,
    suggesting_review,
)
from shared.runs_read.query import Read, read_runs_db_async
from shared.runs_read.session_triggers import (
    SpendTotals,
    sessions_caused_by_event,
    sessions_caused_by_review_cycle,
    task_spend_by_trigger,
)
from shared.session_trigger import SessionCause, SessionTrigger, SpawnSite, TriggerKind

from orchestrator.event_store import EventType
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

TASK_ID = '12339'


@pytest.fixture
def scene(tmp_path: Path) -> SessionTriggerScene:
    return SessionTriggerScene(tmp_path)


def _totals(*spends: Spend) -> SpendTotals:
    return SpendTotals(
        sessions=len(spends),
        cost_usd=sum(s.cost_usd for s in spends),
        duration_ms=sum(s.duration_ms for s in spends),
        input_tokens=sum(s.input_tokens for s in spends),
        output_tokens=sum(s.output_tokens for s in spends),
        cache_read_tokens=sum(s.cache_read_tokens for s in spends),
        cache_create_tokens=sum(s.cache_create_tokens for s in spends),
    )


class TestFirstAttempt:
    @pytest.mark.asyncio
    async def test_the_implementer_of_a_fresh_plan_records_first_attempt(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])

        done = await scene.dispatch([green()], [implement('step-1', {SOURCE_FILE: 'one\n'})])

        assert done.outcome is WorkflowOutcome.DONE
        [session] = scene.sessions()
        assert session.role == 'implementer'
        assert session.trigger == SessionCause(TriggerKind.FIRST_ATTEMPT).at(
            SpawnSite.IMPLEMENTER_ITERATION
        )
        spend = await scene.read(task_spend_by_trigger(TASK_ID))
        assert dict(spend.by_kind) == {TriggerKind.FIRST_ATTEMPT: _totals(*done.spends)}
        assert spend.not_recorded == SpendTotals()


class TestTaskVerifyRed:
    @pytest.mark.asyncio
    async def test_the_debugger_records_the_red_row_it_answers(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])

        done = await scene.dispatch([red(), green()], [fix({SOURCE_FILE: 'fixed\n'})])

        assert done.outcome is WorkflowOutcome.DONE
        [red_row] = scene.reds()
        [session] = scene.sessions()
        assert session.role == 'debugger'
        assert session.trigger == SessionCause(
            TriggerKind.TASK_VERIFY_RED, event_id=red_row.id,
        ).at(SpawnSite.DEBUGGER)
        [caused] = await scene.read(sessions_caused_by_event(red_row.id))
        assert caused.event_id == session.row_id
        assert caused.cost_usd == done.spends[0].cost_usd
        assert caused.duration_ms == done.spends[0].duration_ms

    @pytest.mark.asyncio
    async def test_each_debugger_session_references_its_own_red(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])

        done = await scene.dispatch(
            [red(), red(), green()],
            [fix({SOURCE_FILE: 'try 1\n'}), fix({SOURCE_FILE: 'try 2\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        first_red, second_red = scene.reds()
        assert [s.trigger for s in scene.sessions()] == [
            SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=first_red.id).at(SpawnSite.DEBUGGER),
            SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=second_red.id).at(SpawnSite.DEBUGGER),
        ]
        assert [s.event_id for s in await scene.read(sessions_caused_by_event(second_red.id))] == [
            scene.sessions()[1].row_id
        ]


class TestReviewIssues:
    @pytest.mark.asyncio
    async def test_a_replan_and_the_implementer_after_it_record_the_blocking_review(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])

        done = await scene.dispatch(
            [green(), green()],
            [
                implement('step-1', {SOURCE_FILE: 'one\n'}),
                replan_adding('step-2'),
                implement('step-2', {SOURCE_FILE: 'two\n'}),
            ],
            reviews=[blocking_review(), passing_review()],
        )

        assert done.outcome is WorkflowOutcome.DONE
        blocking, _passing = scene.completed_reviews()
        review = SessionCause(
            TriggerKind.REVIEW_ISSUES, event_id=blocking.id, review_cycle=blocking.data['cycle'],
        )
        assert [(s.role, s.trigger) for s in scene.sessions()] == [
            ('implementer', SessionCause(TriggerKind.FIRST_ATTEMPT).at(SpawnSite.IMPLEMENTER_ITERATION)),
            ('architect', review.at(SpawnSite.ARCHITECT_REPLAN)),
            ('implementer', review.at(SpawnSite.IMPLEMENTER_ITERATION)),
        ]

    @pytest.mark.asyncio
    async def test_an_amendment_records_the_cycle_its_closing_review_carries(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])

        done = await scene.dispatch(
            [green(), green()],
            [implement('step-1', {SOURCE_FILE: 'one\n'}), amend({SOURCE_FILE: 'amended\n'})],
            reviews=[suggesting_review(), passing_review()],
        )

        assert done.outcome is WorkflowOutcome.DONE
        [closing] = scene.completed_reviews()
        _implementer, amender = scene.sessions()
        assert amender.trigger == SessionCause(
            TriggerKind.REVIEW_ISSUES, review_cycle=closing.data['cycle'],
        ).at(SpawnSite.IMPLEMENTER_AMEND)
        [caused] = await scene.read(sessions_caused_by_review_cycle(TASK_ID, closing.data['cycle']))
        assert caused.event_id == amender.row_id

    @pytest.mark.asyncio
    async def test_the_pass_cause_survives_a_redispatch(self, scene: SessionTriggerScene) -> None:
        scene.seed_plan([Step('step-1')])
        torn_down = await scene.dispatch(
            [green()],
            [implement('step-1', {SOURCE_FILE: 'one\n'}), replan_adding('step-2'), interrupt],
            reviews=[blocking_review()],
        )
        assert torn_down.outcome is None

        done = await scene.dispatch([green()], [implement('step-2', {SOURCE_FILE: 'two\n'})])

        assert done.outcome is WorkflowOutcome.DONE
        blocking, _passing = scene.completed_reviews()
        assert scene.sessions()[-1].trigger == SessionCause(
            TriggerKind.REVIEW_ISSUES, event_id=blocking.id, review_cycle=blocking.data['cycle'],
        ).at(SpawnSite.IMPLEMENTER_ITERATION)


class TestContestedScopeDriftFollowup:
    @pytest.mark.asyncio
    async def test_the_follow_up_session_records_unclassified_at_its_site(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])
        scene.hold_contested_scope_request('lib/shared.py', holder='4242')

        done = await scene.dispatch([green(), green()], [fix({SOURCE_FILE: 'briefed\n'})])

        assert done.outcome is WorkflowOutcome.DONE
        [session] = scene.sessions()
        assert session.role == 'implementer'
        assert session.trigger == SessionCause(TriggerKind.UNCLASSIFIED).at(
            SpawnSite.IMPLEMENTER_SCOPE_DRIFT_FOLLOWUP
        )
        spend = await scene.read(task_spend_by_trigger(TASK_ID))
        assert dict(spend.by_kind) == {TriggerKind.UNCLASSIFIED: _totals(*done.spends)}
        assert spend.not_recorded == SpendTotals()


INTERRUPTED_RED = 10_000
"""The task_verify_red row id the interrupted debugger session of a restart answered."""


class TestResumes:
    @pytest.mark.asyncio
    async def test_a_session_resumed_after_a_ceiling_kill_records_the_trigger_it_resumes(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])
        review = SessionCause(TriggerKind.REVIEW_ISSUES, review_cycle=1)
        scene.carry_pass_cause(review)

        done = await scene.dispatch(
            [green()],
            [killed_at_ceiling(no_change), implement('step-1', {SOURCE_FILE: 'one\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        killed, resumed = scene.sessions()
        assert killed.session_id
        assert killed.trigger == review.at(SpawnSite.IMPLEMENTER_ITERATION)
        assert resumed.trigger == review.at(SpawnSite.IMPLEMENTER_ITERATION).resumed(killed.session_id)
        spend = await scene.read(task_spend_by_trigger(TASK_ID))
        assert dict(spend.by_kind) == {TriggerKind.REVIEW_ISSUES: _totals(*done.spends)}

    @pytest.mark.asyncio
    async def test_a_session_resumed_to_reconnect_a_lost_mcp_server_records_the_call_sites_trigger(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1')])

        done = await scene.dispatch(
            [green()],
            [losing_mcp_server('fused-memory', no_change), implement('step-1', {SOURCE_FILE: 'one\n'})],
        )

        assert done.outcome is WorkflowOutcome.DONE
        lost, resumed = scene.sessions()
        assert lost.session_id
        first_attempt = SessionCause(TriggerKind.FIRST_ATTEMPT).at(SpawnSite.IMPLEMENTER_ITERATION)
        assert lost.trigger == first_attempt
        assert resumed.trigger == first_attempt.resumed(lost.session_id)

    @pytest.mark.asyncio
    async def test_a_restart_resume_records_the_trigger_its_sidecar_carries(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])
        recorded = SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=INTERRUPTED_RED).at(SpawnSite.DEBUGGER)
        sidecar = scene.interrupted_session('debugger', recorded, session_id='interrupted-debugger')

        done = await scene.dispatch(
            [red(), green()], [fix({SOURCE_FILE: 'fixed\n'})],
            restart=Restart(sidecar, transcript=True),
        )

        assert done.outcome is WorkflowOutcome.DONE
        [red_row] = scene.reds()
        assert red_row.id != INTERRUPTED_RED
        [session] = scene.sessions()
        assert session.role == 'debugger'
        assert session.session_id == 'interrupted-debugger'
        assert session.trigger == recorded.resumed('interrupted-debugger')

    @pytest.mark.asyncio
    async def test_a_resume_from_a_sidecar_without_a_trigger_records_unclassified_at_its_own_site(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])
        v2_sidecar = {
            'session_id': 'legacy-debugger', 'role': 'debugger',
            'started_at': '2026-12-01T00:00:00+00:00', 'owner_pid': 4242,
            'task_id': TASK_ID, 'resume_count': 0, 'schema_version': 2,
        }

        done = await scene.dispatch(
            [red(), green()], [fix({SOURCE_FILE: 'fixed\n'})],
            restart=Restart(v2_sidecar, transcript=True),
        )

        assert done.outcome is WorkflowOutcome.DONE
        [session] = scene.sessions()
        assert session.trigger == SessionCause(TriggerKind.UNCLASSIFIED).at(
            SpawnSite.RESUME_WITHOUT_RECORDED_TRIGGER
        ).resumed('legacy-debugger')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'unreadable',
        [{'kind': 'review_issues', 'site': 'debugger'}, 'task_verify_red'],
        ids=['malformed', 'not_a_mapping'],
    )
    async def test_a_resume_from_a_sidecar_with_an_unreadable_trigger_records_unclassified_at_its_own_site(
        self, scene: SessionTriggerScene, unreadable: object,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])
        recorded = SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=INTERRUPTED_RED).at(SpawnSite.DEBUGGER)
        sidecar = {
            **scene.interrupted_session('debugger', recorded, session_id='interrupted-debugger'),
            'trigger': unreadable,
        }

        done = await scene.dispatch(
            [red(), green()], [fix({SOURCE_FILE: 'fixed\n'})],
            restart=Restart(sidecar, transcript=True),
        )

        assert done.outcome is WorkflowOutcome.DONE
        [session] = scene.sessions()
        assert session.session_id == 'interrupted-debugger'
        assert session.trigger == SessionCause(TriggerKind.UNCLASSIFIED).at(
            SpawnSite.RESUME_WITHOUT_RECORDED_TRIGGER
        ).resumed('interrupted-debugger')

    @pytest.mark.asyncio
    async def test_a_resume_vetoed_for_a_lost_transcript_records_the_call_sites_own_trigger(
        self, scene: SessionTriggerScene,
    ) -> None:
        scene.seed_plan([Step('step-1', done=True)])
        recorded = SessionCause(TriggerKind.TASK_VERIFY_RED, event_id=INTERRUPTED_RED).at(SpawnSite.DEBUGGER)
        sidecar = scene.interrupted_session('debugger', recorded, session_id='interrupted-debugger')

        done = await scene.dispatch(
            [red(), green()], [fix({SOURCE_FILE: 'fixed\n'})],
            restart=Restart(sidecar, transcript=False),
        )

        assert done.outcome is WorkflowOutcome.DONE
        [red_row] = scene.reds()
        [session] = scene.sessions()
        assert session.session_id != 'interrupted-debugger'
        assert session.trigger == SessionCause(
            TriggerKind.TASK_VERIFY_RED, event_id=red_row.id,
        ).at(SpawnSite.DEBUGGER)


_REVALIDATED_TEXT = 'Greet the caller by name.'
_GROWTH_THRESHOLD = 3
FIRST_ATTEMPT = SessionCause(TriggerKind.FIRST_ATTEMPT)


def _triggers(scene: AmendmentScene) -> list[SessionTrigger]:
    """The trigger of every agent session the scene ran, oldest first, its seeding architect's included."""
    return [
        SessionTrigger.from_event_data(data['trigger'])
        for data in scene.events(EventType.invocation_end)
    ]


def _own_commits(scene: AmendmentScene, count: int) -> None:
    for i in range(count):
        scene.commit({f'greeter/own_{i}.py': f'own = {i}\n'}, f'own commit {i}')


@pytest.mark.usefixtures('code_default_config')
class TestRevalidationTriggers:
    @pytest.mark.asyncio
    async def test_a_requeue_revalidation_records_its_site(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.seed_plan(_REVALIDATED_TEXT, (PlanStep('step-1', 'test'), PlanStep('step-2', 'impl')))
        _own_commits(scene, 2)
        scene.advance_main({PLAN_FILE: 'def greet(name):\n    return name.title()\n'})

        revalidation = await scene.dispatch(_REVALIDATED_TEXT, architect=[confirm()])

        assert revalidation.outcome is WorkflowOutcome.PLANNED
        assert _triggers(scene)[-1] == FIRST_ATTEMPT.at(SpawnSite.ARCHITECT_PLAN_REVISION)

    @pytest.mark.asyncio
    async def test_a_growth_revalidation_records_its_own_site_and_the_implementer_after_it_its_own(
        self, tmp_path: Path,
    ) -> None:
        scene = AmendmentScene(tmp_path, plan_growth_revalidation_commits=_GROWTH_THRESHOLD)
        await scene.seed_plan(_REVALIDATED_TEXT, (PlanStep('step-1', 'test'), PlanStep('step-2', 'impl')))
        _own_commits(scene, _GROWTH_THRESHOLD)

        execution = await scene.execute_passes(_REVALIDATED_TEXT, passes=[[confirm()], []])

        assert execution.roles == ['architect', 'implementer']
        triggers = _triggers(scene)
        assert triggers[-2:] == [
            FIRST_ATTEMPT.at(SpawnSite.ARCHITECT_GROWTH_REVALIDATION),
            FIRST_ATTEMPT.at(SpawnSite.IMPLEMENTER_ITERATION),
        ]
        spend = await read_runs_db_async(
            None, task_spend_by_trigger(AMENDMENT_TASK_ID), path=scene.event_store.db_path,
        )
        assert isinstance(spend, Read), spend
        assert list(spend.value.by_kind) == [TriggerKind.FIRST_ATTEMPT]
        assert spend.value.by_kind[TriggerKind.FIRST_ATTEMPT].sessions == len(triggers)

    @pytest.mark.asyncio
    async def test_the_integrity_remedy_of_a_growth_pass_records_the_growth_site(
        self, tmp_path: Path,
    ) -> None:
        scene = AmendmentScene(tmp_path, plan_growth_revalidation_commits=_GROWTH_THRESHOLD)
        done = scene.commit({PLAN_FILE: 'def test_greet(): ...\n'}, 'step-1: the greeting test')
        await scene.seed_plan(_REVALIDATED_TEXT, (PlanStep('step-1', 'test', done), PlanStep('step-2', 'impl')))
        _own_commits(scene, _GROWTH_THRESHOLD)
        silent_wipe = [wipe_to('step-1', 'step-2'), confirm()]

        execution = await scene.execute_passes(_REVALIDATED_TEXT, passes=[silent_wipe, silent_wipe])

        assert execution.roles == ['architect', 'architect']
        assert len(scene.events(EventType.done_step_integrity_refused)) == 1
        assert _triggers(scene)[-2:] == [FIRST_ATTEMPT.at(SpawnSite.ARCHITECT_GROWTH_REVALIDATION)] * 2
