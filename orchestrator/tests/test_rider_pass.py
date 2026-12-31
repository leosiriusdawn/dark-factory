"""The architect's rider pass at the plan boundary, in shadow and offer mode (plans/followup-riders-prd.md §4.3).

``TaskWorkflow._plan`` over ``_rider_plan_scene.py``, with the second architect dispatch answering
through the real plan-tools functions. Sketch rows 2 to 7b, orchestrator half.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _rider_plan_scene import (
    CARRIED_DETAILS,
    HELD_AT,
    HOST,
    PACKAGE_DEPTH,
    R1,
    R2,
    R3,
    RIDER_PASS_SUCCESS,
    A,
    B,
    C,
    RiderPlanScene,
    host_reply,
    item_of,
    make_scene,
    offer_row,
)
from shared.cli_result import AgentResult
from shared.rider_ledger import RiderApplied, RiderMode, RiderOutcome, RiderSkip, RiderVerdictKind
from shared.task_text_fingerprint import TaskTextDrift, task_text_drift, task_text_fingerprint

from orchestrator.architect_phase_verdict import read_exit_reports
from orchestrator.artifacts import PlanState, TaskArtifacts
from orchestrator.branch_growth import GrowthFiring
from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.mcp import plan_tools
from orchestrator.plan_riders import (
    RIDER_OFFERS_KEY,
    RIDER_PLAN_KEYS,
    RIDERS_KEY,
    AcceptRefusal,
    RiderAuthority,
    RiderVerdict,
    opened_pass,
    rider_verdicts,
)
from orchestrator.riders import RiderOffer
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

GROWTH = GrowthFiring(branch_commits=25, reviewed_at_commits=0, threshold=20)
SHADOW = RidersConfig(enabled=True, mode=RiderMode.SHADOW, shadow_sample=1.0)
RIDER_SESSION = {'session_id': 'rider-pass-session', 'role': 'architect'}


def _done(answer: dict[str, Any]) -> None:
    assert answer['status'] == 'ok', answer


def _accept(artifacts: TaskArtifacts, rider_id: int) -> None:
    """Add one step for *rider_id* and accept it, as the briefing asks."""
    step_id = f'rider-{rider_id}'
    _done(plan_tools._add_plan_step(artifacts, step_id, 'impl', 'rider work', rider_id=str(rider_id)))
    _done(plan_tools._accept_rider(artifacts, str(rider_id), step_id))


def _decline(artifacts: TaskArtifacts, rider_id: int) -> None:
    _done(plan_tools._decline_rider(artifacts, str(rider_id), 'different_intent', 'another subsystem'))


def accept_r1_decline_r2(artifacts: TaskArtifacts) -> AgentResult:
    _accept(artifacts, R1)
    _decline(artifacts, R2)
    _done(plan_tools._confirm_plan(artifacts))
    return RIDER_PASS_SUCCESS


def _cancelled_run(artifacts: TaskArtifacts) -> AgentResult:
    """The architect's run cancelled after accepting R1, leaving the session sidecar ``_invoke`` keeps on a cancel."""
    _accept(artifacts, R1)
    artifacts.write_agent_session(RIDER_SESSION['session_id'], RIDER_SESSION['role'], HELD_AT)
    raise asyncio.CancelledError


def _cancelled_reply(_arguments: dict[str, Any]) -> dict[str, Any]:
    raise asyncio.CancelledError


STORE_ERROR = {'error': 'store is down', 'error_type': 'TaskmasterError'}


def _verdict_row(rider: int, verdict: str, reason: str, authority: str, *, mode: str) -> dict[str, Any]:
    return {'mode': mode, 'host': HOST, 'rider': rider, 'verdict': verdict, 'reason': reason, 'authority': authority}


def _pass_row(accepted: int, declined: int, *, mode: str, result: AgentResult | None = RIDER_PASS_SUCCESS) -> dict[str, Any]:
    return {
        'mode': mode, 'host': HOST, 'offers': accepted + declined, 'accepted': accepted, 'declined': declined,
        'cost_usd': 0.0 if result is None else result.cost_usd,
        'duration_ms': 0 if result is None else result.duration_ms,
        'turns': 0 if result is None else result.turns,
    }


def _invalid_rows(mode: str) -> list[dict[str, Any]]:
    return [_verdict_row(rider, 'decline', 'pass_invalid', 'harness', mode=mode) for rider in (R1, R2)]


def _host_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """*plan* without its rider records and the stamp every write moves."""
    return {key: value for key, value in plan.items() if key not in {RIDERS_KEY, RIDER_OFFERS_KEY, '_created_at'}}


def _plans_before_the_pass(f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """plan.json as each read of the rider pool finds it, which is before any pass has opened; filled as ``_plan`` runs."""
    seen: list[dict[str, Any]] = []
    read_tasks = f.scheduler.read_tasks

    async def reading(**kwargs: Any) -> list[dict[str, Any]]:
        seen.append(f.plan())
        return await read_tasks(**kwargs)

    monkeypatch.setattr(f.scheduler, 'read_tasks', reading)
    return seen


@pytest.mark.asyncio
class TestShadowMode:
    async def test_row_2s_the_verdicts_are_recorded_and_nothing_is_applied(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=accept_r1_decline_r2)
        before = _plans_before_the_pass(f, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 2
        assert [f.plan()] == [f.wf.plan] == before
        assert [step['id'] for step in f.plan()['steps']] == ['step-1', 'step-2']
        assert f.apply_calls() == [{
            'project_root': str(f.config.project_root),
            'host_id': HOST,
            'offers': [
                {'rider_id': R1, 'rank': 1, 'verdict': 'accept'},
                {'rider_id': R2, 'rank': 2, 'verdict': 'decline', 'reason': 'different_intent'},
            ],
            'mode': 'shadow',
        }]
        assert f.offered() == [offer_row(R1, 1, mode='shadow'), offer_row(R2, 2, mode='shadow')]
        assert f.events_of(EventType.rider_verdict) == [
            _verdict_row(R1, 'accept', '', 'architect', mode='shadow'),
            _verdict_row(R2, 'decline', 'different_intent', 'architect', mode='shadow'),
        ]
        assert f.events_of(EventType.rider_pass) == [_pass_row(1, 1, mode='shadow')]
        assert f.events_of(EventType.rider_carried) == []
        assert f.events_of(EventType.rider_pass_failed) == []
        assert f.skipped() == []
        assert {row['phase'] for row in f.rows(EventType.rider_pass)} == {'plan'}

    async def test_a_host_outside_the_sample_only_observes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(
            tmp_path, monkeypatch, riders=RidersConfig(enabled=True, mode=RiderMode.SHADOW, shadow_sample=0.0),
        )

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 1
        assert [call['mode'] for call in f.apply_calls()] == ['observe']
        assert f.offered() == [offer_row(R1, 1), offer_row(R2, 2)]
        assert f.events_of(EventType.rider_pass) == []
        assert '_rider_offers' not in f.plan()

    @pytest.mark.parametrize('failure', ['failed-run', 'raised'])
    async def test_a_run_that_fails_costs_the_host_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
    ) -> None:
        failed = AgentResult(success=False, output='', cost_usd=0.2, duration_ms=100, turns=2)

        def fail(artifacts: TaskArtifacts) -> AgentResult:
            _accept(artifacts, R1)
            if failure == 'raised':
                raise RuntimeError('the CLI died')
            return failed

        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=fail)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [step['id'] for step in f.plan()['steps']] == ['step-1', 'step-2']
        assert f.events_of(EventType.rider_pass_failed) == [{'host': HOST, 'reason': 'invocation_error'}]
        assert f.events_of(EventType.rider_verdict) == _invalid_rows('shadow')
        assert f.events_of(EventType.rider_pass) == [
            _pass_row(0, 2, mode='shadow', result=failed if failure == 'failed-run' else None),
        ]
        [call] = f.apply_calls()
        assert {offer['reason'] for offer in call['offers']} == {'pass_invalid'}

    async def test_a_cancellation_restores_the_plan_and_propagates(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=_cancelled_run)

        with pytest.raises(asyncio.CancelledError):
            await f.wf._plan()

        assert [step['id'] for step in f.plan()['steps']] == ['step-1', 'step-2']
        assert f.apply_calls() == []

    async def test_an_earlier_verdict_outlives_a_new_answer(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(
            tmp_path, monkeypatch, riders=SHADOW, rider_pass=accept_r1_decline_r2, revalidation_skip_enabled=True,
        )
        earlier = RiderVerdict(
            rider_id=R1, verdict=RiderVerdictKind.DECLINE, reason='too_large', note='five modules',
            authority=RiderAuthority.ARCHITECT,
        )
        f.stage_stamped_plan(_riders=[earlier.to_dict()])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [row['rider'] for row in f.events_of(EventType.rider_verdict)] == [R1, R2]
        assert rider_verdicts(f.plan()) == (earlier,)

    async def test_an_exit_report_the_pass_writes_is_discarded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def report(artifacts: TaskArtifacts) -> AgentResult:
            artifacts.write_already_done('c0ffee', 'the rider is done')
            return accept_r1_decline_r2(artifacts)

        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=report)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert read_exit_reports(f.artifacts) == {}

    async def test_a_growth_revalidation_runs_no_second_pass(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=accept_r1_decline_r2)
        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert await f.wf._revalidate_on_branch_growth(GROWTH) is None

        assert f.invoke.await_count == 3
        assert len(f.events_of(EventType.rider_pass)) == len(f.apply_calls()) == 1

    async def test_every_prompt_build_reads_the_plan_on_disk(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=accept_r1_decline_r2)
        invoke: Callable[..., Any] = f.invoke.side_effect

        async def retried(role: Any, build_prompt: Any, *args: Any, **kwargs: Any) -> AgentResult:
            await build_prompt()
            plan = f.artifacts.read_plan()
            f.artifacts.write_plan({**plan, 'analysis': f'{plan.get("analysis")} retried'})
            return await invoke(role, build_prompt, *args, **kwargs)

        f.invoke.side_effect = retried

        await f.wf._plan()

        first, second = (call.args[1]['analysis'] for call in f.briefing.build_rider_offer_prompt.await_args_list)
        assert second == f'{first} retried'
        assert [offer.rider_id for offer in f.briefing.build_rider_offer_prompt.await_args.args[2]] == [R1, R2]


OFFER = RidersConfig(enabled=True, mode=RiderMode.OFFER)


def _scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **changes: Any) -> RiderPlanScene:
    """An offer-mode scene whose architect accepts R1 and declines R2, unless *changes* say otherwise."""
    return make_scene(tmp_path, monkeypatch, **{'riders': OFFER, 'rider_pass': accept_r1_decline_r2, **changes})


def _accept_r1_unconfirmed(artifacts: TaskArtifacts) -> AgentResult:
    _accept(artifacts, R1)
    return RIDER_PASS_SUCCESS


def _step_ids(f: RiderPlanScene) -> list[str]:
    return [step['id'] for step in f.plan()['steps']]


def _accept_r3(artifacts: TaskArtifacts) -> AgentResult:
    """R3 brings file C, which the plan does not declare."""
    _accept(artifacts, R3)
    _done(plan_tools._confirm_plan(artifacts))
    return RIDER_PASS_SUCCESS


@pytest.mark.asyncio
class TestOfferMode:
    async def test_row_2_the_plan_keeps_the_accepted_rider(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 2
        assert [(step['id'], step.get('rider_id')) for step in f.plan()['steps']] == [
            ('step-1', None), ('step-2', None), (f'rider-{R1}', R1),
        ]
        accepted, declined = rider_verdicts(f.plan())
        assert (accepted.rider_id, accepted.accepted, accepted.merged_keys) == (R1, True, (f'k{R1}',))
        assert (declined.rider_id, declined.reason) == (R2, 'different_intent')
        [call] = f.apply_calls()
        assert (call['mode'], call['offers']) == ('offer', [
            {'rider_id': R1, 'rank': 1, 'verdict': 'accept'},
            {'rider_id': R2, 'rank': 2, 'verdict': 'decline', 'reason': 'different_intent'},
        ])
        assert f.offered() == [offer_row(R1, 1, mode='offer'), offer_row(R2, 2, mode='offer')]
        assert f.events_of(EventType.rider_verdict) == [
            _verdict_row(R1, 'accept', '', 'architect', mode='offer'),
            _verdict_row(R2, 'decline', 'different_intent', 'architect', mode='offer'),
        ]
        assert f.events_of(EventType.rider_carried) == [{'host': HOST, 'rider': R1}]
        assert f.events_of(EventType.rider_pass) == [_pass_row(1, 1, mode='offer')]
        plan = f.artifacts.read_plan_model()
        assert plan is not None and plan.state is PlanState.STAMPED
        assert plan.lifecycle.session_id == f.wf.session_id
        assert f.wf.plan == f.plan()

    async def test_row_3_unanswered_offers_are_the_harness_s_declines(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch, rider_pass=lambda _artifacts: RIDER_PASS_SUCCESS)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [(v.reason, v.authority.value) for v in rider_verdicts(f.plan())] == [('no_verdict', 'harness')] * 2
        assert {offer['reason'] for offer in f.apply_calls()[0]['offers']} == {'no_verdict'}
        assert f.events_of(EventType.rider_verdict) == [
            _verdict_row(rider, 'decline', 'no_verdict', 'harness', mode='offer') for rider in (R1, R2)
        ]
        assert f.events_of(EventType.rider_pass) == [_pass_row(0, 2, mode='offer')]
        assert f.events_of(EventType.rider_pass_failed) == f.events_of(EventType.rider_carried) == []

    @pytest.mark.parametrize(
        'outcome',
        [
            RiderOutcome(rider_id=R3, applied=RiderApplied.STALE_OFFER),
            RiderOutcome(rider_id=R3, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
        ],
        ids=['stale', 'skipped'],
    )
    async def test_row_6_an_accept_the_store_refused_leaves_the_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: RiderOutcome,
    ) -> None:
        def refusing(arguments: dict[str, Any]) -> dict[str, Any]:
            assert C in f.plan()['files'], 'the settled plan is on disk before the store is asked'
            declines = [RiderOutcome(rider_id=rider, applied=RiderApplied.DECLINED) for rider in (R1, R2)]
            return host_reply(arguments['host_id'], [*declines, outcome])

        f = _scene(
            tmp_path, monkeypatch, lock_depth=PACKAGE_DEPTH, rider_pass=_accept_r3, reply=refusing,
        )

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _step_ids(f) == ['step-1', 'step-2']
        assert f.plan()['files'] == [A, B]
        assert [v.reason for v in rider_verdicts(f.plan()) if v.rider_id == R3] == ['stale_offer']
        assert f.events_of(EventType.rider_verdict)[-1] == _verdict_row(
            R3, 'decline', 'stale_offer', 'harness', mode='offer',
        )
        assert f.events_of(EventType.rider_carried) == []

    @pytest.mark.parametrize(
        ('meddle', 'confirms', 'reason'),
        [
            (lambda a: plan_tools._drop_plan_file(a, B, 'the rider needs only a'), True, 'modules_changed'),
            (lambda a: plan_tools._replace_plan_step(a, 'step-1', 'impl', 'rewritten'), True, 'host_plan_changed'),
            (lambda a: {'status': 'ok'}, False, 'plan_unconfirmed'),
        ],
        ids=['row-7-dropped-file', 'altered-host-step', 'never-confirmed'],
    )
    async def test_a_pass_that_changed_the_host_is_discarded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        meddle: Callable[[TaskArtifacts], dict[str, Any]], confirms: bool, reason: str,
    ) -> None:
        began: list[dict[str, Any]] = []

        def meddling(artifacts: TaskArtifacts) -> AgentResult:
            began.append(copy.deepcopy(artifacts.read_plan()))
            _accept(artifacts, R1)
            _done(meddle(artifacts))
            if confirms:
                _done(plan_tools._confirm_plan(artifacts))
            return RIDER_PASS_SUCCESS

        f = _scene(tmp_path, monkeypatch, rider_pass=meddling)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _host_plan(f.plan()) == _host_plan(began[0])
        assert [v.reason for v in rider_verdicts(f.plan())] == ['pass_invalid', 'pass_invalid']
        assert f.events_of(EventType.rider_pass_failed) == [{'host': HOST, 'reason': reason}]
        assert f.events_of(EventType.rider_verdict) == _invalid_rows('offer')
        assert f.scheduler.blast_radius_calls == []

    async def test_row_7b_an_accept_widens_no_lock_and_no_declared_scope(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch, lock_depth=PACKAGE_DEPTH, rider_pass=_accept_r3)
        modules = list(f.wf.modules)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.plan()['files'] == [A, B, C]
        assert f.wf.modules == modules
        assert f.scheduler.blast_radius_calls == []
        assert f.wf.task['metadata']['files'] == [A, B]
        assert f.scheduler.task_data[str(HOST)]['metadata']['files'] == [A, B]

    @pytest.mark.parametrize('failure', ['error-reply', 'raises'])
    async def test_a_failed_apply_discards_the_pass(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
    ) -> None:
        def failing(_arguments: dict[str, Any]) -> dict[str, Any]:
            if failure == 'raises':
                raise ConnectionError('fused-memory unreachable')
            return STORE_ERROR

        f = _scene(tmp_path, monkeypatch, reply=failing)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _step_ids(f) == ['step-1', 'step-2']
        assert [v.reason for v in rider_verdicts(f.plan())] == ['pass_invalid', 'pass_invalid']
        assert [(row['host'], row['reason']) for row in f.skipped()] == [(HOST, 'ledger_write_failed')]
        assert f.events_of(EventType.rider_pass_failed) == [{'host': HOST, 'reason': 'apply_failed'}]
        assert f.events_of(EventType.rider_verdict) == _invalid_rows('offer')
        assert f.offered() == f.events_of(EventType.rider_carried) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('riders', [SHADOW, OFFER], ids=['shadow', 'offer'])
@pytest.mark.parametrize('left', ['{not json', '[]', '{"files": 7}'], ids=['no-json', 'no-object', 'no-file-list'])
async def test_a_pass_that_leaves_an_unreadable_plan_is_discarded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, riders: RidersConfig, left: str,
) -> None:
    def scribble(artifacts: TaskArtifacts) -> AgentResult:
        _accept(artifacts, R1)
        artifacts.artifact_path('plan.json').write_text(left)
        return RIDER_PASS_SUCCESS

    f = _scene(tmp_path, monkeypatch, riders=riders, rider_pass=scribble)
    before = _plans_before_the_pass(f, monkeypatch)

    assert await f.wf._plan() is WorkflowOutcome.PLANNED

    mode = riders.mode.value
    assert [_host_plan(f.plan())] == [_host_plan(plan) for plan in before]
    assert f.wf.plan == f.plan()
    assert RIDER_OFFERS_KEY not in f.plan()
    assert f.events_of(EventType.rider_pass_failed) == [{'host': HOST, 'reason': 'invocation_error'}]
    assert f.events_of(EventType.rider_verdict) == _invalid_rows(mode)
    assert f.events_of(EventType.rider_pass) == [_pass_row(0, 2, mode=mode)]
    [call] = f.apply_calls()
    assert {offer['reason'] for offer in call['offers']} == {'pass_invalid'}


@pytest.mark.asyncio
class TestThePassEnds:
    """However a pass ends, the offers it opened end with it, so no later architect session can answer them."""

    @pytest.mark.defect('review:8439:b4fa67e4f398')
    @pytest.mark.parametrize(
        'scene',
        [
            pytest.param({'riders': SHADOW}, id='shadow-answered'),
            pytest.param({}, id='offer-answered'),
            pytest.param({'rider_pass': _accept_r1_unconfirmed}, id='offer-discarded'),
            pytest.param({'reply': STORE_ERROR}, id='offer-store-error'),
            pytest.param({'riders': SHADOW, 'rider_pass': _cancelled_run}, id='shadow-run-cancelled'),
            pytest.param({'rider_pass': _cancelled_run}, id='offer-run-cancelled'),
            pytest.param({'riders': SHADOW, 'reply': _cancelled_reply}, id='shadow-store-cancelled'),
            pytest.param({'reply': _cancelled_reply}, id='offer-store-cancelled'),
        ],
    )
    async def test_no_offer_outlives_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scene: dict[str, Any],
    ) -> None:
        f = _scene(tmp_path, monkeypatch, **scene)

        with contextlib.suppress(asyncio.CancelledError):
            await f.wf._plan()

        assert f.invoke.await_count == 2
        assert RIDER_OFFERS_KEY not in f.plan()
        plan_json = f.artifacts.artifact_path('plan.json')
        before = plan_json.read_bytes()
        answers = [
            plan_tools._accept_rider(f.artifacts, str(R2), 'step-1'),
            plan_tools._decline_rider(f.artifacts, str(R2), 'too_large', 'five modules'),
            plan_tools._add_plan_step(f.artifacts, 'late', 'impl', 'late rider work', rider_id=str(R2)),
        ]
        assert [answer.get('code') for answer in answers] == [AcceptRefusal.NOT_OFFERED] * 3
        assert plan_json.read_bytes() == before

    async def test_a_carried_rider_stays_accepted_and_may_gain_a_step(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch)
        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        withdrawn = plan_tools._decline_rider(f.artifacts, str(R1), 'too_large', 'five modules')

        assert withdrawn.get('code') == AcceptRefusal.NOT_OFFERED
        assert rider_verdicts(f.plan())[0].accepted
        _done(plan_tools._add_plan_step(f.artifacts, 'more', 'impl', 'more rider work', rider_id=str(R1)))

    async def test_a_cancelled_store_call_puts_the_plan_back(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch, reply=_cancelled_reply)
        before = _plans_before_the_pass(f, monkeypatch)

        with pytest.raises(asyncio.CancelledError):
            await f.wf._plan()

        assert [f.plan()] == [f.wf.plan] == before
        assert _step_ids(f) == ['step-1', 'step-2']
        assert RIDERS_KEY not in f.plan()

    @pytest.mark.parametrize('riders', [SHADOW, OFFER], ids=['shadow', 'offer'])
    async def test_a_cancelled_run_leaves_no_session_to_resume(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, riders: RidersConfig,
    ) -> None:
        f = _scene(tmp_path, monkeypatch, riders=riders, rider_pass=_cancelled_run)

        with pytest.raises(asyncio.CancelledError):
            await f.wf._plan()

        assert f.artifacts.read_agent_session() is None


def _dead_pass_scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RiderPlanScene:
    """A host re-dispatched with an earlier process's plan and session; riders are off, so no new pass runs."""
    return make_scene(
        tmp_path, monkeypatch, riders=RidersConfig(enabled=False), lock_depth=PACKAGE_DEPTH,
        revalidation_skip_enabled=True, resume_session_id=RIDER_SESSION,
    )


def _open_pass_accepting_r1(f: RiderPlanScene) -> None:
    """Open a pass over the staged plan and accept R1, which brings file C and one step; then the process dies."""
    offers = [
        RiderOffer(
            rider_id=rider_id, rank=rank, keys=frozenset(f.wf.modules), files=files, relation='none', declines=0,
            title=f'Follow-up {rider_id}', description='', items=(),
        )
        for rank, (rider_id, files) in enumerate([(R1, (A, C)), (R2, (A, B))], start=1)
    ]
    f.artifacts.write_plan(opened_pass(f.plan(), offers, host_keys=f.wf.modules, host_item_count=0))
    _accept(f.artifacts, R1)
    assert f.plan()['files'] == [A, B, C]


def _assert_rolled_back(plan: dict[str, Any]) -> None:
    assert [step['id'] for step in plan['steps']] == ['step-1', 'step-2']
    assert plan['files'] == [A, B]
    assert not set(RIDER_PLAN_KEYS) & set(plan)


@pytest.mark.asyncio
class TestAPassItsProcessDiedIn:
    """No handler ran, so the next dispatch finds the offers still open and rolls the pass back before it reads the plan."""

    async def test_a_confirmed_plan_is_the_hosts_own_again(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _dead_pass_scene(tmp_path, monkeypatch)
        f.stage_stamped_plan()
        _open_pass_accepting_r1(f)
        _done(plan_tools._confirm_plan(f.artifacts))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 0
        _assert_rolled_back(f.plan())

    async def test_an_unconfirmed_plan_is_completed_without_its_riders(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _dead_pass_scene(tmp_path, monkeypatch)
        f.stage_stamped_plan()
        _open_pass_accepting_r1(f)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 1
        _assert_rolled_back(f.briefing.build_plan_completion_prompt.await_args.args[1])
        assert f.wf._pending_resume_session_id is None

    @pytest.mark.parametrize('open_pass', [True, False], ids=['open', 'control'])
    async def test_a_recovered_plan_is_adopted_without_its_riders(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, open_pass: bool,
    ) -> None:
        f = _dead_pass_scene(tmp_path, monkeypatch)
        pending = {'id': 'step-2', 'type': 'impl', 'description': 'd', 'status': 'pending', 'commit': None}
        done = {**pending, 'id': 'step-1', 'status': 'done', 'commit': 'c0ffee1'}
        f.stage_stamped_plan(steps=[done, pending])
        if open_pass:
            _open_pass_accepting_r1(f)
            _done(plan_tools._confirm_plan(f.artifacts))
        f.wf.initial_plan, f.wf.initial_plan_origin = f.plan(), 'recovered'

        assert await f.wf._adopt_initial_plan()

        assert f.wf.plan == f.plan()
        _assert_rolled_back(f.plan())
        assert f.plan()['steps'] == [done, pending]
        assert f.wf._pending_resume_session_id == (None if open_pass else RIDER_SESSION['session_id'])


@pytest.mark.asyncio
class TestTheCarriedHost:
    async def test_the_dispatch_takes_the_hosts_new_text_and_items(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch)

        await f.wf._plan()

        assert f.wf.task['details'] == CARRIED_DETAILS
        assert f.wf.task['metadata']['followup_items'] == [item_of(R1).model_dump(mode='json')]

    async def test_a_plan_written_for_the_text_before_the_carry_follows_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch)

        await f.wf._plan()

        carried_fp = task_text_fingerprint(f.wf.task['description'], CARRIED_DETAILS)
        assert task_text_drift(f.plan()['_task_text_fp'], carried_fp) is TaskTextDrift.CURRENT
        assert f.wf.task['metadata']['plan_text_fp'] == carried_fp

    async def test_an_edit_made_while_planning_stays_visible_as_drift(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def edited_meanwhile(arguments: dict[str, Any]) -> dict[str, Any]:
            outcomes = [
                RiderOutcome(rider_id=R1, applied=RiderApplied.CARRIED, merged_keys=('k',)),
                RiderOutcome(rider_id=R2, applied=RiderApplied.DECLINED),
            ]
            return host_reply(arguments['host_id'], outcomes, host_details='an operator edited this')

        f = _scene(tmp_path, monkeypatch, reply=edited_meanwhile)

        await f.wf._plan()

        carried_fp = task_text_fingerprint(f.wf.task['description'], CARRIED_DETAILS)
        assert f.plan()['_task_text_fp'] == task_text_fingerprint('d', None)
        assert task_text_drift(f.plan()['_task_text_fp'], carried_fp) is TaskTextDrift.AMENDED
        assert f.wf.task['metadata']['plan_text_fp'] == f.plan()['_task_text_fp']

    @pytest.mark.parametrize('skips_revalidation', [False, True], ids=['fresh-plan', 'revalidation-skip'])
    async def test_the_host_plans_base_and_confirmation_are_unmoved(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, skips_revalidation: bool,
    ) -> None:
        began: list[dict[str, Any]] = []

        def answer(artifacts: TaskArtifacts) -> AgentResult:
            began.append(copy.deepcopy(artifacts.read_plan()))
            return accept_r1_decline_r2(artifacts)

        f = _scene(tmp_path, monkeypatch, rider_pass=answer, revalidation_skip_enabled=skips_revalidation)
        if skips_revalidation:
            f.stage_stamped_plan()

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert len(f.events_of(EventType.rider_carried)) == 1
        for marker in ('_base_commit', '_finalized_at', '_confirmed_by', '_revalidated_at'):
            assert f.plan().get(marker) == began[0].get(marker), marker

    async def test_a_re_dispatch_keeps_an_earlier_carried_rider(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        f = _scene(tmp_path, monkeypatch, revalidation_skip_enabled=True)
        earlier = RiderVerdict(
            rider_id=8599, verdict=RiderVerdictKind.ACCEPT, step_ids=('rider-8599',), merged_keys=('k8599',),
            authority=RiderAuthority.ARCHITECT,
        )
        host_step = {'id': 'step-1', 'type': 'impl', 'description': 'd', 'status': 'pending', 'commit': None}
        f.stage_stamped_plan(
            steps=[host_step, {**host_step, 'id': 'rider-8599', 'rider_id': 8599}], _riders=[earlier.to_dict()],
        )
        f.carries.files[8599] = (A,)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert _step_ids(f) == ['step-1', 'rider-8599', f'rider-{R1}']
        assert [v.rider_id for v in rider_verdicts(f.plan())] == [8599, R1, R2]
        assert rider_verdicts(f.plan())[0] == earlier
