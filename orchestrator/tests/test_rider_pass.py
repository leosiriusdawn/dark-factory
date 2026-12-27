"""The architect's rider pass at the plan boundary, in shadow and offer mode (plans/followup-riders-prd.md §4.3).

``TaskWorkflow._plan`` over ``_rider_plan_scene.py``, with the second architect dispatch answering
through the real plan-tools functions. Sketch rows 2 to 7b, orchestrator half.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _rider_plan_scene import (
    HOST,
    R1,
    R2,
    RIDER_PASS_SUCCESS,
    make_scene,
    offer_row,
)
from shared.cli_result import AgentResult
from shared.rider_ledger import RiderMode

from orchestrator.architect_phase_verdict import read_exit_reports
from orchestrator.artifacts import TaskArtifacts
from orchestrator.branch_growth import GrowthFiring
from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.mcp import plan_tools
from orchestrator.plan_riders import RIDERS_KEY
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

GROWTH = GrowthFiring(branch_commits=25, reviewed_at_commits=0, threshold=20)
SHADOW = RidersConfig(enabled=True, mode=RiderMode.SHADOW, shadow_sample=1.0)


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
    return {key: value for key, value in plan.items() if key not in {RIDERS_KEY, '_created_at'}}


@pytest.mark.asyncio
class TestShadowMode:
    async def test_row_2s_the_verdicts_are_recorded_and_nothing_is_applied(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        began: list[dict[str, Any]] = []

        def answer(artifacts: TaskArtifacts) -> AgentResult:
            began.append(copy.deepcopy(artifacts.read_plan()))
            return accept_r1_decline_r2(artifacts)

        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=answer)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 2
        assert f.plan() == f.wf.plan == began[0]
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
        def cancelled(artifacts: TaskArtifacts) -> AgentResult:
            _accept(artifacts, R1)
            raise asyncio.CancelledError

        f = make_scene(tmp_path, monkeypatch, riders=SHADOW, rider_pass=cancelled)

        with pytest.raises(asyncio.CancelledError):
            await f.wf._plan()

        assert [step['id'] for step in f.plan()['steps']] == ['step-1', 'step-2']
        assert f.apply_calls() == []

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
