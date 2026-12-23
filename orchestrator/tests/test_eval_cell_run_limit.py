"""The whole-run limit a workflow cell runs under: the corpus wall clock, or the shadow cell's active-time stuck-catcher."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from _campaign_gate_helpers import eval_base_config
from _terminal_report_doubles import ended
from shared.testing_virtual_clock import virtual_clock_test
from shared.wait_ledger import SpanKind, TimeLedger, bound_ledger, waiting

from orchestrator.config import OrchestratorConfig
from orchestrator.evals.cell_run_limit import ActiveTimeLimit, CellRunLimit, WallClockLimit
from orchestrator.evals.outcome import EXCLUDED_OUTCOMES, EvalOutcome, is_excluded_outcome
from orchestrator.workflow import WorkflowOutcome
from orchestrator.workflow_types import TerminalReport

_HOUR = 3600.0


def _config(tmp_path: Path, *, stuck_active_hours: float = 3.0) -> OrchestratorConfig:
    """*stuck_active_hours* over production's longest work limit, invocation_timeout.

    The per-role absolute caps are emptied so that limit stays invocation_timeout
    (2 h): the leaf owner's 4 h cap would otherwise refuse the 3 h default.
    """
    base = eval_base_config(tmp_path)
    shadow_eval = base.shadow_eval.model_copy(update={'stuck_active_hours': stuck_active_hours})
    return base.model_copy(update={'shadow_eval': shadow_eval, 'invocation_timeout_by_role': {}})


class _ScriptedWorkflow:
    """Runs *script*, then returns a *final* report; records whether a cancellation reached it."""

    def __init__(
        self,
        script: Callable[[], Awaitable[None]],
        final: WorkflowOutcome = WorkflowOutcome.DONE,
        *,
        absorb_cancel: bool = False,
    ) -> None:
        self._script = script
        self._final = final
        self._absorb_cancel = absorb_cancel
        self.cancelled = False

    async def run(self) -> TerminalReport:
        try:
            await self._script()
        except asyncio.CancelledError:
            self.cancelled = True
            if not self._absorb_cancel:
                raise
            return ended(WorkflowOutcome.CANCELLED)
        return ended(self._final)


@pytest.mark.timing(reason='the run limit is the deadline under test; these sleeps are loop time on the virtual_clock_test that runs them')
def _waits_then_works(kind: SpanKind, waited_hours: float, active_hours: float):
    async def script() -> None:
        with waiting(kind):
            await asyncio.sleep(waited_hours * _HOUR)
        await asyncio.sleep(active_hours * _HOUR)

    return script


@pytest.mark.timing(reason='the run limit is the deadline under test; these sleeps are loop time on the virtual_clock_test that runs them')
def _works(active_hours: float):
    async def script() -> None:
        await asyncio.sleep(active_hours * _HOUR)

    return script


async def _await(
    limit: CellRunLimit, workflow, config: OrchestratorConfig, *, timeout_minutes: float = 180,
) -> tuple[EvalOutcome, TimeLedger]:
    ledger = TimeLedger(asyncio.get_running_loop().time)
    with bound_ledger(ledger):
        outcome = await limit.await_outcome(
            workflow, ledger, cell='df_task_cell × cand', config=config,
            timeout_minutes=timeout_minutes,
        )
    return outcome, ledger


class TestActiveTimeLimit:
    @pytest.mark.parametrize('kind', [SpanKind.VERIFY_SLOT_WAIT, SpanKind.LIMIT_WAIT])
    @virtual_clock_test
    async def test_a_cell_waiting_far_past_the_limit_is_not_stuck(self, kind, tmp_path: Path):
        workflow = _ScriptedWorkflow(_waits_then_works(kind, waited_hours=30, active_hours=1))

        outcome, ledger = await _await(ActiveTimeLimit(), workflow, _config(tmp_path))

        assert outcome is EvalOutcome.DONE
        assert not workflow.cancelled
        assert ledger.active() == pytest.approx(1 * _HOUR)
        assert ledger.waited() == pytest.approx(30 * _HOUR)

    @virtual_clock_test
    async def test_a_cell_active_past_the_limit_is_cancelled_and_stuck(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(_works(active_hours=4))

        outcome, ledger = await _await(ActiveTimeLimit(), workflow, _config(tmp_path))

        assert outcome is EvalOutcome.STUCK
        assert workflow.cancelled
        assert ledger.active() == pytest.approx(3 * _HOUR, abs=5)

    @virtual_clock_test
    async def test_a_cell_that_absorbs_the_cancellation_is_still_stuck(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(_works(active_hours=4), absorb_cancel=True)

        outcome, _ = await _await(ActiveTimeLimit(), workflow, _config(tmp_path))

        assert outcome is EvalOutcome.STUCK
        assert workflow.cancelled

    @virtual_clock_test
    async def test_a_cell_that_ends_before_the_limit_keeps_its_report_outcome(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(_works(active_hours=2), WorkflowOutcome.BLOCKED)

        outcome, _ = await _await(ActiveTimeLimit(), workflow, _config(tmp_path))

        assert outcome is EvalOutcome.BLOCKED

    @virtual_clock_test
    async def test_a_cell_that_raises_before_the_limit_is_blocked(self, tmp_path: Path):
        async def script() -> None:
            await asyncio.sleep(_HOUR)
            raise RuntimeError('the workflow failed')

        outcome, _ = await _await(ActiveTimeLimit(), _ScriptedWorkflow(script), _config(tmp_path))

        assert outcome is EvalOutcome.BLOCKED

    def test_the_recorded_ceiling_is_the_stuck_limit(self, tmp_path: Path):
        config = _config(tmp_path, stuck_active_hours=24)

        assert ActiveTimeLimit().ceiling_minutes(config, 180) == 24 * 60

    @virtual_clock_test
    async def test_a_cancelled_caller_cancels_the_cell_it_was_awaiting(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(_works(active_hours=2))
        awaiting = asyncio.create_task(_await(ActiveTimeLimit(), workflow, _config(tmp_path)))
        await asyncio.sleep(_HOUR)

        awaiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await awaiting

        assert workflow.cancelled

    @pytest.mark.asyncio
    async def test_a_stuck_limit_shorter_than_productions_is_refused_at_use(
        self, tmp_path: Path,
    ):
        config = _config(tmp_path, stuck_active_hours=1.0)
        workflow = _ScriptedWorkflow(_works(active_hours=0))

        with pytest.raises(ValueError) as refused:
            await _await(ActiveTimeLimit(), workflow, config)

        message = str(refused.value)
        assert 'shadow_eval.stuck_active_hours=1.0' in message
        assert f'invocation_timeout={config.invocation_timeout}' in message


class TestWallClockLimit:
    @virtual_clock_test
    async def test_a_cell_past_its_wall_ceiling_times_out_even_while_waiting(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(
            _waits_then_works(SpanKind.VERIFY_SLOT_WAIT, waited_hours=30, active_hours=0),
            absorb_cancel=True,
        )

        outcome, ledger = await _await(WallClockLimit(), workflow, _config(tmp_path), timeout_minutes=45)

        assert outcome is EvalOutcome.TIMEOUT
        assert ledger.elapsed() == pytest.approx(45 * 60)

    @virtual_clock_test
    async def test_a_cell_inside_its_wall_ceiling_keeps_its_report_outcome(self, tmp_path: Path):
        workflow = _ScriptedWorkflow(_works(active_hours=0.5))

        outcome, _ = await _await(WallClockLimit(), workflow, _config(tmp_path), timeout_minutes=45)

        assert outcome is EvalOutcome.DONE

    def test_the_recorded_ceiling_is_the_wall_ceiling(self, tmp_path: Path):
        assert WallClockLimit().ceiling_minutes(_config(tmp_path), 45) == 45


def test_a_stuck_cell_is_excluded():
    assert EvalOutcome.STUCK in EXCLUDED_OUTCOMES
    assert is_excluded_outcome('stuck')
