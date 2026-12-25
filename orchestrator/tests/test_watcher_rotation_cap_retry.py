"""The escalation-watcher-auto rotation's dispatch through invoke_with_cap_retry:
its cap-hit policy (task 4837), its cost capture (task 4001) and its
transcript scope (task 3986).

A rotation is a stateless triage loop over a queue it re-reads every cycle,
so a capped rotation must retry FRESH: its own prompt and charter, never a
``--resume`` carrying only a continuation prompt.  The rotation takes the
shared default cap patience: a cap storm is waited out inside one call, and
the supervisor sees ``AllAccountsCappedException`` only once that patience is
spent.  Every dispatched attempt, superseded or raising,
reaches the cost total the watcher daily ceiling reads.  Driven through
``Harness._run_watcher_rotation`` with the real ``invoke_with_cap_retry``.
"""

from __future__ import annotations

import uuid
from collections import deque
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _orch_helpers import _init_harness_state_for_test
from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_result import AgentResult
from shared.config_dir import CONFIG_DIR_PREFIX
from shared.cost_store import CostStore
from shared.project_layout import orchestrator_data_dir
from shared.testing import make_gate_mock
from shared.usage_gate import AccountVerdict

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness

_INVOKE_PATCH = 'orchestrator.harness.invoke_agent'
_SLEEP_PATCH = 'shared.cli_invoke.asyncio.sleep'


def _rotation_harness(tmp_path: Path, gate: MagicMock) -> Harness:
    h = Harness.__new__(Harness)
    _init_harness_state_for_test(h)
    h.config = OrchestratorConfig(project_root=tmp_path)
    h._watcher_supervisor_task = None
    h._watcher_unclean_exits = deque()
    h.usage_gate = gate
    h.cost_store = MagicMock(save_invocation=AsyncMock())
    h._run_id = 'run-cap-policy'
    h.mcp = MagicMock()
    h.mcp.mcp_config_json.return_value = {'mcp': 'sentinel'}
    return h


def _capped(session_id: str) -> AgentResult:
    return AgentResult(success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], cost_usd=0.5, session_id=session_id)


class TestWatcherRotationCapPolicy:
    @pytest.mark.asyncio
    async def test_capped_rotation_retries_fresh_not_resumed(self, tmp_path: Path) -> None:
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        h = _rotation_harness(tmp_path, gate)
        digest = AgentResult(
            success=True, output='digest', cost_usd=0.5, turns=3, duration_ms=9000,
        )

        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock,
                  side_effect=[_capped('sess-w'), digest]) as invoke_agent,
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await h._run_watcher_rotation()

        first, retry = (c.kwargs for c in invoke_agent.call_args_list)
        assert 'ROTATION_ESCALATIONS=' in first['prompt']
        assert 'resume_session_id' not in retry
        assert retry['prompt'] == first['prompt']
        assert retry['system_prompt'] == first['system_prompt']

    @pytest.mark.asyncio
    async def test_a_cap_storm_past_sixteen_hits_is_waited_out(self, tmp_path: Path) -> None:
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED] * 17 + [AccountVerdict.SERVED],
        )
        h = _rotation_harness(tmp_path, gate)
        digest = AgentResult(
            success=True, output='digest', cost_usd=0.5, turns=3, duration_ms=9000,
        )

        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock,
                  side_effect=[_capped(f'sess-{i}') for i in range(17)] + [digest],
                  ) as invoke_agent,
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            result = await h._run_watcher_rotation()

        assert result.success
        assert result.output == 'digest'
        assert invoke_agent.await_count == 18



async def _watcher_spend(
    tmp_path: Path,
    gate: MagicMock,
    results: list[AgentResult | BaseException],
    *,
    raises: type[BaseException] | None = None,
) -> float:
    """Run one rotation against a real runs.db and return the watcher total
    ``CostStore.cost_totals_in_window`` reports, the figure
    ``Harness._trailing_24h_watcher_spend`` returns and
    ``Harness._hold_rotations_for_cost_ceiling`` compares with the watcher ceiling."""
    h = _rotation_harness(tmp_path, gate)
    store = CostStore(tmp_path / 'runs.db')
    await store.open()
    h.cost_store = store
    try:
        start_iso = datetime.now(UTC).isoformat()
        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock, side_effect=results),
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
            pytest.raises(raises) if raises else nullcontext(),
        ):
            await h._run_watcher_rotation()
        end_iso = datetime.now(UTC).isoformat()
        _, watcher = await store.cost_totals_in_window(start_iso, end_iso)
    finally:
        await store.close()
    return watcher


class TestWatcherRotationCostCapture:
    @pytest.mark.asyncio
    async def test_superseded_capped_attempt_counts_toward_the_ceiling(
        self, tmp_path: Path,
    ) -> None:
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        digest = AgentResult(
            success=True, output='digest', cost_usd=0.5, turns=3, duration_ms=9000,
        )

        watcher = await _watcher_spend(tmp_path, gate, [_capped('sess-w'), digest])

        assert watcher == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_a_rotation_that_raises_after_capped_attempts_counts_each_of_them(
        self, tmp_path: Path,
    ) -> None:
        """Every capped attempt's row is written before its wait, so a rotation
        that later raises still counts them toward the watcher ceiling."""
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED] * 3,
        )
        results = [
            _capped('sess-0'), _capped('sess-1'), _capped('sess-2'),
            RuntimeError('subprocess crashed'),
        ]

        watcher = await _watcher_spend(tmp_path, gate, results, raises=RuntimeError)

        assert watcher == pytest.approx(1.5)


class TestWatcherRotationTranscriptScope:
    """A rotation runs with a durable config_dir and a pre-allocated session_id,
    so its transcript is read and stays addressable by the row's session_id."""

    @pytest.mark.asyncio
    async def test_rotation_dispatches_with_durable_config_dir_and_session_id(
        self, tmp_path: Path,
    ) -> None:
        gate = make_gate_mock(
            account_count=2, verdicts=[AccountVerdict.SERVED],
        )
        h = _rotation_harness(tmp_path, gate)
        digest = AgentResult(success=True, output='digest', cost_usd=0.5)

        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock, return_value=digest) as invoke_agent,
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await h._run_watcher_rotation()

        kw = invoke_agent.call_args.kwargs
        assert kw['config_dir'] == (
            orchestrator_data_dir(tmp_path) / f'{CONFIG_DIR_PREFIX}escalation-watcher-auto'
        )
        uuid.UUID(kw['session_id'])

    @pytest.mark.asyncio
    async def test_fresh_retry_gets_a_new_session_id(self, tmp_path: Path) -> None:
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        h = _rotation_harness(tmp_path, gate)
        digest = AgentResult(success=True, output='digest', cost_usd=0.5)

        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock,
                  side_effect=[_capped('sess-w'), digest]) as invoke_agent,
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await h._run_watcher_rotation()

        first, retry = (c.kwargs for c in invoke_agent.call_args_list)
        assert 'resume_session_id' not in retry
        assert uuid.UUID(retry['session_id']) != uuid.UUID(first['session_id'])

    @pytest.mark.asyncio
    async def test_each_row_records_its_own_attempts_session(self, tmp_path: Path) -> None:
        gate = make_gate_mock(
            account_count=2,
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        h = _rotation_harness(tmp_path, gate)
        save_invocation = AsyncMock()
        h.cost_store = MagicMock(save_invocation=save_invocation)
        digest = AgentResult(
            success=True, output='digest', cost_usd=0.5, session_id='sess-done',
        )

        with (
            patch(_INVOKE_PATCH, new_callable=AsyncMock,
                  side_effect=[_capped('sess-w'), digest]),
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            await h._run_watcher_rotation()

        rows = [c.kwargs['session_id'] for c in save_invocation.call_args_list]
        assert rows == ['sess-w', 'sess-done']
