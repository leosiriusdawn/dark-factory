"""Each cap-retry attempt carries exactly one verdict, and what each attempt records.

S20 η (task 9846): the slot classifies each attempt once (B6), every attempt
writes its own invocations row linked by one ``invocation_id``, with
``returned`` set only on the attempt whose result the caller got (B9). An
exact cap whose token resolves to no account, and a cap on an ungated call,
are waited out and re-dispatched like any other cap, the capped attempt's row
recording ``capped_reason='account'``: Leo's rule (2026-12-20) that an
invocation never ends on a cap supersedes S20 D4 and C7's ungated clause.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_test_helpers import make_gate, make_mock_cost_store, scripted_invoke

from shared.account_state import AccountLease, AccountPhase
from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.cost_store import CostStore
from shared.invocation_attempts import returned_attempt_sql_sync
from shared.invocation_outcome import classify_invocation
from shared.testing_resume_rejection import measured_resume_rejection

_CAP_TEXT = REAL_CLI_CAP_HIT_MESSAGES[0]
_SLEEP_PATCH = 'shared.cli_invoke.asyncio.sleep'


def _forged_lease() -> AccountLease:
    """A lease whose token resolves to no account in the gate: an unattributable cap."""
    return AccountLease(name='gone', token='fake-token-gone', generation=0)


async def test_an_unattributed_cap_is_waited_out_and_redispatched():
    """An exact cap the gate cannot attribute is waited out, not returned.

    Leo's rule (2026-12-20) supersedes S20 D4: the token resolves to no
    account (UNATTRIBUTED_CAP), so no account state changes; the loop cools
    down a pool cycle, as for a capped account, and re-dispatches through a
    fresh lease that can fail over. The capped attempt's row records
    the account cap and is not the returned one; both rows share one
    invocation_id, and both attempts' cost reaches the session tally.
    """
    gate = make_gate(['a', 'b'])
    cost_store = make_mock_cost_store()
    cli = scripted_invoke(
        AgentResult(success=False, output=_CAP_TEXT, session_id='sess-2', cost_usd=0.25, turns=1),
        AgentResult(success=True, output='done', cost_usd=1.23),
    )
    try:
        with (
            patch.object(gate, 'before_invoke', AsyncMock(return_value=_forged_lease())),
            patch(_SLEEP_PATCH, new_callable=AsyncMock) as sleep,
        ):
            result = await invoke_with_cap_retry(
                gate,
                'lbl',
                invoke_fn=cli,
                cost_store=cost_store,
                prompt='real task',
                resume_session_id='sess-crashed',
            )
        assert len(cli.calls) == 2
        assert cli.calls[0]['resume_session_id'] == 'sess-crashed'
        assert result.success is True
        sleep.assert_awaited_once()

        assert gate.cumulative_cost == pytest.approx(1.48)
        assert {a.name: a.phase for a in gate._accounts} == {
            'a': AccountPhase.AVAILABLE, 'b': AccountPhase.AVAILABLE,
        }
        first, second = (c.kwargs for c in cost_store.save_invocation.await_args_list)
        assert (first['capped'], first['capped_reason']) == (True, 'account')
        assert (first['attempt'], first['returned']) == (1, False)
        assert (second['attempt'], second['returned']) == (2, True)
        assert first['invocation_id'] == second['invocation_id']
    finally:
        await gate.shutdown()


# ── B6: one classification per attempt, by the slot ─────────────────────────
#
# B6 and B6b count classify_invocation calls by spying on the two module
# bindings, shared.usage_gate.classify_invocation (the slot's observe) and
# shared.cli_invoke.classify_invocation (the ungated executor). That pins
# where each module imports the classifier from, deliberately: "classified
# once, and by whom" has no observable effect a row, verdict or gate event
# would show. Moving either import breaks these tests, and that is the
# signal to move the spy too.


def _cap_rejected_success(costs: tuple[float, float, float] = (0.0, 0.0, 1.25)) -> scripted_invoke:
    """cap (resumable session) -> the resume is rejected -> a fresh success."""
    cap_cost, rejected_cost, ok_cost = costs
    rejected = measured_resume_rejection('sess-capped')
    rejected.cost_usd = rejected_cost
    return scripted_invoke(
        AgentResult(
            success=False, output=_CAP_TEXT, session_id='sess-capped',
            cost_usd=cap_cost, turns=1, model_id='claude-opus-5',
        ),
        rejected,
        AgentResult(
            success=True, output='done', session_id='sess-fresh',
            cost_usd=ok_cost, turns=3, model_id='claude-opus-5',
        ),
    )


async def test_b6_each_attempt_is_classified_once_by_the_slot():
    gate = make_gate(['a', 'b'])
    cli = _cap_rejected_success()
    try:
        with (
            patch(
                'shared.usage_gate.classify_invocation', wraps=classify_invocation,
            ) as gate_spy,
            patch(
                'shared.cli_invoke.classify_invocation', wraps=classify_invocation,
            ) as loop_spy,
            patch(_SLEEP_PATCH, new_callable=AsyncMock),
        ):
            result = await invoke_with_cap_retry(
                gate, 'b6', invoke_fn=cli, prompt='task', config_dir=None,
            )
        assert result.success is True
        assert len(cli.calls) == 3
        assert cli.calls[1]['resume_session_id'] == 'sess-capped'
        assert 'resume_session_id' not in cli.calls[2]
        assert (gate_spy.call_count, loop_spy.call_count) == (3, 0)
    finally:
        await gate.shutdown()


# ── B9: one row per attempt, one invocation ─────────────────────────────────


def _invocation_rows(db_path: Path) -> list[sqlite3.Row]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute('SELECT * FROM invocations ORDER BY attempt').fetchall()
    finally:
        conn.close()


def _returned_invocations(db_path: Path) -> int:
    conn = sqlite3.connect(db_path)
    try:
        predicate = returned_attempt_sql_sync(conn)
        return conn.execute(f'SELECT COUNT(*) FROM invocations WHERE {predicate}').fetchone()[0]
    finally:
        conn.close()


async def _run_b9(tmp_path: Path, costs: tuple[float, float, float]) -> tuple[Path, float]:
    db_path = tmp_path / 'runs.db'
    gate = make_gate(['a', 'b'])
    try:
        async with CostStore(db_path) as store:
            with patch(_SLEEP_PATCH, new_callable=AsyncMock):
                result = await invoke_with_cap_retry(
                    gate, 'b9', invoke_fn=_cap_rejected_success(costs), prompt='task',
                    config_dir=None, cost_store=store, run_id='run-1', task_id='42',
                    project_id='proj', role='implementer', model='opus',
                )
        assert result.success is True
        return db_path, gate.cumulative_cost
    finally:
        await gate.shutdown()


async def test_b9_every_attempt_writes_a_row_and_one_is_returned(tmp_path):
    db_path, cumulative = await _run_b9(tmp_path, (0.0, 0.0, 1.25))
    rows = _invocation_rows(db_path)

    assert len(rows) == 3
    assert len({r['invocation_id'] for r in rows}) == 1
    assert rows[0]['invocation_id']
    assert [r['attempt'] for r in rows] == [1, 2, 3]
    assert [r['returned'] for r in rows] == [0, 0, 1]
    assert sum(r['cost_usd'] for r in rows) == pytest.approx(1.25)
    assert _returned_invocations(db_path) == 1
    assert cumulative == pytest.approx(1.25)


async def test_b9_discarded_attempts_cost_reaches_the_session_budget(tmp_path):
    db_path, cumulative = await _run_b9(tmp_path, (0.4, 0.0, 1.25))
    assert sum(r['cost_usd'] for r in _invocation_rows(db_path)) == pytest.approx(1.65)
    assert cumulative == pytest.approx(1.65)


async def test_per_attempt_rows_carry_their_own_attempt(tmp_path):
    db_path, _ = await _run_b9(tmp_path, (0.4, 0.0, 1.25))
    capped, rejected, served = _invocation_rows(db_path)

    for row in (capped, rejected, served):
        assert row['started_at'] and row['completed_at']
        assert row['started_at'] <= row['completed_at']
        assert (row['model'], row['role'], row['task_id']) == ('opus', 'implementer', '42')
    assert capped['completed_at'] <= served['started_at']
    assert (capped['capped'], capped['capped_reason']) == (1, 'account')
    assert (capped['account_name'], served['account_name']) == ('a', 'b')
    assert capped['session_id'] == 'sess-capped'
    assert capped['model_id'] == 'claude-opus-5'
    assert (capped['resumed'], rejected['resumed'], served['resumed']) == (0, 1, 0)
    assert (rejected['capped'], rejected['capped_reason']) == (0, None)
    assert (served['capped'], served['capped_reason']) == (0, None)
    assert served['session_id'] == 'sess-fresh'


async def test_a_returned_budget_abort_records_its_ceiling(tmp_path):
    gate = make_gate(['a'])
    db_path = tmp_path / 'runs.db'
    aborted = AgentResult(
        success=False, output='', subtype='error_max_budget_usd', cost_usd=2.0, turns=4,
    )
    try:
        async with CostStore(db_path) as store:
            with patch(_SLEEP_PATCH, new_callable=AsyncMock) as sleep:
                result = await invoke_with_cap_retry(
                    gate, 'budget', invoke_fn=scripted_invoke(aborted), prompt='task',
                    cost_store=store, run_id='run-1', max_budget_usd=2.0,
                )
        sleep.assert_not_awaited()
    finally:
        await gate.shutdown()
    assert result.success is False
    (row,) = _invocation_rows(db_path)
    assert (row['capped'], row['capped_reason'], row['returned']) == (1, 'budget', 1)
    assert row['invocation_id']


# ── B6b: the ungated path runs the same executor ────────────────────────────


def _cli_rejected() -> AgentResult:
    """A pre-turn CLI rejection: no prompt reached the CLI, nothing was billed."""
    return AgentResult(
        success=False,
        output='',
        subtype='error_cli_input_rejected',
        stderr=(
            'Error: Input must be provided either through stdin or as a prompt '
            'argument when using --print\n'
        ),
        turns=0,
        cost_usd=0.0,
        duration_ms=2_100,
    )


async def test_b6b_ungated_attempts_are_classified_once_each_by_the_loop(tmp_path):
    db_path = tmp_path / 'runs.db'
    cli = scripted_invoke(_cli_rejected(), AgentResult(success=True, output='done', cost_usd=0.3))
    async with CostStore(db_path) as store:
        with (
            patch(
                'shared.usage_gate.classify_invocation', wraps=classify_invocation,
            ) as gate_spy,
            patch(
                'shared.cli_invoke.classify_invocation', wraps=classify_invocation,
            ) as loop_spy,
        ):
            result = await invoke_with_cap_retry(
                None, 'b6b', invoke_fn=cli, prompt='the task',
                cost_store=store, run_id='run-1',
            )

    assert result.success is True
    assert (gate_spy.call_count, loop_spy.call_count) == (0, 2)
    assert len(cli.calls) == 2
    assert cli.calls[1]['prompt'] == 'the task'
    assert 'resume_session_id' not in cli.calls[1]
    rows = _invocation_rows(db_path)
    assert len({r['invocation_id'] for r in rows}) == 1
    assert rows[0]['invocation_id']
    assert [r['attempt'] for r in rows] == [1, 2]
    assert [r['returned'] for r in rows] == [0, 1]


async def test_b6b_ungated_rejected_resume_retries_fresh():
    """C7 rows 4/8/9 apply ungated: a resume the CLI refused retries fresh."""
    cli = scripted_invoke(
        measured_resume_rejection('sess-crashed'),
        AgentResult(success=True, output='done', cost_usd=0.3),
    )
    result = await invoke_with_cap_retry(
        None, 'b6b-resume', invoke_fn=cli, prompt='the task',
        resume_session_id='sess-crashed',
    )

    assert result.success is True
    assert len(cli.calls) == 2
    assert cli.calls[0]['resume_session_id'] == 'sess-crashed'
    assert 'resume_session_id' not in cli.calls[1]
    assert cli.calls[1]['prompt'] == 'the task'
    assert result.resume_fallbacks == 1
    assert result.resume_fallback_session_ids == ('sess-crashed',)


async def test_b6b_an_ungated_cap_is_waited_out_with_an_account_row():
    """Ungated, a cap is waited out and re-dispatched (Leo's rule 2026-12-20, superseding C7)."""
    cost_store = make_mock_cost_store()
    cli = scripted_invoke(
        AgentResult(success=False, output=_CAP_TEXT, cost_usd=0.2, turns=1),
        AgentResult(success=True, output='done', cost_usd=0.3),
    )
    with patch(_SLEEP_PATCH, new_callable=AsyncMock) as sleep:
        result = await invoke_with_cap_retry(
            None, 'b6b-cap', invoke_fn=cli, prompt='the task', cost_store=cost_store,
        )

    assert result.success is True
    assert len(cli.calls) == 2
    sleep.assert_awaited_once()
    first, second = (c.kwargs for c in cost_store.save_invocation.await_args_list)
    assert (first['capped'], first['capped_reason']) == (True, 'account')
    assert (first['attempt'], first['returned']) == (1, False)
    assert (second['attempt'], second['returned']) == (2, True)
    assert first['invocation_id'] == second['invocation_id']
