"""What the retry loop does for an attempt another machine ran.

The machine of the attempt is the business of ``invoke_fn``. The loop owes its
caller two things in return: the attempt's receipt in its cost row, and word of
what became of each attempt, because nobody else knows that one was discarded.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _usage_gate_test_helpers import (
    cap_banner,
    cap_result,
    make_gate,
    ok_result,
    scripted_invoke,
)

from shared.cli_invoke import AllAccountsCappedException, RetryClock, invoke_with_cap_retry
from shared.cli_result import AgentResult, RemoteAttempt
from shared.cost_store import CostStore


def _remotely(result: AgentResult, number: int) -> AgentResult:
    return dataclasses.replace(result, remote_attempt=RemoteAttempt(f'request-{number}', 'box'))


_CAPPED = _remotely(cap_result(cap_banner()), 1)
_ANSWERED = _remotely(ok_result(), 2)


@dataclass
class _Caller:
    """A caller of the loop that writes down what it is told and when."""

    store: CostStore
    happened: list[object] = field(default_factory=list)
    on_decided: Callable[[], None] = lambda: None

    async def decided(self, result: AgentResult, returned: bool) -> None:
        assert result.remote_attempt is not None
        request = result.remote_attempt.request_id
        charged = await self.store.attempt_is_charged(request)
        self.happened.append((request, returned, 'charged' if charged else 'not charged'))
        self.on_decided()

    async def _sleep(self, seconds: float) -> None:
        self.happened.append('slept')

    async def invoke(self, *results: AgentResult, **options) -> AgentResult:
        return await invoke_with_cap_retry(
            make_gate(['a', 'b']), 'Task 7 [reviewer]',
            invoke_fn=scripted_invoke(*results),
            cost_store=self.store, run_id='run-1', task_id='7', project_id='p', role='reviewer',
            clock=RetryClock(monotonic=time.monotonic, sleep=self._sleep),
            on_attempt_decided=self.decided,
            prompt='review', model='opus',
            **options,
        )

    async def rows(self) -> list[tuple[str | None, int]]:
        rows = await self.store._require_conn().execute_fetchall(
            'SELECT attempt_request_id, returned FROM invocations ORDER BY id'
        )
        return [tuple(row) for row in rows]


@pytest.fixture
async def caller(tmp_path: Path) -> AsyncIterator[_Caller]:
    async with CostStore(tmp_path / 'runs.db') as store:
        yield _Caller(store)


class TestReceipt:
    async def test_the_row_of_a_remote_attempt_names_its_request(self, caller: _Caller):
        await caller.invoke(_ANSWERED)

        assert await caller.rows() == [('request-2', 1)]

    async def test_the_row_of_a_run_here_names_none(self, caller: _Caller):
        await invoke_with_cap_retry(
            None, 'Task 7 [reviewer]', invoke_fn=scripted_invoke(ok_result()),
            cost_store=caller.store, run_id='run-1', project_id='p', role='reviewer',
            prompt='review', model='opus',
        )

        assert await caller.rows() == [(None, 1)]


class TestWhatTheCallerIsTold:
    async def test_every_attempt_is_reported_once_it_is_decided(self, caller: _Caller):
        result = await caller.invoke(_CAPPED, _ANSWERED)

        assert result.remote_attempt == RemoteAttempt('request-2', 'box')
        assert caller.happened == [
            ('request-1', False, 'charged'), 'slept', ('request-2', True, 'charged'),
        ]

    async def test_each_reported_result_names_the_account_it_ran_on(self):
        told: list[tuple[bool, str]] = []

        async def decided(result: AgentResult, returned: bool) -> None:
            told.append((returned, result.account_name))

        await invoke_with_cap_retry(
            make_gate(['a', 'b']), 'Task 7 [reviewer]', invoke_fn=scripted_invoke(cap_result(cap_banner()), ok_result()),
            clock=RetryClock(monotonic=time.monotonic, sleep=lambda seconds: asyncio.sleep(0)),
            on_attempt_decided=decided, prompt='review', model='opus',
        )

        assert told == [(False, 'a'), (True, 'b')]

    async def test_the_last_attempt_is_reported_before_the_loop_gives_up(self, caller: _Caller):
        with pytest.raises(AllAccountsCappedException):
            await caller.invoke(_CAPPED, max_cap_retries=0)

        assert caller.happened == [('request-1', False, 'charged')]

    async def test_a_failing_listener_changes_nothing(
        self, caller: _Caller, caplog: pytest.LogCaptureFixture,
    ):
        def fail() -> None:
            raise RuntimeError('the journal is gone')
        caller.on_decided = fail

        with caplog.at_level(logging.WARNING):
            result = await caller.invoke(_CAPPED, _ANSWERED)

        assert result.success
        assert await caller.rows() == [('request-1', 0), ('request-2', 1)]
        assert 'the journal is gone' in caplog.text

    async def test_a_cancelled_listener_cancels_the_loop(self, caller: _Caller):
        def cancel() -> None:
            raise asyncio.CancelledError
        caller.on_decided = cancel

        with pytest.raises(asyncio.CancelledError):
            await caller.invoke(_CAPPED, _ANSWERED)

        assert caller.happened == [('request-1', False, 'charged')]

    async def test_an_attempt_without_a_result_is_neither_reported_nor_retried(
        self, caller: _Caller,
    ):
        class Unresolved(Exception):
            pass
        calls: list[dict] = []

        async def lost(**kwargs) -> AgentResult:
            calls.append(kwargs)
            raise Unresolved

        with pytest.raises(Unresolved):
            await invoke_with_cap_retry(
                make_gate(['a', 'b']), 'Task 7 [reviewer]', invoke_fn=lost,
                on_attempt_decided=caller.decided, prompt='review', model='opus',
            )

        assert len(calls) == 1
        assert caller.happened == []

    async def test_the_listener_is_not_handed_to_the_invocation(self, caller: _Caller):
        invoke = scripted_invoke(_ANSWERED)

        await invoke_with_cap_retry(
            None, 'Task 7 [reviewer]', invoke_fn=invoke,
            on_attempt_decided=caller.decided, prompt='review', model='opus',
        )

        assert 'on_attempt_decided' not in invoke.calls[0]


class TestAccountNameOf:
    async def test_it_names_the_account_of_a_token(self):
        gate = make_gate(['a', 'b'])

        assert gate.account_name_of('fake-token-b') == 'b'

    @pytest.mark.parametrize('token', [None, 'fake-token-of-nobody'])
    async def test_it_names_no_account_for_a_token_of_none(self, token: str | None):
        assert make_gate(['a', 'b']).account_name_of(token) == ''
