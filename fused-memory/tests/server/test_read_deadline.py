"""Tests for fused_memory.server.read_deadline: a read deadline that answers with where the read stalled."""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable

import pytest

from fused_memory.config.schema import ServerConfig
from fused_memory.server.read_deadline import ReadDeadline, ReadDeadlineExceeded
from fused_memory.utils.stage_trace import mark_stage


async def stall_forever() -> None:
    await asyncio.Event().wait()


async def exceeded_by(
    deadline: ReadDeadline, body: Callable[[], Awaitable[None]],
) -> ReadDeadlineExceeded:
    with pytest.raises(ReadDeadlineExceeded) as raised:
        async with deadline.scope('get_task'):
            await body()
    return raised.value


@pytest.mark.asyncio
async def test_a_body_that_finishes_inside_the_deadline_completes_normally():
    reads = []
    async with ReadDeadline(deadline_s=1.0, retry_after_s=2.0).scope('get_task'):
        reads.append('task')
    assert reads == ['task']


@pytest.mark.timing(
    reason='the read deadline expiring on the real loop clock is the behaviour under test',
)
class TestDeadlineExpiry:
    """A body still running at the deadline is answered with where it stood at that moment."""

    @pytest.mark.asyncio
    async def test_a_stalled_stage_answers_with_a_structured_read_deadline_exceeded(self):
        async def body() -> None:
            with mark_stage('task_store.read_row'):
                await stall_forever()

        exceeded = await exceeded_by(ReadDeadline(deadline_s=0.05, retry_after_s=2.0), body)

        assert isinstance(exceeded, TimeoutError)
        reply = exceeded.to_error_dict()
        assert reply['error_type'] == 'ReadDeadlineExceeded'
        assert reply['operation'] == 'get_task'
        assert reply['stage'] == 'task_store.read_row'
        assert reply['deadline_s'] == 0.05
        assert reply['elapsed_s'] >= reply['deadline_s']
        assert reply['retry_safe'] is True
        assert reply['retry_after_s'] == 2.0
        assert reply['completed_stages'] == []
        assert isinstance(reply['load']['asyncio_tasks'], int)
        assert isinstance(reply['load']['threads'], int)
        assert isinstance(reply['error'], str)
        for named in ('get_task', '0.05', 'task_store.read_row'):
            assert named in reply['error']

    @pytest.mark.asyncio
    async def test_stages_completed_before_the_stall_are_listed_in_order_apart_from_the_stalled_one(self):
        async def body() -> None:
            with mark_stage('resolve_project_root'):
                pass
            with mark_stage('task_store'):
                with mark_stage('task_store.connect'):
                    pass
                with mark_stage('task_store.read_row'):
                    await stall_forever()

        reply = (await exceeded_by(ReadDeadline(deadline_s=0.05, retry_after_s=2.0), body)).to_error_dict()

        assert reply['stage'] == 'task_store.read_row'
        assert [done['stage'] for done in reply['completed_stages']] == [
            'resolve_project_root', 'task_store.connect',
        ]
        assert all(done['seconds'] >= 0 for done in reply['completed_stages'])

    @pytest.mark.asyncio
    async def test_a_loop_blocked_past_the_deadline_shows_as_loop_overshoot(self):
        async def body() -> None:
            time.sleep(0.04)
            await stall_forever()

        reply = (await exceeded_by(ReadDeadline(deadline_s=0.001, retry_after_s=1.0), body)).to_error_dict()

        assert reply['loop_overshoot_s'] >= 0.03


@pytest.mark.asyncio
async def test_an_exception_raised_inside_the_deadline_propagates_unchanged():
    boom = ValueError('not a deadline')
    with pytest.raises(ValueError) as raised:
        async with ReadDeadline(deadline_s=1.0, retry_after_s=1.0).scope('get_task'):
            raise boom
    assert raised.value is boom


@pytest.mark.parametrize(('field', 'value'), [('deadline_s', 0), ('retry_after_s', -1)])
def test_a_non_positive_field_is_refused_naming_the_field_and_value(field, value):
    valid = {'deadline_s': 1.0, 'retry_after_s': 1.0}
    with pytest.raises(ValueError) as raised:
        ReadDeadline(**{**valid, field: value})
    message = str(raised.value)
    assert field in message
    assert repr(value) in message


def test_from_config_takes_both_numbers_from_the_server_config():
    deadline = ReadDeadline.from_config(
        ServerConfig(read_deadline_seconds=12.5, read_retry_after_seconds=3.0),
    )
    assert deadline.deadline_s == 12.5
    assert deadline.retry_after_s == 3.0
