"""Scheduler.amend_task_text: the compare-and-swap task-text write (task 4560).

It carries a composed description (and optionally a title) with a metadata
merge and the fingerprint of the text the caller composed against, so
fused-memory's update_task refuses the write when that text changed since.
"""
from __future__ import annotations

import json
from typing import Any

import pytest
from _workflow_helpers import FakeScheduler

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler, SchedulerFacade

_RECORD = {'premise_correction': {'corrections': [{'premise': 'P'}]}}


def _text_reply(payload: dict) -> dict:
    return {
        'jsonrpc': '2.0',
        'id': 1,
        'result': {'content': [{'type': 'text', 'text': json.dumps(payload)}]},
    }


_SUCCESS = _text_reply({'id': '7', 'title': 'T', 'description': 'D'})


def _stale_rejection() -> dict:
    payload = {
        'error': 'the task text changed since expected_text_fp was read',
        'error_type': 'TaskTextBaseStale',
    }
    return {
        'result': {
            'structuredContent': payload,
            'content': [{'type': 'text', 'text': json.dumps(payload)}],
        },
    }


class _RecordingSession:
    def __init__(self, reply: dict | None = None, error: Exception | None = None) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._reply = _SUCCESS if reply is None else reply
        self._error = error

    async def call_tool(self, name: str, arguments: dict, *, timeout: float = 15.0) -> dict:
        self.calls.append((name, arguments))
        if self._error is not None:
            raise self._error
        return self._reply


_CONFIG = OrchestratorConfig()


def _scheduler(session: _RecordingSession) -> Scheduler:
    scheduler = Scheduler(_CONFIG, mcp_session=session)
    scheduler.finish_startup()
    return scheduler


async def _amend(scheduler: Scheduler, *, title: str | None = 'T') -> bool:
    return await scheduler.amend_task_text(
        '7', description='D', title=title, metadata=_RECORD, expected_text_fp='tfp:x',
    )


@pytest.mark.asyncio
async def test_one_update_task_call_carries_the_text_the_merge_and_the_token():
    session = _RecordingSession()
    scheduler = _scheduler(session)

    assert await _amend(scheduler) is True

    [(name, arguments)] = session.calls
    assert name == 'update_task'
    sent: dict[str, Any] = dict(arguments)
    assert json.loads(sent.pop('metadata')) == _RECORD
    assert sent == {
        'id': '7',
        'project_root': str(_CONFIG.project_root),
        'description': 'D',
        'title': 'T',
        'metadata_mode': 'merge',
        'expected_text_fp': 'tfp:x',
    }


@pytest.mark.asyncio
async def test_no_title_sends_no_title_key():
    session = _RecordingSession()

    assert await _amend(_scheduler(session), title=None) is True

    [(_, arguments)] = session.calls
    assert 'title' not in arguments
    assert 'append' not in arguments


@pytest.mark.asyncio
async def test_a_stale_text_rejection_returns_false():
    session = _RecordingSession(reply=_stale_rejection())

    assert await _amend(_scheduler(session)) is False


@pytest.mark.asyncio
async def test_a_transport_failure_returns_false_rather_than_raising():
    session = _RecordingSession(error=ConnectionError('fused-memory is down'))

    assert await _amend(_scheduler(session)) is False


def test_the_fake_scheduler_still_conforms_to_the_facade():
    assert isinstance(FakeScheduler(), SchedulerFacade)


@pytest.mark.asyncio
async def test_the_fake_scheduler_records_the_amendment_and_persists_nothing():
    fake = FakeScheduler()

    ok = await fake.amend_task_text(
        '7', description='D', title=None, metadata=_RECORD, expected_text_fp='tfp:x',
    )

    assert ok is True
    assert fake.amend_task_text_calls == [{
        'task_id': '7',
        'description': 'D',
        'title': None,
        'metadata': _RECORD,
        'expected_text_fp': 'tfp:x',
    }]
