"""A fused-memory tool reply carrying ``isError`` is a rejection, never a landed write.

FastMCP answers a pydantic ValidationError, or any ToolError raised outside a
tool body, with ``isError: True`` and plain prose rather than a JSON payload.
These tests drive a real ``Scheduler`` through its public ``mcp_session=``
seam with a session double that scripts the set_task_status and
set_task_claimant replies. The set_task_status tests also pin that only a
reply's structured ``error_type`` makes it a transient, retried rejection.
"""
from __future__ import annotations

import logging
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _orch_helpers import HermeticMcpSession
from _tool_reply_fixtures import (
    DONE_GATE_PAYLOAD,
    JSONRPC_ERROR_BODY,
    MESSAGELESS_TIMEOUT_PAYLOAD,
    TIMEOUT_ERROR_TEXT,
    VALIDATION_ERROR_TEXT,
    is_error_json_result,
    is_error_text_result,
    json_text_result,
)
from shared.task_statuses import TaskStatus
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import (
    DoneGateRejection,
    ProvenanceValidationRejection,
    Scheduler,
    SchedulerCallbacks,
    SetTaskStatusRejected,
)

SCHEDULER_LOGGER = 'orchestrator.scheduler'

HINTED_TIMEOUT_PAYLOAD = {
    'error': 'ensure_connected timed out',
    'error_type': 'TimeoutError',
    'hint': 'taskmaster child restarting',
}


class _ScriptedReplySession(HermeticMcpSession):
    """Answers scripted tools from a per-tool queue and records each call it serves.

    A scripted entry is either a CallToolResult, wrapped into a JSON-RPC body,
    or a whole JSON-RPC body (it carries ``jsonrpc``), returned verbatim. A call
    past the end of a tool's script fails the test at once: ``pytest.fail`` is a
    BaseException, so a retrying ``except Exception`` caller cannot absorb it.
    """

    def __init__(self, replies: dict[str, list[dict]]) -> None:
        super().__init__()
        self._replies = {name: list(queue) for name, queue in replies.items()}
        self.calls: list[tuple[str, dict]] = []

    def calls_to(self, name: str) -> list[dict]:
        return [arguments for called, arguments in self.calls if called == name]

    async def call_tool(
        self,
        name: str,
        arguments: dict,
        timeout: float = 30,
    ) -> dict:
        if name not in self._replies:
            return await super().call_tool(name, arguments, timeout=timeout)
        self.calls.append((name, arguments))
        if not self._replies[name]:
            pytest.fail(f'unexpected extra {name} call: {arguments!r}')
        reply = self._replies[name].pop(0)
        if 'jsonrpc' in reply:
            return reply
        return {'jsonrpc': '2.0', 'id': self._next_id(), 'result': reply}


def _scheduler(
    tmp_path: Path,
    session: _ScriptedReplySession,
    *,
    on_park_stop_trip: MagicMock | None = None,
) -> Scheduler:
    return Scheduler(
        OrchestratorConfig(
            project_root=tmp_path, park_stop_enabled=True, park_stop_parked_threshold=1,
        ),
        mcp_session=session,
        callbacks=SchedulerCallbacks(on_park_stop_trip=on_park_stop_trip),
    )


def _scheduler_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.levelno >= logging.WARNING and r.name == SCHEDULER_LOGGER
    ]


# --- Scheduler.set_task_status -------------------------------------------------


@pytest.mark.asyncio
async def test_is_error_blocked_write_raises_and_is_not_counted_as_parked(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession(
        {'set_task_status': [is_error_text_result(VALIDATION_ERROR_TEXT)]},
    )
    on_trip = MagicMock()
    scheduler = _scheduler(tmp_path, session, on_park_stop_trip=on_trip)

    with pytest.raises(SetTaskStatusRejected) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.BLOCKED)

    assert excinfo.value.error_code == 'IS_ERROR'
    assert '1 validation error' in excinfo.value.raw
    assert len(session.calls_to('set_task_status')) == 1
    assert scheduler.parked_window_churn_count == 0
    assert scheduler.is_paused is False
    on_trip.assert_not_called()


@pytest.mark.asyncio
async def test_json_rpc_error_blocked_write_raises_and_is_not_counted_as_parked(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession({'set_task_status': [JSONRPC_ERROR_BODY]})
    on_trip = MagicMock()
    scheduler = _scheduler(tmp_path, session, on_park_stop_trip=on_trip)

    with pytest.raises(SetTaskStatusRejected) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.BLOCKED)

    assert excinfo.value.error_code == 'JSON_RPC_ERROR'
    assert len(session.calls_to('set_task_status')) == 1
    assert scheduler.parked_window_churn_count == 0
    assert scheduler.is_paused is False
    on_trip.assert_not_called()


@pytest.mark.asyncio
async def test_landed_blocked_write_is_counted_and_reports_park_stop(tmp_path: Path) -> None:
    session = _ScriptedReplySession(
        {'set_task_status': [json_text_result({'id': '42', 'status': 'blocked'})]},
    )
    on_trip = MagicMock()
    scheduler = _scheduler(tmp_path, session, on_park_stop_trip=on_trip)

    await scheduler.set_task_status('42', TaskStatus.BLOCKED)

    assert scheduler.parked_window_churn_count == 1
    on_trip.assert_called_once_with(
        {'blocked_in_window': 1, 'window_secs': 3600.0, 'threshold': 1},
    )
    assert scheduler.is_paused is False
    assert scheduler.pause_class is None


@pytest.mark.asyncio
async def test_structured_done_gate_under_is_error_raises_done_gate_rejection(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession(
        {'set_task_status': [is_error_json_result(DONE_GATE_PAYLOAD)]},
    )
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(DoneGateRejection) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.PENDING)

    assert excinfo.value.missing_files == ['a.py']


@virtual_clock_test
async def test_is_error_prose_naming_a_timeout_is_rejected_without_retry(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession(
        {'set_task_status': [is_error_text_result(TIMEOUT_ERROR_TEXT)]},
    )
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(SetTaskStatusRejected) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.PENDING)

    assert excinfo.value.error_code == 'IS_ERROR'
    assert len(session.calls_to('set_task_status')) == 1


@virtual_clock_test
async def test_refusal_whose_hint_names_a_timeout_is_raised_without_retry(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession({'set_task_status': [json_text_result({
        'error': 'done_provenance_invalid',
        'hint': "commit lookup raised TimeoutError('git timed out')",
    })]})
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(ProvenanceValidationRejection):
        await scheduler.set_task_status('42', TaskStatus.DONE)

    assert len(session.calls_to('set_task_status')) == 1


@virtual_clock_test
async def test_structured_timeout_carrying_a_hint_is_retried_until_it_lands(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession({'set_task_status': [
        json_text_result(HINTED_TIMEOUT_PAYLOAD),
        json_text_result({'id': '42', 'status': 'pending'}),
    ]})
    scheduler = _scheduler(tmp_path, session)

    await scheduler.set_task_status('42', TaskStatus.PENDING)

    assert len(session.calls_to('set_task_status')) == 2


@virtual_clock_test
async def test_exhausted_transient_retries_name_the_error_type(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession(
        {'set_task_status': [json_text_result(HINTED_TIMEOUT_PAYLOAD)] * 40},
    )
    scheduler = _scheduler(tmp_path, session)

    with pytest.raises(RuntimeError) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.PENDING)

    assert 'TimeoutError' in str(excinfo.value)
    retry_lines = [
        r.getMessage() for r in caplog.records
        if r.name == SCHEDULER_LOGGER and r.levelno == logging.INFO
        and 'transient' in r.getMessage()
    ]
    assert len(retry_lines) == len(session.calls_to('set_task_status'))
    assert all('TimeoutError' in line for line in retry_lines)


@virtual_clock_test
async def test_timeout_without_a_message_is_retried_until_it_lands(tmp_path: Path) -> None:
    session = _ScriptedReplySession({'set_task_status': [
        json_text_result(MESSAGELESS_TIMEOUT_PAYLOAD),
        json_text_result({'id': '42', 'status': 'pending'}),
    ]})
    scheduler = _scheduler(tmp_path, session)

    await scheduler.set_task_status('42', TaskStatus.PENDING)

    assert len(session.calls_to('set_task_status')) == 2


@pytest.mark.asyncio
async def test_exception_without_a_message_on_a_blocked_write_raises_and_is_not_counted(
    tmp_path: Path,
) -> None:
    session = _ScriptedReplySession(
        {'set_task_status': [json_text_result({'error': '', 'error_type': 'ValueError'})]},
    )
    on_trip = MagicMock()
    scheduler = _scheduler(tmp_path, session, on_park_stop_trip=on_trip)

    with pytest.raises(SetTaskStatusRejected) as excinfo:
        await scheduler.set_task_status('42', TaskStatus.BLOCKED)

    assert 'ValueError' in excinfo.value.raw
    assert len(session.calls_to('set_task_status')) == 1
    assert scheduler.parked_window_churn_count == 0
    on_trip.assert_not_called()


# --- Scheduler.set_task_claimant -----------------------------------------------


@pytest.mark.asyncio
async def test_is_error_claimant_write_logs_one_rejection_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession(
        {'set_task_claimant': [is_error_text_result(VALIDATION_ERROR_TEXT)]},
    )
    scheduler = _scheduler(tmp_path, session)

    landed = await scheduler.set_task_claimant('42', heartbeat_at='2026-11-07T00:00:00+00:00')

    assert landed is False
    warnings = _scheduler_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert '42' in message
    assert '1 validation error' in message


@pytest.mark.asyncio
async def test_json_rpc_error_claimant_clear_logs_one_rejection_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession({'set_task_claimant': [JSONRPC_ERROR_BODY]})
    scheduler = _scheduler(tmp_path, session)

    landed = await scheduler.set_task_claimant('42', claimant_run_id=None, heartbeat_at=None)

    assert landed is False
    warnings = _scheduler_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert '42' in message
    assert 'Invalid params' in message


@pytest.mark.asyncio
async def test_landed_claimant_write_logs_no_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession({'set_task_claimant': [json_text_result({'id': '42'})]})
    scheduler = _scheduler(tmp_path, session)

    landed = await scheduler.set_task_claimant('42', heartbeat_at='2026-11-07T00:00:00+00:00')

    assert landed is True
    assert _scheduler_warnings(caplog) == []


# --- Scheduler.update_task -----------------------------------------------------


@pytest.mark.asyncio
async def test_json_rpc_error_metadata_update_fails_and_logs_code_and_message(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession({'update_task': [JSONRPC_ERROR_BODY]})
    scheduler = _scheduler(tmp_path, session)

    updated = await scheduler.update_task('42', {'k': 'v'}, metadata_mode='merge')

    assert updated is False
    assert len(session.calls_to('update_task')) == 1
    message = ' '.join(r.getMessage() for r in _scheduler_warnings(caplog))
    assert '-32602' in message
    assert 'Invalid params' in message


@pytest.mark.asyncio
async def test_refused_metadata_update_logs_the_error_type_beside_the_hint(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.ERROR, logger=SCHEDULER_LOGGER)
    session = _ScriptedReplySession({'update_task': [json_text_result({
        'error': 'orchestrator/x.py is outside the lock charter',
        'error_type': 'LockCharterViolation',
        'hint': 'add the module to metadata.modules',
    })]})
    scheduler = _scheduler(tmp_path, session)

    updated = await scheduler.update_task('42', {'k': 'v'}, metadata_mode='merge')

    assert updated is False
    message = ' '.join(r.getMessage() for r in _scheduler_warnings(caplog))
    assert 'LockCharterViolation' in message
    assert 'add the module to metadata.modules' in message
