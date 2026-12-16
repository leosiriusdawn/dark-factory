"""``run_cli_subprocess``'s MCP watch: a required server this process failed to connect ends the run.

The real watchdog runs over a real tmp config dir. Records that belong to THIS
process are stamped an hour in the future (so they sit after its spawn
whatever the clock does), and an earlier process's records an hour in the
past: a resumed session appends to the transcript the earlier process wrote,
and only this process's delta may decide. Record shapes: ``_deferred_tools_delta``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _deferred_tools_delta import assistant, delta, failed_entry, user
from _watchdog_fakes import make_watchdog_proc

from shared.cli_invoke import TranscriptWatch, read_transcript_records, run_cli_subprocess
from shared.cli_result import SubprocessResult
from shared.mcp_connect_status import FailedMcpServer

pytestmark = pytest.mark.medium

_SESSION_ID = '5020d28c-0000-4000-8000-000000000014'
_REQUIRED = frozenset({'plan-tools'})
_PLAN_TOOL = 'mcp__plan-tools__create_plan'
_LONG_SECS = 30.0
_SHORT_CEILING_SECS = 0.3
_PLAN_TOOLS_TIMEOUT = FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT')


def _this_process(offset_secs: float = 0.0) -> datetime:
    return datetime.now(UTC) + timedelta(hours=1, seconds=offset_secs)


def _earlier_process(offset_secs: float = 0.0) -> datetime:
    return datetime.now(UTC) - timedelta(hours=1) + timedelta(seconds=offset_secs)


def _write_transcript(config_dir: Path, records: list[dict]) -> None:
    project = config_dir / 'projects' / '-tmp-worktree'
    project.mkdir(parents=True, exist_ok=True)
    (project / f'{_SESSION_ID}.jsonl').write_text(
        ''.join(json.dumps(record) + '\n' for record in records)
    )


def _resumed_history() -> list[dict]:
    """An earlier process that failed plan-tools, then worked for a while."""
    return [
        user(_earlier_process(0)),
        delta(
            timestamp=_earlier_process(25),
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
        assistant(_earlier_process(40)),
        user(_earlier_process(41)),
        assistant(_earlier_process(60)),
    ]


async def _watch(
    tmp_path: Path,
    records: list[dict],
    *,
    timeout_seconds: float = _LONG_SECS,
    startup_grace_secs: float = _LONG_SECS,
    required_mcp_servers: frozenset[str] | None = _REQUIRED,
    proc: MagicMock | None = None,
) -> SubprocessResult:
    config_dir = tmp_path / 'cfg'
    _write_transcript(config_dir, records)
    child = proc if proc is not None else make_watchdog_proc()
    watch_kwargs = {} if required_mcp_servers is None else {'required_mcp_servers': required_mcp_servers}
    with (
        patch('shared.cli_invoke.asyncio.create_subprocess_exec', AsyncMock(return_value=child)),
        patch('shared.cli_invoke.terminate_process_group', AsyncMock()),
        patch('shared.cli_invoke.snapshot_process_group', return_value=''),
        patch('shared.cli_invoke._WATCHDOG_POLL_SECS', 0.02),
    ):
        return await run_cli_subprocess(
            ['fake'], cwd=tmp_path, env={},
            backend='claude', model='opus', timeout_seconds=timeout_seconds,
            transcript=TranscriptWatch(
                session_id=_SESSION_ID,
                config_dir=config_dir,
                startup_grace_secs=startup_grace_secs,
                **watch_kwargs,
            ),
        )


def _first_start_failing() -> list[dict]:
    return [
        user(_this_process(0)),
        delta(timestamp=_this_process(25), failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')]),
    ]


@pytest.mark.parametrize('flush', [None, (b'{"type":"result"}', b'cli tail')], ids=['sigkill', 'sigterm-flush'])
async def test_a_first_start_failing_a_required_server_is_killed(
    tmp_path: Path, flush: tuple[bytes, bytes] | None,
) -> None:
    result = await _watch(tmp_path, _first_start_failing(), proc=make_watchdog_proc(flush=flush))

    assert result.failed_mcp_servers == (_PLAN_TOOLS_TIMEOUT,)
    assert result.timed_out is False
    assert 'mcp_connect_failed' in result.stderr
    assert 'plan-tools' in result.stderr
    if flush is None:
        assert result.stdout == ''
        assert result.stderr.startswith('Process killed after')
    else:
        assert result.stdout == '{"type":"result"}'
        assert result.stderr.startswith('Process terminated after')
        assert result.stderr.endswith('; cli tail')


async def test_an_optional_server_failure_is_not_killed(tmp_path: Path) -> None:
    records = [
        user(_this_process(0)),
        delta(
            timestamp=_this_process(25),
            added=[_PLAN_TOOL],
            failed=[failed_entry('reify-debug', 'ECONNREFUSED', will_retry='on_reach')],
        ),
    ]

    result = await _watch(tmp_path, records, timeout_seconds=_SHORT_CEILING_SECS)

    assert 'role_ceiling' in result.stderr
    assert result.failed_mcp_servers == ()
    assert result.timed_out is True


async def test_a_resume_without_its_own_delta_is_not_killed(tmp_path: Path) -> None:
    result = await _watch(tmp_path, _resumed_history(), timeout_seconds=_SHORT_CEILING_SECS)

    assert 'role_ceiling' in result.stderr
    assert result.failed_mcp_servers == ()


async def test_a_resume_whose_own_delta_fails_again_is_killed_despite_prior_turns(
    tmp_path: Path,
) -> None:
    records = [
        *_resumed_history(),
        user(_this_process(0)),
        delta(
            timestamp=_this_process(25),
            removed=[_PLAN_TOOL],
            failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT'), failed_entry('reify-debug', 'ECONNREFUSED')],
        ),
    ]

    result = await _watch(tmp_path, records)

    assert result.failed_mcp_servers == (_PLAN_TOOLS_TIMEOUT,)
    assert 'mcp_connect_failed' in result.stderr
    assert result.transcript_turns == 2


async def test_a_delta_without_the_failed_field_is_not_killed(tmp_path: Path) -> None:
    records = [user(_this_process(0)), delta(timestamp=_this_process(25), failed=None)]

    result = await _watch(tmp_path, records, timeout_seconds=_SHORT_CEILING_SECS)

    assert 'role_ceiling' in result.stderr
    assert result.failed_mcp_servers == ()


async def test_the_mcp_kill_outranks_a_spent_startup_grace(tmp_path: Path) -> None:
    result = await _watch(tmp_path, _first_start_failing(), startup_grace_secs=0.0)

    assert 'mcp_connect_failed' in result.stderr
    assert 'startup_grace' not in result.stderr
    assert result.failed_mcp_servers == (_PLAN_TOOLS_TIMEOUT,)


async def test_no_required_servers_means_no_mcp_watch_reads(tmp_path: Path) -> None:
    calls: list[tuple[Path, str]] = []

    def spy(config_dir: Path, session_id: str) -> list[dict] | None:
        calls.append((config_dir, session_id))
        return read_transcript_records(config_dir, session_id)

    # count_transcript_turns reads through the same module global, so it is
    # stubbed to keep every spied call a direct read_transcript_records one.
    with (
        patch('shared.cli_invoke.read_transcript_records', side_effect=spy),
        patch('shared.cli_invoke.count_transcript_turns', return_value=0),
    ):
        result = await _watch(
            tmp_path,
            _first_start_failing(),
            timeout_seconds=_SHORT_CEILING_SECS,
            required_mcp_servers=None,
        )

    # The one read is the post-kill re-read in the except-TimeoutError handler.
    assert len(calls) == 1
    assert 'role_ceiling' in result.stderr
    assert result.timed_out is True
    assert result.failed_mcp_servers == ()
