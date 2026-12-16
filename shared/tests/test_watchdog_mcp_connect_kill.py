"""``run_cli_subprocess``'s MCP watch: a required server this process failed to connect ends the run.

The real watchdog runs over a real tmp config dir. Records that belong to THIS
process are stamped an hour in the future (so they sit after its spawn
whatever the clock does), and an earlier process's records an hour in the
past: a resumed session appends to the transcript the earlier process wrote,
and only this process's delta may decide. Record shapes: ``_deferred_tools_delta``.

A run the watch must NOT kill ends on an event, not a deadline: the fake CLI
exits normally once the watchdog has made enough polls that a kill, had one
been due, would already have fired (``_watch_to_normal_exit``).

Polls are counted without stand-ins for the transcript reads.  The config dir
is an ``ObservedConfigDir`` (``_transcript_fixtures``), and every read globs it
once, so its lookups count every read.  A spy on ``shared.cli_invoke``'s
``read_transcript_records`` binding counts the runner's DIRECT reads (the MCP
watch's and the normal-exit read).  ``count_transcript_turns`` reads through
``shared.transcript``'s own binding, which the spy does not see, so the turn
polls are the lookups minus the direct reads.  The spy stays until a runner
seam (θ, task 9850) can tell the two apart; ξ1 (task 9870) removes it, under
``test_cli_invoke_layering.py::PATCH_ALLOWLIST``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _deferred_tools_delta import assistant, delta, failed_entry, user
from _transcript_fixtures import (
    assert_no_hook_errors,
    observed_config_dir,
    take_hook_errors,
)
from _watchdog_fakes import make_watchdog_proc

from shared.cli_invoke import TranscriptWatch, run_cli_subprocess
from shared.cli_result import SubprocessResult
from shared.mcp_connect_status import FailedMcpServer
from shared.transcript import read_transcript_records

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _no_swallowed_hook_errors():
    """Fail a test whose ObservedConfigDir hook raised (the locator swallows it)."""
    take_hook_errors()
    yield
    assert_no_hook_errors()

_SESSION_ID = '5020d28c-0000-4000-8000-000000000014'
_REQUIRED = frozenset({'plan-tools'})
_PLAN_TOOL = 'mcp__plan-tools__create_plan'
_LONG_SECS = 30.0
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
    on_lookup: Callable[[], None] | None = None,
) -> SubprocessResult:
    config_dir = tmp_path / 'cfg'
    _write_transcript(config_dir, records)
    if on_lookup is not None:
        config_dir = observed_config_dir(config_dir, on_lookup)
    child = proc if proc is not None else make_watchdog_proc()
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
                required_mcp_servers=required_mcp_servers if required_mcp_servers is not None else frozenset(),
            ),
        )


@dataclass
class _Polls:
    """The watchdog's transcript reads, by the poll that made them."""

    #: Direct ``read_transcript_records`` calls: the MCP watch's, then the
    #: one read run_cli_subprocess makes after a normal exit.
    direct: list[str] = field(default_factory=list)
    #: Every transcript read, counted at the config dir's glob.
    lookups: int = 0

    @property
    def turns(self) -> int:
        """The startup-regime turn polls, once per iteration until a turn: every
        read that is not a direct one."""
        return self.lookups - len(self.direct)

    @property
    def mcp(self) -> int:
        """The MCP watch's reads: every direct read but the normal-exit one."""
        return len(self.direct) - 1


def _normal_exit_proc(polled_enough: asyncio.Event) -> MagicMock:
    """A fake CLI that exits 0 once *polled_enough* is set.

    Should the watchdog kill it instead, its second communicate() (the one
    inside the SIGTERM grace) raises TimeoutError, as ``make_watchdog_proc``'s
    does, so a wrong kill comes back as a kill result rather than a hang.
    """
    calls = 0

    async def communicate(input=None):
        nonlocal calls
        calls += 1
        if calls > 1:
            raise TimeoutError
        await polled_enough.wait()
        return (b'{"type":"result","subtype":"success"}', b'')

    proc = MagicMock()
    proc.communicate = communicate
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = 0
    proc.pid = 12345
    return proc


async def _watch_to_normal_exit(
    tmp_path: Path,
    records: list[dict],
    *,
    exit_when: Callable[[_Polls], bool],
    required_mcp_servers: frozenset[str] | None = _REQUIRED,
) -> tuple[SubprocessResult, _Polls]:
    """Run the watch until *exit_when* holds of its polls, then let the CLI exit 0.

    Each poll is recorded when it STARTS (at its config-dir lookup), so a
    condition on a later poll means every earlier iteration, kill check
    included, has completed.  A direct read is noted by the spy before its
    lookup, so ``polls.turns`` is exact at every lookup.
    """
    polls = _Polls()
    polled_enough = asyncio.Event()
    loop = asyncio.get_running_loop()

    def note_poll() -> None:
        # The reads run in the default executor (task 3925), off the loop.
        polls.lookups += 1
        if exit_when(polls):
            loop.call_soon_threadsafe(polled_enough.set)

    def direct_read(config_dir: Path, session_id: str) -> list[dict] | None:
        polls.direct.append(session_id)
        return read_transcript_records(config_dir, session_id)

    with patch('shared.cli_invoke.read_transcript_records', side_effect=direct_read):
        result = await _watch(
            tmp_path,
            records,
            required_mcp_servers=required_mcp_servers,
            proc=_normal_exit_proc(polled_enough),
            on_lookup=note_poll,
        )
    return result, polls


def _assert_normal_exit(result: SubprocessResult) -> None:
    assert result.returncode == 0
    assert result.timed_out is False
    assert result.failed_mcp_servers == ()
    assert result.stderr == ''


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

    result, polls = await _watch_to_normal_exit(
        tmp_path, records, exit_when=lambda polls: polls.turns >= 3,
    )

    _assert_normal_exit(result)
    # The delta settled the watch on its first read.
    assert polls.mcp == 1


async def test_a_resume_without_its_own_delta_is_not_killed(tmp_path: Path) -> None:
    result, polls = await _watch_to_normal_exit(
        tmp_path, _resumed_history(), exit_when=lambda polls: len(polls.direct) >= 3,
    )

    _assert_normal_exit(result)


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

    result, polls = await _watch_to_normal_exit(
        tmp_path, records, exit_when=lambda polls: polls.turns >= 3,
    )

    _assert_normal_exit(result)
    assert polls.mcp == 1


async def test_the_mcp_kill_outranks_a_spent_startup_grace(tmp_path: Path) -> None:
    result = await _watch(tmp_path, _first_start_failing(), startup_grace_secs=0.0)

    assert 'mcp_connect_failed' in result.stderr
    assert 'startup_grace' not in result.stderr
    assert result.failed_mcp_servers == (_PLAN_TOOLS_TIMEOUT,)


async def test_no_required_servers_means_no_mcp_watch_reads(tmp_path: Path) -> None:
    result, polls = await _watch_to_normal_exit(
        tmp_path,
        _first_start_failing(),
        exit_when=lambda polls: polls.turns >= 3,
        required_mcp_servers=None,
    )

    _assert_normal_exit(result)
    assert polls.turns >= 3
    assert polls.mcp == 0


@pytest.mark.parametrize(
    ('watch_secs', 'disarmed'), [(0.0, True), (_LONG_SECS, False)], ids=['bound-spent', 'within-bound'],
)
async def test_a_never_settling_transcript_stops_being_read_once_the_watch_bound_passes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, watch_secs: float, disarmed: bool,
) -> None:
    """No delta and no turn from this process: the watch reads until its bound, then disarms, once, loudly."""
    caplog.set_level(logging.WARNING, logger='shared.cli_invoke')
    with patch('shared.cli_invoke._MCP_CONNECT_WATCH_SECS', watch_secs):
        result, polls = await _watch_to_normal_exit(
            tmp_path, [user(_this_process(0))], exit_when=lambda polls: polls.turns >= 5,
        )

    _assert_normal_exit(result)
    assert polls.turns >= 5
    disarm_lines = [r for r in caplog.records if 'MCP watch disarmed' in r.getMessage()]
    if disarmed:
        assert polls.mcp == 1
        assert len(disarm_lines) == 1
        assert 'plan-tools' in disarm_lines[0].getMessage()
    else:
        assert polls.mcp >= 4
        assert disarm_lines == []
