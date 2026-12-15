"""Contract C5: the watchdog's two-regime startup grace.

A session that has provably started but has not landed turn 1 may outlive
the plain startup grace up to ``server_error_startup_grace_secs``
(``plans/server-side-api-error-handling-prd.md`` §C5). Whether it has started
is the SESSION-TRANSCRIPT-MATERIALIZED predicate of
``docs/startup-completion-artifact-matrix.md`` §7, and every corpus row here
is λ's committed observation, materialised as a real config dir, one
destination per row.
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import startup_completion_fixtures as scf

from shared.cli_invoke import (
    AgentFailureKind,
    SubprocessResult,
    TranscriptWatch,
    classify_agent_failure,
    parse_claude_output,
    run_cli_subprocess,
    startup_complete_for_session,
)
from shared.watchdog_bounds import KillRegime

_CORPUS = scf.load_startup_completion_corpus()
_ROWS_BY_ID = {row['id']: row for row in _CORPUS}
_STARTED_BEFORE_TURN_1 = [
    row
    for row in _CORPUS
    if row['expected_startup_complete'] is True
    and row['substrate_returns']['count_transcript_turns'] == 0
]


class TestTranscriptWatchStartupBound:
    def test_the_extension_is_unset_by_default(self) -> None:
        assert TranscriptWatch().server_error_startup_grace_secs is None

    def test_an_extension_below_the_grace_is_rejected_naming_both_values(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            TranscriptWatch(startup_grace_secs=0.5, server_error_startup_grace_secs=0.1)

        assert '0.5' in str(excinfo.value)
        assert '0.1' in str(excinfo.value)

    def test_an_extension_equal_to_the_grace_constructs(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.5, server_error_startup_grace_secs=0.5)

        assert watch.server_error_startup_grace_secs == 0.5

    @pytest.mark.parametrize('startup_complete', [None, False])
    def test_an_unproven_start_keeps_the_grace(self, startup_complete: bool | None) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.05, server_error_startup_grace_secs=0.2)

        assert watch.startup_bound(startup_complete=startup_complete) == (
            KillRegime.STARTUP_GRACE, 0.05,
        )

    def test_a_proven_start_gets_the_extension(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=0.05, server_error_startup_grace_secs=0.2)

        assert watch.startup_bound(startup_complete=True) == (
            KillRegime.SERVER_ERROR_STARTUP_GRACE, 0.2,
        )

    def test_a_proven_start_without_an_extension_keeps_todays_grace(self) -> None:
        watch = TranscriptWatch(startup_grace_secs=120.0)

        assert watch.startup_bound(startup_complete=True) == (KillRegime.STARTUP_GRACE, 120.0)


class TestStartupCompleteForSession:
    def test_the_corpus_records_every_verdict(self) -> None:
        assert {row['expected_startup_complete'] for row in _CORPUS} >= {True, False, None}

    @pytest.mark.parametrize('row', _CORPUS, ids=lambda row: row['id'])
    def test_the_production_predicate_matches_the_recorded_verdict_and_the_reference(
        self, row: scf.StartupCompletionRow, tmp_path: Path,
    ) -> None:
        config_dir, session_id = scf.materialize_config_dir(row, tmp_path / row['id'])

        verdict = startup_complete_for_session(config_dir, session_id)

        assert verdict is row['expected_startup_complete']
        assert verdict is scf.evaluate_startup_completion_predicate(config_dir, session_id)


_KILL_STDERR_RE = re.compile(r'after (\d+\.\d)s: (\w+) timeout \(bound=([^),]+)')
_ELAPSED_ROUNDING_SECS = 0.05
_GRACE_SECS = 0.05
_EXTENSION_SECS = 0.2


def _named_kill(stderr: str) -> tuple[float, str, str]:
    """The (elapsed, regime, bound) a ``render_kill_stderr`` line names."""
    match = _KILL_STDERR_RE.search(stderr)
    assert match is not None, f'stderr names no attributed watchdog kill: {stderr!r}'
    return float(match.group(1)), match.group(2), match.group(3)


def _hanging_proc(*, sigterm_flush: tuple[bytes, bytes] | None = None) -> MagicMock:
    """A CLI whose communicate() hangs until the watchdog cancels it.

    The post-SIGTERM call returns *sigterm_flush*, or raises TimeoutError
    when it is None, which sends the watchdog down its SIGKILL branch.
    """
    calls = 0

    async def communicate(input=None):  # noqa: A002
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.Event().wait()
        if sigterm_flush is None:
            raise TimeoutError
        return sigterm_flush

    proc = MagicMock()
    proc.communicate = communicate
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = None
    proc.pid = 12345
    return proc


async def _watch_row(
    row: scf.StartupCompletionRow,
    tmp_path: Path,
    *,
    timeout_seconds: float,
    server_error_startup_grace_secs: float | None,
    proc: MagicMock | None = None,
) -> SubprocessResult:
    """Drive the real watchdog over *row*'s materialised config dir.

    ``count_transcript_turns`` is not patched, so the turn read and the
    startup-completion read both hit the same real tree.
    """
    config_dir, session_id = scf.materialize_config_dir(row, tmp_path / row['id'])
    child = proc if proc is not None else _hanging_proc()
    with (
        patch('shared.cli_invoke.asyncio.create_subprocess_exec', AsyncMock(return_value=child)),
        patch('shared.cli_invoke.terminate_process_group', AsyncMock()),
        patch('shared.cli_invoke.snapshot_process_group', return_value=''),
    ):
        return await run_cli_subprocess(
            ['fake'], cwd=tmp_path, env={},
            backend='claude', model='opus', timeout_seconds=timeout_seconds,
            transcript=TranscriptWatch(
                session_id=session_id,
                config_dir=config_dir,
                startup_grace_secs=_GRACE_SECS,
                server_error_startup_grace_secs=server_error_startup_grace_secs,
            ),
        )


@pytest.mark.medium
@pytest.mark.timing(reason='the C5 pre-turn-1 bounds are the behaviour under test')
class TestBoundaryRow13:
    @pytest.mark.parametrize('row', _STARTED_BEFORE_TURN_1, ids=lambda row: row['id'])
    async def test_a_started_then_silent_run_outlives_the_grace_to_the_extended_bound(
        self, row: scf.StartupCompletionRow, tmp_path: Path,
    ) -> None:
        result = await _watch_row(
            row, tmp_path, timeout_seconds=30.0, server_error_startup_grace_secs=_EXTENSION_SECS,
        )

        assert result.timed_out is True
        assert result.transcript_turns == 0
        elapsed, regime, bound = _named_kill(result.stderr)
        assert (regime, bound) == ('server_error_startup_grace', '0.2s')
        assert elapsed + _ELAPSED_ROUNDING_SECS >= _EXTENSION_SECS, (
            f'killed at {elapsed}s, before the {_EXTENSION_SECS}s extension'
        )

    async def test_a_false_verdict_is_killed_at_the_grace_with_the_extension_set(
        self, tmp_path: Path,
    ) -> None:
        result = await _watch_row(
            _ROWS_BY_ID['wedge_transcript_unreadable_truncated'], tmp_path,
            timeout_seconds=30.0, server_error_startup_grace_secs=_EXTENSION_SECS,
        )

        assert _named_kill(result.stderr)[1:] == ('startup_grace', '0.05s')

    async def test_a_started_run_without_an_extension_is_killed_at_the_grace(
        self, tmp_path: Path,
    ) -> None:
        result = await _watch_row(
            _ROWS_BY_ID['healthy_pre_first_token_5rec'], tmp_path,
            timeout_seconds=30.0, server_error_startup_grace_secs=None,
        )

        assert _named_kill(result.stderr)[1:] == ('startup_grace', '0.05s')

    @pytest.mark.parametrize(
        'row_id',
        [
            'wedge_from_source_build_t60',
            'wedge_uv_resolving_t60',
            'wedge_transcript_unreadable_session_mismatch',
        ],
    )
    async def test_an_unreadable_verdict_runs_to_the_role_ceiling(
        self, row_id: str, tmp_path: Path,
    ) -> None:
        result = await _watch_row(
            _ROWS_BY_ID[row_id], tmp_path,
            timeout_seconds=0.6, server_error_startup_grace_secs=_EXTENSION_SECS,
        )

        assert _named_kill(result.stderr)[1:] == ('role_ceiling', '0.6s')

    async def test_the_extension_never_outlives_the_role_ceiling(self, tmp_path: Path) -> None:
        result = await _watch_row(
            _STARTED_BEFORE_TURN_1[0], tmp_path,
            timeout_seconds=0.4, server_error_startup_grace_secs=0.9,
        )

        assert _named_kill(result.stderr)[1:] == ('role_ceiling', '0.4s')

    async def test_a_sigterm_flushed_529_at_the_extended_bound_classifies_as_an_api_error(
        self, tmp_path: Path,
    ) -> None:
        row = _STARTED_BEFORE_TURN_1[0]
        flushed_result = json.dumps({
            'type': 'result', 'subtype': 'error_during_execution', 'is_error': True,
            'api_error_status': 529, 'num_turns': 0, 'result': '',
            'session_id': row['session_id'],
        }).encode()

        result = await _watch_row(
            row, tmp_path, timeout_seconds=30.0, server_error_startup_grace_secs=_EXTENSION_SECS,
            proc=_hanging_proc(sigterm_flush=(flushed_result, b'')),
        )

        agent = parse_claude_output(result)
        assert agent.timed_out is True
        assert agent.api_error_status == 529
        assert agent.transcript_turns == 0
        assert classify_agent_failure(agent).kind is AgentFailureKind.API_ERROR
        assert _named_kill(result.stderr)[1] == 'server_error_startup_grace'
