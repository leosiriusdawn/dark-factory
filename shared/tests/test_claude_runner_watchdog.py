"""Tests for shared.claude_runner.run_cli_subprocess's supervision of the child: timeouts, group kills, the liveness watchdog and transcript re-reads."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import startup_completion_fixtures as scf
from _claude_runner_fixtures import CLAUDE_VALID_JSON_STDOUT
from _transcript_fixtures import (
    append_records,
    assert_no_hook_errors,
    assistant_record,
    bash_launch,
    bg_launch_result,
    observed_config_dir,
    take_hook_errors,
    write_transcript,
)
from _watchdog_fakes import ELAPSED_ROUNDING_SECS, make_watchdog_proc, parse_kill_stderr

from shared.claude_runner import TranscriptWatch, run_cli_subprocess
from shared.cli_result import parse_claude_output
from shared.watchdog_bounds import KillRegime

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _no_swallowed_hook_errors():
    """Fail a test whose ObservedConfigDir hook raised (the locator swallows it)."""
    take_hook_errors()
    yield
    assert_no_hook_errors()


# ── run_cli_subprocess timed_out flag ─────────────────────────────────────────


@pytest.mark.asyncio
class TestRunSubprocessTimedOut:

    async def test_run_subprocess_sets_timed_out_on_sigkill_branch(self, tmp_path):
        """run_cli_subprocess sets timed_out=True on the SIGTERM+SIGKILL branch."""
        proc = MagicMock()
        # Both communicate() calls raise TimeoutError → SIGTERM+SIGKILL path
        proc.communicate = AsyncMock(side_effect=TimeoutError)
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = None
        proc.pid = 12345

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(),
            )

        assert result.timed_out is True
        assert result.returncode != 0
        assert 'SIGTERM+SIGKILL' in result.stderr

    async def test_run_subprocess_sets_timed_out_on_sigterm_grace_branch(self, tmp_path):
        """run_cli_subprocess sets timed_out=True on the SIGTERM-grace branch."""
        valid_json = json.dumps({
            'result': 'ok',
            'subtype': 'success',
            'cost_usd': 0.01,
            'duration_ms': 100,
            'num_turns': 1,
            'session_id': 'sess-grace',
        }).encode()

        call_count = 0

        async def communicate_side_effect(input=None):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise TimeoutError
            # Second call (post-SIGTERM grace) returns normally
            return (valid_json, b'')

        proc = MagicMock()
        proc.communicate = AsyncMock(side_effect=communicate_side_effect)
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = 0

        async def fake_exec(*args, **kwargs):
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(),
            )

        assert result.timed_out is True
        assert 'Process terminated after' in result.stderr
        assert result.returncode == 0  # grace path preserves returncode

    async def test_run_subprocess_stamps_transcript_turns_on_sigkill(self, tmp_path):
        """SIGKILL path stamps transcript_turns from the on-disk transcript."""
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        transcript_dir = cfg_dir / 'projects' / 'slug-abc'
        transcript_dir.mkdir(parents=True)
        # Write a transcript with 3 assistant records (interleaved with non-assistant)
        records = [
            {'type': 'system', 'content': 'init'},
            {'type': 'assistant', 'content': 'turn 1'},
            {'type': 'user', 'content': 'reply'},
            {'type': 'assistant', 'content': 'turn 2'},
            {'type': 'user', 'content': 'reply 2'},
            {'type': 'assistant', 'content': 'turn 3'},
        ]
        (transcript_dir / f'{sid}.jsonl').write_text(
            '\n'.join(json.dumps(r) for r in records) + '\n'
        )

        proc = MagicMock()
        proc.communicate = AsyncMock(side_effect=TimeoutError)
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = None
        proc.pid = 12345

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.timed_out is True
        assert result.transcript_turns == 3

    async def test_run_subprocess_transcript_turns_none_when_no_session_id(self, tmp_path):
        """When session_id is None, transcript_turns remains None on timeout path."""
        proc = MagicMock()
        proc.communicate = AsyncMock(side_effect=TimeoutError)
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = None
        proc.pid = 12345

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=None, config_dir=tmp_path),
            )

        assert result.timed_out is True
        assert result.transcript_turns is None


# ── run_cli_subprocess process-group fix ────────────────────────────────────────


@pytest.mark.asyncio
class TestRunSubprocessProcessGroup:
    """run_cli_subprocess must spawn subprocesses in their own process group."""

    async def test_run_subprocess_passes_start_new_session_true(self, tmp_path):
        """create_subprocess_exec is called with start_new_session=True.

        Failing test — run_cli_subprocess does not pass that kwarg yet.
        """
        captured_kwargs: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['echo', 'hi'], tmp_path, env={},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        assert captured_kwargs.get('start_new_session') is True


# ── run_cli_subprocess proc_tree capture on timeout ──────────────────────────────


@pytest.mark.asyncio
class TestRunSubprocessProcTree:
    """run_cli_subprocess captures a process-group snapshot in proc_tree on timeout.

    Fails RED because SubprocessResult has no proc_tree field and
    snapshot_process_group is not yet called in the timeout handler.
    """

    @pytest.mark.timeout(15)
    async def test_proc_tree_populated_on_real_timeout(self, tmp_path):
        """A real hanging child's process group is snapshotted in proc_tree on timeout.

        Drives run_cli_subprocess with 'sleep 30' and a short timeout_seconds.
        Asserts result.timed_out=True AND result.proc_tree is non-empty and
        references the sleep child (by comm name 'sleep' appearing in the snapshot).
        """
        result = await run_cli_subprocess(
            ['sleep', '30'], cwd=tmp_path, env=dict(os.environ),
            backend='claude', model='opus', timeout_seconds=0.3,
            transcript=TranscriptWatch(),
        )
        assert result.timed_out is True
        # proc_tree must exist as a field and be non-empty
        assert result.proc_tree, (
            f'Expected non-empty proc_tree in SubprocessResult, got: {result.proc_tree!r}'
        )
        # The snapshot should reference the sleep child
        assert 'sleep' in result.proc_tree, (
            f'Expected "sleep" in proc_tree, got: {result.proc_tree!r}'
        )


# ── Two-regime liveness watchdog tests ──────────────────────────────────────

def _kill_decision_clock():
    """snapshot_process_group side_effect recording time.monotonic() per call.

    run_cli_subprocess calls snapshot_process_group as the first statement of
    its TimeoutError handler, right after the watchdog decides to kill, so
    each recorded time is a kill decision and excludes post-kill teardown.
    """
    import time as _time

    decided_at: list[float] = []

    def _side_effect(pgid):
        decided_at.append(_time.monotonic())
        return f'snapshot_process_group({pgid}): stubbed'

    return _side_effect, decided_at


# Transcripts for the watchdog suites.  A started session that has written no
# assistant turn reads 0 turns; one assistant record reads 1.
_ZERO_TURNS = [{'type': 'user'}]


_ONE_TURN = [assistant_record([])]


class TestRunSubprocessWatchdog:
    """Two-regime liveness watchdog tests for run_cli_subprocess.

    These tests verify that the new watchdog param ``startup_grace_secs``
    enables a fast pre-turn-1 kill when a zero-turn startup wedge is detected,
    distinct from the per-role post-turn-1 ceiling. They drive the kill path
    with ``make_watchdog_proc``'s SIGKILL-branch fake.
    """

    async def test_startup_wedge_killed_at_grace_not_ceiling(self, tmp_path):
        """Startup wedge (0 turns) is killed at startup_grace_secs, not the 12s ceiling.

        With startup_grace_secs=0.05 and timeout_seconds=12.0, the watchdog
        should detect 0 turns after ~0.05s and kill fast.  The kill decision
        time must be well under the 12s ceiling, proving the kill happened at
        the grace bound.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        # A started session with no assistant turn: every poll reads 0 turns.
        write_transcript(cfg_dir, sid, _ZERO_TURNS)

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()
        snapshot_side_effect, decided_at = _kill_decision_clock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner.snapshot_process_group', side_effect=snapshot_side_effect),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=12.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.05),
            )

        assert result.timed_out is True, 'Expected timed_out=True for startup wedge kill'
        terminate_pg_mock.assert_called_once()
        assert len(decided_at) == 1, f'Expected exactly one kill decision, got {len(decided_at)}'
        # The bounds time the kill decision, not the teardown after it, so 6.0s
        # separates the ~0.05s grace kill from the wrong 12.0s ceiling under any load.
        decision = decided_at[0] - t0
        assert decision >= 0.05, f'Expected wedge kill at the 0.05s grace bound, killed too early at {decision:.3f}s'
        assert decision < 6.0, f'Expected wedge kill at the ~0.05s grace bound, not the 12.0s ceiling ({decision:.3f}s)'

    async def test_none_transcript_degrades_to_ceiling_not_grace(self, tmp_path):
        """B7 conservative degrade: unreadable/absent transcript (None) must NOT trigger
        the startup-grace fast kill.

        With no transcript on disk every read is None, and the watchdog cannot prove a wedge.
        The run must survive past startup_grace_secs and be killed only at the ceiling
        (timeout_seconds).  Wall-clock must be >= ~0.25s (past the 0.05s grace).

        This is the step-5 RED case: the step-4 first-cut guard `not seen_turn` is
        too broad — it also early-kills on None (unreadable transcript), which is
        wrong.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.3,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.05),
            )
            wall = _time.monotonic() - t0

        assert result.timed_out is True
        assert result.transcript_turns is None
        # Must NOT have been killed at the 0.05s grace bound — must reach the 0.3s ceiling.
        assert wall >= 0.2, (
            f'Expected kill at ceiling (~0.3s), but killed early at {wall:.3f}s '
            f'— None transcript should degrade to ceiling, not trigger fast kill'
        )

    async def test_working_regime_survives_grace_killed_at_ceiling(self, tmp_path):
        """B6 long-synchronous-tool survival: ≥1 turn seen → no fast kill at grace, only ceiling.

        A proc that has made progress (5 assistant turns on disk) must NOT be killed
        at the startup_grace_secs bound.  Liveness is proven (seen_turn=True); the
        working regime applies and only the absolute ceiling triggers the kill.
        Wall-clock must be >= ~0.25s (past the 0.05s grace) and result.transcript_turns==5.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        _write_model_transcript(cfg_dir, sid, [{'type': 'assistant'}] * 5)

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.3,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.05),
            )
            wall = _time.monotonic() - t0

        assert result.timed_out is True
        assert result.transcript_turns == 5
        # Must NOT have been killed at the 0.05s grace bound — must reach the 0.3s ceiling.
        assert wall >= 0.2, (
            f'Expected kill at ceiling (~0.3s), but killed early at {wall:.3f}s '
            f'— seen_turn=True (5 turns) should prevent startup-grace fast kill'
        )

    async def test_none_transcript_post_grace_does_not_busy_loop(self, tmp_path):
        """Regression: post-grace tight-spin when transcript is unreadable (None).

        After startup_grace_secs expires with live_turns=None (unreadable transcript),
        the poll must NOT degenerate to 0.0 (causing a tight-spin that hammers
        the transcript hundreds/thousands of times).

        Asserts that the transcript is read at most 20 times across the full
        0.4s window (~8 poll reads expected at the 0.05s poll cadence, plus the
        post-kill re-read).  No transcript is written, so every read is None;
        the observed config dir counts the reads, one glob each.

        Fails before step-8: once elapsed >= startup_grace_secs with live_turns=None,
        time_to_grace = max(0.0, grace - elapsed) = 0.0, so
        poll = min(_WATCHDOG_POLL_SECS=0.05, 0.0, time_to_ceiling) = 0.0;
        asyncio.wait(timeout=0.0) returns immediately and the loop tight-spins,
        reading the transcript hundreds/thousands of times in the 0.4s window.
        """
        sid = str(uuid.uuid4())
        plain_cfg_dir = tmp_path / 'cfg'
        plain_cfg_dir.mkdir()

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()

        async def fake_exec(*args, **kwargs):
            return proc

        call_counter = [0]

        def count_lookup():
            call_counter[0] += 1

        cfg_dir = observed_config_dir(plain_cfg_dir, count_lookup)

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.05),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.4,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.05),
            )

        assert result.timed_out is True, 'Expected timed_out=True (killed at ceiling)'
        assert call_counter[0] <= 20, (
            f'transcript read {call_counter[0]} times — '
            f'busy-loop detected; expected ≤20 (bounded by ~0.05s poll cadence)'
        )

    async def test_cancelled_error_cancels_comm_task_and_kills_group(self, tmp_path):
        """When the outer task is cancelled (orchestrator shutdown), comm_task is
        cancelled and terminate_process_group is called.

        Exercises the ``except asyncio.CancelledError`` path added in step-4:
          • comm_task.cancel() is called so the communicate coroutine doesn't dangle
          • terminate_process_group is awaited to reap the process group
          • CancelledError is re-raised (tested by catching it on task await)
        """
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.05),
        ):
            task = asyncio.ensure_future(run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                # Large ceiling so the watchdog doesn't fire before the cancel
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=2.0),
            ))
            # Yield to let run_cli_subprocess start and enter asyncio.wait in the
            # watchdog poll loop.  A single sleep(0) is sufficient because
            # fake_exec is an awaitable that returns without yielding, so the
            # task runs straight through to the first asyncio.wait suspension.
            await asyncio.sleep(0)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

        # The CancelledError path must have called terminate_process_group.
        terminate_pg_mock.assert_called_once()


_SLOW_SPAWN_SECS = 0.5


@pytest.mark.asyncio
@pytest.mark.timing(
    reason='each watchdog kill tier fires at its own bound; the bound is the behaviour under test'
)
class TestWatchdogKillAttribution:
    """Each watchdog kill tier names its own regime, bound and real elapsed time in stderr.

    Drives ``run_cli_subprocess`` with ``make_watchdog_proc``, through both
    its SIGKILL and its SIGTERM-flush branch. No poll cadence is patched: in
    both regimes each poll already wakes at the nearest kill deadline.
    """

    @staticmethod
    async def _run(tmp_path, proc, *, timeout_seconds, transcript, spawn_secs=0.0):
        async def fake_exec(*args, **kwargs):
            await asyncio.sleep(spawn_secs)
            return proc

        with contextlib.ExitStack() as stack:
            stack.enter_context(
                patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec)
            )
            stack.enter_context(patch('shared.claude_runner.terminate_process_group', AsyncMock()))
            stack.enter_context(
                patch('shared.claude_runner.snapshot_process_group', return_value='stubbed tree')
            )
            return await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=timeout_seconds,
                transcript=transcript,
            )

    @staticmethod
    def _assert_attributed(result, *, regime, bound, timeout_seconds):
        assert result.timed_out is True
        elapsed, named_regime, named_bound, idle = parse_kill_stderr(result.stderr)
        assert named_regime == regime.value
        assert named_bound == bound
        if regime is not KillRegime.ROLE_CEILING:
            assert f'bound={timeout_seconds}s' not in result.stderr
        bound_secs = float(bound.removesuffix('s'))
        governed = idle if regime is KillRegime.WORKING_IDLE else elapsed
        assert governed is not None, f'a {regime.value} kill names no idle time: {result.stderr!r}'
        assert governed + ELAPSED_ROUNDING_SECS >= bound_secs, (
            f'kill reported at {governed}s, before its own {bound} bound'
        )
        if idle is not None:
            assert regime is KillRegime.WORKING_IDLE, result.stderr
            assert idle - ELAPSED_ROUNDING_SECS <= elapsed, (
                f'idle {idle}s exceeds the total elapsed {elapsed}s'
            )
        assert elapsed - ELAPSED_ROUNDING_SECS <= result.duration_ms / 1000, (
            f'kill reported at {elapsed}s, after the run ended ({result.duration_ms}ms)'
        )

    @staticmethod
    def _watch(tmp_path, records=None, **bounds):
        """A watch on a fresh config dir holding *records* as its transcript, or
        no transcript at all when *records* is None (every read is unreadable)."""
        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()
        sid = str(uuid.uuid4())
        if records is not None:
            write_transcript(cfg_dir, sid, records)
        return TranscriptWatch(session_id=sid, config_dir=cfg_dir, **bounds)

    async def test_startup_grace_sigkill_names_the_grace_not_the_ceiling(self, tmp_path):
        proc = make_watchdog_proc()

        result = await self._run(
            tmp_path, proc, timeout_seconds=12.0,
            transcript=self._watch(tmp_path, _ZERO_TURNS, startup_grace_secs=0.05),
        )

        self._assert_attributed(
            result, regime=KillRegime.STARTUP_GRACE, bound='0.05s', timeout_seconds=12.0
        )
        assert 'SIGTERM+SIGKILL' in result.stderr

    async def test_startup_grace_sigterm_flush_keeps_the_cli_tail(self, tmp_path):
        result = await self._run(
            tmp_path, make_watchdog_proc(flush=(b'', b'cli tail')), timeout_seconds=12.0,
            transcript=self._watch(tmp_path, _ZERO_TURNS, startup_grace_secs=0.05),
        )

        self._assert_attributed(
            result, regime=KillRegime.STARTUP_GRACE, bound='0.05s', timeout_seconds=12.0
        )
        assert result.stderr.startswith('Process terminated after')
        assert result.stderr.endswith('cli tail')

    async def test_working_idle_names_the_idle_bound(self, tmp_path):
        proc = make_watchdog_proc()

        result = await self._run(
            tmp_path, proc, timeout_seconds=0.05,
            transcript=self._watch(
                tmp_path, _ONE_TURN,
                startup_grace_secs=0.02, working_idle_secs=0.1, absolute_cap_secs=30.0,
            ),
        )

        # idle_bound = max(working_idle_secs, timeout_seconds)
        self._assert_attributed(
            result, regime=KillRegime.WORKING_IDLE, bound='0.1s', timeout_seconds=0.05
        )

    async def test_absolute_cap_names_the_cap(self, tmp_path):
        proc = make_watchdog_proc()

        result = await self._run(
            tmp_path, proc, timeout_seconds=0.05,
            transcript=self._watch(
                tmp_path, _ONE_TURN,
                startup_grace_secs=0.02, working_idle_secs=30.0, absolute_cap_secs=0.2,
            ),
        )

        self._assert_attributed(
            result, regime=KillRegime.ABSOLUTE_CAP, bound='0.2s', timeout_seconds=0.05
        )

    async def test_server_error_startup_grace_names_the_extended_bound(self, tmp_path):
        watch = self._watch(
            tmp_path, _ZERO_TURNS, startup_grace_secs=0.05, server_error_startup_grace_secs=0.2
        )

        result = await self._run(
            tmp_path, make_watchdog_proc(), timeout_seconds=12.0, transcript=watch,
        )

        self._assert_attributed(
            result, regime=KillRegime.SERVER_ERROR_STARTUP_GRACE, bound='0.2s',
            timeout_seconds=12.0,
        )

    async def test_unreadable_transcript_kill_names_the_role_ceiling(self, tmp_path):
        proc = make_watchdog_proc()

        result = await self._run(
            tmp_path, proc, timeout_seconds=0.3,
            transcript=self._watch(tmp_path, startup_grace_secs=0.05),
        )

        self._assert_attributed(
            result, regime=KillRegime.ROLE_CEILING, bound='0.3s', timeout_seconds=0.3
        )

    async def test_flat_path_without_transcript_names_the_role_ceiling(self, tmp_path):
        proc = make_watchdog_proc()

        result = await self._run(
            tmp_path, proc, timeout_seconds=0.2, transcript=None,
        )

        self._assert_attributed(
            result, regime=KillRegime.ROLE_CEILING, bound='0.2s', timeout_seconds=0.2
        )
        assert 'SIGTERM+SIGKILL' in result.stderr

    async def test_a_bare_timeout_is_timed_from_the_watchdog_start_not_the_spawn(self, tmp_path):
        """Only a mocked communicate() raises a bare TimeoutError, and its kill keeps the
        ``WatchdogKill.elapsed_secs`` contract: a slow spawn is not part of the elapsed time.
        """
        proc = MagicMock()
        proc.communicate = AsyncMock(side_effect=TimeoutError)
        proc.returncode = None
        proc.pid = 12345

        result = await self._run(
            tmp_path, proc, timeout_seconds=30.0, transcript=None,
            spawn_secs=_SLOW_SPAWN_SECS,
        )

        elapsed, regime, _, _ = parse_kill_stderr(result.stderr)
        assert regime == KillRegime.ROLE_CEILING.value
        assert elapsed + _SLOW_SPAWN_SECS <= result.duration_ms / 1000 + ELAPSED_ROUNDING_SECS, (
            f'kill elapsed {elapsed}s counts the {_SLOW_SPAWN_SECS}s spawn '
            f'(duration {result.duration_ms}ms)'
        )

    @pytest.mark.parametrize(
        'row', scf.load_startup_completion_corpus(), ids=lambda row: row['id']
    )
    async def test_real_watchdog_over_the_corpus_pins_ruling_a(self, tmp_path, row):
        """Ruling (a) on #3808, as behaviour of the REAL watchdog over every corpus row.

        Only a row whose transcript reads 0 turns is killed at the startup
        grace. The ``wedge_from_source_build_t5/t60`` and
        ``wedge_uv_resolving_t5/t60`` rows write no transcript, so their kill is
        attributed to ``role_ceiling``, never ``startup_grace``
        (``docs/startup-completion-artifact-matrix.md`` F2).
        """
        config_dir, sid = scf.materialize_config_dir(row, tmp_path / row['id'])
        proc = make_watchdog_proc()
        startup_killable = row['substrate_returns']['count_transcript_turns'] == 0

        result = await self._run(
            tmp_path, proc, timeout_seconds=0.3,
            transcript=TranscriptWatch(
                session_id=sid, config_dir=config_dir, startup_grace_secs=0.05
            ),
        )

        if startup_killable:
            self._assert_attributed(
                result, regime=KillRegime.STARTUP_GRACE, bound='0.05s', timeout_seconds=0.3
            )
        else:
            self._assert_attributed(
                result, regime=KillRegime.ROLE_CEILING, bound='0.3s', timeout_seconds=0.3
            )


_EXTENSION_READS_VALVE_SECS = 2.0


class TestRunSubprocessWorkingRegimeProgressExtension:
    """Working-regime progress-extension tests for run_cli_subprocess (task 2360).

    When BOTH ``working_idle_secs`` and ``absolute_cap_secs`` are set, the
    WORKING regime (post-turn-1) extends past the flat ``timeout_seconds``
    ceiling: once ``seen_turn`` latches, the watchdog keeps polling the
    transcript's turn count at a coarse cadence
    (``_WATCHDOG_WORKING_POLL_SECS``) and kills only when either:

      - no NEW assistant turn has appeared for
        ``idle_bound = max(working_idle_secs, timeout_seconds)``  (idle-kill), or
      - ``elapsed >= absolute_cap_secs``                          (cap-kill)

    whichever comes first.  When the transcript never becomes readable (so
    ``seen_turn`` never latches), the extension never engages and the old flat
    ``timeout_seconds`` ceiling applies unchanged (B7 conservative degrade).

    Fails today: the WORKING regime currently runs to a flat ``timeout_seconds``
    wall regardless of ``working_idle_secs``/``absolute_cap_secs`` (accepted
    since step-4 but not yet consulted by ``run_cli_subprocess``), and
    ``_WATCHDOG_WORKING_POLL_SECS`` does not exist yet.

    Each test writes a real transcript and scripts its growth per read through
    an observed config dir (``_growing_transcript``): every read globs the
    config dir once, so the lookup callback runs before each read and appends
    the assistant record that read will count.
    """

    _HELD_READ = 1
    _WITNESS_READS = _HELD_READ + 2

    @staticmethod
    @pytest.mark.timing(
        reason='the child outlives the old flat ceiling by real time; that crossing is the behaviour under test'
    )
    def _make_delayed_success_proc(
        delay_secs, stdout_bytes, *, reads_observed, min_reads,
        working_idle_secs, absolute_cap_secs,
    ):
        """proc whose communicate() returns *stdout_bytes* once, after at least
        *delay_secs* AND once *min_reads* transcript reads have started (bounded
        by _EXTENSION_READS_VALVE_SECS).  The fixed lifetime alone let a starved
        loop break at ``comm_task in done`` before any read — see the READS GATE
        note at
        shared/tests/test_cli_invoke_transcript_offloop.py::_make_delayed_success_proc.

        Refuses extension bounds the valve could reach, so a valve trip ends as a
        normal exit reported by the reads witness, never as an idle- or cap-kill.
        """
        import time as _time

        assert delay_secs + _EXTENSION_READS_VALVE_SECS < min(working_idle_secs, absolute_cap_secs), (
            f'delay_secs={delay_secs} + valve={_EXTENSION_READS_VALVE_SECS} must stay under '
            f'working_idle_secs={working_idle_secs} and absolute_cap_secs={absolute_cap_secs}, '
            f'or a valve trip is reported as a kill instead of by the reads witness'
        )

        async def communicate_side_effect(input=None):
            await asyncio.sleep(delay_secs)
            deadline = _time.monotonic() + _EXTENSION_READS_VALVE_SECS
            # noqa: wall-clock-deadline — a valve, not a verdict: on expiry the reads witness reports the shortfall  # debt: ticket tkt_0RVCE77JGW0CZGWPSFFZ00REB5
            while len(reads_observed) < min_reads and _time.monotonic() < deadline:
                await asyncio.sleep(0.005)
            return (stdout_bytes, b'')

        proc = MagicMock()
        proc.communicate = communicate_side_effect
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = 0
        proc.pid = 12345
        return proc

    @classmethod
    def _growing_transcript(cls, tmp_path, sid, *, grows, reads=None, held_secs=0.0):
        """A config dir holding an empty transcript for *sid*, observed per read.

        Each read's lookup appends the read's index to *reads* (if given) as it
        STARTS, holds read ``_HELD_READ`` for *held_secs*, then appends one
        assistant record when ``grows(index)`` — so read *index* counts the
        records the reads up to and including it appended.  ``lambda i: True``
        grows on every read (1, 2, 3, ...); ``lambda i: i < n`` grows to *n*
        and plateaus; ``lambda i: i == 0`` reads 1 forever.

        The lookup runs on the asyncio.to_thread worker, so the hold blocks no
        loop yet guarantees the kill checks after the held read run at least
        *held_secs* after it started.  *reads* is appended on the worker thread
        and read on the loop thread; at most one read is in flight, so this is
        safe.
        """
        import time as _time

        cfg_dir = tmp_path / 'cfg'
        transcript = write_transcript(cfg_dir, sid, [])
        lookups = [0]

        def on_lookup():
            index = lookups[0]
            lookups[0] += 1
            if reads is not None:
                reads.append(index)
            if index == cls._HELD_READ and held_secs:
                _time.sleep(held_secs)
            if grows(index):
                append_records(transcript, [assistant_record([])])

        return observed_config_dir(cfg_dir, on_lookup)

    @classmethod
    def _assert_extension_exercised_past_ceiling(cls, reads):
        """Witness for a run recorded with ``_growing_transcript(reads=...)``.

        The normal-exit read is a lookup too, so the in-loop witness is one
        short of the total.
        """
        assert len(reads) >= cls._WITNESS_READS + 1, (
            f'Expected >= {cls._WITNESS_READS} in-loop transcript reads plus the '
            f'normal-exit read, got {len(reads)} read(s): '
            f'read 0 latches seen_turn, read {cls._HELD_READ} is the extension poll held '
            f'past the old ceiling, and read {cls._HELD_READ + 1} starts only after the '
            f'kill checks that followed it let the run live. Fewer reads means the run '
            f'exited without the working-regime extension being exercised past the ceiling.'
        )

    async def test_productive_run_survives_ceiling_and_completes_normally(self, tmp_path):
        """(a) PRODUCTIVE-SURVIVES-CEILING: transcript turns keep growing across the
        old timeout_seconds ceiling; the process eventually completes normally with
        valid stdout.  Must NOT be killed at the old ceiling — timed_out stays False
        and duration_ms exceeds the old ceiling.
        """
        import time as _time

        sid = str(uuid.uuid4())

        valid_json = json.dumps({
            'result': 'ok', 'subtype': 'success', 'cost_usd': 0.02,
            'duration_ms': 300, 'num_turns': 8, 'session_id': sid,
        }).encode()
        old_ceiling = 0.1
        working_idle_secs, absolute_cap_secs = 3.0, 5.0
        reads: list[int] = []
        proc = self._make_delayed_success_proc(
            0.3, valid_json, reads_observed=reads, min_reads=self._WITNESS_READS,
            working_idle_secs=working_idle_secs, absolute_cap_secs=absolute_cap_secs,
        )
        cfg_dir = self._growing_transcript(
            tmp_path, sid, grows=lambda index: True, reads=reads, held_secs=old_ceiling,
        )

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.02),
            patch('shared.claude_runner._WATCHDOG_WORKING_POLL_SECS', 0.02),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=old_ceiling,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02, working_idle_secs=working_idle_secs, absolute_cap_secs=absolute_cap_secs),
            )
            wall = _time.monotonic() - t0

        assert result.timed_out is False, (
            'Expected the productive run to survive the old 0.1s ceiling and complete '
            'normally — continuous transcript growth must extend the working regime.'
        )
        self._assert_extension_exercised_past_ceiling(reads)
        assert result.duration_ms >= 100, (
            f'Expected duration_ms >= old ceiling (100ms), got {result.duration_ms}'
        )
        assert wall < 2.0, (
            f'Expected normal completion well under the {absolute_cap_secs}s cap, got {wall:.3f}s'
        )

    async def test_idle_kill_fires_after_progress_stops_not_at_old_ceiling(self, tmp_path):
        """(b) IDLE-KILL: transcript turns grow then go static.  Kill fires after
        idle_bound = max(working_idle_secs, timeout_seconds) of no NEW turns —
        not at the old (smaller) timeout_seconds ceiling, and well before the
        (larger) absolute_cap_secs.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = self._growing_transcript(tmp_path, sid, grows=lambda index: index < 3)

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()
        snapshot_side_effect, decided_at = _kill_decision_clock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner.snapshot_process_group', side_effect=snapshot_side_effect),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.02),
            patch('shared.claude_runner._WATCHDOG_WORKING_POLL_SECS', 0.02),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.05,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02, working_idle_secs=0.3, absolute_cap_secs=20.0),
            )

        assert result.timed_out is True
        terminate_pg_mock.assert_called_once()
        assert len(decided_at) == 1, f'Expected exactly one kill decision, got {len(decided_at)}'
        # idle_bound = max(0.3, 0.05) = 0.3s of no progress after the ~0.06s growth
        # phase → kill at ~0.36s.  The bounds time the kill decision, not the
        # teardown after it, so they separate it from the old 0.05s ceiling and
        # from the wrong 20.0s absolute cap under any load.
        decision = decided_at[0] - t0
        assert decision >= 0.2, (
            f'Expected idle-kill at ~0.36s (after progress stalls), '
            f'killed too early at {decision:.3f}s — looks like the old ceiling fired'
        )
        assert decision < 10.0, (
            f'Expected idle-kill at ~0.36s, not at the 20.0s absolute cap ({decision:.3f}s)'
        )

    async def test_b6_long_synchronous_tool_call_survives_between_ceiling_and_idle_bound(self, tmp_path):
        """(c) B6 long-tool-call safety: after turn-1 the transcript stays silent
        (no new turn) for a span between the old timeout_seconds ceiling and the
        idle_bound, then the process completes normally.  Must NOT be false-killed
        at the old ceiling — a single long synchronous tool call must survive up to
        idle_bound.
        """
        import time as _time

        sid = str(uuid.uuid4())

        valid_json = json.dumps({
            'result': 'ok', 'subtype': 'success', 'cost_usd': 0.01,
            'duration_ms': 200, 'num_turns': 1, 'session_id': sid,
        }).encode()
        old_ceiling = 0.05
        working_idle_secs, absolute_cap_secs = 3.0, 5.0
        reads: list[int] = []
        proc = self._make_delayed_success_proc(
            0.2, valid_json, reads_observed=reads, min_reads=self._WITNESS_READS,
            working_idle_secs=working_idle_secs, absolute_cap_secs=absolute_cap_secs,
        )
        cfg_dir = self._growing_transcript(
            tmp_path, sid, grows=lambda index: index == 0, reads=reads, held_secs=old_ceiling,
        )

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.02),
            patch('shared.claude_runner._WATCHDOG_WORKING_POLL_SECS', 0.02),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=old_ceiling,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02, working_idle_secs=working_idle_secs, absolute_cap_secs=absolute_cap_secs),
            )
            wall = _time.monotonic() - t0

        assert result.timed_out is False, (
            f'A single long synchronous tool call (flat turn count) between the old '
            f'{old_ceiling}s ceiling and the {working_idle_secs}s idle bound must survive, '
            f'not be false-killed at the old ceiling (B6 safety).'
        )
        self._assert_extension_exercised_past_ceiling(reads)
        assert result.duration_ms >= 50, (
            f'Expected duration_ms >= old ceiling (50ms), got {result.duration_ms}'
        )
        assert wall < 2.0

    async def test_absolute_cap_kills_continuously_productive_run(self, tmp_path):
        """(d) ABSOLUTE-CAP: transcript turns always grow (never idle) but the run
        never completes.  The absolute_cap_secs backstop fires even though the
        idle-kill never would (progress never stalls).  absolute_cap_secs is set
        below the idle_bound so the cap — not idle — is what fires.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = self._growing_transcript(tmp_path, sid, grows=lambda index: True)

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()
        snapshot_side_effect, decided_at = _kill_decision_clock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner.snapshot_process_group', side_effect=snapshot_side_effect),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.02),
            patch('shared.claude_runner._WATCHDOG_WORKING_POLL_SECS', 0.02),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.05,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02, working_idle_secs=10.0, absolute_cap_secs=0.3),
            )

        assert result.timed_out is True
        terminate_pg_mock.assert_called_once()
        assert len(decided_at) == 1, f'Expected exactly one kill decision, got {len(decided_at)}'
        # absolute_cap_secs=0.3 « idle_bound=max(10.0, 0.05)=10.0 — only the cap can fire.
        # The bounds time the kill decision, not the teardown after it, so 4.0s
        # separates the ~0.3s cap from the wrong 10.0s idle bound under any load.
        decision = decided_at[0] - t0
        assert decision >= 0.2, f'Expected cap-kill at ~0.3s, killed too early at {decision:.3f}s'
        assert decision < 4.0, (
            f'Expected cap-kill at ~0.3s, not at the 10.0s idle bound ({decision:.3f}s)'
        )

    async def test_unreadable_transcript_degrades_to_old_ceiling_even_with_extension_params_set(self, tmp_path):
        """(e) UNREADABLE-DEGRADE: no transcript is ever written, so every read is None (B7
        conservative degrade), so seen_turn never latches and the extension never
        engages — even though working_idle_secs/absolute_cap_secs are both set (and
        far larger than timeout_seconds).  The old flat timeout_seconds ceiling must
        still fire.  Does not depend on _WATCHDOG_WORKING_POLL_SECS — the extension
        never reaches the post-latch branch that would consult it.
        """
        import time as _time

        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()

        proc = make_watchdog_proc()
        terminate_pg_mock = AsyncMock()
        snapshot_side_effect, decided_at = _kill_decision_clock()

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.terminate_process_group', terminate_pg_mock),
            patch('shared.claude_runner.snapshot_process_group', side_effect=snapshot_side_effect),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.02),
        ):
            t0 = _time.monotonic()
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.2,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir, startup_grace_secs=0.02, working_idle_secs=5.0, absolute_cap_secs=10.0),
            )

        assert result.timed_out is True
        assert result.transcript_turns is None
        terminate_pg_mock.assert_called_once()
        assert len(decided_at) == 1, f'Expected exactly one kill decision, got {len(decided_at)}'
        # The bounds time the kill decision, not the teardown after it, so 3.0s
        # separates the 0.2s ceiling from the wrong extended ceilings (5.0s idle /
        # 10.0s cap) under any load.
        decision = decided_at[0] - t0
        assert decision >= 0.2, (
            f'Expected kill at the old 0.2s ceiling, killed too early at {decision:.3f}s'
        )
        assert decision < 3.0, (
            f'Expected kill at the old ~0.2s ceiling (extension never engages on an '
            f'unreadable transcript), got {decision:.3f}s — looks like the huge idle/cap '
            f'params (5.0s idle / 10.0s cap) leaked into the degrade path'
        )


# ── INV-4: the unreadable-transcript storm escape, wiring half (task 4003) ────

_ESCAPE_NEEDLE = 'Transcript UNREADABLE'


# One transcript read made to outlive the fake child, so the starvation the
# class's poll-count preconditions depend on is reproduced on any host.
_STARVATION_STALL_SECS = 0.5


# How long the fake child waits for its poll-count barrier before giving up and
# exiting anyway. ORDERING INVARIANT, stated here and nowhere else: well under
# the 30s startup_grace_secs/absolute_cap_secs these tests pass, so a valve trip
# can never manufacture a spurious escape record or kill, and far under the 300s
# pytest timeout. 10s is ~7x this harness's measured worst case (~0.25s per poll
# under 40-way contention x the 6 polls the largest required_reads needs).
_CHILD_RELEASE_TIMEOUT_SECS = 10.0


def _escape_records(caplog):
    """The storm-escape WARNINGs emitted during a driven watchdog run.

    The WARNING is the product here: `note_unreadable_transcript` deliberately
    keeps no process-wide counter (nothing in production read one), so the log
    record IS the observable and the assertion is made on it directly.
    """
    return [
        r for r in caplog.records
        if r.levelno >= logging.WARNING and _ESCAPE_NEEDLE in r.getMessage()
    ]


@pytest.mark.asyncio
class TestUnreadableTranscriptEscapeWiring:
    """The watchdog loop must surface an unreadable transcript, once, past grace.

    The unit half (test_transcript_unreadable_escape.py) pins the helper. This
    pins that the loop actually calls it, gated on the SAME wall-clock grace the
    startup kill uses, latched to one record per crossing, and only for roles
    configured to have a transcript.

    The escape must not change any kill decision — "NEVER kill on None" stays
    exactly as it is. It only makes the degrade observable.

    DETERMINISM.  The fake child exits on a poll-count handshake, not a timer:
    it blocks until the watchdog has read the transcript `required_reads` times,
    which each test states at its own call site as the precondition its
    `call_count` assertion consumes. The wait is valve-bounded, so a watchdog
    that stops polling fails that assertion instead of hanging the suite. The
    scope-bound test is the exception: nothing can ever hand its barrier a read,
    so it asserts ZERO reads over a valve-bounded lifetime, which is what keeps
    that assertion falsifiable rather than a no-op.

    The child used to live a fixed 0.25s while the watchdog polled at 5ms, which
    made every poll count a race: measured 33-46 polls standalone, but 4/480
    failures under 40-way process contention with counts down to 1 and 5. That
    is the defect, and it is not re-derivable from the code that replaced it.
    Widening the lifetime was the rejected alternative — it buys a bigger
    constant on the same race, and this file's sibling wall-clock bound has been
    widened four times already. The post-fix soak that settled it is recorded on
    task 5112 rather than restated here, where it would read as a live guarantee
    long after the harness moved on.
    """

    @staticmethod
    def _proc(release: asyncio.Event, release_timeout_secs: float):
        """A process that stays pending until the watchdog has polled enough times.

        The child exits on `release`, which `_drive`'s lookup hook sets once
        `required_reads` polls have happened — not on a timer, so no amount of
        host contention can decide how many polls a test observes.

        The wait is bounded, and the TimeoutError SUPPRESSED rather than raised:
        a barrier that never opens must leave the child exiting NORMALLY, so
        `run_cli_subprocess` takes its normal-exit path and the surviving failure is
        the caller's poll-count assertion rather than a spurious `timed_out=True`
        routed through the kill block.
        """
        payload = json.dumps({
            'result': 'ok',
            'subtype': 'success',
            'cost_usd': 0.01,
            'duration_ms': 100,
            'num_turns': 1,
            'session_id': 'sess-escape',
        }).encode()

        async def _communicate(input=None):
            with contextlib.suppress(TimeoutError):
                # noqa: wall-clock-deadline — a never-opening barrier must end as a normal exit so the poll-count assertion reports it  # debt: ticket tkt_0RVCE77JGW0CZGWPSFFZ00REB5
                await asyncio.wait_for(release.wait(), timeout=release_timeout_secs)
            return (payload, b'')

        proc = MagicMock()
        proc.communicate = AsyncMock(side_effect=_communicate)
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        proc.returncode = 0
        proc.pid = 4003
        return proc

    async def _drive(
        self,
        tmp_path,
        *,
        turns_script,
        required_reads: int,
        config_dir,
        session_id,
        startup_grace_secs=0.0,
        working_idle_secs=None,
        absolute_cap_secs=None,
        release_timeout_secs: float = _CHILD_RELEASE_TIMEOUT_SECS,
    ):
        """Run the watchdog loop at millisecond cadence over a scripted real transcript.

        Returns the number of transcript POLLS the watchdog loop made.  Every
        read globs the config dir once, so an observed config dir counts them,
        and before read *i* it lays the transcript down as ``turns_script(i)``
        says: None removes it (the read is unreadable), *n* writes *n*
        assistant turns.  When a transcript is configured (config dir AND
        session id), the normal-exit path reads it once more after the child is
        released; that read is not a poll, so it is checked and subtracted
        here. A watchdog that never polls therefore returns 0, and every
        caller's ``reads >= required_reads`` precondition keeps its power.

        `required_reads` is the caller's stated precondition: the fake child stays
        pending until the watchdog has polled the transcript that many times, or
        until the valve fires. A run that can never produce a read is bounded by
        `release_timeout_secs` alone — pre-setting the barrier instead would end
        the run before the first poll body ever executes, which silently makes
        any `call_count` assertion over it unfalsifiable.
        """
        assert required_reads >= 1, 'a pre-opened barrier makes call_count unfalsifiable'
        loop = asyncio.get_running_loop()
        release = asyncio.Event()
        proc = self._proc(release, release_timeout_secs)

        reads = [0]

        def scripted_lookup():
            index = reads[0]
            reads[0] += 1
            turns = turns_script(index)
            if turns is None:
                transcript_file.unlink(missing_ok=True)
            else:
                write_transcript(plain_dir, session_id, [assistant_record([])] * turns)
            # The read is dispatched through `asyncio.to_thread`, so this runs on
            # a worker thread and must not touch the Event directly. Re-releasing
            # on later reads is idempotent.
            if reads[0] >= required_reads:
                loop.call_soon_threadsafe(release.set)

        if config_dir is not None:
            plain_dir = Path(config_dir)
            plain_dir.mkdir(parents=True, exist_ok=True)
            transcript_file = plain_dir / 'projects' / 'p' / f'{session_id}.jsonl'
            config_dir = observed_config_dir(plain_dir, scripted_lookup)

        async def fake_exec(*args, **kwargs):
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner._WATCHDOG_POLL_SECS', 0.005),
            patch('shared.claude_runner._WATCHDOG_WORKING_POLL_SECS', 0.005),
            patch('shared.claude_runner._WATCHDOG_MIN_POLL_SECS', 0.001),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=30.0,
                transcript=TranscriptWatch(session_id=session_id, config_dir=config_dir, startup_grace_secs=startup_grace_secs, working_idle_secs=working_idle_secs, absolute_cap_secs=absolute_cap_secs),
            )

        # The process exited normally — no kill decision was taken, which is the
        # invariant the escape must not disturb.
        assert result.timed_out is False, 'the escape must not change the kill decision'
        exit_reads = 1 if (config_dir is not None and session_id) else 0
        assert reads[0] >= exit_reads, (
            f'the normal-exit path must read a configured transcript once; got '
            f'{reads[0]} lookup(s) in total'
        )
        return reads[0] - exit_reads

    async def test_a_slow_read_cannot_starve_the_poll_count(self, tmp_path, caplog):
        """One slow transcript read must not decide how many polls a test gets.

        Every behavioural test below states a `call_count >= N` precondition, and
        those preconditions used to be a RACE: the fake child lived a fixed
        wall-clock span while `_drive` polls at millisecond cadence, so the count
        was settled by how many times a contended loop got round the watchdog.
        Measured in the low tail of 480 runs under 40-way process contention:
        poll counts of 1, 1, 1 and 5 — `call_count == 1` being exactly the value
        esc-5216-5 reported from the field.

        The mechanism at that tail is ONE read outliving the whole child, so a
        sleep inside the side_effect reproduces it deterministically instead of
        probabilistically: the read is dispatched through `asyncio.to_thread`, so
        the sleep stalls the loop's await exactly the way executor-queue
        saturation does, with no host load required.  The sleep runs in the
        first read's config-dir lookup, on that worker thread. Same principle the
        stdin-starvation block below already states for its own gap injection —
        the failure is not "load" per se, it is the gap, so the test injects
        exactly the gap.
        """
        import time as _time

        def _stalling_read(index):
            if index == 0:
                _time.sleep(_STARVATION_STALL_SECS)
            return None

        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=_stalling_read,
                required_reads=3,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                startup_grace_secs=30.0,
            )

        assert reads >= 3, (
            f'a read slower than the child must not decide how many polls this '
            f'class gets: the child has to stay pending until the watchdog has '
            f'actually polled, not until a timer expires; got '
            f'{reads}'
        )

    async def test_an_unreachable_read_count_releases_the_child_instead_of_hanging(
        self, tmp_path, caplog
    ):
        """An unreachable `required_reads` must fail the assertion, not hang the suite.

        The handshake is only safe if a watchdog that stops polling still ends
        the run. shared/pyproject.toml's timeout block records what the
        alternative costs: a pytest-timeout breach under
        `timeout_method = "signal"` with `--max-worker-restart=0` degrades into
        the "shifting victim" false red, failing whatever unrelated test was on
        the killed xdist worker. A barrier that can hang converts a clean
        per-test red into that, so the valve is what keeps the failure
        attributable to the test that actually broke.

        The barrier here provably cannot open: a readable transcript latches
        `seen_turn` on the first read and the progress extension is off, so the
        loop never reads again — one read, forever short of the count demanded.

        Both assertions are deliberately loose. The property under test is that
        the run ENDED with the barrier still shut; the exact poll count and the
        exact wall clock are scheduling artefacts, and pinning either would put
        this test back on the race the rest of the class exists to remove.
        """
        import time as _time

        unreachable_reads = 5

        started = _time.monotonic()
        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=lambda index: 1,
                required_reads=unreachable_reads,
                release_timeout_secs=0.05,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                startup_grace_secs=30.0,
            )
        elapsed = _time.monotonic() - started

        assert elapsed < 30.0, (
            f'an unsatisfiable barrier must be released by the valve, not waited '
            f'out at the 300s pytest timeout; the run took {elapsed:.2f}s'
        )
        assert reads < unreachable_reads, (
            f'the valve must release the child WITHOUT the barrier being '
            f'satisfied, so the surviving failure is the caller\'s own poll-count '
            f'assertion; got {reads} of the {unreachable_reads} '
            f'polls demanded'
        )

    async def test_escape_fires_once_when_transcript_never_readable(self, tmp_path, caplog):
        """A transcript still unreadable past grace fires the escape exactly once.

        This is the test that would have fired on 2026-07-18. Every poll of every
        recon stage read None for three weeks and nothing said so.

        ONCE, not once per poll: a wedged invocation polls its transcript for the
        whole of a long run, and one WARNING per poll would bury the very signal
        this exists to raise. The caller owns that latch.
        """
        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=lambda index: None,
                required_reads=3,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                startup_grace_secs=0.0,
            )

        assert reads >= 3, (
            f'harness must produce several polls for "once" to mean anything; '
            f'got {reads}'
        )
        records = _escape_records(caplog)
        assert len(records) == 1, (
            f'an always-unreadable transcript must fire exactly one escape over '
            f'{reads} polls; got {[r.getMessage() for r in records]}'
        )

    async def test_no_escape_inside_grace(self, tmp_path, caplog):
        """An unreadable transcript INSIDE the grace window is silent.

        The gate is wall-clock, and this is the regime it exists to protect: the
        session JSONL does not exist until the CLI writes its first record, and a
        recon stage spawns with fused-memory + escalation MCP servers to
        initialise first. A poll-count gate of 3 would fire ~15s after spawn and
        so emit this WARNING once on every healthy invocation.
        """
        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=lambda index: None,
                required_reads=3,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                # The driven run is over in milliseconds; nothing may fire inside 30s.
                startup_grace_secs=30.0,
            )

        assert reads >= 3, (
            f'harness must actually poll for this to mean anything; '
            f'got {reads}'
        )
        records = _escape_records(caplog)
        assert not records, (
            f'no escape may fire inside grace over {reads} polls; '
            f'got {[r.getMessage() for r in records]}'
        )

    async def test_no_escape_when_transcript_readable(self, tmp_path, caplog):
        """A readable transcript never fires the escape, even with grace at zero."""
        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=lambda index: 1,
                required_reads=1,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                startup_grace_secs=0.0,
            )

        assert reads >= 1, (
            f'a run that never read the transcript proves nothing about the escape; '
            f'got {reads} polls'
        )
        records = _escape_records(caplog)
        assert not records, (
            f'a readable transcript must not fire; got {[r.getMessage() for r in records]}'
        )

    async def test_latch_clears_on_a_readable_read(self, tmp_path, caplog):
        """A relapse after a readable read is a NEW crossing and fires again.

        Alternates None/1 with the progress extension engaged, so ``seen_turn``
        latches on the first readable poll and the loop keeps reading every poll
        via the extension branch (without the extension it would short-circuit
        all further reads and the alternation would be untestable). The idle and
        absolute bounds are far beyond this run's length, so no kill is in play.
        """
        with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
            reads = await self._drive(
                tmp_path,
                turns_script=lambda index: None if index % 2 == 0 else 1,
                required_reads=6,
                config_dir=tmp_path / 'cfg',
                session_id='sid',
                startup_grace_secs=0.0,
                working_idle_secs=30.0,
                absolute_cap_secs=30.0,
            )

        assert reads >= 6, (
            f'need several alternations for this to mean anything; '
            f'got {reads} polls'
        )
        records = _escape_records(caplog)
        assert len(records) >= 2, (
            f'each relapse after a readable read is a new crossing; got '
            f'{[r.getMessage() for r in records]} over {reads} polls'
        )

    async def test_no_escape_without_config_dir_or_session_id(self, tmp_path, caplog):
        """A role with no transcript configured is out of scope and never fires.

        The watchdog never reads a transcript for such a role, so its Nones mean
        nothing — counting them would be noise, not signal. This is the scope
        bound from the amendment.

        The child's lifetime here is bounded by the valve rather than by the
        handshake: a run that can never read has nothing to hand the barrier, so
        pre-setting it would end the run before the first poll body and take this
        assertion's power with it.

        Reads are counted on the config dir, so the read-count assertion has
        power only in the ``session_id=None`` case; with no config dir the
        no-escape assertion carries the case alone.
        """
        for config_dir, session_id in (
            (None, 'sid'),
            (tmp_path / 'cfg', None),
            (None, None),
        ):
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger='shared.claude_runner'):
                reads = await self._drive(
                    tmp_path,
                    turns_script=lambda index: None,
                    required_reads=1,
                    release_timeout_secs=0.25,
                    config_dir=config_dir,
                    session_id=session_id,
                    startup_grace_secs=0.0,
                )

            assert reads == 0, (
                f'no transcript read is expected for config_dir={config_dir!r} '
                f'session_id={session_id!r}; got {reads} calls'
            )
            records = _escape_records(caplog)
            assert not records, (
                f'must not fire for config_dir={config_dir!r} session_id={session_id!r}; '
                f'got {[r.getMessage() for r in records]}'
            )


# ── model_id threaded from transcript onto AgentResult (task 4826) ──────────


def _write_model_transcript(config_dir: Path, session_id: str, records: list[dict]) -> None:
    slug_dir = config_dir / 'projects' / 'slug-model'
    slug_dir.mkdir(parents=True, exist_ok=True)
    (slug_dir / f'{session_id}.jsonl').write_text(
        '\n'.join(json.dumps(r) for r in records) + '\n'
    )


def _normal_exit_proc(stdout: bytes = CLAUDE_VALID_JSON_STDOUT.encode()) -> MagicMock:
    proc = MagicMock()
    proc.communicate = AsyncMock(return_value=(stdout, b''))
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = 0
    proc.pid = 12345
    return proc


def _sigkill_proc() -> MagicMock:
    proc = MagicMock()
    proc.communicate = AsyncMock(side_effect=TimeoutError)
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = None
    proc.pid = 12345
    return proc


# Two assistant turns served by a real model, the second of which launches a
# background Bash command the CLI confirms and nothing reaps — so ONE transcript
# yields all three normal-exit signals at once: transcript_turns == 2,
# ended_awaiting_background is True, model_id == 'claude-opus-5'.
_MODEL_AND_ABANDONED_LAUNCH_RECORDS = [
    {'type': 'user', 'message': {'role': 'user', 'content': 'go'}},
    assistant_record(
        [{'type': 'text', 'text': 'kick off the long build'}], model='claude-opus-5'
    ),
    assistant_record([bash_launch(command='./long-build.sh')], model='claude-opus-5'),
    bg_launch_result(),
]


@pytest.mark.asyncio
class TestRunSubprocessStampsModelId:
    """``run_cli_subprocess`` derives ``model_id`` from the on-disk transcript.

    The normal-exit read count is NOT asserted here: the single-read property
    for this seam is owned by
    ``test_cli_invoke_transcript_offloop.py::TestNormalExitReadOffLoop``.
    """

    async def test_normal_exit_stamps_model_id_alongside_existing_signals(self, tmp_path):
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        _write_model_transcript(cfg_dir, sid, _MODEL_AND_ABANDONED_LAUNCH_RECORDS)

        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            AsyncMock(return_value=_normal_exit_proc()),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.timed_out is False
        assert result.model_id == 'claude-opus-5'
        assert result.transcript_turns == 2
        assert result.ended_awaiting_background is True

    async def test_normal_exit_model_id_none_without_config_dir(self, tmp_path):
        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            AsyncMock(return_value=_normal_exit_proc()),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=str(uuid.uuid4()), config_dir=None),
            )

        assert result.model_id is None
        assert result.transcript_turns is None
        assert result.ended_awaiting_background is False

    async def test_normal_exit_model_id_none_without_session_id(self, tmp_path):
        cfg_dir = tmp_path / 'cfg'
        cfg_dir.mkdir()
        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            AsyncMock(return_value=_normal_exit_proc()),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=None, config_dir=cfg_dir),
            )

        assert result.model_id is None
        assert result.transcript_turns is None
        assert result.ended_awaiting_background is False

    async def test_normal_exit_model_id_none_when_transcript_missing(self, tmp_path):
        cfg_dir = tmp_path / 'cfg'
        (cfg_dir / 'projects' / 'slug-model').mkdir(parents=True)
        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            AsyncMock(return_value=_normal_exit_proc()),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=str(uuid.uuid4()), config_dir=cfg_dir),
            )

        assert result.model_id is None
        assert result.transcript_turns is None
        assert result.ended_awaiting_background is False

    async def test_normal_exit_model_id_none_when_transcript_has_no_model(self, tmp_path):
        """A transcript with turns but no model field leaves model_id None
        while transcript_turns is still counted."""
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        _write_model_transcript(
            cfg_dir, sid,
            [{'type': 'assistant', 'content': 'turn 1'}, {'type': 'assistant', 'content': 'turn 2'}],
        )
        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            AsyncMock(return_value=_normal_exit_proc()),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=5.0,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.model_id is None
        assert result.transcript_turns == 2
        assert result.ended_awaiting_background is False

    async def test_timeout_path_stamps_model_id_without_disturbing_turns(self, tmp_path):
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        _write_model_transcript(
            cfg_dir, sid,
            [
                {'type': 'system', 'content': 'init'},
                {'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}},
                {'type': 'user', 'content': 'reply'},
                {'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}},
                {'type': 'assistant', 'message': {'model': '<synthetic>'}},
            ],
        )

        with (
            patch(
                'shared.claude_runner.asyncio.create_subprocess_exec',
                AsyncMock(return_value=_sigkill_proc()),
            ),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.timed_out is True
        assert result.model_id == 'claude-sonnet-5'
        assert result.transcript_turns == 3

    async def test_timeout_path_stamps_agentic_turns(self, tmp_path):
        """The kill path counts this process's round-trips from the same re-read."""
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        after_start = datetime.now(UTC).replace(microsecond=0) + timedelta(hours=1)
        stamp = after_start.isoformat().replace('+00:00', 'Z')

        def assistant(message_id: str) -> dict:
            return {
                'type': 'assistant',
                'timestamp': stamp,
                'message': {'id': message_id, 'model': 'claude-sonnet-5', 'content': []},
            }

        _write_model_transcript(
            cfg_dir, sid,
            [assistant('msg_1'), assistant('msg_1'), assistant('msg_2'), assistant('msg_3')],
        )

        with (
            patch(
                'shared.claude_runner.asyncio.create_subprocess_exec',
                AsyncMock(return_value=_sigkill_proc()),
            ),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        assert result.timed_out is True
        assert result.agentic_turns == 3
        assert result.transcript_turns == 4

    async def test_timeout_path_model_id_none_without_session_id(self, tmp_path):
        with (
            patch(
                'shared.claude_runner.asyncio.create_subprocess_exec',
                AsyncMock(return_value=_sigkill_proc()),
            ),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            result = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=None, config_dir=tmp_path),
            )

        assert result.timed_out is True
        assert result.model_id is None
        assert result.transcript_turns is None

    async def test_model_id_survives_parse_on_timeout_path(self, tmp_path):
        """End-to-end: a SIGKILLed run lands on the empty-output parse branch
        and still carries the served model id to AgentResult."""
        sid = str(uuid.uuid4())
        cfg_dir = tmp_path / 'cfg'
        _write_model_transcript(
            cfg_dir, sid, [{'type': 'assistant', 'message': {'model': 'claude-opus-5'}}],
        )

        with (
            patch(
                'shared.claude_runner.asyncio.create_subprocess_exec',
                AsyncMock(return_value=_sigkill_proc()),
            ),
            patch('shared.claude_runner.terminate_process_group', new_callable=AsyncMock),
        ):
            sub = await run_cli_subprocess(
                ['fake'], cwd=tmp_path, env={},
                backend='claude', model='opus', timeout_seconds=0.1,
                transcript=TranscriptWatch(session_id=sid, config_dir=cfg_dir),
            )

        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_timeout_killed_with_progress'
        assert agent.model_id == 'claude-opus-5'
