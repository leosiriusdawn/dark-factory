"""The agent CLI below ``invoke_agent``, supervised by the real watchdog at a compressed time scale.

``ScaledWatchdogCli.runner`` is a ``CliRunner`` (the spawn seam ``invoke_agent``
takes as ``runner=``). It records the ``TranscriptWatch`` and ``timeout_seconds``
the workflow passed, unscaled, so a caller can prove the configured bounds
reached the watchdog. It writes the scripted child's transcript where the CLI
would. It then divides every bound by ``TIME_COMPRESSION`` and awaits the REAL
``shared.claude_runner.run_cli_subprocess``, and parses the kill line that run
rendered into a ``KillLine``.

Two design constraints shape it:
- The watchdog cannot be time-scaled through config: ``OrchestratorConfig``
  rejects a ``timeouts.startup_grace_secs`` below the MCP connect limit plus
  its margin (the 'mcp-connect-limit-below-startup-grace' validator).
  Dividing the bounds at this seam keeps config at its package defaults.
- The child is spawned through ``shared.claude_runner.spawn_group_leader``,
  not ``asyncio.create_subprocess_exec``: patching that global also catches
  the workflow's own git spawns. The spawn fake and the process-group fakes
  are installed once for the whole run, never per call, so concurrent runs
  never restore one another's patch. Every fake pid is above Linux's pid_max
  ceiling (2**22), so no signal can reach a real process.

The fake child mirrors ``shared/tests/_watchdog_fakes.py::make_watchdog_proc``,
and ``KillLine.parse`` mirrors its ``parse_kill_stderr`` over
``shared/src/shared/watchdog_bounds.py::render_kill_stderr``'s wording. That
kit is not on orchestrator/tests' import path.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import re
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from shared.cgroup_placement import CgroupPlacement
from shared.claude_runner import ArgvWrapper, CliRunner, TranscriptWatch, run_cli_subprocess
from shared.cli_result import SubprocessResult
from shared.watchdog_bounds import KillRegime

__all__ = ['TIME_COMPRESSION', 'CliChild', 'KillLine', 'ScaledWatchdogCli', 'WatchdogRun']

TIME_COMPRESSION = 2400

_PID_ABOVE_PID_MAX = 2**22 + 1
_KILL_LINE = re.compile(r'after \d+\.\ds: (\w+) timeout \(bound=(\d+(?:\.\d+)?)s')


class CliChild(Enum):
    """What the scripted CLI does before the watchdog kills it."""

    STARTED_THEN_SILENT_529 = 'started_then_silent_529'
    """Startup completed (one transcript record), then silence; SIGTERM flushes a 529 result."""

    PRE_STARTUP_WEDGE = 'pre_startup_wedge'
    """Never finished starting (an empty transcript); SIGTERM flushes nothing."""


@dataclass(frozen=True)
class KillLine:
    """The regime and bound a ``render_kill_stderr`` line names."""

    regime: KillRegime
    bound_secs: float

    @classmethod
    def parse(cls, stderr: str) -> KillLine:
        match = _KILL_LINE.search(stderr)
        if match is None:
            raise AssertionError(f'stderr names no time-bound watchdog kill: {stderr!r}')
        return cls(KillRegime(match[1]), float(match[2]))


@dataclass(frozen=True)
class WatchdogRun:
    """One supervised run: the bounds as received, the compression, and what the watchdog did."""

    task_id: str
    child: CliChild
    startup_grace_secs: float
    server_error_startup_grace_secs: float | None
    timeout_seconds: float | None
    factor: int
    kill: KillLine
    duration_ms: int
    timed_out: bool
    transcript_turns: int | None


class ScaledWatchdogCli:
    """The spawn boundary for every watchdog-supervised run in one simulation."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._children: dict[Path, MagicMock] = {}
        self._pids = itertools.count(_PID_ABOVE_PID_MAX)
        self.runs: list[WatchdogRun] = []
        monkeypatch.setattr('shared.claude_runner.spawn_group_leader', self._spawn)
        monkeypatch.setattr('shared.claude_runner.terminate_process_group', AsyncMock())
        monkeypatch.setattr('shared.claude_runner.snapshot_process_group', lambda _pgid: '')

    async def _spawn(self, *_argv: str, cwd: str, **_kwargs: object) -> MagicMock:
        child = self._children.pop(Path(cwd), None)
        if child is None:
            raise AssertionError(f'a real CLI spawn was attempted in {cwd}: no scripted child is registered')
        return child

    def runs_of(self, task_id: str) -> list[WatchdogRun]:
        return [run for run in self.runs if run.task_id == task_id]

    def runner(self, task_id: str, child: CliChild) -> CliRunner:
        async def run(
            cmd: list[str],
            cwd: Path,
            env: dict[str, str],
            *,
            backend: str,
            model: str,
            timeout_seconds: float | None = None,
            stdin_data: bytes | None = None,
            wrap_argv: ArgvWrapper | None = None,
            transcript: TranscriptWatch | None = None,
            placement: CgroupPlacement | None = None,
        ) -> SubprocessResult:
            assert transcript is not None and transcript.session_id and transcript.config_dir, (
                f'task {task_id}: the watchdog got no session to watch: {transcript!r}'
            )
            _write_transcript(transcript.config_dir, transcript.session_id, child)
            self._children[Path(cwd)] = self._proc(child, transcript.session_id)
            result = await run_cli_subprocess(
                cmd, cwd, env,
                backend=backend, model=model,
                timeout_seconds=_scaled(timeout_seconds),
                stdin_data=stdin_data, wrap_argv=wrap_argv,
                transcript=_scaled_watch(transcript), placement=placement,
            )
            self.runs.append(WatchdogRun(
                task_id=task_id,
                child=child,
                startup_grace_secs=transcript.startup_grace_secs,
                server_error_startup_grace_secs=transcript.server_error_startup_grace_secs,
                timeout_seconds=timeout_seconds,
                factor=TIME_COMPRESSION,
                kill=KillLine.parse(result.stderr),
                duration_ms=result.duration_ms,
                timed_out=result.timed_out,
                transcript_turns=result.transcript_turns,
            ))
            return result

        return run

    def _proc(self, child: CliChild, session_id: str) -> MagicMock:
        """A child whose communicate() hangs until the watchdog's kill, then flushes or wedges."""
        flush = (
            (json.dumps(_flushed_529(session_id)).encode(), b'')
            if child is CliChild.STARTED_THEN_SILENT_529 else None
        )
        calls = 0

        async def communicate(input: bytes | None = None) -> tuple[bytes, bytes]:
            nonlocal calls
            calls += 1
            if calls == 1:
                await asyncio.Event().wait()
            if flush is None:
                raise TimeoutError
            return flush

        proc = MagicMock()
        proc.communicate = communicate
        proc.wait = AsyncMock()
        proc.returncode = None
        proc.pid = next(self._pids)
        return proc


def _flushed_529(session_id: str) -> dict[str, object]:
    return {
        'type': 'result', 'subtype': 'error_during_execution', 'is_error': True,
        'api_error_status': 529, 'num_turns': 0, 'result': '', 'session_id': session_id,
    }


def _write_transcript(config_dir: Path, session_id: str, child: CliChild) -> None:
    path = config_dir / 'projects' / 'storm-lane' / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    records = (
        [{'type': 'user', 'sessionId': session_id, 'message': {'role': 'user', 'content': 'Implement step-1.'}}]
        if child is CliChild.STARTED_THEN_SILENT_529 else []
    )
    path.write_text(''.join(json.dumps(record) + '\n' for record in records))


def _scaled(bound: float | None) -> float | None:
    return None if bound is None else bound / TIME_COMPRESSION


def _scaled_watch(watch: TranscriptWatch) -> TranscriptWatch:
    return replace(
        watch,
        startup_grace_secs=watch.startup_grace_secs / TIME_COMPRESSION,
        server_error_startup_grace_secs=_scaled(watch.server_error_startup_grace_secs),
        working_idle_secs=_scaled(watch.working_idle_secs),
        absolute_cap_secs=_scaled(watch.absolute_cap_secs),
    )
