"""Tests for shared.claude_runner.run_cli_subprocess's cgroup placement: the join and the reading.

PRD ``plans/per-consumer-resource-recording-prd.md`` C5/D9 and the §7 row
"Agent joins before exec, sandbox on". The placement is a
``_cgroup_placement_doubles.FakeCgroupPlacement`` over plain tmp directories:
the runner's join prefix writes the pid into a regular ``cgroup.procs`` file
there, and the stub CLI checks it from its first statement.
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from _cgroup_placement_doubles import CGROUP_PROCS, FakeCgroupPlacement

from shared.cgroup_placement import CgroupCapture
from shared.claude_runner import TranscriptWatch, invoke_claude_agent, run_cli_subprocess
from shared.testing_cli_runner import RecordingRunner, canned_claude_result, pin_claude_binary
from shared.testing_stdin import make_starving_exec

pytestmark = pytest.mark.medium

_JOIN_SCRIPT = '{ printf "%s\\n" "$$" >"$0"; } 2>/dev/null; exec "$@"'
_PLACEMENT_ENV_VAR = 'DF_TEST_PLACEMENT_ENV'

# The first statement after the imports checks whether this process's pid is
# in the cgroup.procs named by argv[1]: the join happened before the CLI ran.
_STUB = """\
import os, sys
procs = sys.argv[1] if len(sys.argv) > 1 else ''
try:
    joined = str(os.getpid()) in open(procs).read().split()
except OSError:
    joined = False
print('JOINED' if joined else 'NOT')
data = sys.stdin.buffer.read() if not sys.stdin.isatty() else b''
print(f'GOT:{len(data)}')
print('ENV:' + os.environ.get('DF_TEST_PLACEMENT_ENV', '-'))
if not data:
    print('no stdin data received', file=sys.stderr)
"""


def _stub(tmp_path: Path) -> Path:
    stub = tmp_path / 'stub_cli.py'
    stub.write_text(_STUB)
    return stub


def _exec_in_place(path: Path, body: str = 'exec "$@"') -> Path:
    path.write_text(f'#!/bin/sh\n{body}\n')
    path.chmod(0o755)
    return path


def _base_env() -> dict[str, str]:
    return {'PATH': os.environ.get('PATH', '')}


class _CapturingExec:
    """A ``create_subprocess_exec`` fake that records the argv and env, then really spawns."""

    def __init__(self, inner=None) -> None:
        self._inner = inner if inner is not None else asyncio.create_subprocess_exec
        self.args: list[str] = []
        self.kwargs: dict = {}

    async def exec(self, *args, **kwargs):
        self.args = list(args)
        self.kwargs = dict(kwargs)
        return await self._inner(*args, **kwargs)


async def _run(tmp_path: Path, cmd: list[str], placement, **kw):
    capture = _CapturingExec(kw.pop('inner_exec', None))
    with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=capture.exec):
        result = await run_cli_subprocess(
            cmd, tmp_path, env=kw.pop('env', _base_env()),
            backend='claude', model='stub', placement=placement, **kw,
        )
    return result, capture


def _lines(stdout: str) -> list[str]:
    return stdout.strip().splitlines()


class TestAgentJoinsBeforeExec:
    @pytest.mark.timeout(30)
    async def test_join_is_outermost_and_stdin_survives_the_full_chain(self, tmp_path):
        stub = _stub(tmp_path)
        govern = _exec_in_place(tmp_path / 'cpu-governed-exec.sh', 'shift 3\nexec "$@"')
        sandbox = _exec_in_place(tmp_path / 'sandbox.sh')
        root = tmp_path / 'svc'
        procs = root / 'agent-1' / CGROUP_PROCS
        placement = FakeCgroupPlacement(root)
        payload = b'Z' * 4242

        result, capture = await _run(
            tmp_path, [sys.executable, str(stub), str(procs)], placement,
            env={**_base_env(), 'DF_AGENT_CPU_GOVERN': str(govern), 'DF_AGENT_CPU_NICE': '10'},
            wrap_argv=lambda cmd: [str(sandbox), *cmd],
            stdin_data=payload,
            timeout_seconds=20.0,
            transcript=TranscriptWatch(),
            inner_exec=make_starving_exec(1.0),
        )

        assert capture.args == [
            '/bin/sh', '-c', _JOIN_SCRIPT, str(procs),
            str(govern), '--role', 'task', '--',
            'nice', '-n', '10',
            str(sandbox), sys.executable, str(stub), str(procs),
        ]
        assert result.returncode == 0, result.stderr
        assert _lines(result.stdout)[:2] == ['JOINED', f'GOT:{len(payload)}']
        assert 'no stdin data received' not in result.stderr
        child_env = capture.kwargs['env']
        assert 'DF_AGENT_CPU_GOVERN' not in child_env
        assert 'DF_AGENT_CPU_NICE' not in child_env
        assert placement.joined[root / 'agent-1'] == [int(procs.read_text())]

    @pytest.mark.timeout(30)
    async def test_the_placement_env_reaches_the_child(self, tmp_path):
        placement = FakeCgroupPlacement(tmp_path / 'svc', env={_PLACEMENT_ENV_VAR: 'placed'})

        result, capture = await _run(
            tmp_path, [sys.executable, str(_stub(tmp_path))], placement,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        assert 'ENV:placed' in _lines(result.stdout)
        assert capture.kwargs['env'][_PLACEMENT_ENV_VAR] == 'placed'


class TestTheReadingRidesBack:
    @pytest.mark.timeout(30)
    async def test_the_result_carries_after_attempts_reading(self, tmp_path):
        placement = FakeCgroupPlacement(tmp_path / 'svc')

        result, _ = await _run(
            tmp_path, [sys.executable, str(_stub(tmp_path))], placement,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        [reading] = placement.readings
        assert result.cgroup_resources is reading
        assert reading.cgroup_capture is CgroupCapture.EXIT
        assert reading.cpu_usec == 1000
        assert len(placement.placed) == 1
        assert placement.after_calls == placement.placed
        assert placement.after_calls[0] is placement.placed[0]

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize(
        'transcript', [None, TranscriptWatch()], ids=['flat', 'claude'],
    )
    async def test_a_timed_out_attempt_still_reads_once(self, tmp_path, transcript):
        placement = FakeCgroupPlacement(tmp_path / 'svc')

        result, _ = await _run(
            tmp_path, ['sleep', '30'], placement,
            timeout_seconds=0.5, transcript=transcript,
        )

        assert result.timed_out is True
        [reading] = placement.readings
        assert result.cgroup_resources is reading
        assert len(placement.after_calls) == 1


class TestAPlacementNeverStopsASpawn:
    @pytest.mark.timeout(30)
    async def test_a_raising_before_spawn_spawns_unjoined(self, tmp_path):
        stub = _stub(tmp_path)
        placement = FakeCgroupPlacement(
            tmp_path / 'svc', raise_before=RuntimeError('no delegated cgroup'),
        )

        result, capture = await _run(
            tmp_path, [sys.executable, str(stub)], placement,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        assert capture.args == [sys.executable, str(stub)]
        assert result.returncode == 0
        assert _lines(result.stdout)[:2] == ['NOT', 'GOT:1']
        resources = result.cgroup_resources
        assert resources is not None
        assert resources.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert 'no delegated cgroup' in resources.cgroup_capture_reason
        assert placement.after_calls == []

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize(
        'options,named',
        [
            ({'raise_after': OSError('rmdir refused')}, 'rmdir refused'),
            ({'after_returns': 'exit'}, "'exit'"),
        ],
        ids=['raises', 'non_record'],
    )
    async def test_a_bad_after_attempt_reads_unavailable(self, tmp_path, options, named):
        placement = FakeCgroupPlacement(tmp_path / 'svc', **options)
        procs = tmp_path / 'svc' / 'agent-1' / CGROUP_PROCS

        result, _ = await _run(
            tmp_path, [sys.executable, str(_stub(tmp_path)), str(procs)], placement,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        assert result.returncode == 0
        assert _lines(result.stdout)[:2] == ['JOINED', 'GOT:1']
        resources = result.cgroup_resources
        assert resources is not None
        assert resources.cgroup_capture is CgroupCapture.UNAVAILABLE
        assert named in resources.cgroup_capture_reason
        assert len(placement.after_calls) == 1

    @pytest.mark.timeout(30)
    async def test_a_join_that_cannot_write_still_execs_silently(self, tmp_path):
        missing = tmp_path / 'never-made' / 'agent-1'
        placement = FakeCgroupPlacement(tmp_path / 'svc', cgroup_dir=missing)

        result, capture = await _run(
            tmp_path, [sys.executable, str(_stub(tmp_path))], placement,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        assert capture.args[:4] == ['/bin/sh', '-c', _JOIN_SCRIPT, str(missing / CGROUP_PROCS)]
        assert result.returncode == 0
        assert _lines(result.stdout)[:2] == ['NOT', 'GOT:1']
        assert result.stderr == ''
        resources = result.cgroup_resources
        assert resources is not None
        assert resources.cgroup_capture is CgroupCapture.UNAVAILABLE


class TestCancellation:
    @pytest.mark.timeout(30)
    async def test_a_cancelled_attempt_still_reads_once_and_propagates(self, tmp_path):
        placement = FakeCgroupPlacement(tmp_path / 'svc')
        real_exec = asyncio.create_subprocess_exec
        task: asyncio.Task | None = None

        async def exec_then_cancel(*args, **kwargs):
            proc = await real_exec(*args, **kwargs)
            assert task is not None
            asyncio.get_running_loop().call_soon(task.cancel)
            return proc

        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec', side_effect=exec_then_cancel,
        ):
            task = asyncio.ensure_future(
                run_cli_subprocess(
                    ['sleep', '30'], tmp_path, env=_base_env(),
                    backend='claude', model='stub', timeout_seconds=20.0,
                    placement=placement,
                )
            )
            with pytest.raises(asyncio.CancelledError):
                await task

        assert len(placement.after_calls) == 1
        assert placement.after_calls[0] is placement.placed[0]


class TestNoPlacement:
    @pytest.mark.timeout(30)
    async def test_the_argv_is_unchanged_and_no_reading_is_taken(self, tmp_path):
        stub = _stub(tmp_path)

        result, capture = await _run(
            tmp_path, [sys.executable, str(stub)], None,
            stdin_data=b'x', timeout_seconds=20.0,
        )

        assert capture.args == [sys.executable, str(stub)]
        assert result.returncode == 0
        assert result.cgroup_resources is None


class TestInvokeClaudeAgentForwardsThePlacement:
    async def test_the_placement_reaches_the_runner(self, tmp_path, monkeypatch):
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())
        placement = FakeCgroupPlacement(tmp_path / 'svc')

        await invoke_claude_agent(
            prompt='hello', system_prompt='sys', cwd=tmp_path,
            placement=placement, runner=runner,
        )

        [spawn] = runner.calls
        assert spawn.kw['placement'] is placement

    async def test_no_placement_passes_none(self, tmp_path, monkeypatch):
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        await invoke_claude_agent(prompt='hello', system_prompt='sys', cwd=tmp_path, runner=runner)

        [spawn] = runner.calls
        assert spawn.kw['placement'] is None
