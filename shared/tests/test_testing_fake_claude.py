"""The fake ``claude`` CLI: ``shared.testing_fake_claude.install_fake_claude_cli``.

Driven only through its public seam: the executable, its runs' output, and ``recorded_argv()``.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import NamedTuple

import pytest

from shared.testing_fake_claude import FakeClaudeCli, install_fake_claude_cli

pytestmark = pytest.mark.medium

# Big enough that the unfixed counter race showed in most bursts (task 14480).
_BURST = 32


class BurstRun(NamedTuple):
    argv: list[str]
    returncode: int
    stdout: str
    stderr: str


def _run_burst(fake: FakeClaudeCli, size: int) -> list[BurstRun]:
    """Start *size* runs at once, then collect each run's outcome."""
    argvs = [[f'run-{k}'] for k in range(size)]
    procs = [
        subprocess.Popen(
            [str(fake.executable), *argv],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for argv in argvs
    ]
    runs = []
    for argv, proc in zip(argvs, procs, strict=True):
        stdout, stderr = proc.communicate()
        runs.append(BurstRun(argv, proc.returncode, stdout, stderr))
    return runs


def _failed_runs_message(runs: list[BurstRun]) -> str:
    return '\n'.join(
        f'{run.argv} exited {run.returncode}:\n{run.stderr}' for run in runs if run.returncode != 0
    )


def test_a_concurrent_burst_answers_each_response_once_and_records_argv_in_answer_order(
    tmp_path: Path,
):
    responses = [f'answer-{i}' for i in range(_BURST)]
    fake = install_fake_claude_cli(tmp_path, responses)

    runs = _run_burst(fake, _BURST)

    assert all(run.returncode == 0 for run in runs), _failed_runs_message(runs)
    assert sorted(run.stdout for run in runs) == sorted(responses)
    recorded = fake.recorded_argv()
    for run in runs:
        assert recorded[responses.index(run.stdout)] == run.argv


def test_sequential_runs_answer_in_order_then_exhaust(tmp_path: Path):
    fake = install_fake_claude_cli(tmp_path, ['first', 'second'])

    runs = [
        subprocess.run([str(fake.executable), f'run-{k}'], capture_output=True, text=True)
        for k in range(3)
    ]

    assert [(r.returncode, r.stdout) for r in runs[:2]] == [(0, 'first'), (0, 'second')]
    assert runs[2].returncode == 3
    assert runs[2].stdout == ''
    assert 'canned responses were already used' in runs[2].stderr
    assert len(fake.recorded_argv()) == 3
