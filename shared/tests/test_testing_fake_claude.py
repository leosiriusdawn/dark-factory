"""The fake ``claude`` CLI: ``shared.testing_fake_claude.install_fake_claude_cli``.

Driven only through its public seam: the executable, its runs' output, and ``recorded_argv()``.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from shared.testing_fake_claude import FakeClaudeCli, install_fake_claude_cli

pytestmark = pytest.mark.medium

# One burst of 32 reproduced the counter race in 10 of 10 rounds on the unfixed fake (task 14480).
_BURST = 32


def _run_burst(fake: FakeClaudeCli, size: int) -> list[tuple[list[str], int, str, str]]:
    """Start *size* runs at once, then collect (argv, returncode, stdout, stderr) per run."""
    argvs = [[f'run-{k}'] for k in range(size)]
    procs = [
        subprocess.Popen(
            [str(fake.executable), *argv],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        for argv in argvs
    ]
    results = []
    for argv, proc in zip(argvs, procs, strict=True):
        stdout, stderr = proc.communicate()
        results.append((argv, proc.returncode, stdout, stderr))
    return results


def _failed_runs_message(results: list[tuple[list[str], int, str, str]]) -> str:
    return '\n'.join(
        f'{argv} exited {rc}:\n{stderr}' for argv, rc, _, stderr in results if rc != 0
    )


def test_a_burst_of_concurrent_runs_answers_each_response_exactly_once(tmp_path: Path):
    responses = [f'answer-{i}' for i in range(_BURST)]
    fake = install_fake_claude_cli(tmp_path, responses)

    results = _run_burst(fake, _BURST)

    assert all(rc == 0 for _, rc, _, _ in results), _failed_runs_message(results)
    assert sorted(stdout for _, _, stdout, _ in results) == sorted(responses)


def test_concurrent_runs_are_recorded_in_the_order_they_took_their_answers(tmp_path: Path):
    responses = [f'answer-{i}' for i in range(_BURST)]
    fake = install_fake_claude_cli(tmp_path, responses)

    results = _run_burst(fake, _BURST)

    assert all(rc == 0 for _, rc, _, _ in results), _failed_runs_message(results)
    recorded = fake.recorded_argv()
    for argv, _, stdout, _ in results:
        assert recorded[responses.index(stdout)] == argv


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
