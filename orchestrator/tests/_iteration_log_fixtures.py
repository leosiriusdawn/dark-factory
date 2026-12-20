"""iterations.jsonl seeds and raw-line readers shared by the orchestrator test suites (task 9178).

The typed seeds go through ``TaskArtifacts.append_iteration_entry``, the one
writer. ``write_raw_lines`` and ``disk_lines`` bypass it on purpose, to hand-make
lines the writer never produces and to check the on-disk format; they are the
one place a test suite knows that format.
"""

from __future__ import annotations

import json
from typing import Any

from orchestrator.artifacts import ImplementerIteration, IterationEntry, TaskArtifacts


def work_entries(n: int) -> list[IterationEntry]:
    """*n* implementer rounds that each committed one step: n work entries."""
    return [
        ImplementerIteration(
            iteration=i, steps_attempted=(f'step-{i}',), steps_completed=(f'step-{i}',),
            commit=f'{i:040x}', committed=True, summary=f'round {i}',
        )
        for i in range(n)
    ]


def seed_implementer_round(
    artifacts: TaskArtifacts, *steps: str,
    commit: str | None = None, committed: bool | None = None,
) -> None:
    """Append the implementer round the orchestrator writes after a session completed *steps*."""
    artifacts.append_iteration_entry(ImplementerIteration(
        iteration=1, steps_attempted=steps, steps_completed=steps,
        commit=commit, committed=committed, summary=f'completed {", ".join(steps)}',
    ))


def write_raw_lines(artifacts: TaskArtifacts, *lines: object) -> None:
    """Append hand-made lines, bypassing the writer: a str verbatim, anything else as JSON.

    This is how a legacy orchestrator line, an agent's hand-appended line or a
    corrupt line gets into a test's log.
    """
    with open(artifacts.artifact_path('iterations.jsonl'), 'a') as log:
        for line in lines:
            log.write((line if isinstance(line, str) else json.dumps(line)) + '\n')


def disk_lines(artifacts: TaskArtifacts, kind: str | None = None) -> list[dict[str, Any]]:
    """The raw iterations.jsonl lines exactly as written, or only those tagged *kind*.

    Blank lines are skipped and a missing log has no lines.
    """
    path = artifacts.artifact_path('iterations.jsonl')
    if not path.exists():
        return []
    lines = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return lines if kind is None else [line for line in lines if line.get('kind') == kind]
