"""Typed iterations.jsonl entries shared by the orchestrator test suites (task 9178)."""

from __future__ import annotations

from orchestrator.artifacts import ImplementerIteration, IterationEntry


def work_entries(n: int) -> list[IterationEntry]:
    """*n* implementer rounds that each committed one step: n work entries."""
    return [
        ImplementerIteration(
            iteration=i, steps_attempted=(f'step-{i}',), steps_completed=(f'step-{i}',),
            commit=f'{i:040x}', committed=True, summary=f'round {i}',
        )
        for i in range(n)
    ]
