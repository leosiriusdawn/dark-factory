"""Doubles for the eval readers' tests: a recording CLI runner, and the A and B sections of a pairwise prompt.

A module rather than ``conftest.py`` for the reason ``_briefing_helpers.py``
gives.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from shared.cli_result import SubprocessResult

__all__ = ['A_HEADING', 'B_HEADING', 'RecordingRunner', 'pairwise_sections']

A_HEADING = "## Agent A's implementation"
B_HEADING = "## Agent B's implementation"


class RecordingRunner:
    """A ``CliRunner`` that records each call's ``(cmd, cwd, env)`` and keyword arguments, answering an empty success."""

    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        self.calls.append(((cmd, cwd, env), kwargs))
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)


def pairwise_sections(prompt: str) -> tuple[str, str]:
    """What a pairwise prompt shows under its A heading, and under its B heading."""
    after_a = prompt.split(A_HEADING, 1)[1]
    section_a, section_b = after_a.split(B_HEADING, 1)
    return section_a, section_b
