"""Test doubles over scripts/_systemd.py's public types, shared by the watchdog test files.

Each double is built from the real classes, so a test that swaps one in still
exercises the real JournalLog wording and the real ReviveOutcome.
"""
from __future__ import annotations

from collections.abc import Sequence

from _systemd import JournalLog, Phase, ReviveOutcome, RunResult

_DELIVERED = RunResult(rc=0, stdout="", stderr="", failure=None)


def recording_journal(lines: list[str], tag: str = "orchestrator-watchdog") -> JournalLog:
    """A real JournalLog whose systemd-cat runner appends each delivered line to *lines*."""

    def deliver(argv: Sequence[str], timeout: float, *, stdin: str | None = None) -> RunResult:
        lines.append(stdin or "")
        return _DELIVERED

    return JournalLog(tag, run=deliver)


def revive_outcome(
    unit: str, timed_out: tuple[Phase, ...] = (), failed: tuple[Phase, ...] = ()
) -> ReviveOutcome:
    return ReviveOutcome(unit=unit, timed_out=timed_out, failed=failed)
