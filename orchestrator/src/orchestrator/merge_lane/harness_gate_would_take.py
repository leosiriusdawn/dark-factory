"""Log-mode evidence for whether a reify merge would have taken the harness gate (task 5417, ruling R13-D10).

It never changes a verdict. Rationale: docs/narrow-merge-gate.md; event shape:
shared/src/shared/run_events.py::EventType.merge_gate_would_take.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Final

from orchestrator.merge_lane.shadow import parse_per_test_results, select_failed_run_all_members
from orchestrator.verify import VerifyResult

MANIFEST_PATH: Final = Path('scripts/harness-lane-paths.txt')
WOULD_TAKE_HARNESS_GATE: Final = 'harness_gate'
LIST_CAP: Final = 100


class RedClass(StrEnum):
    """Which harness-lane class a full-gate red falls in; attribution errs toward skipped_class and undetermined."""

    GREEN = 'green'
    SKIPPED_CLASS = 'skipped_class'
    RUN_CLASS = 'run_class'
    UNDETERMINED = 'undetermined'


@dataclass(frozen=True)
class HarnessAllowlist:
    """The manifest's fnmatch globs: a path is harness when an include matches and no '!' exclusion does."""

    include: tuple[str, ...]
    exclude: tuple[str, ...]

    @classmethod
    def parse(cls, text: str) -> HarnessAllowlist:
        lines = [line.strip() for line in text.splitlines()]
        globs = [line for line in lines if line and not line.startswith('#')]
        return cls(
            include=tuple(glob for glob in globs if not glob.startswith('!')),
            exclude=tuple(glob[1:].strip() for glob in globs if glob.startswith('!')),
        )

    def admits(self, path: str) -> bool:
        if any(fnmatchcase(path, glob) for glob in self.exclude):
            return False
        return any(fnmatchcase(path, glob) for glob in self.include)


def load_allowlist(root: Path) -> HarnessAllowlist | None:
    """The manifest under *root*, or None when the project publishes none."""
    manifest = root / MANIFEST_PATH
    if not manifest.is_file():
        return None
    return HarnessAllowlist.parse(manifest.read_text(encoding='utf-8'))


def full_gate_record(verdict: VerifyResult, *, runner: str, duration_ms: int) -> dict[str, object]:
    """The full gate's verdict as a JSON-native dict, with its failing tests and red class."""
    nextest_failures = sorted(
        test for test, outcome in parse_per_test_results(verdict.test_output).items() if outcome != 'pass'
    )
    run_all_failures = select_failed_run_all_members(verdict.test_output, verdict.run_all_failed_members)
    return {
        'passed': verdict.passed,
        'timed_out': verdict.timed_out,
        'category': verdict.category,
        'breadth': verdict.breadth.value,
        'failing_leg_categories': verdict.failing_leg_categories,
        'test_leg_failed': verdict.test_leg_failed,
        'nextest_failures': nextest_failures[:LIST_CAP],
        'nextest_failure_count': len(nextest_failures),
        'run_all_failures': run_all_failures,
        'red_class': _red_class(verdict.passed, nextest_failures, run_all_failures).value,
        'runner': runner,
        'duration_ms': duration_ms,
        'archive_log_paths': list(verdict.archive_log_paths),
    }


def _red_class(passed: bool, nextest_failures: list[str], run_all_failures: list[str]) -> RedClass:
    if passed:
        return RedClass.GREEN
    if nextest_failures:
        return RedClass.SKIPPED_CLASS
    if run_all_failures:
        return RedClass.RUN_CLASS
    return RedClass.UNDETERMINED
