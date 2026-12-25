"""Log-mode evidence for whether a reify merge would have taken the harness gate (task 5417, ruling R13-D10).

It never changes a verdict. Rationale: docs/narrow-merge-gate.md; event shape:
shared/src/shared/run_events.py::EventType.merge_gate_would_take.
"""
from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Final, Protocol

from shared.git_async import GitResult, run_git

from orchestrator import narrow_gate_delta
from orchestrator.event_store import EventType
from orchestrator.merge_lane.shadow import parse_per_test_results, select_failed_run_all_members
from orchestrator.narrow_gate_class import ChangedPath, shape_miss
from orchestrator.verify import PIPELINE_GUARD_SCRIPT, VerifyResult, pipeline_guard_answer
from orchestrator.verify_categories import FailureCategory

logger = logging.getLogger(__name__)

MANIFEST_PATH: Final = Path('scripts/harness-lane-paths.txt')
WOULD_TAKE_HARNESS_GATE: Final = 'harness_gate'
LIST_CAP: Final = 100
GUARD_TIMEOUT_SECS: Final = 60.0
_TEST_LEG_CATEGORIES: Final = frozenset({FailureCategory.TEST_FAILURE, FailureCategory.UNKNOWN_TEST_FAILURE})


class EventSink(Protocol):
    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        role: str | None = None,
        data: dict | None = None,
    ) -> int | None: ...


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
        'red_class': _red_class(verdict, nextest_failures, run_all_failures).value,
        'runner': runner,
        'duration_ms': duration_ms,
        'archive_log_paths': list(verdict.archive_log_paths),
    }


def _red_class(verdict: VerifyResult, nextest_failures: list[str], run_all_failures: list[str]) -> RedClass:
    if verdict.passed:
        return RedClass.GREEN
    if nextest_failures:
        return RedClass.SKIPPED_CLASS
    if _only_run_all_members_failed(verdict, run_all_failures):
        return RedClass.RUN_CLASS
    return RedClass.UNDETERMINED


def _only_run_all_members_failed(verdict: VerifyResult, run_all_failures: list[str]) -> bool:
    """True when run_all members are named, the gate finished, and every failing leg recorded a test failure.

    Unrecorded leg categories count as not, so a doubtful red stays undetermined.
    """
    legs = verdict.failing_leg_categories or ()
    return bool(run_all_failures) and not verdict.timed_out and bool(legs) and set(legs) <= _TEST_LEG_CATEGORIES


@dataclass(frozen=True)
class HarnessOnlyDiff:
    """A delta every path of which is harness and none of which the pipeline guard lists."""

    changed_paths: tuple[str, ...]
    allowlist: HarnessAllowlist
    guard_requires_full_gate: bool | None
    guard_match: str

    def event_data(self) -> dict[str, object]:
        return {
            'manifest': str(MANIFEST_PATH),
            'include': list(self.allowlist.include),
            'exclude': list(self.allowlist.exclude),
            'changed_paths': list(self.changed_paths[:LIST_CAP]),
            'changed_count': len(self.changed_paths),
            'guard_requires_full_gate': self.guard_requires_full_gate,
            'guard_match': self.guard_match,
        }


async def classify_harness_delta(
    root: Path,
    delta: Sequence[ChangedPath],
    allowlist: HarnessAllowlist,
    *,
    guard_timeout_secs: float = GUARD_TIMEOUT_SECS,
) -> HarnessOnlyDiff | None:
    """The delta as a HarnessOnlyDiff, or None unless every check holds; pure checks run before any fork."""
    if not delta or not all(_is_harness_change(change, allowlist) for change in delta):
        return None
    paths = tuple(sorted(change.path for change in delta))
    if not all((root / path).is_file() for path in paths):
        return None
    listed = await _listed_paths(root, guard_timeout_secs)
    if listed is None or listed.intersection(paths):
        return None
    requires_full_gate, match = await _literal_guard_answer(root, paths, guard_timeout_secs)
    return HarnessOnlyDiff(paths, allowlist, requires_full_gate, match)


def _is_harness_change(change: ChangedPath, allowlist: HarnessAllowlist) -> bool:
    return shape_miss(change) is None and allowlist.admits(change.path)


async def _listed_paths(root: Path, timeout: float) -> frozenset[str] | None:
    result = await _run_guard(root, ['--list'], timeout)
    if result is None:
        return None
    if not result.ok:
        logger.warning(
            'harness-gate would-take: %s --list in %s did not answer cleanly (returncode=%s, timed_out=%s)',
            PIPELINE_GUARD_SCRIPT, root, result.returncode, result.timed_out,
        )
        return None
    return frozenset(line.strip() for line in result.stdout.splitlines() if line.strip())


async def _literal_guard_answer(root: Path, paths: Sequence[str], timeout: float) -> tuple[bool | None, str]:
    result = await _run_guard(root, ['requires-full-gate', *paths], timeout)
    if result is None or result.timed_out:
        return None, ''
    answer = pipeline_guard_answer(result.returncode)
    return answer, (next(iter(result.stdout.splitlines()), '') if answer else '')


async def _run_guard(root: Path, args: Sequence[str], timeout: float) -> GitResult | None:
    script = root / PIPELINE_GUARD_SCRIPT
    if not script.is_file():
        return None
    argv = [str(script), *args]
    try:
        return await run_git(argv, cwd=root, timeout=timeout, bounded=False, input_text='')
    except OSError:
        logger.warning('harness-gate would-take: could not run %s in %s', argv, root, exc_info=True)
        return None


async def record_would_take(
    event_store: EventSink | None,
    *,
    task_id: str,
    merge_wt: Path,
    base_sha: str,
    merge_sha: str,
    verdict: VerifyResult,
    runner: str,
    duration_ms: int,
    guard_timeout_secs: float = GUARD_TIMEOUT_SECS,
) -> None:
    """Emit one merge_gate_would_take row when the full gate ran over a harness-only delta; never raises."""
    if event_store is None or not verdict.ran_a_suite:
        return
    try:
        diff = await _harness_only_merge(merge_wt, base_sha, merge_sha, guard_timeout_secs)
        if diff is None:
            return
        full_gate = full_gate_record(verdict, runner=runner, duration_ms=duration_ms)
        event_store.emit(
            EventType.merge_gate_would_take, task_id=task_id, role='merge',
            data=_would_take_data(diff, base_sha, merge_sha, full_gate),
        )
    except Exception:
        logger.warning('harness-gate would-take record failed for task %s at %s', task_id, merge_sha, exc_info=True)


async def _harness_only_merge(
    merge_wt: Path, base_sha: str, merge_sha: str, guard_timeout_secs: float,
) -> HarnessOnlyDiff | None:
    allowlist = load_allowlist(merge_wt)
    if allowlist is None or await narrow_gate_delta.read_head(merge_wt) != merge_sha:
        return None
    delta = await narrow_gate_delta.read_tree_delta(merge_wt, base_sha, merge_sha)
    if delta is None:
        return None
    return await classify_harness_delta(merge_wt, delta, allowlist, guard_timeout_secs=guard_timeout_secs)


def _would_take_data(
    diff: HarnessOnlyDiff, base_sha: str, merge_sha: str, full_gate: dict[str, object],
) -> dict[str, object]:
    return {
        'would_take': WOULD_TAKE_HARNESS_GATE,
        'base_sha': base_sha,
        'merge_sha': merge_sha,
        'measured_at': datetime.now(UTC).isoformat(),
        'classifier': diff.event_data(),
        'full_gate': full_gate,
    }
