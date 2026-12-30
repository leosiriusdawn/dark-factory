"""The durable record of red task verifies and of the green that follows one.

What each event carries, and why, is in OPERATIONS.md, "Red task verifies and
the green that follows".
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Final, Protocol

from orchestrator import verify_outcome_store
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify_evidence import TestUnitsEvidence, VerifySite, test_unit_field
from orchestrator.verify_plan import FileKind, classify_file

__all__ = [
    'FAILING_TEST_IDS_CAP',
    'ChangedFileSplit',
    'FailingTests',
    'GreenAfterRed',
    'RedVerdict',
    'TaskVerifyGit',
    'TaskVerifyRed',
    'is_test_path',
    'record_green_after_red',
    'record_task_verify_red',
]

logger = logging.getLogger(__name__)

FAILING_TEST_IDS_CAP: Final = 100

_TEST_TREE_PY_KINDS: Final = frozenset({FileKind.CONFTEST, FileKind.COLLECTABLE_TEST, FileKind.TEST_DATA})


def is_test_path(path: str) -> bool:
    if path.endswith('.py'):
        return classify_file(path, None) in _TEST_TREE_PY_KINDS
    return 'tests' in PurePosixPath(path).parent.parts


def _file_of(node_id: str) -> str:
    return node_id.partition('::')[0]


@dataclass(frozen=True)
class FailingTests:
    count: int
    ids: tuple[str, ...]
    files: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'ids', tuple(self.ids))
        object.__setattr__(self, 'files', tuple(self.files))
        if len(self.ids) > FAILING_TEST_IDS_CAP:
            raise ValueError(f'at most {FAILING_TEST_IDS_CAP} failing ids are kept, got {len(self.ids)}')
        if len(self.files) > FAILING_TEST_IDS_CAP:
            raise ValueError(f'at most {FAILING_TEST_IDS_CAP} failing files are kept, got {len(self.files)}')
        if self.count < len(self.ids):
            raise ValueError(f'the failing count is at least the ids kept, got count={self.count} for {len(self.ids)} ids')

    @classmethod
    def of(cls, node_ids: Iterable[str]) -> FailingTests:
        distinct = sorted(set(node_ids))
        files = sorted({_file_of(node_id) for node_id in distinct})
        return cls(
            count=len(distinct), ids=tuple(distinct[:FAILING_TEST_IDS_CAP]), files=tuple(files[:FAILING_TEST_IDS_CAP]),
        )


@dataclass(frozen=True)
class TaskVerifyRed:
    attempt: int
    sha: str | None
    base_sha: str | None
    runner: str
    duration_ms: int
    category: str
    run_key: str | None
    failing: FailingTests | None
    test_unit: Mapping[str, Any] | None = None

    def event_data(self) -> dict:
        failing = self.failing
        return {
            'attempt': self.attempt,
            'sha': self.sha,
            'base_sha': self.base_sha,
            'runner': self.runner,
            'duration_ms': self.duration_ms,
            'category': self.category,
            'run_key': self.run_key,
            'failing_test_count': None if failing is None else failing.count,
            'failing_test_ids': None if failing is None else list(failing.ids),
            'failing_test_files': None if failing is None else list(failing.files),
            'test_unit': self.test_unit,
        }

    @classmethod
    def from_event_data(cls, data: Mapping[str, Any]) -> TaskVerifyRed:
        count = data['failing_test_count']
        return cls(
            attempt=data['attempt'],
            sha=data['sha'],
            base_sha=data['base_sha'],
            runner=data['runner'],
            duration_ms=data['duration_ms'],
            category=data['category'],
            run_key=data['run_key'],
            failing=None if count is None else FailingTests(
                count=count, ids=tuple(data['failing_test_ids']), files=tuple(data['failing_test_files']),
            ),
            test_unit=data.get('test_unit'),  # absent from a row written before the field
        )


@dataclass(frozen=True)
class ChangedFileSplit:
    failing_test_files: tuple[str, ...]
    other_test_files: tuple[str, ...]
    non_test_files: tuple[str, ...]

    def __post_init__(self) -> None:
        buckets = (self.failing_test_files, self.other_test_files, self.non_test_files)
        seen: set[str] = set()
        overlap: set[str] = set()
        for bucket in buckets:
            overlap |= seen & set(bucket)
            seen |= set(bucket)
        if overlap:
            raise ValueError(f'a changed file belongs to one bucket only, got {sorted(overlap)!r} in two')
        object.__setattr__(self, 'failing_test_files', tuple(self.failing_test_files))
        object.__setattr__(self, 'other_test_files', tuple(self.other_test_files))
        object.__setattr__(self, 'non_test_files', tuple(self.non_test_files))

    @classmethod
    def of(cls, changed: Iterable[str], failing_test_files: Iterable[str]) -> ChangedFileSplit:
        failing = frozenset(failing_test_files)
        paths = sorted(set(changed))
        return cls(
            failing_test_files=tuple(p for p in paths if p in failing),
            other_test_files=tuple(p for p in paths if p not in failing and is_test_path(p)),
            non_test_files=tuple(p for p in paths if p not in failing and not is_test_path(p)),
        )

    def to_dict(self) -> dict[str, list[str]]:
        return {
            'failing_test_files': list(self.failing_test_files),
            'other_test_files': list(self.other_test_files),
            'non_test_files': list(self.non_test_files),
        }


@dataclass(frozen=True)
class GreenAfterRed:
    green_event_id: int
    red_event_id: int
    red_sha: str | None
    green_sha: str | None
    changed_files: ChangedFileSplit | None

    def __post_init__(self) -> None:
        if self.red_event_id >= self.green_event_id:
            raise ValueError(
                f'a green follows its red: red_event_id={self.red_event_id} '
                f'is not older than green_event_id={self.green_event_id}'
            )

    def event_data(self) -> dict:
        return {
            'green_event_id': self.green_event_id,
            'red_event_id': self.red_event_id,
            'red_sha': self.red_sha,
            'green_sha': self.green_sha,
            'changed_files': None if self.changed_files is None else self.changed_files.to_dict(),
        }


class RedVerdict(Protocol):
    @property
    def category(self) -> str: ...
    @property
    def duration_secs(self) -> float: ...
    @property
    def run_key(self) -> str | None: ...
    @property
    def test_units(self) -> TestUnitsEvidence | None: ...


class TaskVerifyGit(Protocol):
    async def merge_base_with_main(self, ref: str) -> str | None: ...
    async def get_merge_diff_files(self, base_sha: str, head_sha: str) -> tuple[list[str], Exception | None]: ...


async def record_task_verify_red(
    store: EventStore,
    git: TaskVerifyGit,
    *,
    task_id: str,
    attempt: int,
    verdict: RedVerdict,
    sha: str | None,
    runner: str,
    outcomes_db: Path,
) -> int | None:
    """Emit the task_verify_red row for *verdict*; its id, or None when it could not be recorded."""
    try:
        red = TaskVerifyRed(
            attempt=attempt,
            sha=sha,
            base_sha=None if sha is None else await git.merge_base_with_main(sha),
            runner=runner,
            duration_ms=round(verdict.duration_secs * 1000),
            category=verdict.category,
            run_key=verdict.run_key,
            failing=await _failing_tests(outcomes_db, verdict.run_key),
            test_unit=test_unit_field(verdict.test_units),
        )
        return store.emit(EventType.task_verify_red, task_id=task_id, phase='verify', data=red.event_data())
    except Exception:
        logger.warning(
            'Task %s: recording red task verify attempt %d failed; the verdict stands unrecorded',
            task_id, attempt, exc_info=True,
        )
        return None


async def _failing_tests(outcomes_db: Path, run_key: str | None) -> FailingTests | None:
    if run_key is None:
        return None
    node_ids = await asyncio.to_thread(verify_outcome_store.failing_node_ids, outcomes_db, run_key)
    return None if node_ids is None else FailingTests.of(node_ids)


async def record_green_after_red(
    store: EventStore,
    git: TaskVerifyGit,
    *,
    task_id: str,
    green_event_id: int,
    green_sha: str | None,
) -> int | None:
    """Emit the task_verify_green_after_red row linking this green to the red it followed; its id, or None."""
    try:
        red = _red_this_green_followed(store, task_id, green_event_id)
        if red is None:
            return None
        link = GreenAfterRed(
            green_event_id=green_event_id,
            red_event_id=red.event_id,
            red_sha=red.red.sha,
            green_sha=green_sha,
            changed_files=await _changed_files(git, red.red, green_sha),
        )
        return store.emit(
            EventType.task_verify_green_after_red, task_id=task_id, phase='verify', data=link.event_data(),
        )
    except Exception:
        logger.warning(
            'Task %s: linking green workflow_verify row %d to its red failed; the green stands unlinked',
            task_id, green_event_id, exc_info=True,
        )
        return None


@dataclass(frozen=True)
class _RecordedRed:
    event_id: int
    red: TaskVerifyRed


def _red_this_green_followed(store: EventStore, task_id: str, green_event_id: int) -> _RecordedRed | None:
    """The task's newest red before the green, unless another implement green lies between them.

    A history that does not show this green itself was not read, so it cannot
    rule out a green in between, and no red is named.
    """
    reds = [
        row for row in store.fetch_events_by_type_all_runs(EventType.task_verify_red, task_id=task_id)
        if row['id'] < green_event_id
    ]
    if not reds:
        return None
    newest_red_id = reds[-1]['id']
    green_ids = _implement_green_ids(store, task_id)
    if green_event_id not in green_ids:
        return None
    if any(newest_red_id < green_id < green_event_id for green_id in green_ids):
        return None
    return _RecordedRed(newest_red_id, TaskVerifyRed.from_event_data(reds[-1]['data']))


def _implement_green_ids(store: EventStore, task_id: str) -> frozenset[int]:
    return frozenset(
        row['id'] for row in store.fetch_events_by_type_all_runs(EventType.workflow_verify, task_id=task_id)
        if row['data'].get('passed') is True and row['data'].get('site') == VerifySite.IMPLEMENT
    )


async def _changed_files(git: TaskVerifyGit, red: TaskVerifyRed, green_sha: str | None) -> ChangedFileSplit | None:
    if red.sha is None or red.base_sha is None or green_sha is None:
        return None
    green_base = await git.merge_base_with_main(green_sha)
    if green_base is None:
        return None
    between = await _diff(git, red.sha, green_sha)
    red_own = await _diff(git, red.base_sha, red.sha)
    green_own = await _diff(git, green_base, green_sha)
    if between is None or red_own is None or green_own is None:
        return None
    failing_test_files = () if red.failing is None else red.failing.files
    return ChangedFileSplit.of(between & (red_own | green_own), failing_test_files)


async def _diff(git: TaskVerifyGit, base_sha: str, head_sha: str) -> frozenset[str] | None:
    files, error = await git.get_merge_diff_files(base_sha, head_sha)
    return None if error is not None else frozenset(files)
