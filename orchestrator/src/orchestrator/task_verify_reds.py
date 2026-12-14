"""The durable record of red task verifies and of the green that follows one.

What each event carries, and why, is in OPERATIONS.md, "Red task verifies and
the green that follows".
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Final

from orchestrator.verify_plan import FileKind, classify_file

__all__ = [
    'FAILING_TEST_IDS_CAP',
    'ChangedFileSplit',
    'FailingTests',
    'GreenAfterRed',
    'TaskVerifyRed',
    'is_test_path',
]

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
        }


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
