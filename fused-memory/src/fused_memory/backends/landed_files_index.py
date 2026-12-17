"""The landed-files index (PRD plans/fused-recall-relations-and-routes-prd.md C5): its query, its rows, and its ranking, which is computed here and nowhere else."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypedDict

from shared.task_timestamp import format_task_timestamp

MAX_LANDED_FILES_PATHS = 200
DEFAULT_LANDED_FILES_LIMIT = 20
LANDED_FILES_LIMIT_CAP = 100

_TASK_STORE_TIMESTAMP = re.compile(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z')
_COMMIT_SHA = re.compile(r'[0-9a-fA-F]{7,40}')


class LandedTask(TypedDict):
    task_id: str
    title: str
    status: str
    commit: str
    landed_at: str
    matched_paths: list[str]
    score: float


class LandedFilesResult(TypedDict):
    indexed_through: str | None
    unindexed_merged_tasks: int
    tasks: list[LandedTask]
    omitted: int


def _distinct_paths(paths: Iterable[object]) -> tuple[str, ...]:
    distinct: dict[str, None] = {}
    for path in paths:
        if not isinstance(path, str) or not path.strip():
            raise ValueError(f'a path must be a non-empty string, got {path!r}')
        distinct.setdefault(path, None)
    return tuple(distinct)


def _check_path_bound(paths: tuple[str, ...]) -> None:
    if len(paths) > MAX_LANDED_FILES_PATHS:
        raise ValueError(
            f'at most {MAX_LANDED_FILES_PATHS} distinct paths per query, got {len(paths)}'
        )


def _check_limit(limit: int) -> None:
    if not 1 <= limit <= LANDED_FILES_LIMIT_CAP:
        raise ValueError(f'limit must be between 1 and {LANDED_FILES_LIMIT_CAP}, got {limit!r}')


def check_commit_sha(value: object) -> None:
    """Raise ValueError unless *value* is a commit SHA of 7-40 hex characters.

    A landing's commit reaches git as a bare argument, so nothing else
    (an option, a ref name, a revision expression) may pass.
    """
    if not isinstance(value, str) or not _COMMIT_SHA.fullmatch(value):
        raise ValueError(f'a commit must be 7-40 hex characters, got {value!r}')


def _check_task_store_timestamp(value: str, field: str) -> None:
    if not _TASK_STORE_TIMESTAMP.fullmatch(value):
        raise ValueError(f'{field} must be in task-store timestamp form, got {value!r}')


@dataclass(frozen=True)
class LandedFilesQuery:
    """Which paths to look up, from when, whom to leave out, and how many tasks to return."""

    paths: tuple[str, ...]
    since: str | None
    exclude_task_ids: frozenset[int]
    limit: int

    def __post_init__(self) -> None:
        _check_path_bound(self.paths)
        _check_limit(self.limit)
        if self.since is not None:
            _check_task_store_timestamp(self.since, 'since')


@dataclass(frozen=True)
class Landing:
    """The paths one merge of one task landed on ``main``, and when."""

    task_id: int
    commit_sha: str
    landed_at: str
    paths: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.task_id < 1:
            raise ValueError(f'task_id must be positive, got {self.task_id!r}')
        check_commit_sha(self.commit_sha)
        _check_task_store_timestamp(self.landed_at, 'landed_at')
        object.__setattr__(self, 'paths', _distinct_paths(self.paths))


@dataclass(frozen=True)
class MergedCompletion:
    """A task closed done by a merge, with the merge commit its completion record names."""

    task_id: int
    commit: str | None


@dataclass(frozen=True)
class LandedFileHit:
    """One indexed row: a task's merge landed on *path*."""

    task_id: int
    path: str
    commit_sha: str
    landed_at: str


def _parse_paths(paths: object) -> tuple[str, ...]:
    if not isinstance(paths, list | tuple):
        raise ValueError(f'paths must be a list of strings, got {type(paths).__name__}')
    distinct = _distinct_paths(paths)
    _check_path_bound(distinct)
    return distinct


def _parse_since(since: str | None) -> str | None:
    if since is None:
        return None
    try:
        instant = datetime.fromisoformat(since)
    except (TypeError, ValueError):
        raise ValueError(f'since must be an ISO-8601 instant, got {since!r}') from None
    if instant.tzinfo is None:
        raise ValueError(f'since must carry a UTC offset, got {since!r}')
    return format_task_timestamp(instant)


def _parse_task_id(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int | str):
        raise ValueError(f'a task id must be a positive integer, got {value!r}')
    text = str(value).strip()
    if not text.isdigit() or int(text) < 1:
        raise ValueError(f'a task id must be a positive integer, got {value!r}')
    return int(text)


def _parse_limit(limit: object) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError(f'limit must be a positive integer, got {limit!r}')
    return min(limit, LANDED_FILES_LIMIT_CAP)


def parse_landed_files_query(
    *,
    paths: object,
    since: str | None = None,
    exclude_task_ids: Sequence[object] | None = None,
    limit: object = DEFAULT_LANDED_FILES_LIMIT,
) -> LandedFilesQuery:
    """Validate a caller's lookup; raise ValueError naming the bound or value it breaks."""
    return LandedFilesQuery(
        paths=_parse_paths(paths),
        since=_parse_since(since),
        exclude_task_ids=frozenset(_parse_task_id(value) for value in exclude_task_ids or ()),
        limit=_parse_limit(limit),
    )


def _path_weights(hits: Sequence[LandedFileHit]) -> dict[str, float]:
    tasks_per_path: dict[str, set[int]] = defaultdict(set)
    for hit in hits:
        tasks_per_path[hit.path].add(hit.task_id)
    return {path: 1 / len(task_ids) for path, task_ids in tasks_per_path.items()}


def _latest_hit_per_task(hits: Sequence[LandedFileHit]) -> dict[int, LandedFileHit]:
    latest: dict[int, LandedFileHit] = {}
    for hit in hits:
        current = latest.get(hit.task_id)
        if current is None or hit.landed_at > current.landed_at:
            latest[hit.task_id] = hit
    return latest


def _entry(
    latest: LandedFileHit, paths: set[str], weights: Mapping[str, float], fact: tuple[str, str]
) -> LandedTask:
    title, status = fact
    return LandedTask(
        task_id=str(latest.task_id),
        title=title,
        status=status,
        commit=latest.commit_sha,
        landed_at=latest.landed_at,
        matched_paths=sorted(paths),
        score=sum(weights[path] for path in paths),
    )


def rank_landed_tasks(
    hits: Sequence[LandedFileHit],
    facts: Mapping[int, tuple[str, str]],
    query: LandedFilesQuery,
) -> tuple[list[LandedTask], int]:
    """Rank the tasks behind *hits*: each matched path weighs 1 / the tasks that landed on it.

    Every hit counts in its path's weight; excluded tasks and tasks absent
    from *facts* (id -> (title, status)) only drop out of the list. Returns
    the first ``query.limit`` entries and how many ranked entries were cut.
    """
    weights = _path_weights(hits)
    latest = _latest_hit_per_task(hits)
    paths_per_task: dict[int, set[str]] = defaultdict(set)
    for hit in hits:
        paths_per_task[hit.task_id].add(hit.path)
    entries = [
        _entry(latest[task_id], paths, weights, facts[task_id])
        for task_id, paths in paths_per_task.items()
        if task_id in facts and task_id not in query.exclude_task_ids
    ]
    entries.sort(key=lambda entry: int(entry['task_id']))
    entries.sort(key=lambda entry: entry['landed_at'], reverse=True)
    entries.sort(key=lambda entry: entry['score'], reverse=True)
    return entries[: query.limit], max(0, len(entries) - query.limit)
