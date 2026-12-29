"""The task-role selector's reachability dimension: the test files a diff reaches through imports.

A reverse-import index is built at one commit and stored as compact JSON under
:func:`index_dir`; a verify only reads the newest one. An edge is a runtime
top-level import or a function-local import, either outside a TYPE_CHECKING
guard. A reached ``conftest.py`` reaches every collectable test beneath its
directory. Building and reading are synchronous and refuse an event-loop thread.

The harness's ``task-selector-index`` service keeps the newest index near main's
head: :class:`TaskSelectorIndexer` builds a new one, in a niced
``orchestrator task-selector index`` subprocess, once main has moved and
``index_refresh_secs`` have passed since the newest was built and since its own
last attempt, failed or not.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import posixpath
import sys
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

from shared.project_layout import orchestrator_data_dir
from shared.pytest_collection import is_collectable_test_file, is_conftest_file
from shared.safe_io import atomic_write_text

from orchestrator.background_service import BackgroundService, BackoffPolicy, FailureStreakPort
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.task_selector_config import TaskTestSelectorConfig
from orchestrator.verify_cache.definition_graph import (
    TreeReader,
    build_graph,
    files_loaded_by,
    runtime_imports,
)
from orchestrator.verify_cache.graph_parts import PartCache
from orchestrator.verify_cache.source_model import ImportBinding, SourceModel, StarImport
from orchestrator.verify_selection import SelectorMode

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

INDEX_FORMAT = 1
#: How many stored indexes a build leaves behind: the newest, and a few for a reader mid-read.
INDEX_KEEP = 3
INDEX_SERVICE_NAME = 'task-selector-index'
#: How often the service checks whether a build is due; index_refresh_secs bounds how often one runs.
INDEX_CHECK_INTERVAL_SECS = 300.0
#: How long one build subprocess may run before it is killed (a cold build measured 279.5 s at load ~90).
INDEX_BUILD_TIMEOUT_SECS = 1800.0
#: How far below the harness the index build runs: it parses the whole tree, so it yields to verifies and agents.
INDEX_NICENESS = 10
_INDEX_DIR_NAME = 'task_selector_index'
_INDEX_SUFFIX = '.json'
_STDERR_TAIL_CHARS = 2000


class ReachIndexError(RuntimeError):
    """The index was asked for on an event-loop thread, or holds edges outside its own files."""


class IndexBuildError(RuntimeError):
    """The index build subprocess failed or outran its timeout; the message names the commit."""


class IndexTickStatus(StrEnum):
    MODE_OFF = 'mode_off'
    BUSY = 'busy'
    NO_HEAD = 'no_head'
    CURRENT = 'current'
    NOT_DUE = 'not_due'
    BUILT = 'built'
    FAILED = 'failed'


@dataclass(frozen=True)
class ReachIndex:
    """Every python file of one commit, its collectable tests, and, per file, the files importing it."""

    commit: str
    built_at: datetime
    tests: frozenset[str]
    files: frozenset[str]
    importers: Mapping[str, frozenset[str]] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'importers', MappingProxyType(dict(self.importers)))
        edges = set(self.importers).union(*self.importers.values())
        strays = sorted((self.tests | edges) - self.files)
        if strays:
            raise ReachIndexError(f'an index names only its own files: commit={self.commit!r}, strays={strays[:10]!r}')

    def reachable_tests(self, touched: Iterable[str]) -> frozenset[str]:
        """The collectable tests importing any of *touched*, transitively, or beneath a conftest that does."""
        reached = _reverse_closure(self.importers, [path for path in touched if path in self.files])
        conftest_dirs = {posixpath.dirname(path) for path in reached if is_conftest_file(path)}
        return frozenset(test for test in self.tests if test in reached or _beneath_any(test, conftest_dirs))


def build_reach_index(repo: TreeReader, commit: str, parts: PartCache, now: datetime) -> ReachIndex:
    """The reverse-import index of *commit*, its graph built over *parts*."""
    graph = build_graph(commit, repo, parts, now=now)
    importers: dict[str, set[str]] = {}
    for path, graph_file in graph.files.items():
        for loaded in set(files_loaded_by(graph, path, _reach_imports(graph_file.model))) - {path}:
            importers.setdefault(loaded, set()).add(path)
    return ReachIndex(
        commit=commit,
        built_at=now,
        tests=frozenset(path for path in graph.files if is_collectable_test_file(path)),
        files=frozenset(graph.files),
        importers={path: frozenset(sources) for path, sources in importers.items()},
    )


def index_dir(project_root: Path) -> Path:
    return orchestrator_data_dir(project_root) / _INDEX_DIR_NAME


def write_index(project_root: Path, index: ReachIndex) -> Path:
    """Store *index* atomically, named so that name order is build order; returns its file."""
    _refuse_on_loop_thread('write_index')
    stamp = index.built_at.astimezone(UTC).strftime('%Y%m%dT%H%M%S%fZ')
    path = index_dir(project_root) / f'{stamp}-{index.commit}{_INDEX_SUFFIX}'
    atomic_write_text(path, json.dumps(_encoded(index), separators=(',', ':')), mkdir=True)
    return path


def latest_index(project_root: Path) -> ReachIndex | None:
    """The most recently built stored index; None when there is none or it cannot be read."""
    newest = newest_index_file(project_root)
    return None if newest is None else read_index(newest)


def newest_index_file(project_root: Path) -> Path | None:
    """The file of the most recently built stored index, unread; a new build is a new file."""
    _refuse_on_loop_thread('newest_index_file')
    return max(_index_files(project_root), default=None)


def read_index(path: Path) -> ReachIndex | None:
    """The index stored at *path*; None, with a warning naming the file, when it cannot be read."""
    _refuse_on_loop_thread('read_index')
    try:
        return _decoded(json.loads(path.read_text()))
    except (OSError, ValueError, KeyError, TypeError, IndexError, ReachIndexError) as exc:
        logger.warning('task_selector_reach: cannot read the index at %s: %s: %s', path, type(exc).__name__, exc)
        return None


def prune(project_root: Path, *, keep: int) -> int:
    """Delete all but the *keep* most recently built indexes; returns how many were deleted."""
    _refuse_on_loop_thread('prune')
    stored = sorted(_index_files(project_root))
    stale = stored[: max(0, len(stored) - keep)]
    for path in stale:
        path.unlink(missing_ok=True)
    return len(stale)


def main_head_of(project_root: Path, main_ref: str) -> str | None:
    return GitCli(project_root, main_ref=main_ref).main_head()


def index_command(project_root: Path, commit: str) -> list[str]:
    """The argv building the index of *commit* for *project_root*, run niced by this interpreter."""
    return [
        'nice', '-n', str(INDEX_NICENESS), sys.executable, '-m', 'orchestrator.cli', 'task-selector', 'index',
        '--project-root', str(project_root), '--commit', commit,
    ]


async def build_index_in_subprocess(
    project_root: Path, commit: str, *, timeout_secs: float = INDEX_BUILD_TIMEOUT_SECS,
) -> None:
    """Build and store the index of *commit* in a subprocess; IndexBuildError when it fails."""
    proc = await asyncio.create_subprocess_exec(
        *index_command(project_root, commit),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout_secs)
    except BaseException as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        if isinstance(exc, TimeoutError):
            raise IndexBuildError(f'the index build of {commit} ran past {timeout_secs:g}s and was killed') from exc
        raise
    if proc.returncode != 0:
        tail = stderr.decode(errors='replace').strip()[-_STDERR_TAIL_CHARS:]
        raise IndexBuildError(f'the index build of {commit} exited {proc.returncode}: {tail}')


def _utc_now() -> datetime:
    return datetime.now(UTC)


class TaskSelectorIndexer:
    """Builds a new index once main has moved past the newest and its refresh interval has passed.

    The interval runs from the newest index's build and from this indexer's last
    attempt, so a build that keeps failing is retried no more often than one
    that succeeds. One indexer starts at most one build at a time: a tick while
    one runs is BUSY.
    """

    def __init__(
        self,
        *,
        head: Callable[[Path, str], str | None] = main_head_of,
        build: Callable[[Path, str], Awaitable[None]] = build_index_in_subprocess,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._head = head
        self._build = build
        self._clock = clock
        self._running = False
        self._last_attempt: datetime | None = None

    async def run_tick(self, project_root: Path, settings: TaskTestSelectorConfig, main_ref: str) -> IndexTickStatus:
        if settings.mode is SelectorMode.OFF:
            return IndexTickStatus.MODE_OFF
        if self._running:
            return IndexTickStatus.BUSY
        self._running = True
        try:
            return await self._tick(project_root, settings, main_ref)
        finally:
            self._running = False

    async def _tick(self, project_root: Path, settings: TaskTestSelectorConfig, main_ref: str) -> IndexTickStatus:
        head = await asyncio.to_thread(self._head, project_root, main_ref)
        if head is None:
            logger.warning('task selector: no index built: %s names no commit in %s', main_ref, project_root)
            return IndexTickStatus.NO_HEAD
        newest = await asyncio.to_thread(latest_index, project_root)
        if newest is not None and newest.commit == head:
            return IndexTickStatus.CURRENT
        now = self._clock()
        built = None if newest is None else newest.built_at
        last = max((moment for moment in (built, self._last_attempt) if moment is not None), default=None)
        if last is not None and now - last < timedelta(seconds=settings.index_refresh_secs):
            return IndexTickStatus.NOT_DUE
        self._last_attempt = now
        try:
            await self._build(project_root, head)
        except Exception as exc:
            logger.warning(
                'task selector: the index of %s at %s was not built: %s: %s; %s stays the newest',
                project_root, head, type(exc).__name__, exc, 'none' if newest is None else newest.commit,
            )
            return IndexTickStatus.FAILED
        logger.info('task selector: built the index of %s at %s', project_root, head)
        return IndexTickStatus.BUILT


def task_selector_index_service(
    config: Callable[[], OrchestratorConfig],
    *,
    backoff: BackoffPolicy,
    stop_timeout_secs: float,
    max_failure_logs: int,
    streak_port: FailureStreakPort | None,
    indexer: TaskSelectorIndexer | None = None,
) -> BackgroundService:
    """The harness's index refresh service; nothing reads *config* until a pass runs."""
    ticking = indexer if indexer is not None else TaskSelectorIndexer()

    async def pass_fn() -> None:
        current = config()
        await ticking.run_tick(Path(current.project_root), current.task_test_selector, current.git.main_branch)

    return BackgroundService(
        name=INDEX_SERVICE_NAME,
        pass_fn=pass_fn,
        interval_secs=INDEX_CHECK_INTERVAL_SECS,
        backoff=backoff,
        stop_timeout_secs=stop_timeout_secs,
        max_failure_logs=max_failure_logs,
        streak_port=streak_port,
    )


def _reach_imports(source: SourceModel) -> Iterator[ImportBinding | StarImport]:
    yield from runtime_imports(source)
    for function in source.functions.values():
        for binding, _rest in function.local_imports:
            if not binding.type_checking:
                yield binding


def _reverse_closure(importers: Mapping[str, frozenset[str]], start: Iterable[str]) -> set[str]:
    reached = set(start)
    pending = sorted(reached)
    while pending:
        for importer in importers.get(pending.pop(), frozenset()):
            if importer not in reached:
                reached.add(importer)
                pending.append(importer)
    return reached


def _beneath_any(path: str, directories: Iterable[str]) -> bool:
    return any(directory == '' or path.startswith(f'{directory}/') for directory in directories)


def _index_files(project_root: Path) -> list[Path]:
    directory = index_dir(project_root)
    if not directory.is_dir():
        return []
    return [path for path in directory.iterdir() if path.suffix == _INDEX_SUFFIX and path.is_file()]


def _encoded(index: ReachIndex) -> dict[str, Any]:
    files = sorted(index.files)
    position = {path: number for number, path in enumerate(files)}
    return {
        'format': INDEX_FORMAT,
        'commit': index.commit,
        'built_at': index.built_at.astimezone(UTC).isoformat(),
        'files': files,
        'tests': sorted(position[path] for path in index.tests),
        'importers': [
            [position[path], sorted(position[source] for source in sources)]
            for path, sources in sorted(index.importers.items())
        ],
    }


def _decoded(document: Mapping[str, Any]) -> ReachIndex:
    if document['format'] != INDEX_FORMAT:
        raise ValueError(f'index format {document["format"]!r} is not {INDEX_FORMAT}')
    files = document['files']
    return ReachIndex(
        commit=document['commit'],
        built_at=datetime.fromisoformat(document['built_at']),
        tests=frozenset(files[number] for number in document['tests']),
        files=frozenset(files),
        importers={files[path]: frozenset(files[source] for source in sources) for path, sources in document['importers']},
    )


def _refuse_on_loop_thread(what: str) -> None:
    """INV-8: the index is built and read off the event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise ReachIndexError(f'{what} called on an event-loop thread (INV-8): run it in a worker thread')
