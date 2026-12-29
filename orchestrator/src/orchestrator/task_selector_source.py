"""The task selector's input for one task verify, read from the project's runs.db and its newest reverse-import index.

:class:`TaskSelectorSource` composes the three dimensions (task_selector_history,
task_selector_reach, task_selector_policy) and the governor's demotion
(task_selector_governor) into one :class:`TaskSelectorInput`. Every read runs off
the event loop (INV-8), and it never raises: an unexpected failure is no input,
so the verify runs its floor. Rollout and stop rule: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from shared.project_layout import runs_db

from orchestrator.red_node_attribution import resolve_test_file
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_selector_config import TaskTestSelectorConfig
from orchestrator.task_selector_governor import DemotionStore, effective_mode
from orchestrator.task_selector_history import fresh_modules, hot_test_files
from orchestrator.task_selector_policy import blanket_legs, registry_sha
from orchestrator.task_selector_reach import ReachIndex, newest_index_file, read_index
from orchestrator.verify_selection import SelectorMode

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig, OrchestratorConfig

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class TaskSelectorSource:
    """One project's selector input source; it reuses a parsed index until a newer one is stored."""

    def __init__(
        self,
        project_root: Path,
        clock: Callable[[], datetime] = _utc_now,
        *,
        read_index: Callable[[Path], ReachIndex | None] = read_index,
    ) -> None:
        self._project_root = Path(project_root)
        self._clock = clock
        self._read_index = read_index
        self._parsed: tuple[Path, ReachIndex | None] | None = None

    async def input_for(self, config: OrchestratorConfig, task_files: Sequence[str]) -> TaskSelectorInput | None:
        """The selector's input for a task verify of the diff's existing *task_files*; None when off or unreadable."""
        settings = config.task_test_selector
        if settings.mode is SelectorMode.OFF:
            return None
        try:
            return await asyncio.to_thread(self._input, settings, config.module_configs_or_empty, tuple(task_files))
        except Exception:
            logger.warning(
                'task selector: no input for this verify of %s; it runs its floor', self._project_root, exc_info=True,
            )
            return None

    def _input(
        self, settings: TaskTestSelectorConfig, modules: Mapping[str, ModuleConfig], task_files: tuple[str, ...],
    ) -> TaskSelectorInput:
        now = self._clock()
        runs = runs_db(self._project_root)
        prefixes = tuple(modules)
        index = self._newest_index()
        exists = index.files.__contains__ if index is not None else self._exists_in_tree
        demotion = DemotionStore(runs).active() if settings.mode is SelectorMode.ON else None
        return TaskSelectorInput(
            mode=effective_mode(settings.mode, demotion),
            graph_sha=None if index is None else index.commit,
            registry_sha=registry_sha(settings.blanket_triggers),
            wf_days=settings.window_days,
            new_files=frozenset() if index is None else frozenset(path for path in task_files if path not in index.files),
            hot=hot_test_files(
                runs, since=now - timedelta(days=settings.window_days),
                resolve=lambda test_id: resolve_test_file(test_id, prefixes, exists),
            ),
            fresh_modules=fresh_modules(runs, since=now - timedelta(hours=settings.staleness_hours)),
            reachable=None if index is None else index.reachable_tests(task_files),
            blanket=blanket_legs(settings.blanket_triggers, task_files, prefixes),
        )

    def _newest_index(self) -> ReachIndex | None:
        newest = newest_index_file(self._project_root)
        if newest is None:
            return None
        if self._parsed is None or self._parsed[0] != newest:
            self._parsed = (newest, self._read_index(newest))
        return self._parsed[1]

    def _exists_in_tree(self, path: str) -> bool:
        return (self._project_root / path).is_file()
