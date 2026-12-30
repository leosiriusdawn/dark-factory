"""The task selector's input for one verify, read from a project's runs.db and newest index (task 8396)."""
from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _verify_artifact_fixtures import registry_config
from shared.project_layout import runs_db

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    record_flake_occurrence,
)
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_selector_config import BlanketScope, BlanketTrigger, TaskTestSelectorConfig
from orchestrator.task_selector_governor import DemotionStore
from orchestrator.task_selector_policy import registry_sha
from orchestrator.task_selector_reach import ReachIndex, read_index, write_index
from orchestrator.task_selector_source import TaskSelectorSource
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit, module_leg_name
from orchestrator.verify_selection import SelectorMode

pytestmark = pytest.mark.medium

CORE = 'orchestrator/src/orchestrator/core.py'
CORE_TEST = 'orchestrator/tests/test_core.py'
HOT_TEST = 'orchestrator/tests/test_hot.py'
OLD_TEST = 'orchestrator/tests/test_old.py'
NEW_TEST = 'orchestrator/tests/test_brand_new.py'
COMMIT = 'c' * 40
TRIGGERS = (BlanketTrigger(glob='uv.lock', scope=BlanketScope.ALL),)
MODULES = [
    ModuleConfig(prefix='orchestrator', test_command='uv run --directory orchestrator pytest tests/'),
    ModuleConfig(prefix='shared', test_command='uv run --project shared pytest shared/tests'),
]
TASK_FILES = [CORE, NEW_TEST, 'uv.lock']


def _config(root: Path, mode: SelectorMode = SelectorMode.LOG) -> OrchestratorConfig:
    return registry_config(
        MODULES, project_root=root,
        task_test_selector=TaskTestSelectorConfig(
            mode=mode, window_days=28, staleness_hours=24, blanket_triggers=TRIGGERS,
        ),
    )


def _index(commit: str = COMMIT, built_at: datetime = datetime(2026, 12, 20, tzinfo=UTC)) -> ReachIndex:
    return ReachIndex(
        commit=commit,
        built_at=built_at,
        tests=frozenset({CORE_TEST, HOT_TEST, OLD_TEST}),
        files=frozenset({CORE, CORE_TEST, HOT_TEST, OLD_TEST}),
        importers={CORE: frozenset({CORE_TEST})},
    )


def _flake(root: Path, test_id: str, at: datetime) -> None:
    record_flake_occurrence(
        runs_db(root), 'fixture',
        FlakeSuppression(
            verdict=FlakeVerdict.fails_in_isolation, test_ids=(test_id,), observed_at=at.isoformat(),
            call_site=FlakeCallSite.merge_gate, runner='local', psi_cpu_some10=None, unconfirmable_reason=None,
        ),
        merge_sha='m' * 40, task_id='8396',
    )


def _green_merge_verify(root: Path) -> datetime:
    store = EventStore(runs_db(root), run_id='source-fixture')
    unit = VerifyUnit(
        unit=module_leg_name('orchestrator', 'test'), tier=UnitTier.MODULE, key=None, outcome=UnitOutcome.RAN_GREEN,
    )
    store.emit(EventType.merge_verify, task_id='8396', data={'passed': True, 'merge_sha': 'm' * 40, 'units': [unit.to_dict()]})
    rows = store.fetch_events_since(EventType.merge_verify, datetime(2000, 1, 1, tzinfo=UTC), fire_safe=False)
    return datetime.fromisoformat(rows[-1]['timestamp'])


@pytest.fixture
def project(tmp_path: Path) -> tuple[Path, datetime]:
    """A project root whose runs.db holds one green merge verify and two isolation failures; returns it and now."""
    now = _green_merge_verify(tmp_path) + timedelta(hours=1)
    _flake(tmp_path, 'tests/test_hot.py::test_x', now - timedelta(days=1))
    _flake(tmp_path, 'tests/test_old.py::test_y', now - timedelta(days=40))
    write_index(tmp_path, _index())
    return tmp_path, now


def _input(source: TaskSelectorSource, config: OrchestratorConfig, files: list[str] = TASK_FILES):
    return asyncio.run(source.input_for(config, files))


class _CountingReads:
    def __init__(self, read: Callable[[Path], ReachIndex | None] = read_index) -> None:
        self.paths: list[Path] = []
        self.threads: list[int] = []
        self._read = read

    def __call__(self, path: Path) -> ReachIndex | None:
        self.paths.append(path)
        self.threads.append(threading.get_ident())
        return self._read(path)


class TestInputFor:
    def test_an_off_selector_has_no_input(self, project):
        root, now = project

        assert _input(TaskSelectorSource(root, lambda: now), _config(root, SelectorMode.OFF)) is None

    def test_a_log_selector_reads_every_dimension(self, project):
        root, now = project

        selector_input = _input(TaskSelectorSource(root, lambda: now), _config(root))

        assert selector_input == TaskSelectorInput(
            mode=SelectorMode.LOG,
            graph_sha=COMMIT,
            registry_sha=registry_sha(TRIGGERS),
            wf_days=28,
            new_files=frozenset({NEW_TEST, 'uv.lock'}),
            hot=frozenset({HOT_TEST}),
            fresh_modules=frozenset({'orchestrator'}),
            reachable=frozenset({CORE_TEST}),
            blanket={'orchestrator': 'uv.lock', 'shared': 'uv.lock'},
        )

    def test_a_merge_verify_older_than_the_staleness_window_leaves_no_module_fresh(self, project):
        root, now = project

        selector_input = _input(TaskSelectorSource(root, lambda: now + timedelta(hours=24)), _config(root))

        assert selector_input is not None
        assert selector_input.fresh_modules == frozenset()

    def test_no_index_leaves_the_graph_unavailable(self, tmp_path):
        selector_input = _input(TaskSelectorSource(tmp_path, lambda: datetime.now(UTC)), _config(tmp_path))

        assert selector_input is not None
        assert (selector_input.graph_sha, selector_input.reachable) == (None, None)

    def test_an_on_selector_under_an_active_demotion_runs_as_log(self, project):
        root, now = project
        DemotionStore(runs_db(root)).demote('escapes', {}, now - timedelta(hours=2))

        selector_input = _input(TaskSelectorSource(root, lambda: now), _config(root, SelectorMode.ON))

        assert selector_input is not None
        assert selector_input.mode is SelectorMode.LOG

    def test_an_on_selector_with_no_demotion_runs_on(self, project):
        root, now = project

        selector_input = _input(TaskSelectorSource(root, lambda: now), _config(root, SelectorMode.ON))

        assert selector_input is not None
        assert selector_input.mode is SelectorMode.ON

    def test_an_unexpected_error_is_no_input_with_a_warning(self, project, caplog):
        root, now = project

        def broken(_path: Path) -> ReachIndex | None:
            raise RuntimeError('index reader exploded')

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_source'):
            assert _input(TaskSelectorSource(root, lambda: now, read_index=broken), _config(root)) is None

        assert 'index reader exploded' in caplog.text

    def test_the_reads_run_off_the_loop_thread(self, project):
        root, now = project
        reads = _CountingReads()

        async def call() -> tuple[TaskSelectorInput | None, int]:
            return await TaskSelectorSource(root, lambda: now, read_index=reads).input_for(_config(root), TASK_FILES), \
                threading.get_ident()

        _result, loop_thread = asyncio.run(call())

        assert reads.threads and loop_thread not in reads.threads


class TestIndexCache:
    def test_two_inputs_at_one_commit_read_the_index_once(self, project):
        root, now = project
        reads = _CountingReads()
        source = TaskSelectorSource(root, lambda: now, read_index=reads)

        _input(source, _config(root))
        _input(source, _config(root))

        assert len(reads.paths) == 1

    def test_a_newer_index_is_read_and_used(self, project):
        root, now = project
        reads = _CountingReads()
        source = TaskSelectorSource(root, lambda: now, read_index=reads)
        _input(source, _config(root))
        write_index(root, _index('d' * 40, datetime(2026, 12, 21, tzinfo=UTC)))

        selector_input = _input(source, _config(root))

        assert len(reads.paths) == 2
        assert selector_input is not None
        assert selector_input.graph_sha == 'd' * 40
