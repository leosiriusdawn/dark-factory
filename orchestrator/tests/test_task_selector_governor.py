"""The task selector's governor: the demotion that caps an `on` selector at log, and its resume (task 8396)."""
from __future__ import annotations

import logging
import subprocess
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _selection_recall_scene import OTHER, SCENE_MODULE, SCENE_TREE, SOURCE, TOUCHED, git_tree
from shared.project_layout import runs_db

from orchestrator.background_service import BackoffPolicy
from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    record_flake_occurrence,
)
from orchestrator.red_node_attribution import DiffCause
from orchestrator.selection_recall import WeeklyMetrics, WindowReading, weekly_metrics
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_selector_config import TaskSelectorGovernorConfig, TaskTestSelectorConfig
from orchestrator.task_selector_governor import (
    GOVERNOR_SERVICE_NAME,
    Demotion,
    DemotionStore,
    GovernorSweep,
    GovernorTickStatus,
    GovernorWindow,
    ResumeRefused,
    StopCondition,
    StopVerdict,
    effective_mode,
    stop_verdict,
    task_selector_governor_service,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import VerifySite, workflow_verify_event_data
from orchestrator.verify_plan import derive_verify_plan
from orchestrator.verify_selection import SelectorContext, SelectorMode, TaskSelectionRecord

_NOW = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)
_METRICS = {'escapes_per_100_landings': [12.5, 11.0], 'threshold': 10.0}


@pytest.fixture
def store(tmp_path) -> DemotionStore:
    return DemotionStore(tmp_path / 'runs.db')


class TestDemotionStore:
    def test_nothing_is_demoted_initially(self, store):
        assert store.active() is None

    def test_a_demotion_reads_back_with_its_reason_metrics_and_time(self, store):
        assert store.demote('escapes', _METRICS, _NOW) is True

        assert store.active() == Demotion(demoted_at=_NOW, reason='escapes', metrics=_METRICS)

    def test_a_demotion_survives_a_new_store_on_the_same_file(self, tmp_path):
        DemotionStore(tmp_path / 'runs.db').demote('recall', {}, _NOW)

        demotion = DemotionStore(tmp_path / 'runs.db').active()

        assert demotion is not None
        assert demotion.reason == 'recall'

    def test_a_second_demotion_while_one_is_active_keeps_the_first(self, store):
        store.demote('escapes', _METRICS, _NOW)

        assert store.demote('drift', {}, _NOW + timedelta(hours=1)) is False

        assert store.active() == Demotion(demoted_at=_NOW, reason='escapes', metrics=_METRICS)

    def test_resume_before_the_minimum_days_is_refused_naming_both_times(self, store):
        store.demote('escapes', _METRICS, _NOW)

        refusal = store.resume(_NOW + timedelta(days=2, hours=23), min_days=3)

        assert refusal == ResumeRefused(demoted_at=_NOW, earliest_resume=_NOW + timedelta(days=3))
        assert _NOW.isoformat() in str(refusal)
        assert (_NOW + timedelta(days=3)).isoformat() in str(refusal)
        assert store.active() is not None

    def test_resume_after_the_minimum_days_clears_the_demotion(self, store):
        store.demote('escapes', _METRICS, _NOW)

        assert store.resume(_NOW + timedelta(days=3), min_days=3) is True

        assert store.active() is None

    def test_a_cleared_demotion_lets_a_new_one_be_written(self, store):
        store.demote('escapes', _METRICS, _NOW)
        store.resume(_NOW + timedelta(days=3), min_days=3)

        assert store.demote('drift', {}, _NOW + timedelta(days=4)) is True

        demotion = store.active()
        assert demotion is not None
        assert demotion.reason == 'drift'

    def test_resume_with_nothing_demoted_succeeds(self, store):
        assert store.resume(_NOW, min_days=3) is True

    def test_a_naive_time_is_refused(self, store):
        with pytest.raises(ValueError, match='timezone'):
            store.demote('escapes', {}, datetime(2026, 12, 26, 9, 0))


class TestStoreFailure:
    """A database path that is a directory cannot be opened: every entry point logs and degrades."""

    @pytest.fixture
    def broken(self, tmp_path) -> DemotionStore:
        directory = tmp_path / 'runs.db'
        directory.mkdir()
        return DemotionStore(directory)

    def test_active_is_none(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.active() is None
        assert 'runs.db' in caplog.text

    def test_demote_is_false(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.demote('escapes', {}, _NOW) is False
        assert 'runs.db' in caplog.text

    def test_resume_is_false(self, broken, caplog):
        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            assert broken.resume(_NOW, min_days=0) is False
        assert 'runs.db' in caplog.text


class TestEffectiveMode:
    _DEMOTION = Demotion(demoted_at=_NOW, reason='escapes', metrics={})

    def test_an_active_demotion_caps_on_at_log(self):
        assert effective_mode(SelectorMode.ON, self._DEMOTION) is SelectorMode.LOG

    def test_on_without_a_demotion_stays_on(self):
        assert effective_mode(SelectorMode.ON, None) is SelectorMode.ON

    @pytest.mark.parametrize('configured', [SelectorMode.LOG, SelectorMode.OFF])
    @pytest.mark.parametrize('demotion', [None, _DEMOTION], ids=['none', 'demoted'])
    def test_log_and_off_are_unchanged(self, configured, demotion):
        assert effective_mode(configured, demotion) is configured


_CFG = TaskSelectorGovernorConfig()
_HEALTHY = replace(
    weekly_metrics(
        verifies=[], runtimes={}, attributions=[], landings=100, task_role_reds=None,
        guard_member=lambda _sha, _path: True,
    ),
    merge_side_recall=1.0,
)


def _week(*, escapes: float | None = 0.0, recall: float | None = 1.0, drift: int = 0) -> WeeklyMetrics:
    return replace(
        _HEALTHY,
        escapes_per_100_landings={**_HEALTHY.escapes_per_100_landings, DiffCause.DET: escapes},
        merge_side_recall=recall,
        registry_drift=drift,
    )


def _on(metrics: WeeklyMetrics) -> GovernorWindow:
    return GovernorWindow(metrics, all_on=True)


class TestStopVerdict:
    def test_escapes_above_the_maximum_in_consecutive_on_windows_stop(self):
        verdict = stop_verdict([_on(_week(escapes=12.5)), _on(_week(escapes=11.0)), _on(_week())], _CFG)

        assert verdict == StopVerdict(StopCondition.ESCAPES, values=(12.5, 11.0), threshold=10.0)

    def test_recall_below_the_floor_in_consecutive_on_windows_stops(self):
        verdict = stop_verdict([_on(_week(recall=0.95)), _on(_week(recall=0.98))], _CFG)

        assert verdict == StopVerdict(StopCondition.RECALL, values=(0.95, 0.98), threshold=0.99)

    def test_drift_above_the_maximum_in_consecutive_on_windows_stops(self):
        verdict = stop_verdict([_on(_week(drift=2)), _on(_week(drift=3)), _on(_week(drift=2))], _CFG)

        assert verdict == StopVerdict(StopCondition.DRIFT, values=(2, 3, 2), threshold=1)

    def test_a_window_that_is_not_all_on_breaks_the_streak(self):
        windows = [_on(_week(escapes=12.5)), GovernorWindow(_week(escapes=11.0), all_on=False)]

        assert stop_verdict(windows, _CFG) is None

    def test_a_metric_without_data_never_breaches(self):
        windows = [_on(_week(escapes=None, recall=None)), _on(_week(escapes=None, recall=None))]

        assert stop_verdict(windows, _CFG) is None

    @pytest.mark.parametrize('windows', [
        [_on(_week(escapes=12.5)), _on(_week())],
        [_on(_week()), _on(_week(escapes=12.5)), _on(_week(escapes=12.5))],
        [_on(_week(drift=2)), _on(_week(drift=2)), _on(_week())],
        [_on(_week(drift=2)), _on(_week(drift=2))],
    ], ids=['escapes-newest-only', 'escapes-not-newest', 'drift-two-of-three', 'drift-too-few-windows'])
    def test_one_breach_short_of_the_streak_does_not_stop(self, windows):
        assert stop_verdict(windows, _CFG) is None


_TICK = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)


def _record(mode: SelectorMode) -> TaskSelectionRecord:
    return TaskSelectionRecord(SelectorContext('task-c1-v1', mode, None, 'r' * 64, 28, (), {}), ())


class _Windows:
    """A window port answering each call with the next of *readings*, newest window first."""

    def __init__(self, readings: Sequence[WindowReading]) -> None:
        self.readings = list(readings)
        self.calls: list[tuple[Path, datetime, datetime, tuple[str, ...]]] = []

    def __call__(self, root: Path, since: datetime, until: datetime, prefixes: Sequence[str]) -> WindowReading:
        self.calls.append((root, since, until, tuple(prefixes)))
        return self.readings[len(self.calls) - 1]


def _reading(metrics: WeeklyMetrics, *modes: SelectorMode) -> WindowReading:
    return WindowReading(metrics, [], [_record(mode) for mode in modes])


def _breaching(*modes: SelectorMode) -> list[WindowReading]:
    return [_reading(_week(escapes=12.5), *(modes or (SelectorMode.ON,))) for _ in range(3)]


def _config(root: Path, mode: SelectorMode) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=root, task_test_selector=TaskTestSelectorConfig(mode=mode))


@pytest.fixture
def project(tmp_path: Path) -> Path:
    runs_db(tmp_path).parent.mkdir(parents=True)
    return tmp_path


class TestGovernorSweep:
    @pytest.mark.asyncio
    async def test_a_breach_under_on_writes_one_demotion_naming_the_verdict(self, project):
        sweep = GovernorSweep(_Windows(_breaching()), clock=lambda: _TICK)

        status = await sweep.run_tick(project, _config(project, SelectorMode.ON))

        assert status is GovernorTickStatus.DEMOTED
        demotion = DemotionStore(runs_db(project)).active()
        assert demotion is not None
        assert demotion.demoted_at == _TICK
        assert demotion.reason == 'escapes'
        assert demotion.metrics['values'] == [12.5, 12.5]
        assert demotion.metrics['threshold'] == 10.0

    @pytest.mark.asyncio
    async def test_a_demotion_logs_a_warning_naming_the_verdict(self, project, caplog):
        sweep = GovernorSweep(_Windows(_breaching()), clock=lambda: _TICK)

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            await sweep.run_tick(project, _config(project, SelectorMode.ON))

        assert 'escapes' in caplog.text
        assert '10.0' in caplog.text

    @pytest.mark.parametrize('mode', [SelectorMode.LOG, SelectorMode.OFF])
    @pytest.mark.asyncio
    async def test_a_selector_configured_below_on_is_neither_read_nor_demoted(self, project, mode):
        windows = _Windows(_breaching())

        status = await GovernorSweep(windows, clock=lambda: _TICK).run_tick(project, _config(project, mode))

        assert status is GovernorTickStatus.NOT_ON
        assert windows.calls == []
        assert DemotionStore(runs_db(project)).active() is None

    @pytest.mark.asyncio
    async def test_an_active_demotion_is_not_written_again(self, project):
        earlier = _TICK - timedelta(days=1)
        DemotionStore(runs_db(project)).demote('drift', {}, earlier)
        windows = _Windows(_breaching())

        status = await GovernorSweep(windows, clock=lambda: _TICK).run_tick(project, _config(project, SelectorMode.ON))

        assert status is GovernorTickStatus.ALREADY_DEMOTED
        assert windows.calls == []
        assert DemotionStore(runs_db(project)).active() == Demotion(demoted_at=earlier, reason='drift', metrics={})

    @pytest.mark.asyncio
    async def test_the_windows_are_three_rolling_weeks_ending_at_the_tick(self, project):
        windows = _Windows([_reading(_week(), SelectorMode.ON)] * 3)

        status = await GovernorSweep(windows, clock=lambda: _TICK).run_tick(project, _config(project, SelectorMode.ON))

        week = timedelta(days=7)
        assert status is GovernorTickStatus.HEALTHY
        assert [(since, until) for _root, since, until, _prefixes in windows.calls] == [
            (_TICK - week, _TICK), (_TICK - 2 * week, _TICK - week), (_TICK - 3 * week, _TICK - 2 * week),
        ]
        assert {root for root, *_rest in windows.calls} == {project}

    @pytest.mark.parametrize(('second', 'demoted'), [
        ((), False),
        ((SelectorMode.ON, SelectorMode.LOG), False),
        ((SelectorMode.ON, SelectorMode.ON), True),
    ], ids=['no-record', 'one-log-record', 'every-record-on'])
    @pytest.mark.asyncio
    async def test_a_window_is_all_on_iff_it_has_records_and_every_one_is_on(self, project, second, demoted):
        readings = [
            _reading(_week(escapes=12.5), SelectorMode.ON),
            _reading(_week(escapes=12.5), *second),
            _reading(_week(), SelectorMode.ON),
        ]

        await GovernorSweep(_Windows(readings), clock=lambda: _TICK).run_tick(project, _config(project, SelectorMode.ON))

        assert (DemotionStore(runs_db(project)).active() is not None) is demoted

    @pytest.mark.asyncio
    async def test_a_port_failure_is_logged_and_does_not_raise(self, project, caplog):
        def failing(root: Path, since: datetime, until: datetime, prefixes: Sequence[str]) -> WindowReading:
            raise RuntimeError('runs.db is locked')

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_governor'):
            status = await GovernorSweep(failing, clock=lambda: _TICK).run_tick(
                project, _config(project, SelectorMode.ON),
            )

        assert status is GovernorTickStatus.FAILED
        assert 'runs.db is locked' in caplog.text
        assert DemotionStore(runs_db(project)).active() is None


def _escaping_project(root: Path, monkeypatch: pytest.MonkeyPatch, recorded: SelectorMode) -> OrchestratorConfig:
    """A project whose one task verify, recorded under a *recorded* selector, skipped the test that then failed at
    its merge gate; its loaded config runs the selector on, demoting after one escaping window."""
    config_path = root / 'dark-factory-orchestrator.yaml'
    git_tree(root, {
        **SCENE_TREE,
        'orchestrator/orchestrator.yaml': f'test_command: "{SCENE_MODULE.test_command}"\n',
        config_path.name: (
            f'project_root: {root}\n'
            "task_test_selector:\n  mode: 'on'\n  governor:\n    escape_weeks: 1\n"
        ),
    })
    merge_sha = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=root, check=True, capture_output=True, text=True,
    ).stdout.strip()
    plan = derive_verify_plan(
        [SOURCE, TOUCHED], [SCENE_MODULE], None, SCENE_TREE.get, role='task',
        list_py_under=lambda path: sorted(p for p in SCENE_TREE if p.startswith(f'{path}/')),
        task_selector=TaskSelectorInput(
            mode=recorded, graph_sha=merge_sha, registry_sha='r' * 64, wf_days=28, new_files=frozenset(),
            hot=frozenset(), fresh_modules=frozenset({'orchestrator'}), reachable=frozenset(), blanket={},
        ),
    )
    result = VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='', plan=plan.to_dict(), duration_secs=4.0,
    )
    store = EventStore(runs_db(root), run_id='governor-fixture')
    store.emit(EventType.workflow_verify, task_id='A', data=workflow_verify_event_data(
        True, tip_sha='t' * 40, base_sha='b' * 40, branch='task/A', result=result, site=VerifySite.IMPLEMENT,
        runner='local',
    ))
    store.emit(EventType.merge_attempt, task_id='A', data={'outcome': 'done'})
    record_flake_occurrence(
        runs_db(root), 'fixture',
        FlakeSuppression(
            verdict=FlakeVerdict.fails_in_isolation, test_ids=(f'tests/{Path(OTHER).name}::test_other',),
            observed_at=(datetime.now(UTC) + timedelta(minutes=1)).isoformat(), call_site=FlakeCallSite.merge_gate,
            runner='local', psi_cpu_some10=None, unconfirmable_reason=None,
        ),
        merge_sha=merge_sha, task_id='A',
    )
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    config = load_config(config_path)
    assert tuple(config.module_configs_or_empty) == ('orchestrator',)
    return config


@pytest.mark.medium
class TestGovernorSweepOverARealRunsDb:
    """The default window port over a real runs.db: the configured module prefixes resolve the red, and all_on comes
    from the recorded workflow_verify selections."""

    @pytest.mark.asyncio
    async def test_an_escape_in_a_window_every_verify_ran_on_demotes(self, tmp_path, monkeypatch):
        config = _escaping_project(tmp_path / 'project', monkeypatch, SelectorMode.ON)
        tick = datetime.now(UTC) + timedelta(hours=1)

        status = await GovernorSweep(clock=lambda: tick).run_tick(config.project_root, config)

        assert status is GovernorTickStatus.DEMOTED
        demotion = DemotionStore(runs_db(config.project_root)).active()
        assert demotion is not None
        assert demotion.reason == 'escapes'
        assert demotion.metrics['values'] == [100.0]

    @pytest.mark.asyncio
    async def test_the_same_escape_under_a_logging_verify_does_not_demote(self, tmp_path, monkeypatch):
        config = _escaping_project(tmp_path / 'project', monkeypatch, SelectorMode.LOG)
        tick = datetime.now(UTC) + timedelta(hours=1)

        status = await GovernorSweep(clock=lambda: tick).run_tick(config.project_root, config)

        assert status is GovernorTickStatus.HEALTHY
        assert DemotionStore(runs_db(config.project_root)).active() is None


class TestGovernorService:
    def test_the_service_is_named_and_runs_hourly(self, tmp_path):
        service = task_selector_governor_service(
            lambda: _config(tmp_path, SelectorMode.ON), backoff=BackoffPolicy(),
            stop_timeout_secs=1.0, max_failure_logs=1, streak_port=None,
        )

        assert service.name == GOVERNOR_SERVICE_NAME == 'task-selector-governor'
        assert service.interval_secs == 3600.0
