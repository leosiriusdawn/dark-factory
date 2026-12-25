"""The schedule's cross-host wire: the selection a runner decodes (plans/rotating-merge-test-schedule-prd.md §6.4)."""

from __future__ import annotations

import base64
import dataclasses
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_fixtures import SchedRepo

from orchestrator import verify_runner
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_test_schedule import record, wire
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import (
    FileClass,
    Mode,
    Prices,
    RunReason,
    ScheduleParams,
)
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumerate_test_files,
    enumeration_digest,
    excluded_bits,
    plan_selection,
)
from orchestrator.merge_test_schedule.record import ScheduledDispatch
from orchestrator.merge_test_schedule.wire import ScheduleReport, WireSelection
from orchestrator.verify import VerifyResult, run_scoped_verification
from orchestrator.verify_runner import (
    LocalRunner,
    MergeVerifySpec,
    VerifyRunnerPool,
    build_merge_verify_spec,
    result_from_dict,
    result_to_json,
    spec_from_json,
    spec_to_json,
)

_PATHS = ('A/tests/test_a.py', 'A/tests/test_b.py', 'B/tests/test_c.py', 'B/tests/test_d.py', 'B/tests/test_e.py')


def _selection(paths=_PATHS, left_out=lambda index: index % 2 == 0) -> MergeTestSelection:
    ordered = tuple(sorted(paths))
    decisions = tuple(
        FileDecision(
            path=path,
            cls=FileClass.REST,
            run=None if left_out(index) else RunReason.VALUE,
            value=-1.0 if left_out(index) else 1.0,
            seconds=1.0,
        )
        for index, path in enumerate(ordered)
    )
    return MergeTestSelection(
        tip_commit='c' * 40,
        cursor=3,
        fit_id=1,
        enumeration_digest=enumeration_digest(ordered),
        decisions=decisions,
        trimmed=0,
    )


class TestEncodeDecode:
    def test_encode_carries_mode_digest_bits_and_count(self):
        selection = _selection()
        assert wire.encode(selection, Mode.LOG) == WireSelection(
            mode='log',
            enumeration_digest=selection.enumeration_digest,
            excluded_bits=excluded_bits(selection),
            n_files=len(selection.decisions),
        )

    def test_encode_refuses_mode_off(self):
        with pytest.raises(ValueError, match='off'):
            wire.encode(_selection(), Mode.OFF)

    def test_round_trip(self):
        selection = _selection()
        assert selection.excluded
        assert wire.decode(wire.encode(selection, Mode.LOG), _PATHS) == selection.excluded

    @pytest.mark.parametrize(
        'enumeration',
        [(*_PATHS, 'C/tests/test_f.py'), _PATHS[:-1]],
        ids=['one_extra', 'one_missing'],
    )
    def test_other_enumeration_is_a_mismatch_naming_both_digests(self, enumeration):
        selection = _selection()
        result = wire.decode(wire.encode(selection, Mode.LOG), enumeration)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.ENUMERATION_MISMATCH
        assert selection.enumeration_digest in result.detail
        assert enumeration_digest(enumeration) in result.detail

    def test_a_3246_file_enumeration_is_406_bytes_and_round_trips(self):
        paths = tuple(f'M{i % 17}/tests/test_{i:05d}.py' for i in range(3246))
        selection = _selection(paths, left_out=lambda index: (index * 7919) % 5 < 2)
        encoded = wire.encode(selection, Mode.LOG)
        assert len(base64.b64decode(encoded.excluded_bits)) == 406
        assert encoded.n_files == 3246
        assert wire.decode(encoded, paths) == selection.excluded


class TestDicts:
    def test_wire_selection_round_trips(self):
        encoded = wire.encode(_selection(), Mode.LOG)
        assert WireSelection.from_dict(encoded.to_dict()) == encoded

    def test_schedule_report_round_trips(self):
        report = ScheduleReport(digest_matched=True, would_exclude=4)
        assert ScheduleReport.from_dict(report.to_dict()) == report

    @pytest.mark.parametrize('mode', ['off', 'apply', ''])
    def test_from_dict_refuses_an_unknown_mode_by_value(self, mode):
        data = {**wire.encode(_selection(), Mode.LOG).to_dict(), 'mode': mode}
        with pytest.raises(ValueError, match=repr(mode)):
            WireSelection.from_dict(data)

    def test_on_is_an_accepted_wire_mode(self):
        data = {**wire.encode(_selection(), Mode.LOG).to_dict(), 'mode': 'on'}
        assert WireSelection.from_dict(data).mode == 'on'


class TestReport:
    def test_log_reports_the_would_exclude_count(self):
        selection = _selection()
        report = wire.report(wire.encode(selection, Mode.LOG), _PATHS)
        assert report == ScheduleReport(digest_matched=True, would_exclude=len(selection.excluded))

    def test_mismatch_reports_nothing_excluded(self):
        report = wire.report(wire.encode(_selection(), Mode.LOG), _PATHS[:-1])
        assert report == ScheduleReport(digest_matched=False, would_exclude=0)

    def test_report_is_the_only_answer(self):
        public = {name for name in vars(wire) if not name.startswith('_')}
        answers = {name for name in public if callable(getattr(wire, name)) and name.startswith('report')}
        assert answers == {'report', 'report_on_worktree'}


_NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
_PARAMS = ScheduleParams(
    Prices(leak_full_runs=25, delay_full_runs_per_request=0.05, false_red_full_runs=0.05),
    bound_main_moves=8,
    recent_red_days=7,
    older_red_days=28,
)


@pytest.mark.medium
class TestReportOnWorktree:
    def _repo(self, tmp_path) -> SchedRepo:
        return SchedRepo.init(
            tmp_path / 'repo',
            {
                'A/src/a.py': 'x = 1\n',
                'A/tests/test_a.py': 'def test_a(): pass\n',
                'A/tests/conftest.py': '',
                'B/tests/test_b.py': 'def test_b(): pass\n',
                'B/tests/test_c.py': 'def test_c(): pass\n',
            },
        )

    def _planned_over(self, repo: SchedRepo) -> MergeTestSelection:
        paths = enumerate_test_files(_tree_paths(repo))
        files = tuple(
            FileState(path, uncovered_members=1, uncovered_moves=0, last_red_at=None, guard=False,
                      gate_only=False, changed=False)
            for path in paths
        )
        snapshot = ScheduleSnapshot(
            tip_commit=repo.head(), new_members=1, cursor=0, files=files, helper_changed_modules=frozenset(),
            root_input_changed=False, must_run=frozenset(), full_breadth=False, taken_at=_NOW,
        )
        return plan_selection(snapshot, model_fit(seconds={p: 100.0 for p in paths}), _PARAMS)

    def test_matches_a_selection_planned_over_the_same_tree(self, tmp_path):
        repo = self._repo(tmp_path)
        selection = self._planned_over(repo)
        report = wire.report_on_worktree(wire.encode(selection, Mode.LOG), repo.root)
        assert report == ScheduleReport(digest_matched=True, would_exclude=len(selection.excluded))

    def test_another_tree_does_not_match(self, tmp_path):
        repo = self._repo(tmp_path)
        selection = self._planned_over(repo)
        repo.commit({'B/tests/test_new.py': 'def test_n(): pass\n'})
        report = wire.report_on_worktree(wire.encode(selection, Mode.LOG), repo.root)
        assert report == ScheduleReport(digest_matched=False, would_exclude=0)

    def test_git_failure_degrades_with_a_warning(self, tmp_path, caplog):
        repo = self._repo(tmp_path)
        selection = self._planned_over(repo)
        not_a_repo = tmp_path / 'empty'
        not_a_repo.mkdir()
        with caplog.at_level('WARNING'):
            report = wire.report_on_worktree(wire.encode(selection, Mode.LOG), not_a_repo)
        assert report == ScheduleReport(digest_matched=False, would_exclude=0)
        assert any(record.levelname == 'WARNING' for record in caplog.records)


def _tree_paths(repo: SchedRepo) -> list[str]:
    entries = GitCli(repo.root).tree_entries('HEAD')
    assert entries is not None
    return list(entries)


# ---------------------------------------------------------------------------
# The runner and the wire: the spec, the remote entry, the local runner, the codec and the pool
# ---------------------------------------------------------------------------

_RUNNER_FILES = {
    'alpha/core.py': 'x = 1\n',
    'alpha/tests/test_a.py': 'def test_a(): pass\n',
    'alpha/tests/test_b.py': 'def test_b(): pass\n',
    'beta/tests/test_c.py': 'def test_c(): pass\n',
}


def _runner_modules() -> list[ModuleConfig]:
    return [
        ModuleConfig(prefix=prefix, test_command='true', lint_command='true', type_check_command='true')
        for prefix in ('alpha', 'beta')
    ]


def _runner_config(repo: SchedRepo) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=repo.root, merge_verify_workspace=True, merge_verify_breadth='full',
        verify_cold_preprovision_command='',
    )


def _tree_selection(repo: SchedRepo) -> MergeTestSelection:
    """A selection over *repo*'s HEAD enumeration that leaves every other file out."""
    return _selection(tuple(enumerate_test_files(_tree_paths(repo))))


def _green_result() -> VerifyResult:
    return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


def _passed_gate():
    async def _run_unscoped(*_args, **_kwargs) -> SimpleNamespace:
        return SimpleNamespace(broken=False, failing_subprojects=[], timed_out_subprojects=[])
    return _run_unscoped


class _RecordingScoped:
    def __init__(self, result: VerifyResult) -> None:
        self.result = result
        self.calls: list[tuple[tuple, dict]] = []

    async def __call__(self, *args, **kwargs) -> VerifyResult:
        self.calls.append((args, kwargs))
        return self.result

    def module_configs_and_task_files(self) -> tuple[list, object]:
        ((args, kwargs),) = self.calls
        return list(args[2]), kwargs['task_files']


class TestSpecCarriesTheSelection:
    def _spec(self, tmp_path, **fields) -> MergeVerifySpec:
        config = OrchestratorConfig(project_root=tmp_path)
        spec = build_merge_verify_spec(config, _runner_modules(), None)
        return dataclasses.replace(spec, **fields)

    def test_round_trips_as_a_wire_selection(self, tmp_path):
        selection = wire.encode(_selection(), Mode.LOG)
        restored = spec_from_json(spec_to_json(self._spec(tmp_path, test_selection=selection)))
        assert isinstance(restored.test_selection, WireSelection)
        assert restored.test_selection == selection

    def test_a_pre_a2_spec_dict_decodes_to_none(self, tmp_path):
        legacy = self._spec(tmp_path).to_dict()
        legacy.pop('test_selection', None)
        assert MergeVerifySpec.from_dict(legacy).test_selection is None

    def test_the_default_spec_json_carries_no_key(self, tmp_path):
        """Pinned choice: a None selection leaves the key out, so today's spec JSON is unchanged."""
        spec = self._spec(tmp_path)
        assert spec.test_selection is None
        assert 'test_selection' not in json.loads(spec_to_json(spec))


@pytest.mark.medium
@pytest.mark.asyncio
class TestRemoteEntry:
    async def _run(self, repo: SchedRepo, spec: MergeVerifySpec) -> tuple[VerifyResult, _RecordingScoped]:
        scoped = _RecordingScoped(_green_result())
        result = await verify_runner.run_merge_verify_on_worktree(
            repo.root, _runner_config(repo), spec, merge_sha=repo.head(),
            run_scoped=scoped, run_unscoped=_passed_gate(),
        )
        return result, scoped

    async def test_remote_reports_and_excludes_nothing_scenario_11_log(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        selection = _tree_selection(repo)
        spec = build_merge_verify_spec(_runner_config(repo), _runner_modules(), ('alpha/core.py',))
        scheduled = dataclasses.replace(spec, test_selection=wire.encode(selection, Mode.LOG))

        with_selection, scoped_with = await self._run(repo, scheduled)
        without_selection, scoped_without = await self._run(repo, spec)

        assert with_selection.schedule_report == ScheduleReport(
            digest_matched=True, would_exclude=len(selection.excluded),
        )
        assert selection.excluded
        assert without_selection.schedule_report is None
        assert scoped_with.module_configs_and_task_files() == scoped_without.module_configs_and_task_files()

    async def test_a_selection_over_another_enumeration_is_unmatched(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        other = _selection(('alpha/tests/test_a.py', 'gamma/tests/test_z.py'))
        spec = dataclasses.replace(
            build_merge_verify_spec(_runner_config(repo), _runner_modules(), None),
            test_selection=wire.encode(other, Mode.LOG),
        )
        result, _ = await self._run(repo, spec)
        assert result.schedule_report == ScheduleReport(digest_matched=False, would_exclude=0)


@pytest.mark.medium
@pytest.mark.asyncio
class TestLocalRunner:
    def _runner(self, repo: SchedRepo, scoped, **kwargs) -> LocalRunner:
        return LocalRunner(
            repo.root, _runner_config(repo), _runner_modules(), None,
            run_scoped=scoped, run_unscoped=_passed_gate(), **kwargs,
        )

    async def test_no_selection_is_byte_identical_to_today(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        canned = _green_result()
        spec = build_merge_verify_spec(_runner_config(repo), _runner_modules(), None)
        result = await self._runner(repo, _RecordingScoped(canned), test_selection=None).run_merge_verify(
            repo.head(), spec,
        )
        # Equal, not identical: the local runner stamps its host on a copy (task 10240).
        assert result == canned
        assert result.schedule_report is None

    async def test_a_selection_reports_on_its_own_worktree(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        selection = _tree_selection(repo)
        spec = build_merge_verify_spec(_runner_config(repo), _runner_modules(), None)
        runner = self._runner(
            repo, _RecordingScoped(_green_result()), test_selection=wire.encode(selection, Mode.LOG),
        )
        result = await runner.run_merge_verify(repo.head(), spec)
        assert result.schedule_report == ScheduleReport(digest_matched=True, would_exclude=len(selection.excluded))


class TestResultCodec:
    def test_schedule_report_survives_the_codec_typed(self):
        report = ScheduleReport(digest_matched=True, would_exclude=3)
        result = dataclasses.replace(_green_result(), schedule_report=report)
        restored = result_from_dict(json.loads(result_to_json(result)))
        assert isinstance(restored.schedule_report, ScheduleReport)
        assert restored.schedule_report == report

    def test_no_report_decodes_to_none(self):
        restored = result_from_dict(json.loads(result_to_json(_green_result())))
        assert restored.schedule_report is None


def _scheduled_over(repo: SchedRepo) -> ScheduledDispatch:
    selection = _tree_selection(repo)
    states = tuple(
        FileState(decision.path, uncovered_members=1, uncovered_moves=0, last_red_at=None, guard=False,
                  gate_only=False, changed=False)
        for decision in selection.decisions
    )
    snapshot = ScheduleSnapshot(
        tip_commit=selection.tip_commit, new_members=1, cursor=selection.cursor, files=states,
        helper_changed_modules=frozenset(), root_input_changed=False, must_run=frozenset(), full_breadth=False,
        taken_at=_NOW,
    )
    return ScheduledDispatch(
        run_key='rk-pool', configured=Mode.LOG, mode=Mode.LOG, params=_PARAMS, snapshot=snapshot,
        planned=selection, tree=None,
    )


@pytest.mark.medium
@pytest.mark.asyncio
class TestPoolRow:
    def _pool(self, repo: SchedRepo, store: EventStore) -> tuple[VerifyRunnerPool, MergeVerifySpec]:
        config = _runner_config(repo)
        local = LocalRunner(
            repo.root, config, _runner_modules(), None,
            run_scoped=run_scoped_verification, run_unscoped=_passed_gate(),
        )
        pool = VerifyRunnerPool([local], event_store=store, task_id='12427')
        return pool, build_merge_verify_spec(config, _runner_modules(), None)

    async def test_the_row_carries_the_schedule_block(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        pool, spec = self._pool(repo, store)
        dispatch = _scheduled_over(repo)

        result = await pool.dispatch(repo.head(), spec, schedule=dispatch)

        (row,) = store.fetch_events_by_type(EventType.merge_verify)
        assert row['data']['schedule'] == json.loads(
            json.dumps(record.schedule_block(dispatch, result, runner_is_local=True)),
        )

    async def test_without_a_schedule_the_row_has_no_schedule_key(self, tmp_path):
        repo = SchedRepo.init(tmp_path / 'repo', _RUNNER_FILES)
        store = EventStore(tmp_path / 'runs.db', run_id='r')
        pool, spec = self._pool(repo, store)

        await pool.dispatch(repo.head(), spec)

        (row,) = store.fetch_events_by_type(EventType.merge_verify)
        assert 'schedule' not in row['data']
