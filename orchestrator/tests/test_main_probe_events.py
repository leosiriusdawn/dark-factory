"""The caller side of the contagion guard's record: one runs.db row and one INFO line (task 12045).

``main_probe_events.main_probe_sink`` adds what only a caller can measure, the
git facts and the corroboration read from earlier rows, then emits. It never raises.
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _git_fixtures import RepoSeed, seed_repo

from orchestrator.config import ModuleConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.main_probe_events import (
    corroboration,
    failing_files_all_task_added,
    main_probe_sink,
    main_tip_age_secs,
)
from orchestrator.main_probe_record import (
    Corroboration,
    CorroborationMatch,
    MainProbeEvent,
    MainProbeRecord,
    MainProbeSink,
    ProbeCallContext,
    ProbeDecision,
    ProbedFailure,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
)

NOW = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
MODULES = [ModuleConfig(prefix='A', test_command='pytest tests')]
MODULE_B = ModuleConfig(prefix='B', test_command='pytest tests')
OLD_FILE = 'A/tests/test_old.py'
NEW_FILE = 'A/tests/test_new.py'
_SEED = RepoSeed(files=((OLD_FILE, 'def test_x(): pass\n'), ('README.md', 'repo\n')), message='main')

FAILURE = ProbedFailure.of('test_failure', 'boom', None, ['A/tests/test_new.py::test_x'])
NO_IDS = ProbedFailure.of('compile_error', 'tsc failed', None, [])


def _row(task_id: str, age: timedelta, **data) -> dict:
    return {'task_id': task_id, 'timestamp': (NOW - age).isoformat(), 'data': data}


class TestCorroboration:
    def test_another_tasks_row_holding_every_id_corroborates_in_every_window(self) -> None:
        rows = [_row('other', timedelta(hours=1), failing_ids=['A/tests/test_new.py::test_x', 'x::y'])]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(True, True, True, CorroborationMatch.TEST_IDS)

    def test_a_30h_old_row_corroborates_only_the_72h_window(self) -> None:
        rows = [_row('other', timedelta(hours=30), failing_ids=list(FAILURE.tests.ids))]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(False, False, True, CorroborationMatch.TEST_IDS)

    def test_a_100h_old_row_corroborates_nothing(self) -> None:
        rows = [_row('other', timedelta(hours=100), failing_ids=list(FAILURE.tests.ids))]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(False, False, False, CorroborationMatch.TEST_IDS)

    def test_a_row_missing_one_id_does_not_corroborate(self) -> None:
        rows = [_row('other', timedelta(hours=1), failing_ids=['x::y'])]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(False, False, False, CorroborationMatch.TEST_IDS)

    def test_the_tasks_own_rows_never_count_in_either_role(self) -> None:
        ids = list(FAILURE.tests.ids)
        rows = [
            {**_row('7', timedelta(hours=1), failing_ids=ids), 'role': 'task'},
            {**_row('7', timedelta(hours=1), failing_ids=ids), 'role': 'merge'},
        ]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(False, False, False, CorroborationMatch.TEST_IDS)

    def test_a_merge_row_of_another_task_counts(self) -> None:
        rows = [{**_row('8', timedelta(hours=2), failing_ids=list(FAILURE.tests.ids)), 'role': 'merge'}]

        assert corroboration(rows, FAILURE, '7', NOW) == Corroboration(True, True, True, CorroborationMatch.TEST_IDS)

    def test_with_no_ids_category_and_hint_digest_decide(self) -> None:
        alike = [_row('other', timedelta(hours=10), category='compile_error', hint_digest=NO_IDS.hint_digest)]
        other_hint = [_row('other', timedelta(hours=10), category='compile_error', hint_digest='0' * 16)]

        assert corroboration(alike, NO_IDS, '7', NOW) == Corroboration(
            False, True, True, CorroborationMatch.CATEGORY_HINT,
        )
        assert corroboration(other_hint, NO_IDS, '7', NOW) == Corroboration(
            False, False, False, CorroborationMatch.CATEGORY_HINT,
        )


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(['git', *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = seed_repo(tmp_path / 'repo', _SEED)
    (root / NEW_FILE).write_text('def test_x(): assert False\n')
    return root


def _record(main_sha: str | None, failure: ProbedFailure = FAILURE) -> MainProbeRecord:
    if main_sha is None:
        return MainProbeRecord.skipped(failure, ProbePath.SKIPPED_TIMED_OUT)
    decision = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED)
    return MainProbeRecord(failure, decision, main_sha=main_sha, duration_secs=1.5)


@pytest.mark.medium
class TestGitFacts:
    def test_main_tip_age_is_now_minus_the_committer_time(self, repo: Path) -> None:
        sha = _git(repo, 'rev-parse', 'HEAD')
        committed = int(_git(repo, 'show', '-s', '--format=%ct', 'HEAD'))

        before = time.time()
        age = asyncio.run(main_tip_age_secs(repo, sha))
        after = time.time()

        assert age is not None
        assert before - committed <= age <= after - committed

    def test_main_tip_age_is_none_outside_a_repo(self, tmp_path: Path) -> None:
        assert asyncio.run(main_tip_age_secs(tmp_path, 'a' * 40)) is None

    @pytest.mark.parametrize(('files', 'expected'), [
        (('A/tests/test_new.py',), True),
        (('tests/test_new.py',), True),
        (('tests/test_old.py',), False),
        (('A/tests/test_new.py', 'A/tests/test_old.py'), False),
        (('tests/nowhere.py',), None),
        ((), None),
    ])
    def test_failing_files_all_task_added(self, repo: Path, files: tuple[str, ...], expected: bool | None) -> None:
        sha = _git(repo, 'rev-parse', 'HEAD')

        assert asyncio.run(failing_files_all_task_added(repo, repo, MODULES, sha, files)) is expected

    def test_failing_files_all_task_added_is_none_when_git_fails(self, repo: Path, tmp_path: Path) -> None:
        not_a_repo = tmp_path / 'plain'
        not_a_repo.mkdir()

        assert asyncio.run(failing_files_all_task_added(not_a_repo, repo, MODULES, 'a' * 40, (NEW_FILE,))) is None


def _drive(sink: MainProbeSink, record: MainProbeRecord) -> None:
    async def _await() -> None:
        await sink(record)

    asyncio.run(_await())


def _sink_logs(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == 'orchestrator.main_probe_events' and r.levelno == logging.INFO]


@pytest.mark.medium
class TestMainProbeSink:
    def test_one_row_and_one_info_line(self, repo: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        sha = _git(repo, 'rev-parse', 'HEAD')
        record = _record(sha)
        sink = main_probe_sink(
            ProbeCallContext.task('7', 2, 'local'),
            event_store=store, project_root=repo, task_tree=repo, module_configs=MODULES, registry={},
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(sink, record)

        [row] = store.fetch_events_by_type(EventType.main_probe)
        assert (row['task_id'], row['role'], row['phase'], row['duration_ms']) == ('7', 'task', 'verify', 1500)
        data = row['data']
        assert data['shadow']['failing_files_all_task_added'] is True
        assert data['main_tip_age_secs'] is not None
        assert data['shadow']['corroborated'] == {'6h': False, '24h': False, '72h': False, 'match': 'test_ids'}
        expected = MainProbeEvent(
            ProbeCallContext.task('7', 2, 'local'), record,
            main_tip_age_secs=data['main_tip_age_secs'], failing_files_all_task_added=True,
            corroborated=Corroboration(False, False, False, CorroborationMatch.TEST_IDS),
        )
        assert data == expected.event_data()
        [line] = _sink_logs(caplog)
        assert line.startswith('contagion_guard task=7 role=task attempt=2 path=legacy_probe ')

    @pytest.mark.parametrize(('registry', 'expected'), [
        pytest.param({'B': MODULE_B}, True, id='registered-module'),
        pytest.param({}, None, id='unregistered-module'),
    ])
    def test_a_failing_file_in_a_module_the_task_never_touched_resolves_through_the_registry(
        self, repo: Path, tmp_path: Path, registry: dict[str, ModuleConfig], expected: bool | None,
    ) -> None:
        (repo / 'B' / 'tests').mkdir(parents=True)
        (repo / 'B' / 'tests' / 'test_b.py').write_text('def test_x(): assert False\n')
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        failure = ProbedFailure.of('test_failure', 'boom', None, ['tests/test_b.py::test_x'])
        sink = main_probe_sink(
            ProbeCallContext.merge('7', 1, origin_is_local=True),
            event_store=store, project_root=repo, task_tree=repo, module_configs=MODULES, registry=registry,
        )

        _drive(sink, _record(_git(repo, 'rev-parse', 'HEAD'), failure))

        [row] = store.fetch_events_by_type(EventType.main_probe)
        assert row['data']['shadow']['failing_files_all_task_added'] is expected

    def test_a_second_tasks_sink_sees_the_first_tasks_row(self, repo: Path, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        sha = _git(repo, 'rev-parse', 'HEAD')

        for task_id in ('7', '8'):
            sink = main_probe_sink(
                ProbeCallContext.task(task_id, 1, 'local'),
                event_store=store, project_root=repo, task_tree=repo, module_configs=MODULES, registry={},
            )
            _drive(sink, _record(sha))

        first, second = store.fetch_events_by_type(EventType.main_probe)
        assert first['data']['shadow']['corroborated']['6h'] is False
        assert second['data']['shadow']['corroborated'] == {'6h': True, '24h': True, '72h': True, 'match': 'test_ids'}

    def test_no_store_still_logs_and_leaves_corroboration_null(
        self, repo: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        sink = main_probe_sink(
            ProbeCallContext.merge('7', 3, origin_is_local=False),
            event_store=None, project_root=repo, task_tree=repo, module_configs=MODULES, registry={},
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(sink, _record(_git(repo, 'rev-parse', 'HEAD')))

        [line] = _sink_logs(caplog)
        assert 'role=merge attempt=3' in line and 'origin=remote' in line and 'corroborated=-' in line

    def test_a_store_that_raises_never_raises_out_of_the_sink(
        self, repo: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = MagicMock(spec=EventStore)
        store.emit.side_effect = RuntimeError('db locked')
        store.fetch_events_since.side_effect = RuntimeError('db locked')
        sink = main_probe_sink(
            ProbeCallContext.task('7', 1, 'local'),
            event_store=store, project_root=repo, task_tree=repo, module_configs=MODULES, registry={},
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(sink, _record(_git(repo, 'rev-parse', 'HEAD')))

        [line] = _sink_logs(caplog)
        assert 'corroborated=-' in line
        store.emit.assert_called_once()

    def test_a_real_store_whose_read_fails_leaves_corroboration_null(
        self, repo: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        store.db_path = tmp_path  # a directory where the file should be: every read fails

        sink = main_probe_sink(
            ProbeCallContext.task('7', 1, 'local'),
            event_store=store, project_root=repo, task_tree=repo, module_configs=MODULES, registry={},
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(sink, _record(_git(repo, 'rev-parse', 'HEAD')))

        [line] = _sink_logs(caplog)
        assert 'corroborated=-' in line

    def test_a_skipped_record_runs_no_git(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        from orchestrator import main_probe_events

        def _no_git(*args, **kwargs):
            raise AssertionError('a skipped record runs no git')

        monkeypatch.setattr(main_probe_events, 'run_git', _no_git)
        store = EventStore(tmp_path / 'runs.db', 'run-a')
        sink = main_probe_sink(
            ProbeCallContext.task('7', 1, 'local'),
            event_store=store, project_root=tmp_path, task_tree=tmp_path, module_configs=MODULES, registry={},
        )

        _drive(sink, _record(None))

        [row] = store.fetch_events_by_type(EventType.main_probe)
        assert row['data']['main_tip_age_secs'] is None
        assert row['data']['shadow']['failing_files_all_task_added'] is None
        assert row['data']['path'] == 'skipped_timed_out'


_AGREES = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED)
_DISAGREES = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH)
_DISAGREED = MainProbeRecord(FAILURE, _DISAGREES, main_sha='f' * 40, duration_secs=1.5, audited=True)


def _audit_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.main_probe_events' and r.levelno == logging.WARNING and 'audit' in r.getMessage()
    ]


@pytest.mark.medium
class TestAnAuditThatDisagrees:
    """The probe found main red where the gate pass had cleared it: one more row and one WARNING (task 15697)."""

    @staticmethod
    def _sink(store: EventStore | None, tmp_path: Path) -> MainProbeSink:
        return main_probe_sink(
            ProbeCallContext.task('7', 2, 'local'),
            event_store=store, project_root=tmp_path, task_tree=tmp_path, module_configs=MODULES, registry={},
        )

    def test_it_writes_a_disagreement_row_after_its_main_probe_row(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(self._sink(store, tmp_path), _DISAGREED)

        [probe_row] = store.fetch_events_by_type(EventType.main_probe)
        assert probe_row['data']['audit'] == 'disagreed'
        [row] = store.fetch_events_by_type(EventType.main_probe_audit_disagreement)
        assert (row['task_id'], row['role'], row['phase']) == ('7', 'task', 'verify')
        assert row['data'] == {
            'attempt': 2, 'main_sha': 'f' * 40, 'path': 'legacy_probe', 'reason': 'signature_match',
            'n_failing_ids': 1, 'failing_ids': ['A/tests/test_new.py::test_x'],
        }
        [warning] = _audit_warnings(caplog)
        assert 'task 7' in warning and 'f' * 10 in warning

    @pytest.mark.parametrize('record', [
        pytest.param(MainProbeRecord(FAILURE, _AGREES, main_sha='f' * 40, audited=True), id='agreed'),
        pytest.param(
            MainProbeRecord(
                FAILURE, ProbeDecision(ProbePath.WORKTREE_ERROR, ProbeVerdict.FAILSAFE), main_sha='f' * 40, audited=True,
            ),
            id='inconclusive',
        ),
        pytest.param(MainProbeRecord(FAILURE, _DISAGREES, main_sha='f' * 40), id='inherited-but-unaudited'),
        pytest.param(MainProbeRecord.skipped(FAILURE, ProbePath.SKIPPED_TIMED_OUT), id='skipped'),
    ])
    def test_no_other_record_does(self, tmp_path: Path, caplog: pytest.LogCaptureFixture, record: MainProbeRecord) -> None:
        store = EventStore(tmp_path / 'runs.db', 'run-a')

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(self._sink(store, tmp_path), record)

        assert len(store.fetch_events_by_type(EventType.main_probe)) == 1
        assert store.fetch_events_by_type(EventType.main_probe_audit_disagreement) == []
        assert _audit_warnings(caplog) == []

    def test_a_store_that_raises_on_the_second_row_never_raises_out_of_the_sink(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = MagicMock(spec=EventStore)
        store.fetch_events_since.return_value = []
        store.emit.side_effect = [1, RuntimeError('db locked')]

        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(self._sink(store, tmp_path), _DISAGREED)

        assert [call.args[0] for call in store.emit.call_args_list] == [
            EventType.main_probe, EventType.main_probe_audit_disagreement,
        ]
        [line] = _sink_logs(caplog)
        assert line.endswith(' audit=disagreed')

    def test_with_no_store_the_warning_is_still_logged(self, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.INFO, logger='orchestrator.main_probe_events'):
            _drive(self._sink(None, tmp_path), _DISAGREED)

        assert len(_audit_warnings(caplog)) == 1
        assert len(_sink_logs(caplog)) == 1
