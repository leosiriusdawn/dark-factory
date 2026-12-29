"""The verify outcome store, driven through its public API against a real sqlite file.

The two schema reads in TestSegmentsOfOneLeg use raw sqlite3 on purpose: the
table layout is the documented forensic interface (OPERATIONS.md), so a row
count there is a reader's contract, not an internal.
"""

from __future__ import annotations

import dataclasses
import logging
import re
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from shared.project_layout import verify_outcomes_db

from orchestrator.merge_verify_facts import RunnerReason
from orchestrator.verify_hosts import HostPool
from orchestrator.verify_outcome_store import (
    LOCAL_RUNNER,
    FileLastRun,
    FileRunTotals,
    NodeExecution,
    NodeTotals,
    Outcome,
    RunIdentity,
    RunStamp,
    Stage,
    WorktreeSession,
    WorktreeSessionRecord,
    failing_node_ids,
    file_last_runs,
    file_run_totals,
    new_run_key,
    node_totals,
    non_passing,
    record_leg,
    record_worktree_session,
    run_identity,
    worktree_sessions,
)

pytestmark = pytest.mark.medium

_AT = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
_DAY = _AT.date()
_FILE = 'pkg/tests/test_x.py'
_PLAIN = f'{_FILE}::test_plain'
_PARAM = f'{_FILE}::TestA::test_b[p-1]'
_TASK_SHA = 'a' * 40
_BASE_SHA = 'b' * 40


def _task_run(*, sha: str = _TASK_SHA, attempt: int = 1) -> RunIdentity:
    return RunIdentity(
        run_key=new_run_key(),
        stage=Stage.TASK,
        runner='local',
        task_id='t1',
        attempt=attempt,
        sha=sha,
        base_sha=_BASE_SHA,
        chain_task_ids=None,
    )


def _merge_run(*, chain: tuple[str, ...] | None = ('7', '8')) -> RunIdentity:
    return RunIdentity(
        run_key=new_run_key(),
        stage=Stage.MERGE,
        runner='local',
        task_id='7',
        attempt=1,
        sha='c' * 40,
        base_sha=None,
        chain_task_ids=chain,
    )


def _green(*node_ids: str, seconds: float = 0.5) -> list[NodeExecution]:
    return [NodeExecution(node_id, Outcome.PASS, seconds) for node_id in node_ids]


def _record(
    db: Path,
    run: RunIdentity,
    executions: list[NodeExecution],
    *,
    leg: str = 'pkg',
    segment: str = 'main',
    at: datetime = _AT,
) -> None:
    assert record_leg(db, run, leg=leg, segment=segment, executions=executions, recorded_at=at) is True


@pytest.fixture
def db(tmp_path: Path) -> Path:
    return verify_outcomes_db(tmp_path)


class TestRunKey:
    def test_is_32_hex_chars_and_distinct_per_call(self) -> None:
        keys = {new_run_key() for _ in range(50)}
        assert len(keys) == 50
        for key in keys:
            assert len(key) == 32
            int(key, 16)


class TestRunIdentityInvariants:
    def test_an_empty_run_key_is_refused(self) -> None:
        with pytest.raises(ValueError, match='run_key'):
            RunIdentity('', Stage.TASK, 'local', 't1', 1, _TASK_SHA, _BASE_SHA, None)

    def test_chain_task_ids_on_a_task_stage_run_is_refused_naming_them(self) -> None:
        with pytest.raises(ValueError, match=r"task.*'7'.*'8'"):
            RunIdentity(new_run_key(), Stage.TASK, 'local', 't1', 1, _TASK_SHA, None, ('7', '8'))

    def test_base_sha_on_a_merge_stage_run_is_refused_naming_it(self) -> None:
        with pytest.raises(ValueError, match=f'merge.*{_BASE_SHA}'):
            RunIdentity(new_run_key(), Stage.MERGE, 'local', '7', 1, _TASK_SHA, _BASE_SHA, ('7',))

    def test_a_negative_attempt_is_refused_naming_it(self) -> None:
        with pytest.raises(ValueError, match='-1'):
            RunIdentity(new_run_key(), Stage.TASK, 'local', 't1', -1, _TASK_SHA, _BASE_SHA, None)


class TestNodeExecution:
    @pytest.mark.parametrize(
        ('node_id', 'file', 'function'),
        [
            (_PLAIN, _FILE, _PLAIN),
            (_PARAM, _FILE, f'{_FILE}::TestA::test_b'),
            (f'{_FILE}::test_c[a::b-[x]]', _FILE, f'{_FILE}::test_c'),
            (_FILE, _FILE, _FILE),
        ],
    )
    def test_file_and_function_are_derived_from_the_node_id(
        self, node_id: str, file: str, function: str
    ) -> None:
        execution = NodeExecution(node_id, Outcome.PASS, 0.0)
        assert (execution.file, execution.function) == (file, function)

    def test_an_empty_node_id_is_refused(self) -> None:
        with pytest.raises(ValueError, match='node_id'):
            NodeExecution('', Outcome.PASS, 0.0)

    def test_negative_seconds_are_refused_naming_them(self) -> None:
        with pytest.raises(ValueError, match=r'-0\.5'):
            NodeExecution(_PLAIN, Outcome.PASS, -0.5)

    @pytest.mark.parametrize('outcome', [Outcome.PASS, Outcome.SKIP])
    def test_a_failure_summary_on_a_pass_or_skip_is_refused(self, outcome: Outcome) -> None:
        with pytest.raises(ValueError, match='ValueError'):
            NodeExecution(_PLAIN, outcome, 0.0, exc_type='ValueError')
        with pytest.raises(ValueError, match='boom'):
            NodeExecution(_PLAIN, outcome, 0.0, message='boom')


class TestGreenTaskLeg:
    def test_counts_each_node_once_and_marks_the_file_green(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, _green(_PLAIN, _PARAM, seconds=0.25))

        assert node_totals(db, _PLAIN, since=_DAY, until=_DAY) == [
            NodeTotals(Stage.TASK, 'local', 'pkg', executions=1, failures=0, errors=0, skips=0, seconds=0.25)
        ]
        stamp = RunStamp(run.run_key, _TASK_SHA, _AT)
        assert file_last_runs(db, _FILE) == [FileLastRun(Stage.TASK, last=stamp, last_green=stamp)]

    def test_run_identity_round_trips_every_field(self, db: Path) -> None:
        run = _task_run(attempt=3)
        _record(db, run, _green(_PLAIN))
        assert run_identity(db, run.run_key) == run

    def test_an_unknown_run_key_has_no_identity(self, db: Path) -> None:
        _record(db, _task_run(), _green(_PLAIN))
        assert run_identity(db, new_run_key()) is None


class TestRedLeg:
    def _red(self) -> list[NodeExecution]:
        return [
            NodeExecution(_PLAIN, Outcome.PASS, 0.1),
            NodeExecution(f'{_FILE}::test_fails', Outcome.FAIL, 0.2, 'AssertionError', 'assert 1 == 2'),
            NodeExecution(f'{_FILE}::test_errors', Outcome.ERROR, 0.3, 'RuntimeError', 'RuntimeError: setup boom'),
            NodeExecution(f'{_FILE}::test_skips', Outcome.SKIP, 0.0),
        ]

    def test_non_passing_returns_exactly_the_fail_and_the_error_with_the_run(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, self._red(), leg='pkg', segment='seg-1')

        rows = non_passing(db, since=_AT - timedelta(hours=1), until=_AT + timedelta(hours=1))

        assert rows is not None
        assert [(r.node_id, r.outcome, r.exc_type, r.message) for r in rows] == [
            (f'{_FILE}::test_fails', Outcome.FAIL, 'AssertionError', 'assert 1 == 2'),
            (f'{_FILE}::test_errors', Outcome.ERROR, 'RuntimeError', 'RuntimeError: setup boom'),
        ]
        for row in rows:
            assert (row.run_key, row.task_id, row.attempt, row.leg, row.segment) == (
                run.run_key, 't1', 1, 'pkg', 'seg-1'
            )
            assert (row.stage, row.runner, row.sha, row.base_sha, row.chain_task_ids) == (
                Stage.TASK, 'local', _TASK_SHA, _BASE_SHA, None
            )
            assert row.recorded_at == _AT

    def test_non_passing_filters_by_node_id(self, db: Path) -> None:
        _record(db, _task_run(), self._red())
        rows = non_passing(
            db, since=_AT, until=_AT, node_id=f'{_FILE}::test_errors'
        )
        assert rows is not None
        assert [r.outcome for r in rows] == [Outcome.ERROR]

    def test_a_skip_counts_in_node_totals_only(self, db: Path) -> None:
        _record(db, _task_run(), self._red())
        assert node_totals(db, f'{_FILE}::test_skips', since=_DAY, until=_DAY) == [
            NodeTotals(Stage.TASK, 'local', 'pkg', executions=1, failures=0, errors=0, skips=1, seconds=0.0)
        ]
        rows = non_passing(db, since=_AT, until=_AT, node_id=f'{_FILE}::test_skips')
        assert rows == []

    def test_the_last_green_survives_a_later_red_run(self, db: Path) -> None:
        green, red = _task_run(sha='1' * 40), _task_run(sha='2' * 40)
        later = _AT + timedelta(minutes=5)
        _record(db, green, _green(_PLAIN, f'{_FILE}::test_fails'))
        _record(db, red, self._red(), at=later)

        assert file_last_runs(db, _FILE) == [
            FileLastRun(
                Stage.TASK,
                last=RunStamp(red.run_key, '2' * 40, later),
                last_green=RunStamp(green.run_key, '1' * 40, _AT),
            )
        ]

    def test_a_file_never_green_has_no_last_green(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, self._red())
        assert file_last_runs(db, _FILE) == [
            FileLastRun(Stage.TASK, last=RunStamp(run.run_key, _TASK_SHA, _AT), last_green=None)
        ]


class TestFailingNodeIds:
    _BOTH_LEGS = f'{_FILE}::test_fails_in_both_legs'
    _ERRORS = f'{_FILE}::test_errors'
    _OTHER_FILE_FAIL = 'pkg/tests/test_y.py::test_fails'

    def _fail(self, node_id: str) -> NodeExecution:
        return NodeExecution(node_id, Outcome.FAIL, 0.2, 'AssertionError', 'assert 1 == 2')

    def test_answers_the_distinct_fail_or_error_ids_of_every_leg_sorted(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, [
            NodeExecution(_PLAIN, Outcome.PASS, 0.1),
            self._fail(self._OTHER_FILE_FAIL),
            self._fail(self._BOTH_LEGS),
            NodeExecution(f'{_FILE}::test_skips', Outcome.SKIP, 0.0),
        ], leg='pkg', segment='seg-1')
        _record(db, run, [
            self._fail(self._BOTH_LEGS),
            NodeExecution(self._ERRORS, Outcome.ERROR, 0.3, 'RuntimeError', 'setup boom'),
        ], leg='other', segment='seg-2')

        assert failing_node_ids(db, run.run_key) == (
            self._ERRORS, self._BOTH_LEGS, self._OTHER_FILE_FAIL,
        )

    def test_a_run_with_only_passes_and_skips_answers_empty(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, [
            NodeExecution(_PLAIN, Outcome.PASS, 0.1),
            NodeExecution(f'{_FILE}::test_skips', Outcome.SKIP, 0.0),
        ])
        assert failing_node_ids(db, run.run_key) == ()

    def test_a_run_key_no_leg_was_recorded_under_answers_none(self, db: Path) -> None:
        _record(db, _task_run(), [self._fail(_PLAIN)])
        assert failing_node_ids(db, new_run_key()) is None

    def test_another_runs_failures_are_not_included(self, db: Path) -> None:
        first, second = _task_run(), _task_run()
        _record(db, first, [self._fail(_PLAIN)])
        _record(db, second, [self._fail(self._OTHER_FILE_FAIL)])
        assert failing_node_ids(db, first.run_key) == (_PLAIN,)
        assert failing_node_ids(db, second.run_key) == (self._OTHER_FILE_FAIL,)


class TestMergeStage:
    def test_chain_task_ids_round_trip_and_base_sha_is_none(self, db: Path) -> None:
        run = _merge_run()
        failing = NodeExecution(_PLAIN, Outcome.FAIL, 1.0, 'AssertionError', 'assert False')
        _record(db, run, [failing], leg='__global__')

        assert run_identity(db, run.run_key) == run
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None
        assert [(r.stage, r.chain_task_ids, r.base_sha, r.task_id) for r in rows] == [
            (Stage.MERGE, ('7', '8'), None, '7')
        ]

    def test_a_merge_run_with_no_known_chain_round_trips(self, db: Path) -> None:
        run = _merge_run(chain=None)
        _record(db, run, _green(_PLAIN))
        assert run_identity(db, run.run_key) == run


class TestTwoLegDuplicate:
    def test_both_legs_executions_are_kept_and_the_run_counts_once(self, db: Path) -> None:
        node = 'tests/scripts/test_y.py::test_c'
        run = _merge_run()
        _record(db, run, _green(node), leg='scripts')
        _record(db, run, _green(node), leg='tests/scripts')

        totals = node_totals(db, node, since=_DAY, until=_DAY)
        assert totals is not None
        assert [(t.leg, t.executions) for t in totals] == [('scripts', 1), ('tests/scripts', 1)]
        assert file_run_totals(db, since=_DAY, until=_DAY) == [
            FileRunTotals('tests/scripts/test_y.py', Stage.MERGE, 'local', runs=1, executions=2, seconds=1.0)
        ]


class TestSegmentsOfOneLeg:
    def test_two_segments_sum_into_one_day_row_and_one_file_run_row(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, _green(_PLAIN, seconds=1.0), segment='seg-1')
        _record(db, run, _green(_PLAIN, seconds=2.0), segment='seg-2')

        assert node_totals(db, _PLAIN, since=_DAY, until=_DAY) == [
            NodeTotals(Stage.TASK, 'local', 'pkg', executions=2, failures=0, errors=0, skips=0, seconds=3.0)
        ]
        assert file_run_totals(db, since=_DAY, until=_DAY) == [
            FileRunTotals(_FILE, Stage.TASK, 'local', runs=1, executions=2, seconds=3.0)
        ]
        with sqlite3.connect(db) as conn:
            assert conn.execute('SELECT COUNT(*) FROM test_day').fetchone() == (1,)
            assert conn.execute('SELECT COUNT(*) FROM test_file_run').fetchone() == (1,)


class TestDayBounds:
    def test_since_and_until_exclude_days_outside_the_range(self, db: Path) -> None:
        days = [_AT - timedelta(days=1), _AT, _AT + timedelta(days=1)]
        for at in days:
            _record(db, _task_run(), _green(_PLAIN), at=at)

        totals = node_totals(db, _PLAIN, since=_DAY, until=_DAY)
        assert totals is not None
        assert [t.executions for t in totals] == [1]
        both = node_totals(db, _PLAIN, since=_DAY - timedelta(days=1), until=_DAY)
        assert both is not None
        assert [t.executions for t in both] == [2]

        runs = file_run_totals(db, since=_DAY + timedelta(days=1), until=date.max)
        assert runs is not None
        assert [r.runs for r in runs] == [1]

    def test_non_passing_excludes_rows_outside_the_window(self, db: Path) -> None:
        failing = [NodeExecution(_PLAIN, Outcome.FAIL, 0.1, 'AssertionError', 'assert 0')]
        _record(db, _task_run(), failing, at=_AT - timedelta(hours=2))
        _record(db, _task_run(), failing, at=_AT)

        rows = non_passing(db, since=_AT - timedelta(hours=1), until=_AT + timedelta(hours=1))
        assert rows is not None
        assert [r.recorded_at for r in rows] == [_AT]


class TestUnopenableStore:
    @pytest.fixture(params=['directory', 'under-a-file'])
    def unopenable(self, request: pytest.FixtureRequest, tmp_path: Path) -> Path:
        if request.param == 'directory':
            path = verify_outcomes_db(tmp_path)
            path.mkdir(parents=True)
            return path
        blocker = tmp_path / 'blocker'
        blocker.write_text('not a directory')
        return blocker / 'verify_outcomes.db'

    @staticmethod
    def _warnings_naming(caplog: pytest.LogCaptureFixture, path: Path) -> list[logging.LogRecord]:
        return [
            r for r in caplog.records
            if r.levelno == logging.WARNING and str(path) in r.getMessage()
        ]

    def test_record_leg_returns_false_and_warns_naming_the_path(
        self, unopenable: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_outcome_store'):
            ok = record_leg(
                unopenable, _task_run(), leg='pkg', segment='main',
                executions=_green(_PLAIN), recorded_at=_AT,
            )
        assert ok is False
        assert self._warnings_naming(caplog, unopenable)

    def test_every_query_returns_none_and_warns(
        self, unopenable: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger='orchestrator.verify_outcome_store'):
            answers = [
                node_totals(unopenable, _PLAIN, since=_DAY, until=_DAY),
                file_last_runs(unopenable, _FILE),
                file_run_totals(unopenable, since=_DAY, until=_DAY),
                non_passing(unopenable, since=_AT, until=_AT),
                run_identity(unopenable, new_run_key()),
                failing_node_ids(unopenable, new_run_key()),
            ]
        assert answers == [None] * 6
        assert len(self._warnings_naming(caplog, unopenable)) == 6


class TestRecordLegInputs:
    def test_a_leg_with_no_executions_still_records_the_run(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, [])
        assert run_identity(db, run.run_key) == run

    def test_a_known_run_key_with_another_identity_writes_nothing(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, _green(_PLAIN))
        impostor = RunIdentity(
            run.run_key, Stage.TASK, 'local', 't2', 1, _TASK_SHA, _BASE_SHA, None
        )
        ok = record_leg(
            db, impostor, leg='other', segment=None,
            executions=_green(f'{_FILE}::test_other'), recorded_at=_AT,
        )
        assert ok is False
        assert run_identity(db, run.run_key) == run
        assert node_totals(db, f'{_FILE}::test_other', since=_DAY, until=_DAY) == []

    def test_a_naive_recorded_at_writes_nothing(self, db: Path) -> None:
        run = _task_run()
        ok = record_leg(
            db, run, leg='pkg', segment='main', executions=_green(_PLAIN),
            recorded_at=_AT.replace(tzinfo=None),
        )
        assert ok is False
        assert run_identity(db, run.run_key) is None


def test_the_local_runner_is_the_host_pools_local_name() -> None:
    assert HostPool.local_name == LOCAL_RUNNER


_FAILING = NodeExecution(f'{_FILE}::test_fails', Outcome.FAIL, 0.2, 'AssertionError', 'assert 1 == 2')


class TestDispatchReason:
    def test_a_recorded_reason_reads_back_on_the_run_and_its_non_passing_rows(self, db: Path) -> None:
        run = dataclasses.replace(_task_run(), dispatch_reason='cross_check')
        _record(db, run, [_FAILING, NodeExecution(_PLAIN, Outcome.ERROR, 0.1, 'RuntimeError', 'boom')])

        identity = run_identity(db, run.run_key)
        assert identity == run
        assert identity is not None and identity.dispatch_reason == 'cross_check'
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None
        assert [r.dispatch_reason for r in rows] == ['cross_check', 'cross_check']

    def test_a_run_built_without_a_reason_reads_back_none(self, db: Path) -> None:
        run = _task_run()
        _record(db, run, [_FAILING])

        identity = run_identity(db, run.run_key)
        assert identity is not None and identity.dispatch_reason is None
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None
        assert [r.dispatch_reason for r in rows] == [None]

    def test_a_str_enum_reason_is_recorded_as_its_plain_string(self, db: Path) -> None:
        run = dataclasses.replace(_merge_run(), dispatch_reason=RunnerReason.PREFER_REMOTE_FREE)
        assert type(run.dispatch_reason) is str
        _record(db, run, _green(_PLAIN))

        identity = run_identity(db, run.run_key)
        assert identity is not None
        assert identity.dispatch_reason == 'prefer_remote_free'
        assert type(identity.dispatch_reason) is str
        again = dataclasses.replace(run, dispatch_reason='prefer_remote_free')
        _record(db, again, _green(f'{_FILE}::test_other'), leg='other')

    def test_an_empty_reason_is_refused_naming_the_run_and_the_value(self) -> None:
        key = new_run_key()
        with pytest.raises(ValueError, match=f"{key}.*''"):
            RunIdentity(key, Stage.TASK, 'local', 't1', 1, _TASK_SHA, _BASE_SHA, None, dispatch_reason='')


_STORE_12332_VERIFY_RUN_DDL = """\
CREATE TABLE verify_run (
    id              INTEGER PRIMARY KEY,
    run_key         TEXT    NOT NULL UNIQUE,
    stage           TEXT    NOT NULL,
    runner          TEXT    NOT NULL,
    task_id         TEXT,
    attempt         INTEGER NOT NULL,
    sha             TEXT,
    base_sha        TEXT,
    chain_task_ids  TEXT,
    recorded_at     TEXT    NOT NULL
);
"""


class TestStoreCreatedBeforeTheDispatchReason:
    def test_an_old_run_reads_back_without_a_reason_and_a_new_run_records_one(self, db: Path) -> None:
        db.parent.mkdir(parents=True, exist_ok=True)
        old_key = new_run_key()
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.executescript(_STORE_12332_VERIFY_RUN_DDL)
            conn.execute(
                'INSERT INTO verify_run (run_key, stage, runner, task_id, attempt, sha, base_sha, '
                'chain_task_ids, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (old_key, 'task', 'local', 't1', 1, _TASK_SHA, _BASE_SHA, None, _AT.isoformat()),
            )

        assert run_identity(db, old_key) == RunIdentity(
            old_key, Stage.TASK, 'local', 't1', 1, _TASK_SHA, _BASE_SHA, None, dispatch_reason=None
        )
        new = dataclasses.replace(_task_run(), dispatch_reason='remote')
        assert record_leg(db, new, leg='pkg', segment=None, executions=_green(_PLAIN), recorded_at=_AT) is True
        identity = run_identity(db, new.run_key)
        assert identity is not None and identity.dispatch_reason == 'remote'


_WT_PASS = f'{_FILE}::test_wt_pass'
_WT_SKIP = f'{_FILE}::test_wt_skip'
_WT_FAIL = f'{_FILE}::test_wt_fail'


def _worktree_run(**changes: object) -> RunIdentity:
    run = RunIdentity(new_run_key(), Stage.WORKTREE, LOCAL_RUNNER, '7', 0, 'abc', None, None)
    return dataclasses.replace(run, **changes) if changes else run


def _session(**changes: object) -> WorktreeSession:
    session = WorktreeSession(
        agent_session_id='s-1',
        agent_role='implementer',
        args=('-q', 'tests/test_x.py'),
        invocation_dir='sub',
        rootdir='sub',
        dirty_files=('sub/tests/test_x.py',),
        exit_status=1,
    )
    return dataclasses.replace(session, **changes) if changes else session


def _worktree_executions() -> list[NodeExecution]:
    return [
        NodeExecution(_WT_PASS, Outcome.PASS, 0.1),
        NodeExecution(_WT_SKIP, Outcome.SKIP, 0.0),
        NodeExecution(_WT_FAIL, Outcome.FAIL, 0.2, 'AssertionError', 'assert 1 == 2'),
    ]


def _record_session(db: Path, run: RunIdentity, session: WorktreeSession | None = None) -> bool:
    return record_worktree_session(
        db, run, session or _session(), leg='sub', executions=_worktree_executions(), recorded_at=_AT,
    )


class TestWorktreeSession:
    def test_a_recorded_session_reads_back_through_every_reader(self, db: Path) -> None:
        run = _worktree_run()
        assert _record_session(db, run) is True

        sessions = worktree_sessions(db, since=_AT, until=_AT)
        assert sessions == [WorktreeSessionRecord(run.run_key, '7', 'abc', _AT, _session())]
        assert worktree_sessions(db, since=_AT, until=_AT, task_id='7') == sessions
        assert worktree_sessions(db, since=_AT, until=_AT, task_id='8') == []

        assert node_totals(db, _WT_PASS, since=_DAY, until=_DAY) == [
            NodeTotals(Stage.WORKTREE, LOCAL_RUNNER, 'sub', 1, 0, 0, 0, 0.1)
        ]
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None
        assert [(r.node_id, r.stage, r.run_key, r.dispatch_reason) for r in rows] == [
            (_WT_FAIL, Stage.WORKTREE, run.run_key, None)
        ]
        last = file_last_runs(db, _FILE)
        assert last is not None
        assert [entry.stage for entry in last] == [Stage.WORKTREE]
        assert run_identity(db, run.run_key) == run

    def test_a_second_record_under_the_same_run_key_adds_nothing(self, db: Path) -> None:
        run = _worktree_run()
        assert _record_session(db, run) is True
        assert _record_session(db, run) is True

        totals = node_totals(db, _WT_PASS, since=_DAY, until=_DAY)
        assert totals is not None and [t.executions for t in totals] == [1]
        rows = non_passing(db, since=_AT, until=_AT)
        assert rows is not None and len(rows) == 1

    def test_unknown_dirty_files_and_exit_status_read_back_as_none(self, db: Path) -> None:
        unknown = _worktree_run()
        clean = _worktree_run()
        assert _record_session(db, unknown, _session(dirty_files=None, exit_status=None)) is True
        assert _record_session(db, clean, _session(dirty_files=())) is True

        sessions = worktree_sessions(db, since=_AT, until=_AT)
        assert sessions is not None
        by_key = {record.run_key: record.session for record in sessions}
        assert (by_key[unknown.run_key].dirty_files, by_key[unknown.run_key].exit_status) == (None, None)
        assert by_key[clean.run_key].dirty_files == ()

    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('chain_task_ids', ('7',)),
            ('base_sha', _BASE_SHA),
            ('attempt', 1),
            ('dispatch_reason', 'remote'),
        ],
    )
    def test_a_worktree_run_refuses_dispatcher_fields_naming_the_run_and_value(
        self, field: str, value: object,
    ) -> None:
        key = new_run_key()
        with pytest.raises(ValueError, match=f'{key}.*{re.escape(repr(value))}'):
            _worktree_run(run_key=key, **{field: value})

    def test_a_task_stage_run_is_refused_and_writes_no_run(self, db: Path) -> None:
        run = _task_run()
        assert _record_session(db, run) is False
        assert run_identity(db, run.run_key) is None

    def test_record_leg_refuses_a_worktree_run(self, db: Path) -> None:
        run = _worktree_run()
        assert record_leg(
            db, run, leg='sub', segment=None, executions=_worktree_executions(), recorded_at=_AT,
        ) is False
        assert run_identity(db, run.run_key) is None
        assert node_totals(db, _WT_PASS, since=_DAY, until=_DAY) == []

    def test_a_store_created_without_the_session_table_accepts_a_session(self, db: Path) -> None:
        _record(db, _task_run(), _green(_PLAIN))
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('DROP TABLE worktree_session')

        run = _worktree_run()
        assert _record_session(db, run) is True
        sessions = worktree_sessions(db, since=_AT, until=_AT)
        assert sessions is not None and [s.run_key for s in sessions] == [run.run_key]
