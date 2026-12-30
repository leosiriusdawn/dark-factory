"""Per-test outcomes of remote verify legs: produced on the runner host, recorded by the dispatcher.

Rows are read back only through orchestrator/src/orchestrator/verify_outcome_store.py's public queries.
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
import logging
import os
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _gate_fixtures import gated_remote_runner
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _task_verify_fixtures import task_verify_spec
from _task_verify_integration_rig import GREEN, LAPTOP, MODULE, Scene, Verdict, open_scene
from shared.project_layout import verify_outcomes_db

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.leg_outcomes import LegOutcomes
from orchestrator.leg_timings import JunitReportRef
from orchestrator.merge_verify_facts import ChainMembers, MergeVerifyDispatchFacts, RunnerReason
from orchestrator.verify import VerifyResult, leg_outcomes_of, unconsumed_replay_result
from orchestrator.verify_outcome_store import (
    NodeExecution,
    NonPassingExecution,
    Outcome,
    RunIdentity,
    Stage,
    node_totals,
    non_passing,
    run_identity,
)
from orchestrator.verify_runner import (
    MergeVerifySpec,
    RemoteRunner,
    RunnerUnavailable,
    UnscopedTypecheckSpec,
    VerifyRunnerPool,
    result_to_json,
    run_merge_verify_on_worktree,
)

pytestmark = pytest.mark.medium

_MERGE_MODULE = 'orchestrator'
_MERGE_TEST_FILE = f'{_MERGE_MODULE}/tests/test_a.py'


def _merge_spec() -> MergeVerifySpec:
    return MergeVerifySpec(
        verify_commands=(), unscoped_typecheck=UnscopedTypecheckSpec(commands=()),
        task_files=None, verify_env={}, cold_timeout_secs=60.0,
    )


def _green(**fields: object) -> VerifyResult:
    return dataclasses.replace(
        VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok'), **fields,
    )


def _merge_worktree(tmp_path: Path) -> tuple[Path, Path]:
    worktree = tmp_path / 'merge-wt'
    (worktree / _MERGE_TEST_FILE).parent.mkdir(parents=True)
    (worktree / _MERGE_TEST_FILE).write_text('def test_passes():\n    pass\n', encoding='utf-8')
    report = tmp_path / 'report.orchestrator.xml'
    report.write_text(
        '<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest" tests="2">'
        '<testcase classname="tests.test_a" name="test_passes" time="0.01" />'
        '<testcase classname="tests.test_a" name="test_fails" time="0.2">'
        '<failure message="AssertionError: one is not two">trace</failure></testcase>'
        '</testsuite></testsuites>',
        encoding='utf-8',
    )
    return worktree, report


async def _shipped_merge_outcomes(
    worktree: Path, reports: tuple[JunitReportRef, ...],
) -> tuple[LegOutcomes, ...] | None:
    """What a runner's merge verify ships as its legs' outcomes when its scoped verify wrote *reports*."""
    gate = MagicMock(broken=False, timed_out=False, failing_subprojects=[], timed_out_subprojects=[])
    result = await run_merge_verify_on_worktree(
        worktree, OrchestratorConfig(merge_verify_workspace=False, merge_verify_breadth='scoped'), _merge_spec(),
        run_scoped=AsyncMock(return_value=_green(junit_reports=reports)), run_unscoped=AsyncMock(return_value=gate),
    )
    return result.leg_outcomes


@pytest.mark.asyncio
async def test_a_runners_merge_verify_ships_its_legs_outcomes(tmp_path: Path) -> None:
    worktree, report = _merge_worktree(tmp_path)

    shipped = await _shipped_merge_outcomes(worktree, (JunitReportRef(report, _MERGE_MODULE, None),))

    assert shipped is not None
    (leg,) = shipped
    assert isinstance(leg, LegOutcomes)
    assert (leg.leg, leg.segment) == (_MERGE_MODULE, None)
    assert leg.passed == ((f'{_MERGE_TEST_FILE}::test_passes', 0.01),)
    assert [(e.node_id, e.outcome, e.exc_type, e.message) for e in leg.non_passing] == [
        (f'{_MERGE_TEST_FILE}::test_fails', Outcome.FAIL, 'AssertionError', 'AssertionError: one is not two'),
    ]


@pytest.mark.asyncio
async def test_a_runners_merge_verify_whose_legs_wrote_no_junit_ships_no_legs(tmp_path: Path) -> None:
    worktree, _report = _merge_worktree(tmp_path)

    assert await _shipped_merge_outcomes(worktree, ()) == ()


@pytest.mark.asyncio
async def test_a_runners_merge_verify_whose_reports_none_parsed_ships_none(tmp_path: Path) -> None:
    worktree, report = _merge_worktree(tmp_path)
    report.write_text('not a junit report', encoding='utf-8')

    assert await _shipped_merge_outcomes(worktree, (JunitReportRef(report, _MERGE_MODULE, None),)) is None


_NOTHING_WRITTEN_DEFECT = 'review:12335:3c4264628ad3'


class TestAReportThatWasNeverWrittenIsNoReport:
    """A leg lists its planned junit path whether or not anything wrote it."""

    @pytest.mark.defect(_NOTHING_WRITTEN_DEFECT)
    def test_a_lone_unwritten_report_ships_no_legs_quietly(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        worktree, _report = _merge_worktree(tmp_path)

        with caplog.at_level(logging.WARNING):
            shipped = leg_outcomes_of(
                (JunitReportRef(tmp_path / 'never-written.xml', _MERGE_MODULE, None),), worktree=worktree,
            )

        assert shipped == ()
        assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []

    @pytest.mark.defect(_NOTHING_WRITTEN_DEFECT)
    def test_an_unwritten_report_beside_a_parsed_one_ships_only_the_parsed_leg(self, tmp_path: Path) -> None:
        worktree, report = _merge_worktree(tmp_path)

        shipped = leg_outcomes_of(
            (
                JunitReportRef(tmp_path / 'never-written.xml', _MERGE_MODULE, None),
                JunitReportRef(report, _MERGE_MODULE, None),
            ),
            worktree=worktree,
        )

        assert shipped == leg_outcomes_of((JunitReportRef(report, _MERGE_MODULE, None),), worktree=worktree)
        assert shipped is not None
        assert len(shipped) == 1

    @pytest.mark.defect(_NOTHING_WRITTEN_DEFECT)
    def test_an_unwritten_report_beside_an_unparseable_one_ships_none(self, tmp_path: Path) -> None:
        worktree, report = _merge_worktree(tmp_path)
        report.write_text('not a junit report', encoding='utf-8')

        shipped = leg_outcomes_of(
            (
                JunitReportRef(tmp_path / 'never-written.xml', _MERGE_MODULE, None),
                JunitReportRef(report, _MERGE_MODULE, None),
            ),
            worktree=worktree,
        )

        assert shipped is None


_TIP = 'a' * 40
_BASE = 'b' * 40
_MERGE_SHA = 'c' * 40
_FILE = 'mod/test_x.py'
_PASS = NodeExecution(f'{_FILE}::test_passes', Outcome.PASS, 0.25)
_FAIL = NodeExecution(f'{_FILE}::test_fails', Outcome.FAIL, 0.5, 'AssertionError', 'AssertionError: one is not two')
_SETUP_ERROR = NodeExecution(
    f'{_FILE}::test_setup_errors', Outcome.ERROR, 0.125, 'RuntimeError', 'RuntimeError: setup broke',
)
_REMOTE_LEG = LegOutcomes.of('mod', None, [_PASS, _FAIL, _SETUP_ERROR])


def _answering(verdict: VerifyResult) -> Callable[..., Awaitable[tuple[int, str, str]]]:
    """A transport whose git calls succeed and whose verify ssh answers *verdict*."""
    wire = result_to_json(verdict)

    async def run(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        return (0, '', '') if argv[0] == 'git' else (0, wire, '')

    return run


def _laptop(verdict: VerifyResult, *, outcomes_db: Path | None) -> RemoteRunner:
    return gated_remote_runner('laptop', 'laptop.local', 'origin', '/repo', outcomes_db=outcomes_db, run=_answering(verdict))


def _window() -> tuple[date, date]:
    today = datetime.now(UTC).date()
    return today - timedelta(days=1), today + timedelta(days=1)


def _recorded_non_passing(db: Path) -> list[tuple[str, str, Outcome, str | None, str | None]]:
    now = datetime.now(UTC)
    rows = non_passing(db, since=now - timedelta(hours=1), until=now + timedelta(hours=1))
    assert rows is not None
    return sorted((r.run_key, r.node_id, r.outcome, r.exc_type, r.message) for r in rows)


class TestRemoteRunnerRecordsItsVerdictsOutcomes:
    @pytest.mark.asyncio
    async def test_a_task_verify_records_under_the_runners_own_name(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        spec = task_verify_spec(_TIP, 'pytest')
        runner = _laptop(_green(passed=False, leg_outcomes=(_REMOTE_LEG,)), outcomes_db=db)

        result = await runner.run_task_verify(
            spec, task_id=spec.task_id, archive_root=tmp_path / 'logs', base_sha=_BASE, dispatch_reason='remote',
        )

        assert result.run_key is not None
        assert result.leg_outcomes is None
        assert run_identity(db, result.run_key) == RunIdentity(
            result.run_key, Stage.TASK, 'laptop', spec.task_id, spec.attempt_id, spec.tip_sha, _BASE, None,
            dispatch_reason='remote',
        )
        since, until = _window()
        totals = node_totals(db, _PASS.node_id, since=since, until=until)
        assert totals is not None
        assert [(t.stage, t.runner, t.leg, t.executions) for t in totals] == [(Stage.TASK, 'laptop', 'mod', 1)]
        assert _recorded_non_passing(db) == sorted([
            (result.run_key, _FAIL.node_id, Outcome.FAIL, 'AssertionError', 'AssertionError: one is not two'),
            (result.run_key, _SETUP_ERROR.node_id, Outcome.ERROR, 'RuntimeError', 'RuntimeError: setup broke'),
        ])

    @pytest.mark.asyncio
    async def test_a_merge_verify_records_its_chain_and_reason(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        runner = _laptop(_green(leg_outcomes=(LegOutcomes.of('mod', None, [_PASS]),)), outcomes_db=db)

        result = await runner.run_merge_verify(
            _MERGE_SHA, _merge_spec(), task_id='6667', archive_root=tmp_path / 'logs',
            chain_task_ids=('7', '8'), dispatch_reason=RunnerReason.PREFER_REMOTE_FREE,
        )

        assert result.run_key is not None
        assert result.leg_outcomes is None
        assert run_identity(db, result.run_key) == RunIdentity(
            result.run_key, Stage.MERGE, 'laptop', '6667', 1, _MERGE_SHA, None, ('7', '8'),
            dispatch_reason='prefer_remote_free',
        )

    @pytest.mark.asyncio
    async def test_a_verify_without_an_archive_records_nothing(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        spec = task_verify_spec(_TIP, 'pytest')
        runner = _laptop(_green(leg_outcomes=(_REMOTE_LEG,)), outcomes_db=db)

        result = await runner.run_task_verify(spec, task_id=spec.task_id, archive_root=None, dispatch_reason='remote')

        assert (result.run_key, result.leg_outcomes) == (None, None)
        assert not db.exists()

    @pytest.mark.asyncio
    async def test_a_runner_built_without_a_store_records_nothing(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        runner = _laptop(_green(leg_outcomes=(_REMOTE_LEG,)), outcomes_db=None)

        result = await runner.run_merge_verify(
            _MERGE_SHA, _merge_spec(), task_id='6667', archive_root=tmp_path / 'logs',
        )

        assert (result.run_key, result.leg_outcomes) == (None, None)
        assert not db.exists()

    @pytest.mark.asyncio
    async def test_a_host_that_ships_no_outcomes_returns_its_verdict_and_warns_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        db = verify_outcomes_db(tmp_path)
        verdict = _green()
        runner = _laptop(verdict, outcomes_db=db)

        with caplog.at_level(logging.WARNING):
            result = await runner.run_merge_verify(
                _MERGE_SHA, _merge_spec(), task_id='6667', archive_root=tmp_path / 'logs',
            )

        # The verdict is unchanged apart from the archived files it names (task 8927).
        assert dataclasses.replace(result, archive_log_paths=[]) == verdict
        assert result.run_key is not None
        assert run_identity(db, result.run_key) is None
        assert len([r for r in caplog.records if r.levelno == logging.WARNING and result.run_key in r.getMessage()]) == 1

    @pytest.mark.asyncio
    async def test_a_verdict_whose_legs_wrote_no_junit_records_nothing_and_warns_nothing(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        db = verify_outcomes_db(tmp_path)
        runner = _laptop(_green(leg_outcomes=()), outcomes_db=db)

        with caplog.at_level(logging.WARNING):
            result = await runner.run_merge_verify(
                _MERGE_SHA, _merge_spec(), task_id='6667', archive_root=tmp_path / 'logs',
            )

        assert result.run_key is not None
        assert run_identity(db, result.run_key) is None
        assert [
            r for r in caplog.records
            if r.levelno >= logging.WARNING and (r.name == 'orchestrator.leg_outcomes' or result.run_key in r.getMessage())
        ] == []

    @pytest.mark.asyncio
    async def test_a_no_verdict_still_records_and_its_record_names_the_run(self, tmp_path: Path) -> None:
        db = verify_outcomes_db(tmp_path)
        no_verdict = unconsumed_replay_result(_green(leg_outcomes=(_REMOTE_LEG,)), 'consumption unrecorded')
        runner = _laptop(no_verdict, outcomes_db=db)

        with pytest.raises(RunnerUnavailable) as excinfo:
            await runner.run_merge_verify(
                _MERGE_SHA, _merge_spec(), task_id='6667', archive_root=tmp_path / 'logs',
            )

        assert excinfo.value.kind == 'no_verdict'
        (record_path,) = (tmp_path / 'logs' / '6667').glob('attempt-1.remote-laptop.no-verdict-*.json')
        run_key = json.loads(record_path.read_text(encoding='utf-8'))['run_key']
        assert run_identity(db, run_key) is not None
        assert {row[0] for row in _recorded_non_passing(db)} == {run_key}


class TestTheMergePoolNamesTheChainAndReason:
    @pytest.mark.asyncio
    async def test_each_remote_dispatch_records_its_chain_and_reason_under_the_events_run_key(
        self, tmp_path: Path,
    ) -> None:
        db = verify_outcomes_db(tmp_path)
        events = EventStore(tmp_path / 'runs.db', run_id='run-1')
        pool = VerifyRunnerPool(
            [_laptop(_green(leg_outcomes=(LegOutcomes.of('mod', None, [_PASS]),)), outcomes_db=db)],
            event_store=events, task_id='6667', archive_root=tmp_path / 'logs',
        )
        facts = MergeVerifyDispatchFacts(
            runner_reason=RunnerReason.PREFER_REMOTE_FREE,
            members=ChainMembers(request_ids=('r7', 'r8'), task_ids=('7', '8')),
        )

        first = await pool.dispatch(_MERGE_SHA, _merge_spec(), dispatch_facts=facts)
        retry = await pool.dispatch(_MERGE_SHA, _merge_spec(), attempt=1, dispatch_facts=facts.as_retry())

        assert first.run_key is not None and retry.run_key is not None
        assert first.run_key != retry.run_key
        run = run_identity(db, first.run_key)
        assert run is not None
        assert (run.chain_task_ids, run.dispatch_reason) == (('7', '8'), 'prefer_remote_free')
        retried = run_identity(db, retry.run_key)
        assert retried is not None
        assert (retried.chain_task_ids, retried.dispatch_reason) == (('7', '8'), 'retry_held_host')
        rows = events.fetch_events_by_type(EventType.merge_verify)
        assert [row['data']['run_key'] for row in rows] == [first.run_key, retry.run_key]


_RIG_TEST_FILE = f'{MODULE}/test_x.py'
_RIG_GREEN_TESTS = 'def test_passes() -> None:\n    pass\n'
_RIG_RED_TESTS = (
    'import pytest\n\n\n'
    "@pytest.fixture\ndef broken():\n    raise RuntimeError('setup broke')\n\n\n"
    'def test_passes() -> None:\n    pass\n\n\n'
    "def test_fails() -> None:\n    assert 1 == 2, 'one is not two'\n\n\n"
    'def test_setup_errors(broken) -> None:\n    pass\n'
)
_REMOTE_MINE = {'verify_task_host_policy': 'remote_modules', 'verify_task_remote_modules': [MODULE]}


@contextlib.asynccontextmanager
async def _real_pytest_scene(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tests: str, **overrides: Any,
) -> AsyncIterator[Scene]:
    """The rig's scene with *tests* committed as the task's test file, run by this interpreter's pytest.

    The task worktree gets the ``.task/`` a live one has, where a local task verify writes its junit.
    """
    monkeypatch.delenv('PYTHONPATH', raising=False)
    path = f'{Path(sys.executable).parent}{os.pathsep}{os.environ["PATH"]}'
    async with open_scene(tmp_path, monkeypatch, verify_env={'PATH': path}, **_REMOTE_MINE, **overrides) as scene:
        (scene.worktree / _RIG_TEST_FILE).write_text(tests, encoding='utf-8')
        await scene.harness.git_ops.commit(scene.worktree, 'real pytest tests')
        (scene.worktree / '.task').mkdir()
        yield scene


def _non_passing_rows(db: Path) -> list[NonPassingExecution]:
    now = datetime.now(UTC)
    rows = non_passing(db, since=now - timedelta(hours=1), until=now + timedelta(hours=1))
    assert rows is not None
    return rows


@pytest.mark.asyncio
@pytest.mark.large
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
class TestThroughTheInProcessRemote:
    """The real verify-task CLI behind RemoteRunner's ssh seam, under the harness's own dispatcher.

    Large: each leg spawns a nested pytest, the remote one on the in-process CLI's thread.
    """

    async def test_a_green_remote_leg_is_recorded_under_the_laptop(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with _real_pytest_scene(tmp_path, monkeypatch, _RIG_GREEN_TESTS) as scene:
            db = verify_outcomes_db(scene.config.project_root)

            result = await scene.call([scene.module(MODULE, test='pytest')])

            assert result.passed, result.summary
            assert result.run_key is not None
            assert run_identity(db, result.run_key) == RunIdentity(
                result.run_key, Stage.TASK, LAPTOP, scene.task_id, 1, scene.tip,
                await scene.harness.git_ops.merge_base_with_main(scene.tip), None,
                dispatch_reason='remote',
            )
            since, until = _window()
            totals = node_totals(db, f'{_RIG_TEST_FILE}::test_passes', since=since, until=until)
            assert totals is not None
            assert [(t.stage, t.runner, t.executions) for t in totals] == [(Stage.TASK, LAPTOP, 1)]

    async def test_a_red_remote_legs_failure_and_setup_error_are_recorded_under_the_laptop(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with _real_pytest_scene(tmp_path, monkeypatch, _RIG_RED_TESTS) as scene:
            db = verify_outcomes_db(scene.config.project_root)

            result = await scene.call([scene.module(MODULE, test='pytest')])

            assert not result.passed, result.summary
            assert result.run_key is not None
            assert sorted(
                (r.run_key, r.runner, r.dispatch_reason, r.node_id, r.outcome, r.exc_type, r.message)
                for r in _non_passing_rows(db)
            ) == [
                (result.run_key, LAPTOP, 'remote', f'{_RIG_TEST_FILE}::test_fails', Outcome.FAIL,
                 'AssertionError', 'AssertionError: one is not two'),
                (result.run_key, LAPTOP, 'remote', f'{_RIG_TEST_FILE}::test_setup_errors', Outcome.ERROR,
                 'RuntimeError', 'RuntimeError: setup broke'),
            ]

    async def test_an_older_host_without_outcomes_returns_its_green_and_warns_once(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with _real_pytest_scene(tmp_path, monkeypatch, _RIG_GREEN_TESTS) as scene:
            db = verify_outcomes_db(scene.config.project_root)
            scene.laptop.answers['verify-task'] = Verdict(GREEN)

            with caplog.at_level(logging.WARNING):
                result = await scene.call([scene.module(MODULE, test='pytest')])

            assert result.passed, result.summary
            assert result.run_key is not None
            assert run_identity(db, result.run_key) is None
            assert len([
                r for r in caplog.records
                if r.levelno == logging.WARNING and 'no per-test outcomes' in r.getMessage()
            ]) == 1

    async def test_a_cross_checked_remote_verdict_records_both_runs_at_one_sha(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with _real_pytest_scene(
            tmp_path, monkeypatch, _RIG_RED_TESTS, verify_task_remote_cross_check_every_n=1,
        ) as scene:
            db = verify_outcomes_db(scene.config.project_root)

            result = await scene.call([scene.module(MODULE, test='pytest')])

            assert not result.passed, result.summary
            runs = {(r.run_key, r.runner, r.dispatch_reason, r.sha) for r in _non_passing_rows(db)}
            assert sorted((runner, reason, sha) for _key, runner, reason, sha in runs) == [
                (LAPTOP, 'remote', scene.tip), ('local', 'cross_check', scene.tip),
            ]
            [local_key] = [key for key, runner, _reason, _sha in runs if runner == 'local']
            assert result.run_key == local_key
            assert scene.sidecar()['reason'] == 'cross_check'


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
class TestARemoteLegThatWroteNoJunitThroughTheInProcessRemote:
    """The rig's default module runs opaque leg commands, as reify's verify.sh is, so no leg writes a junit."""

    @pytest.mark.defect(_NOTHING_WRITTEN_DEFECT)
    async def test_its_green_records_nothing_and_warns_of_no_missing_outcomes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with open_scene(tmp_path, monkeypatch, **_REMOTE_MINE) as scene:
            with caplog.at_level(logging.WARNING):
                result = await scene.call([scene.module(MODULE)])

            assert result.passed, result.summary
            assert result.run_key is not None
            assert run_identity(verify_outcomes_db(scene.config.project_root), result.run_key) is None
            assert [
                r.getMessage() for r in caplog.records
                if r.levelno >= logging.WARNING and 'no per-test outcomes' in r.getMessage()
            ] == []
