"""A recorded verify writes its legs' per-test outcomes into the verify outcome store.

Two subjects. First, end to end through the public
``verify.run_scoped_verification``: a real pytest leg over a tmp fixture
project, read back only through ``verify_outcome_store``'s queries. A run
records exactly when it has an archive destination and a task id, and its
``VerifyResult.run_key`` names the store rows, the archived plan and the verify
event alike. Second, the hand-off that gets a merge chain's task ids onto those
rows: ``verify_runner.LocalRunner`` passes its chain to the scoped verify it runs.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from shared.project_layout import verify_outcomes_db

from orchestrator import verify_evidence, verify_outcome_store
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import VerifyResult, run_scoped_verification
from orchestrator.verify_evidence import VerifySite
from orchestrator.verify_outcome_store import Outcome, Stage
from orchestrator.verify_runner import LocalRunner, MergeVerifySpec, UnscopedTypecheckSpec

pytestmark = pytest.mark.medium

_GREEN_TESTS = 'def test_plain():\n    pass\n'

_RED_TESTS = (
    'import pytest\n\n\n'
    '@pytest.fixture\ndef broken():\n    raise RuntimeError(\'setup boom\')\n\n\n'
    'def test_fails():\n    assert 1 == 2\n\n\n'
    'def test_setup_errors(broken):\n    pass\n\n\n'
    '@pytest.mark.skip(reason=\'not today\')\ndef test_skipped():\n    pass\n\n\n'
    'def test_plain():\n    pass\n'
)

_DYING_TESTS = 'import os\n\n\ndef test_dies():\n    os._exit(3)\n'

_TEST_FILE = 'pkg/tests/test_x.py'


def _git(cwd: Path, *args: str) -> str:
    completed = subprocess.run(
        ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.invalid',
         '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null', *args],
        cwd=cwd, check=True, capture_output=True, text=True,
    )
    return completed.stdout.strip()


def _make_worktree(root: Path, tests: str) -> Path:
    """A git repo on ``main`` with one commit: a pytest project whose one test file is *tests*."""
    root.mkdir(parents=True)
    (root / 'pytest.ini').write_text(
        '[pytest]\naddopts = --basetemp=.fixture-basetemp\npythonpath = .\n', encoding='utf-8',
    )
    test_dir = root / 'pkg' / 'tests'
    test_dir.mkdir(parents=True)
    (root / _TEST_FILE).write_text(tests, encoding='utf-8')
    _git(root, 'init', '-q', '-b', 'main')
    _git(root, 'add', '-A')
    _git(root, 'commit', '-q', '-m', 'fixture')
    (root / '.task').mkdir()
    return root


def _make_config(project_root: Path, **overrides) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=project_root,
        max_concurrent_tasks=1,
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
        ),
        verify_admission_enabled=False,
        verify_cold_preprovision_command='',
        verify_env={'PATH': f'{Path(sys.executable).parent}{os.pathsep}{os.environ["PATH"]}'},
        test_command='pytest',
        lint_command='',
        type_check_command='',
        **overrides,
    )


class _Project:
    def __init__(self, tmp_path: Path, tests: str = _GREEN_TESTS, **config_overrides) -> None:
        self.root = tmp_path / 'project'
        self.root.mkdir(parents=True)
        self.worktree = _make_worktree(tmp_path / 'worktree', tests)
        self.config = _make_config(self.root, **config_overrides)
        self.archive_root = self.root / 'data' / 'verify-logs'
        self.store = verify_outcomes_db(self.root)

    def head(self) -> str:
        return _git(self.worktree, 'rev-parse', 'HEAD')

    def main_tip(self) -> str:
        return _git(self.worktree, 'rev-parse', 'main')

    def verify(self, **kwargs) -> VerifyResult:
        arguments = {
            'role': 'task', 'attempt_id': 1, 'task_id': 't1', 'archive_root': self.archive_root,
            **kwargs,
        }
        return asyncio.run(run_scoped_verification(self.worktree, self.config, [], None, **arguments))


def _node_totals(project: _Project, node_id: str) -> list[verify_outcome_store.NodeTotals] | None:
    """*node_id*'s totals in a store this test alone wrote, over days either side of today.

    The window spans midnight, so a verify recorded just before it still counts.
    """
    today = datetime.now(UTC).date()
    return verify_outcome_store.node_totals(
        project.store, node_id, since=today - timedelta(days=1), until=today + timedelta(days=1),
    )


def _non_passing(project: _Project) -> list[verify_outcome_store.NonPassingExecution] | None:
    now = datetime.now(UTC)
    return verify_outcome_store.non_passing(
        project.store, since=now - timedelta(hours=1), until=now + timedelta(hours=1),
    )


@pytest.fixture(autouse=True)
def _no_ambient_pythonpath(monkeypatch):
    monkeypatch.delenv('PYTHONPATH', raising=False)


@pytest.mark.xdist_group('verify_outcome_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
class TestVerifyRecordsItsOutcomes:
    @pytest.mark.large
    def test_a_green_leg_records_its_run_and_its_tests(self, tmp_path):
        project = _Project(tmp_path)

        result = project.verify()

        assert result.passed, result.test_output
        assert result.run_key
        head = project.head()
        assert verify_outcome_store.run_identity(project.store, result.run_key) == (
            verify_outcome_store.RunIdentity(
                run_key=result.run_key, stage=Stage.TASK, runner='local', task_id='t1', attempt=1,
                sha=head, base_sha=project.main_tip(),
                chain_task_ids=None,
            )
        )
        totals = _node_totals(project, f'{_TEST_FILE}::test_plain')
        assert totals is not None and [(t.stage, t.leg, t.executions) for t in totals] == [
            (Stage.TASK, verify_evidence.GLOBAL_MODULE, 1),
        ]
        (last_run,) = verify_outcome_store.file_last_runs(project.store, _TEST_FILE) or [None]
        assert last_run is not None
        assert (last_run.last.run_key, last_run.last.sha) == (result.run_key, head)
        assert last_run.last_green == last_run.last

    @pytest.mark.large
    def test_a_scoped_verify_archives_its_plan_under_the_run_key(self, tmp_path):
        project = _Project(tmp_path)

        result = asyncio.run(run_scoped_verification(
            project.worktree, project.config, [], [_TEST_FILE],
            role='task', attempt_id=1, task_id='t1', archive_root=project.archive_root,
        ))

        assert result.passed, result.test_output
        assert result.run_key
        plans = list((project.archive_root / 't1').glob('attempt-1.plan-*.json'))
        assert len(plans) == 1, plans
        assert json.loads(plans[0].read_text(encoding='utf-8'))['run_key'] == result.run_key
        run = verify_outcome_store.run_identity(project.store, result.run_key)
        assert run is not None and run.task_id == 't1'

    @pytest.mark.large
    def test_a_red_leg_records_each_fail_and_error_with_its_run(self, tmp_path):
        project = _Project(tmp_path, _RED_TESTS)

        result = project.verify()

        assert not result.passed
        assert result.run_key
        head = project.head()
        base = project.main_tip()
        rows = _non_passing(project)
        assert rows is not None
        assert sorted((r.node_id, r.outcome, r.exc_type, r.message) for r in rows) == [
            (f'{_TEST_FILE}::test_fails', Outcome.FAIL, 'AssertionError', 'assert 1 == 2'),
            (f'{_TEST_FILE}::test_setup_errors', Outcome.ERROR, 'RuntimeError', 'RuntimeError: setup boom'),
        ]
        assert {
            (r.run_key, r.task_id, r.attempt, r.leg, r.stage, r.runner, r.sha, r.base_sha)
            for r in rows
        } == {(result.run_key, 't1', 1, verify_evidence.GLOBAL_MODULE, Stage.TASK, 'local', head, base)}
        skipped = _node_totals(project, f'{_TEST_FILE}::test_skipped')
        assert skipped is not None and [t.skips for t in skipped] == [1]
        (last_run,) = verify_outcome_store.file_last_runs(project.store, _TEST_FILE) or [None]
        assert last_run is not None
        assert last_run.last.run_key == result.run_key
        assert last_run.last_green is None

    @pytest.mark.large
    def test_a_leg_that_writes_no_junit_records_nothing(self, tmp_path):
        project = _Project(tmp_path, _DYING_TESTS)

        result = project.verify()

        assert not result.passed
        assert result.run_key
        assert verify_outcome_store.run_identity(project.store, result.run_key) is None

    @pytest.mark.large
    def test_an_unopenable_store_warns_and_leaves_the_verdict_alone(self, tmp_path, caplog):
        recorded = _Project(tmp_path / 'recorded')
        blocked = _Project(tmp_path / 'blocked')
        blocked.store.mkdir(parents=True)

        baseline = recorded.verify()
        with caplog.at_level(logging.WARNING):
            result = blocked.verify()

        assert baseline.passed, baseline.test_output
        assert result.passed, result.test_output
        assert (result.category, result.failing_test_ids, result.units) == (
            baseline.category, baseline.failing_test_ids, baseline.units,
        )
        assert any(
            record.levelno == logging.WARNING and str(blocked.store) in record.getMessage()
            for record in caplog.records
        ), [record.getMessage() for record in caplog.records]

    @pytest.mark.large
    def test_the_run_key_joins_the_verify_event_to_the_store(self, tmp_path):
        project = _Project(tmp_path)
        result = project.verify()
        assert result.passed, result.test_output
        events = EventStore(tmp_path / 'events.db', run_id='run-1')
        head = project.head()

        events.emit(
            EventType.workflow_verify,
            task_id='t1',
            data=verify_evidence.workflow_verify_event_data(
                True, tip_sha=head, base_sha=head, branch='task/t1', result=result,
                site=VerifySite.IMPLEMENT, runner='local',
            ),
        )

        (row,) = events.fetch_events_by_type(EventType.workflow_verify)
        run_key = row['data']['run_key']
        run = verify_outcome_store.run_identity(project.store, run_key)
        assert run is not None and run.task_id == 't1'
        totals = _node_totals(project, f'{_TEST_FILE}::test_plain')
        assert totals is not None and sum(t.executions for t in totals) == 1

    @pytest.mark.large
    def test_a_merge_verify_records_its_stage_and_chain(self, tmp_path):
        project = _Project(tmp_path, merge_verify_breadth='full')

        result = project.verify(
            role='merge', is_merge_verify=True, attempt_id=None, chain_task_ids=('t1', 't2'),
        )

        assert result.passed, result.test_output
        assert result.run_key
        run = verify_outcome_store.run_identity(project.store, result.run_key)
        assert run is not None
        assert (run.stage, run.chain_task_ids, run.base_sha, run.sha) == (
            Stage.MERGE, ('t1', 't2'), None, project.head(),
        )

    @pytest.mark.large
    def test_a_dispatch_reason_is_recorded_on_the_run(self, tmp_path):
        project = _Project(tmp_path)

        result = project.verify(dispatch_reason='cross_check')

        assert result.passed, result.test_output
        assert result.run_key
        run = verify_outcome_store.run_identity(project.store, result.run_key)
        assert run is not None and run.dispatch_reason == 'cross_check'

    @pytest.mark.large
    def test_a_verify_given_no_dispatch_reason_records_none(self, tmp_path):
        project = _Project(tmp_path)

        result = project.verify()

        assert result.passed, result.test_output
        assert result.run_key
        run = verify_outcome_store.run_identity(project.store, result.run_key)
        assert run is not None and run.dispatch_reason is None

    @pytest.mark.large
    def test_a_verify_without_an_archive_records_nothing(self, tmp_path):
        project = _Project(tmp_path)

        result = project.verify(archive_root=None)

        assert result.passed, result.test_output
        assert result.run_key is None
        assert not project.store.exists()


def test_a_task_verify_refuses_a_merge_chain(tmp_path):
    with pytest.raises(ValueError, match=r"(?s)role='task'.*'t1', 't2'"):
        asyncio.run(run_scoped_verification(
            tmp_path, _make_config(tmp_path), [], None,
            role='task', task_id='t1', chain_task_ids=('t1', 't2'),
        ))


class _ScopedCalls:
    """A scoped verify that records the options it was handed and passes."""

    def __init__(self) -> None:
        self.options: list[dict[str, Any]] = []

    async def __call__(self, *_args: Any, **options: Any) -> VerifyResult:
        self.options.append(options)
        return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


@dataclass(frozen=True)
class _CleanGate:
    """What LocalRunner reads of an unscoped type-check gate that found nothing broken."""

    broken: bool = False
    checked_tree: str | None = None


async def _clean_gate(*_args: Any, **_options: Any) -> _CleanGate:
    return _CleanGate()


def _merge_verify(tmp_path: Path, scoped: _ScopedCalls, **chain: Any) -> VerifyResult:
    runner = LocalRunner(
        tmp_path, _make_config(tmp_path), [], None,
        run_scoped=scoped, run_unscoped=_clean_gate, **chain,
    )
    spec = MergeVerifySpec(
        verify_commands=(), unscoped_typecheck=UnscopedTypecheckSpec(commands=()),
        task_files=None, verify_env={}, cold_timeout_secs=60.0,
    )
    return asyncio.run(runner.run_merge_verify('abc123', spec))


class TestLocalRunnerHandsRunScopedTheChain:
    def test_the_chain_reaches_run_scoped(self, tmp_path):
        scoped = _ScopedCalls()

        result = _merge_verify(tmp_path, scoped, chain_task_ids=('7', '8'))

        assert result.passed
        assert [options['chain_task_ids'] for options in scoped.options] == [('7', '8')]

    def test_without_a_chain_run_scoped_gets_no_chain_keyword(self, tmp_path):
        scoped = _ScopedCalls()

        _merge_verify(tmp_path, scoped)

        assert scoped.options and all('chain_task_ids' not in options for options in scoped.options)


class TestLocalRunnerHandsRunScopedTheReason:
    def test_the_dispatch_reason_reaches_run_scoped(self, tmp_path):
        scoped = _ScopedCalls()

        result = _merge_verify(tmp_path, scoped, dispatch_reason='cross_check')

        assert result.passed
        assert [options['dispatch_reason'] for options in scoped.options] == ['cross_check']

    def test_without_a_reason_run_scoped_gets_no_dispatch_reason_keyword(self, tmp_path):
        scoped = _ScopedCalls()

        _merge_verify(tmp_path, scoped)

        assert scoped.options and all('dispatch_reason' not in options for options in scoped.options)
