"""The arm's eligibility and the detached log-mode control (plans/rotating-merge-test-schedule-prd.md §6.7; K12)."""
from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest
from _known_red_fakes import ROOT, make_book
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

from orchestrator.event_store import EventStore
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem, TreeRun
from orchestrator.merge_lane.known_red_arm import (
    ArmCandidate,
    ArmDecision,
    ArmRefusal,
    KnownRedHandles,
    LogControls,
    arm_decision,
)
from orchestrator.merge_lane.root_control import FileCheck

TEST_ID = 'tests/test_probe.py::test_t'
T = Check(CheckKind.TEST, None, TEST_ID)
FC = FileCheck(T, 'pkg/tests/test_probe.py')


def _facts(checks=(T,), *, complete=True, blocker=None, evidence=Evidence.RED) -> VerdictFacts:
    if evidence is not Evidence.RED:
        no_evidence = None if evidence is Evidence.PASS else NoEvidence.INFRA
        return VerdictFacts(evidence=evidence, no_evidence=no_evidence, failing=None, duration_secs=1.0, host='h')
    failing = FailingChecks(checks=tuple(checks), complete=complete, blocker=blocker)
    return VerdictFacts(evidence=Evidence.RED, no_evidence=None, failing=failing, duration_secs=1.0, host='h')


def _candidate(**changes) -> ArmCandidate:
    fields = {
        'book_present': True,
        'facts': _facts(),
        'red_test_modules': frozenset({'pkg'}),
        'root_commit': ROOT,
        'will_be_scanned': False,
        'stale_files': None,
    }
    return ArmCandidate(**{**fields, **changes})


class TestArmDecision:
    def test_a_red_single_of_test_checks_with_a_root_is_taken(self):
        decision = arm_decision(_candidate())

        assert decision == ArmDecision(checks=(FC,), refusal=None)
        assert decision.takes

    @pytest.mark.parametrize(('changes', 'refusal'), [
        ({'book_present': False}, ArmRefusal.NO_BOOK),
        ({'facts': None}, ArmRefusal.NOT_RED),
        ({'facts': _facts(evidence=Evidence.PASS)}, ArmRefusal.NOT_RED),
        ({'facts': _facts(evidence=Evidence.NONE)}, ArmRefusal.NOT_RED),
        ({'facts': _facts(blocker=ScanBlocker.GLOBAL_LEG)}, ArmRefusal.BLOCKED),
        ({'facts': _facts(complete=False)}, ArmRefusal.INCOMPLETE),
        ({'facts': _facts((T, Check(CheckKind.LINT, 'pkg', None)))}, ArmRefusal.NON_TEST_CHECK),
        ({'facts': _facts((T, Check(CheckKind.TYPE, 'pkg', None)))}, ArmRefusal.NON_TEST_CHECK),
        ({'red_test_modules': frozenset({'pkg', 'lib'})}, ArmRefusal.UNMAPPED_IDS),
        ({'red_test_modules': frozenset()}, ArmRefusal.UNMAPPED_IDS),
        ({'root_commit': None}, ArmRefusal.NO_ROOT),
        ({'will_be_scanned': True}, ArmRefusal.SCANNED),
        ({'stale_files': frozenset({'pkg/tests/test_other.py'})}, ArmRefusal.NONE_STALE),
    ])
    def test_each_refusal_for_its_own_case(self, changes, refusal):
        decision = arm_decision(_candidate(**changes))

        assert decision.refusal is refusal
        assert decision.checks == ()
        assert not decision.takes

    def test_the_first_refusal_in_order_wins(self):
        decision = arm_decision(_candidate(book_present=False, root_commit=None, will_be_scanned=True))

        assert decision.refusal is ArmRefusal.NO_BOOK

    def test_a_stale_failing_file_is_taken(self):
        decision = arm_decision(_candidate(stale_files=frozenset({FC.file})))

        assert decision.checks == (FC,)


class GatedRunner:
    """A ControlRunner that waits on :attr:`release` and returns :attr:`result`."""

    def __init__(self, problem: TreeProblem | None = None) -> None:
        self.release = asyncio.Event()
        self.calls: list[tuple[str, tuple[FileCheck, ...], float]] = []
        self.problem = problem

    async def __call__(self, git_ops, config, module_configs, sha, checks, *, budget_secs) -> TreeRun:
        self.calls.append((sha, tuple(checks), budget_secs))
        await self.release.wait()
        if self.problem is not None:
            return TreeRun(tree='root', statuses={}, confirm={}, failure=None, secs=9.0, problem=self.problem)
        statuses = {check.run_check: CheckStatus.FAIL for check in checks}
        return TreeRun(tree='root', statuses=statuses, confirm=statuses, failure=None, secs=2.0, problem=None)


def _rows(db) -> list[tuple[str | None, dict]]:
    with sqlite3.connect(db) as conn:
        rows = conn.execute("SELECT task_id, data FROM events WHERE event_type = 'control_run' ORDER BY id").fetchall()
    return [(task_id, json.loads(data)) for task_id, data in rows]


def _start(controls, event_store, *, mode=KnownRedMode.LOG, root=ROOT, decision=None) -> bool:
    return controls.start(
        decision or arm_decision(_candidate(root_commit=root)), mode=mode, git_ops=None, config=None,
        module_configs={}, event_store=event_store, root_commit=root, request_id='req-1', task_id='77',
        budget_secs=600.0,
    )


@pytest.mark.asyncio
class TestLogControls:
    async def test_scenario_48_log_mode_runs_detached_and_records_one_row(self, tmp_path):
        scene = await make_book(tmp_path)
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        controls = LogControls(tasks, run=runner)
        handles = KnownRedHandles(book=scene.book, controls=controls)

        assert _start(handles.controls, scene.event_store) is True
        await asyncio.sleep(0)

        assert runner.calls == [(ROOT, (FC,), 600.0)]
        (task,) = tasks
        assert not task.done()
        assert _rows(scene.db) == []

        runner.release.set()
        await task

        ((task_id, data),) = _rows(scene.db)
        assert task_id == '77'
        assert (data['mode'], data['detached'], data['sha'], data['request_id']) == ('log', True, ROOT, 'req-1')
        assert (data['failed_twice'], data['armed']) == (1, 0)
        assert scene.book.open() == ()
        assert tasks == set()

    async def test_scenario_48_log_mode_skips_a_second_control_of_the_same_root(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        controls = LogControls(tasks, run=runner)

        assert _start(controls, store) is True
        assert _start(controls, store) is False
        await asyncio.sleep(0)
        assert len(tasks) == 1

        runner.release.set()
        await asyncio.gather(*tasks)
        assert len(_rows(tmp_path / 'runs.db')) == 1

    async def test_scenario_48_log_mode_off_starts_nothing(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()

        assert _start(LogControls(tasks, run=runner), store, mode=KnownRedMode.OFF) is False

        assert tasks == set()
        assert runner.calls == []
        assert _rows(tmp_path / 'runs.db') == []

    async def test_scenario_48_log_mode_a_refused_decision_starts_nothing(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        refused = arm_decision(_candidate(will_be_scanned=True))

        assert _start(LogControls(tasks, run=GatedRunner()), store, decision=refused) is False
        assert tasks == set()

    async def test_scenario_48_log_mode_on_records_its_mode(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        runner.release.set()

        assert _start(LogControls(tasks, run=runner), store, mode=KnownRedMode.ON) is True
        await asyncio.gather(*tasks)

        ((_, data),) = _rows(tmp_path / 'runs.db')
        assert data['mode'] == 'on'

    @pytest.mark.parametrize('problem', [TreeProblem.OVER_BUDGET, TreeProblem.PROVISION_FAILED])
    async def test_scenario_48_log_mode_a_problem_run_still_writes_its_row(self, tmp_path, problem):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner(problem)
        runner.release.set()

        _start(LogControls(tasks, run=runner), store)
        await asyncio.gather(*tasks)

        ((_, data),) = _rows(tmp_path / 'runs.db')
        assert data['problem'] == problem.value
        assert data['over_budget'] is (problem is TreeProblem.OVER_BUDGET)
        assert data['checks'][0]['status'] == 'ERROR'

    async def test_scenario_48_log_mode_a_cancelled_control_writes_nothing(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()

        _start(LogControls(tasks, run=GatedRunner()), store)
        await asyncio.sleep(0)
        (task,) = tasks
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert _rows(tmp_path / 'runs.db') == []
