"""The arm's eligibility and the detached log-mode control (plans/rotating-merge-test-schedule-prd.md §6.7; K12)."""
from __future__ import annotations

import asyncio
import json
import sqlite3
from unittest.mock import MagicMock

import pytest
from _known_red_fakes import OTHER, ROOT, START, GatedRunner, make_book
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.culprit_scan import TreeProblem
from orchestrator.merge_lane.known_red_arm import (
    MAX_RUNNING_CONTROLS,
    ArmCandidate,
    ArmDecision,
    ArmRefusal,
    KnownRedHandles,
    LogControls,
    arm_decision,
    known_red_status,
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


def _rows(db) -> list[tuple[str | None, dict]]:
    with sqlite3.connect(db) as conn:
        rows = conn.execute("SELECT task_id, data FROM events WHERE event_type = 'control_run' ORDER BY id").fetchall()
    return [(task_id, json.loads(data)) for task_id, data in rows]


def _start(controls, event_store, *, mode=KnownRedMode.LOG, root=ROOT, decision=None) -> bool:
    return controls.start(
        decision or arm_decision(_candidate(root_commit=root)), mode=mode, git_ops=MagicMock(spec=GitOps),
        config=OrchestratorConfig(project_root=event_store.db_path.parent), module_configs={},
        event_store=event_store, root_commit=root, request_id='req-1', task_id='77', budget_secs=600.0,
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

    @pytest.mark.defect('review:12435:0a77e0136539')
    async def test_a_control_past_the_cap_is_not_started_writes_no_row_and_is_counted(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        controls = LogControls(tasks, run=runner, max_running=1)

        assert _start(controls, store) is True
        assert _start(controls, store, root=OTHER) is False
        await asyncio.sleep(0)
        assert [sha for sha, _, _ in runner.calls] == [ROOT]

        runner.release.set()
        await asyncio.gather(*tasks)
        ((_, data),) = _rows(tmp_path / 'runs.db')
        assert data['sha'] == ROOT
        assert data['problem'] is None or TreeProblem(data['problem'])
        assert controls.status() == {'running': 0, 'cap': 1, 'skipped_at_cap': 1}

    async def test_a_start_refused_at_the_cap_without_an_event_store_still_counts(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        controls = LogControls(tasks, run=runner, max_running=1)

        assert _start(controls, store) is True
        assert _start(controls, store, root=OTHER) is False
        assert controls.start(
            arm_decision(_candidate(root_commit='c' * 40)), mode=KnownRedMode.LOG, git_ops=MagicMock(spec=GitOps),
            config=OrchestratorConfig(project_root=tmp_path), module_configs={}, event_store=None,
            root_commit='c' * 40, request_id=None, task_id=None, budget_secs=600.0,
        ) is False
        assert controls.status() == {'running': 1, 'cap': 1, 'skipped_at_cap': 2}

        runner.release.set()
        await asyncio.gather(*tasks)
        assert [data['sha'] for _, data in _rows(tmp_path / 'runs.db')] == [ROOT]

    async def test_the_known_red_status_is_the_books_plus_its_controls(self, tmp_path):
        scene = await make_book(tmp_path)
        controls = LogControls(set(), run=GatedRunner())

        assert known_red_status(KnownRedHandles(scene.book, controls), START) == {
            **scene.book.status(START),
            'controls': {'running': 0, 'cap': MAX_RUNNING_CONTROLS, 'skipped_at_cap': 0},
        }
        assert known_red_status(None, START) is None

    async def test_a_finished_control_frees_its_place_under_the_cap(self, tmp_path):
        store = EventStore(tmp_path / 'runs.db', run_id='t')
        tasks: set[asyncio.Task] = set()
        runner = GatedRunner()
        runner.release.set()
        controls = LogControls(tasks, run=runner, max_running=1)

        assert _start(controls, store) is True
        await asyncio.gather(*tasks)

        assert _start(controls, store, root=OTHER) is True
        await asyncio.gather(*tasks)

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
