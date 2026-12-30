"""Mode ``log`` in the lane: a red verify the arm would take starts a detached root control (PRD §7 row 48).

plans/rotating-merge-test-schedule-prd.md §6.7: nothing is armed, covered or released, the red's
outcome is today's, and no verify host is held for the control (K12). Driven through
``verify_failure_outcome.py::red_verify_outcome`` and a running lane (``_batch_state_scene.py``).
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _batch_state_scene import deep_scene, running, task_request
from _known_red_fakes import GatedRunner, make_book
from _merge_lane_fakes import FakeVerifier, TreeKeyedVerifier, passes
from _orch_helpers import make_placeholder_future, wait_responsive
from _poll_responsive import poll_responsive
from _scan_scene import T, holding, red_of
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.known_red_arm import KnownRedHandles, LogControls
from orchestrator.merge_lane.main_health_probe import MainHealthProbeHandles
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.merge_lane.verify_failure_outcome import (
    DryRunInvestigationHandles,
    RedVerifyContext,
    red_verify_outcome,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

pytestmark = pytest.mark.asyncio

ROOT = 'c' * 40
TEST_ID = 'tests/test_x.py::test_y'
_CHECK = Check(CheckKind.TEST, None, TEST_ID)
_RED = VerifyResult(
    passed=False, test_output=f'FAILED {TEST_ID}', lint_output='', type_output='', summary='pytest failed',
    cause_hint='AssertionError: 1 != 2', category='test_failure',
    failing_test_ids=[TEST_ID], failing_test_ids_by_module={'pkg': [TEST_ID]},
    units=(VerifyUnit(module_leg_name('pkg', Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
)
_FACTS = VerdictFacts(
    evidence=Evidence.RED, no_evidence=None,
    failing=FailingChecks(checks=(_CHECK,), complete=True, blocker=None), duration_secs=3.0, host='local',
)


def _control_rows(db: Path) -> list[tuple[str | None, dict]]:
    with sqlite3.connect(db) as conn:
        rows = conn.execute("SELECT task_id, data FROM events WHERE event_type = 'control_run' ORDER BY id").fetchall()
    return [(task_id, json.loads(data)) for task_id, data in rows]


async def _row_written(db: Path) -> list[tuple[str | None, dict]]:
    """The control_run rows once one is written; the write runs on a worker thread after the runner returns."""
    return await poll_responsive(lambda: _control_rows(db), label=f'a control_run row in {db}')


class _Scene:
    def __init__(self, tmp_path: Path, book, mode: KnownRedMode) -> None:
        config = OrchestratorConfig(
            project_root=tmp_path, max_concurrent_tasks=1, escalate_preexisting_main_break=True,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
            merge_known_red=MergeKnownRedConfig(mode=mode),
        )
        worktree = tmp_path / 'task-wt'
        worktree.mkdir(exist_ok=True)
        self.req = MergeRequest(
            task_id='77', branch=QueuedBranch.parse('task/77', 'task/'), worktree=worktree, pre_rebased=False,
            task_files=None, module_configs=[], config=config, result=make_placeholder_future(), lane='normal',
        )
        self.git_ops = MagicMock(spec=GitOps)
        self.git_ops.get_main_sha = AsyncMock(return_value='')
        self.verifier = FakeVerifier()
        self.dry_runs = DryRunInvestigationHandles(scheduler=object())
        self.probes = MainHealthProbeHandles()
        self.db = tmp_path / 'events.db'
        self.events = EventStore(self.db, run_id='lane')
        self.tasks: set[asyncio.Task] = set()
        self.runner = GatedRunner()
        self.book = book

    def context(self, *, own_members: int = 1, with_book: bool = True) -> RedVerifyContext:
        handles = KnownRedHandles(self.book, LogControls(self.tasks, run=self.runner)) if with_book else None
        return RedVerifyContext(
            git_ops=self.git_ops, req=self.req, verifier=self.verifier, timeouts={}, max_timeouts=3,
            event_store=self.events, escalation_queue=None, dry_run_handles=self.dry_runs,
            main_health_probe_handles=self.probes, merge_base_sha=None, main_sha=None, merge_sha=None,
            origin_is_local=True,
            own_members=own_members, root_commit=ROOT, known_red=handles, facts=_FACTS,
        )

    def spawned(self) -> set[asyncio.Task]:
        return self.dry_runs.background_tasks | self.probes.background_tasks | self.tasks


@pytest_asyncio.fixture
async def scenes(tmp_path: Path) -> AsyncIterator[dict[KnownRedMode, _Scene]]:
    book = (await make_book(tmp_path / 'book')).book
    built = {}
    for mode in KnownRedMode:
        (tmp_path / mode.value).mkdir()
        built[mode] = _Scene(tmp_path / mode.value, book, mode)
    yield built
    for scene in built.values():
        scene.runner.release.set()
        for task in scene.spawned():
            task.cancel()
        await asyncio.gather(*(t for s in built.values() for t in s.spawned()), return_exceptions=True)


def _shape(outcome) -> tuple:
    return outcome.status, outcome.reason, outcome.block_category


class TestScenario48RedOutcome:
    async def test_scenario_48_red_outcome_log_starts_a_control_and_changes_nothing(self, scenes):
        log, off = scenes[KnownRedMode.LOG], scenes[KnownRedMode.OFF]

        logged = await red_verify_outcome(_RED, log.context())
        today = await red_verify_outcome(_RED, off.context())
        bare = await red_verify_outcome(_RED, off.context(with_book=False))

        assert _shape(logged) == _shape(today) == _shape(bare)
        await wait_responsive(log.runner.entered.wait(), label='the log-mode control run to start')
        assert log.runner.calls == [(ROOT, (FileCheck(_CHECK, 'pkg/tests/test_x.py'),), 600.0)]
        assert off.runner.calls == []
        assert _control_rows(log.db) == []

        log.runner.release.set()
        await asyncio.gather(*log.tasks)

        ((task_id, data),) = _control_rows(log.db)
        assert (task_id, data['mode'], data['sha'], data['armed']) == ('77', 'log', ROOT, 0)
        assert log.book.open() == ()

    async def test_scenario_48_red_outcome_a_control_that_cannot_start_leaves_the_outcome_as_today(self, scenes):
        log, off = scenes[KnownRedMode.LOG], scenes[KnownRedMode.OFF]
        controls = MagicMock(spec=LogControls)
        controls.start.side_effect = RuntimeError('the control could not start')
        context = dataclasses.replace(log.context(), known_red=KnownRedHandles(log.book, controls))

        broken = await red_verify_outcome(_RED, context)
        today = await red_verify_outcome(_RED, off.context())

        assert _shape(broken) == _shape(today)
        controls.start.assert_called_once()

    async def test_scenario_48_red_outcome_on_awaits_its_control_instead_of_detaching_it(self, scenes):
        on = scenes[KnownRedMode.ON]
        on.runner.release.set()

        await red_verify_outcome(_RED, on.context())

        assert on.tasks == set()
        ((_, data),) = _control_rows(on.db)
        assert (data['mode'], data['detached']) == ('on', False)

    async def test_scenario_48_red_outcome_a_scanned_batch_owner_starts_nothing(self, scenes):
        log = scenes[KnownRedMode.LOG]

        await red_verify_outcome(_RED, dataclasses.replace(log.context(own_members=2), will_be_scanned=True))

        assert log.tasks == set()
        assert log.runner.calls == []


def _log_scene(tmp_path: Path):
    return deep_scene(tmp_path, chain_cap=1, merge_known_red=MergeKnownRedConfig(mode=KnownRedMode.LOG))


@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario48Lane:
    async def test_scenario_48_lane_a_red_in_flight_verify_starts_one_control_on_its_root(self, tmp_path):
        scene = _log_scene(tmp_path / 'known')
        book = (await make_book(tmp_path / 'book', mode='log')).book
        runner = GatedRunner()
        request = await task_request(scene, 'R')
        root = await scene.git_ops.get_main_sha()
        verifier = TreeKeyedVerifier(red_of(T, where=holding('R')))

        async with running(scene, verifier, known_red_book=book, root_control_run=runner) as run:
            run.put(request)
            outcome = await run.run.outcome(request)
            await wait_responsive(runner.entered.wait(), label='the lane control run to start')
            snapshot = run.lane.snapshot()
            runner.release.set()
            rows = await _row_written(scene.events_db)

        plain = _log_scene(tmp_path / 'plain')
        plain_request = await task_request(plain, 'R')
        async with running(plain, TreeKeyedVerifier(red_of(T, where=holding('R')))) as run:
            run.put(plain_request)
            plain_outcome = await run.run.outcome(plain_request)

        assert (outcome.status, outcome.block_category) == (plain_outcome.status, plain_outcome.block_category)
        assert outcome.status == 'blocked'
        ((sha, checks, _),) = runner.calls
        assert sha == root
        assert checks == (FileCheck(Check(CheckKind.TEST, None, T), f'orchestrator/{T.split("::")[0]}'),)
        assert snapshot['verify_in_progress'] is None
        assert snapshot['known_red']['mode'] == 'log'
        ((task_id, data),) = rows
        assert (task_id, data['request_id'], data['sha']) == ('R', request.request_id, root)
        assert book.open() == ()

    async def test_scenario_48_lane_a_green_verify_starts_nothing(self, tmp_path):
        scene = _log_scene(tmp_path / 'known')
        book = (await make_book(tmp_path / 'book')).book
        runner = GatedRunner()
        request = await task_request(scene, 'G')

        async with running(scene, TreeKeyedVerifier(lambda files: passes().result),
                           known_red_book=book, root_control_run=runner) as run:
            run.put(request)
            outcome = await run.run.outcome(request)

        assert outcome.status == 'done'
        assert runner.calls == []

    async def test_a_lane_without_a_book_reports_no_known_red_block(self, tmp_path):
        scene = _log_scene(tmp_path)

        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            assert run.lane.snapshot()['known_red'] is None
