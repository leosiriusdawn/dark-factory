"""A verify's test-unit record on its merge_verify, workflow_verify and task_verify_red rows, and what
its sessions' complete reports admit once that row exists, citing it (A8 D1 design decisions 6 and 9;
R2, R3, A8.8 row 9a)."""
from __future__ import annotations

import dataclasses
import logging
from pathlib import Path
from typing import ClassVar
from unittest.mock import AsyncMock

import pytest
from _fake_task_server import FakeTaskServer
from _task_verify_red_scene import (
    FAILING_TEST_FILE,
    SOURCE_FILE,
    TaskVerifyRedScene,
    fix,
    green,
    red,
)
from _task_workflow_scene import scene_git_ops, task_scene_config, task_workflow
from _verify_cache_test_units import NOW, run, rust_unit
from _verify_cache_units import verify_result
from _verify_cache_units_sessions import DEPLOYED, report, shared_path, units_access
from escalation.queue import EscalationQueue
from shared.project_id import project_id_for_root

from orchestrator.artifacts import ReviewAggregation
from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify import VerifyResult
from orchestrator.verify_cache.modes import CacheMode, TestUnitSwitch
from orchestrator.verify_cache.recorder import CacheRecord
from orchestrator.verify_cache.replay import CacheAccess
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units import store as units
from orchestrator.verify_cache.units.dispatch import TestUnitsAccess
from orchestrator.verify_cache.units.evidence import EvidenceFiles
from orchestrator.verify_cache.units.notices import NoticeFiling
from orchestrator.verify_cache.units.pins import TaskRef
from orchestrator.verify_cache.units.verify_record import (
    LegSession,
    NoVerdict,
    OffReason,
    SessionUse,
    TestUnitsRecord,
)
from orchestrator.verify_evidence import (
    Leg,
    VerifySite,
    verify_event_fields,
    workflow_verify_event_data,
)
from orchestrator.verify_runner import MergeVerifySpec, VerifyRunnerPool, build_merge_verify_spec
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

_RUST = docs.TestUnitClass.RUST
_UNIT = rust_unit('beam::cantilever')
_SHARED = rust_unit('beam::plate')
_MERGE_SHA = 'a' * 40
_RUN_ID = 'r'


def _session(
    use: SessionUse, report_: docs.SessionReport | None = None, *, leg: Leg = Leg.TEST,
) -> LegSession:
    return LegSession('alpha', leg, use, None, report_, False, False, False, frozenset())


def _record(*sessions: LegSession, classes: frozenset[docs.TestUnitClass] = frozenset({_RUST})) -> TestUnitsRecord:
    """The record of *sessions*, of a verify that allowed *classes*."""
    return TestUnitsRecord.of(DEPLOYED, sessions, classes=classes)


def _recording() -> TestUnitsRecord:
    """A verify whose test leg reported a recording and whose lint leg was handed no session."""
    return _record(
        _session(SessionUse.REPORTED, report(recordings=(run(_UNIT),))),
        LegSession.off('alpha', Leg.LINT, OffReason.NO_CLASS_ALLOWED),
    )


class TestTheEventField:
    def test_a_result_with_a_record_carries_its_event_fields(self):
        record = _recording()

        assert verify_event_fields(verify_result(test_units=record))['test_unit'] == record.event_fields()

    def test_a_result_without_one_and_no_verdict_carry_none(self):
        assert verify_event_fields(verify_result())['test_unit'] is None
        assert verify_event_fields(None)['test_unit'] is None

    def test_a_workflow_verify_row_carries_it_through(self):
        record = _recording()

        data = workflow_verify_event_data(
            True, tip_sha=_MERGE_SHA, base_sha=None, branch='task/15449',
            result=verify_result(test_units=record, duration_secs=1.0), site=VerifySite.IMPLEMENT, runner='local',
        )

        assert data['test_unit'] == record.event_fields()


class _LocalRunner:
    """A local runner of one fixed verdict."""

    name = 'double'
    is_local: ClassVar[bool] = True

    def __init__(self, result: VerifyResult) -> None:
        self._result = result

    async def health(self) -> bool:
        return True

    async def run_merge_verify(self, merge_sha: str, spec: MergeVerifySpec) -> VerifyResult:
        return self._result


class _RemoteRunner(_LocalRunner):
    """A remote runner of one fixed verdict."""

    is_local: ClassVar[bool] = False


class _FailingStore(units.TestUnitStore):
    async def record_runs(self, *args, **kwargs):
        raise OSError('database is locked')


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id=_RUN_ID)


@pytest.fixture
def access(tmp_path: Path) -> TestUnitsAccess:
    return units_access(tmp_path)


async def _dispatched(
    tmp_path: Path, store: EventStore, access: TestUnitsAccess, result: VerifyResult, *,
    a7_registry: bool = False, local: bool = True,
) -> tuple[VerifyResult, dict]:
    """*result* dispatched through a pool holding *access*, and the merge_verify row it emitted."""
    config = OrchestratorConfig(project_root=tmp_path, verify_cache=VerifyCacheConfig(merge_mode=CacheMode.LOG))
    pool = VerifyRunnerPool(
        [(_LocalRunner if local else _RemoteRunner)(result)], event_store=store, task_id='15449',
        verify_cache_registry=access.registry if a7_registry else None, test_units=access,
    )
    dispatched = await pool.dispatch(_MERGE_SHA, build_merge_verify_spec(config, [], None))
    (row,) = store.fetch_events_by_type(EventType.merge_verify)
    return dispatched, row


def _in_cache(result: VerifyResult) -> VerifyResult:
    """*result* as a verify that joined A7's cache leaves it, with nothing to record."""
    return dataclasses.replace(
        result, cache_record=CacheRecord(role='merge', modes=VerifyCacheConfig(merge_mode=CacheMode.LOG), legs=()),
    )


class TestTheMergeVerifyRow:
    @pytest.mark.asyncio
    async def test_a_local_verifys_row_carries_the_deployed_sha_and_each_sessions_ending(
        self, tmp_path, store, access,
    ):
        _, row = await _dispatched(tmp_path, store, access, verify_result(test_units=_recording()))

        fields = row['data']['test_unit']
        assert fields['deployed_sha'] == DEPLOYED.sha
        assert [(session['leg'], session['ending'], session['reason']) for session in fields['sessions']] == [
            ('test', 'reported', None), ('lint', 'off', 'no_class_allowed'),
        ]


class TestAdmissionAfterTheMergeVerifyRow:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('a7_registry', [False, True], ids=['without_a7', 'with_a7'])
    async def test_a_complete_reports_recordings_cite_the_row_and_the_pools_run(
        self, tmp_path, store, access, a7_registry,
    ):
        result = verify_result(test_units=_recording())

        await _dispatched(tmp_path, store, access, _in_cache(result) if a7_registry else result, a7_registry=a7_registry)

        (row,) = store.fetch_events_by_type(EventType.merge_verify)
        [recording] = (await access.store.recordings([_UNIT]))[_UNIT]
        assert (recording.evidence_event_id, recording.run_id) == (row['id'], _RUN_ID)

    @pytest.mark.asyncio
    async def test_a_recording_of_a_class_the_verify_did_not_allow_is_not_admitted(self, tmp_path, store, access):
        infra_only = _record(
            _session(SessionUse.REPORTED, report(recordings=(run(_UNIT),))),
            classes=frozenset({docs.TestUnitClass.INFRA}),
        )

        await _dispatched(tmp_path, store, access, verify_result(test_units=infra_only))

        assert await access.store.recordings([_UNIT]) == {}

    @pytest.mark.asyncio
    async def test_a_void_reports_shared_path_unit_is_evicted_pinned_and_runs_in_the_next_verify(
        self, tmp_path, store, access,
    ):
        await access.store.record_runs([run(_SHARED)], host='ws-1', evidence_event_id=7, run_id='earlier')
        voided = _record(_session(SessionUse.VOID, report(divergences=(shared_path(_SHARED),))))

        await _dispatched(tmp_path, store, access, verify_result(test_units=voided))

        assert _SHARED not in await access.store.recordings([_SHARED])
        await _pinned_as_a_shared_path(access)

    @pytest.mark.asyncio
    async def test_an_admission_that_raises_leaves_the_verdict_and_the_row_and_is_logged(
        self, tmp_path, store, caplog,
    ):
        failing = units_access(tmp_path, store=_FailingStore(tmp_path / 'verify_cache.db', clock=lambda: NOW))
        result = verify_result(test_units=_recording())

        with caplog.at_level(logging.WARNING):
            dispatched, row = await _dispatched(tmp_path, store, failing, result)

        assert dispatched.passed
        assert row['data']['passed'] is True
        assert row['data']['test_unit'] == _recording().event_fields()
        assert any('database is locked' in message for message in caplog.messages)

    @pytest.mark.asyncio
    async def test_a_remote_result_admits_nothing(self, tmp_path, store, access):
        _, row = await _dispatched(tmp_path, store, access, verify_result(), local=False)

        assert row['data']['test_unit'] is None
        assert await access.store.recordings([_UNIT]) == {}


class TestAnAdmissionWhileAnotherProcessAdmits:
    """Another store over the same file holds the turn, as the offline lane's command would."""

    @pytest.mark.asyncio
    async def test_a_verifys_is_logged_as_not_admitted_and_raises_nothing(self, tmp_path, caplog):
        access = units_access(tmp_path, admission_wait_seconds=0)

        with caplog.at_level(logging.WARNING):
            async with units.TestUnitStore(access.store.path).admitting():
                await access.admit(_recording(), evidence_event_id=7, run_id=_RUN_ID)

        assert await access.store.recordings([_UNIT]) == {}
        assert any('not_admitted event=7' in message for message in caplog.messages)

    @pytest.mark.asyncio
    async def test_one_that_must_not_fail_silently_raises_and_is_admitted_once_it_is_its_turn(self, tmp_path):
        access = units_access(tmp_path, admission_wait_seconds=0)

        async with units.TestUnitStore(access.store.path).admitting():
            with pytest.raises(units.AdmissionBusy):
                await access.admit_or_raise(_recording(), evidence_event_id=7, run_id=_RUN_ID)
        assert await access.store.recordings([_UNIT]) == {}
        await access.admit_or_raise(_recording(), evidence_event_id=8, run_id=_RUN_ID)

        [recording] = (await access.store.recordings([_UNIT]))[_UNIT]
        assert (recording.evidence_event_id, recording.run_id) == (8, _RUN_ID)

    @pytest.mark.asyncio
    async def test_admit_or_raise_keeps_a_divergences_evidence_and_neither_files_nor_tells(self, tmp_path):
        escalations = EscalationQueue(tmp_path / 'escalations')
        tasks = FakeTaskServer()
        voided = _record(_session(SessionUse.VOID, report(divergences=(shared_path(_SHARED),))))
        failing = dataclasses.replace(
            _record(_session(SessionUse.REPORTED, report(canary=docs.CanaryState.DUE))), role='merge', host='runner-1')

        with tasks.serve() as server:
            access = dataclasses.replace(
                units_access(tmp_path, task_server_url=server.url), notices=NoticeFiling(lambda: escalations, 'p'))
            assert access.filing is not None
            for record in (failing, failing, failing, voided):
                await access.admit_or_raise(record, evidence_event_id=7, run_id=_RUN_ID)
            await access.filing.settled()

        assert not tasks.created_tasks()
        [pin] = await access.store.pins()
        assert (pin.subject, pin.task) == (_SHARED, None)
        assert len(EvidenceFiles.of(tmp_path).names()) == 1
        assert len(await access.store.pending_notices()) == 1
        assert not escalations.get_pending()


@pytest.mark.usefixtures('loop_clock_held')
class TestADivergenceIsFiled:
    @pytest.mark.asyncio
    async def test_the_verdict_does_not_wait_for_the_task_its_divergence_files(self, tmp_path, store):
        voided = _record(_session(SessionUse.VOID, report(divergences=(shared_path(_SHARED),))))
        tasks = FakeTaskServer()

        with tasks.serve() as server:
            access = units_access(tmp_path, task_server_url=server.url)
            assert access.filing is not None
            with tasks.holding():
                dispatched, _ = await _dispatched(tmp_path, store, access, verify_result(test_units=voided))
                [pinned] = await access.store.pins()
            await access.filing.settled()

        assert (dispatched.passed, pinned.task) == (True, None)
        [task] = tasks.created_tasks(str(tmp_path))
        assert (task['metadata']['x_finding_run'], _SHARED in task['description']) == (_RUN_ID, True)
        [filed] = await access.store.pins()
        assert filed.task == TaskRef(project_id_for_root(tmp_path), int(task['id']))

    @pytest.mark.asyncio
    async def test_the_next_verify_files_what_an_earlier_one_could_not(self, tmp_path, store):
        voided = _record(_session(SessionUse.VOID, report(divergences=(shared_path(_SHARED),))))
        clean = _record(_session(SessionUse.REPORTED, report(recordings=(run(_UNIT),))))
        tasks = FakeTaskServer()
        tasks.refuse_next('submit_task')

        with tasks.serve() as server:
            access = units_access(tmp_path, task_server_url=server.url)
            assert access.filing is not None
            for record in (voided, clean):
                await access.admit(record, evidence_event_id=7, run_id=_RUN_ID)
                await access.filing.settled()

        assert len(tasks.created_tasks()) == 1
        [pin] = await access.store.pins()
        assert pin.task is not None


async def _pinned_as_a_shared_path(access: TestUnitsAccess) -> None:
    """Asserts that _SHARED is pinned for its shared path, and that a session the next verify is handed
    names it, so it runs there and cannot void that verify too."""
    [pin] = await access.store.pins()
    assert (pin.subject, pin.divergence) == (_SHARED, docs.DivergenceKind.SHARED_PATH)
    config = VerifyCacheConfig(units_rust=TestUnitSwitch.AUTO)
    prepared = access.prepare_verify(
        config, role='task', worktree=Path('/work/tree'), dispatch_reason=None, retry=False, environ={},
    )
    async with prepared as sessions, sessions.session(
        'alpha', Leg.TEST, leg_env={}, first_of_leg=True, timeout=None,
    ) as handed:
        session = docs.load_session((Path(handed.exports[docs.SESSION_VARIABLE]) / journal.SESSION_FILE).read_bytes())
    assert session.pinned_units == {_SHARED}


class TestAdmissionAfterTheWorkflowVerifyRow:
    @pytest.mark.asyncio
    async def test_a_task_verifys_recordings_cite_its_workflow_verify_row(self, tmp_path, monkeypatch, access):
        config = task_scene_config(tmp_path)
        store = EventStore(tmp_path / 'events.db', run_id=_RUN_ID)
        verify_cache = CacheAccess(registry=None, orchestrator_code='c' * 40, units=access)
        workflow = await task_workflow(
            config, scene_git_ops(config), store, monkeypatch, verify_cache=verify_cache,
        )
        monkeypatch.setattr(workflow, '_review', AsyncMock(return_value=ReviewAggregation(
            has_blocking_issues=False, blocking_issues=[], suggestions=[], reviews={'analyst': {}},
        )))
        monkeypatch.setattr(
            'orchestrator.workflow.run_scoped_verification',
            AsyncMock(return_value=verify_result(test_units=_recording(), duration_secs=1.0)),
        )

        assert await workflow._execute_verify_review_loop() == WorkflowOutcome.DONE

        [row] = store.fetch_events_by_type(EventType.workflow_verify)
        assert row['data']['test_unit'] == _recording().event_fields()
        [recording] = (await access.store.recordings([_UNIT]))[_UNIT]
        assert (recording.evidence_event_id, recording.run_id) == (row['id'], _RUN_ID)


@pytest.mark.defect('review:15449:850a11b58c36')
class TestAdmissionAfterTheTaskVerifyRedRow:
    """An implement-phase red writes no workflow_verify row, so its own row is what its recordings cite."""

    @staticmethod
    async def _red_then_fixed(
        tmp_path: Path, access: TestUnitsAccess, record: TestUnitsRecord, *, refuse_emit: EventType | None = None,
    ) -> TaskVerifyRedScene:
        """The scene after a red verify that left *record*, one debugger fix, and a green."""
        scene = TaskVerifyRedScene(
            tmp_path, verify_cache=CacheAccess(registry=None, orchestrator_code='c' * 40, units=access),
        )
        done = await scene.dispatch(
            [red([f'{FAILING_TEST_FILE}::test_app'], test_units=record), green()],
            [fix({SOURCE_FILE: 'fixed\n'})],
            refuse_emit=refuse_emit,
        )
        assert done.outcome is WorkflowOutcome.DONE
        return scene

    @pytest.mark.asyncio
    async def test_a_red_verifys_recordings_cite_its_red_row_which_says_how_its_sessions_ended(
        self, tmp_path, access,
    ):
        scene = await self._red_then_fixed(tmp_path, access, _recording())

        [row] = scene.reds()
        assert row.data['test_unit'] == _recording().event_fields()
        [recording] = (await access.store.recordings([_UNIT]))[_UNIT]
        assert (recording.evidence_event_id, recording.run_id) == (row.id, row.run_id)

    @pytest.mark.asyncio
    async def test_a_void_verify_whose_second_run_is_red_evicts_and_pins_its_shared_path_unit(self, tmp_path, access):
        await access.store.record_runs([run(_SHARED)], host='ws-1', evidence_event_id=7, run_id='earlier')
        voided = _record(_session(SessionUse.VOID, report(divergences=(shared_path(_SHARED),))))

        scene = await self._red_then_fixed(tmp_path, access, voided.settled(NoVerdict.VOID).second_ran())

        assert _SHARED not in await access.store.recordings([_SHARED])
        await _pinned_as_a_shared_path(access)
        [row] = scene.reds()
        assert (row.data['test_unit']['no_verdict'], row.data['test_unit']['second_run']) == ('void', True)

    @pytest.mark.asyncio
    async def test_a_red_whose_row_is_refused_admits_nothing(self, tmp_path, access):
        scene = await self._red_then_fixed(
            tmp_path, access, _recording(), refuse_emit=EventType.task_verify_red,
        )

        assert scene.reds() == []
        assert await access.store.recordings([_UNIT]) == {}
