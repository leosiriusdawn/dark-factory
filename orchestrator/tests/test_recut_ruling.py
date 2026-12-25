"""The re-cut ruling marker contract (orchestrator.recut_ruling), task 3154."""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from shared.early_start_mark import EARLY_START_METADATA_KEY, early_start_mark, has_early_start_mark

from orchestrator.queued_work_launch import first_enqueued_at
from orchestrator.recut_ruling import (
    RECUT_EXECUTED_KEY,
    RECUT_RULING_KEY,
    GateVerdict,
    ParkedIncarnation,
    RecutRuling,
    RecutRulingUnreadable,
    RecutRulingViolation,
    RecutState,
    RecutSupersession,
    built_on_dependency_ruling,
    carries_recut_ruling,
    enforce_recut_ruling,
    execution_record,
    issue_ruling,
    issued_ruling_was_dropped,
    read_recut_ruling,
    reassert_ruling,
    recut_supersession,
    ruling_patch,
    ruling_to_enforce,
    with_ruling,
)
from orchestrator.task_write import MetadataWriteFailed

RULING_ID = 'esc-2896-3/D11-A'
RULED_AT = '2026-08-30T00:00:00Z'
RULING = RecutRuling(ruling_id=RULING_ID, ruled_at=datetime(2026, 8, 30, tzinfo=UTC))
EXECUTED_AT = datetime(2026, 9, 1, 12, 30, tzinfo=UTC)
PARKED = ParkedIncarnation(
    parked_branch='task/2896-20260901T123000Z',
    parked_tip='a' * 40,
    quarantined_worktree='/pool/.worktrees-quarantine/2896-20260901T123000Z',
    relocated_meta_roots=('/pool/.task-meta/_lane-3',),
)


def _task(metadata: Any = None) -> dict[str, Any]:
    task: dict[str, Any] = {'id': '2896'}
    if metadata is not None:
        task['metadata'] = metadata
    return task


def _ruled(**extra: Any) -> dict[str, Any]:
    return {
        RECUT_RULING_KEY: {'ruling_id': RULING_ID, 'ruled_at': RULED_AT},
        **extra,
    }


class TestCarriesRecutRuling:
    def test_no_metadata_is_not_carried(self):
        assert carries_recut_ruling(_task()) is False

    def test_metadata_without_key_is_not_carried(self):
        assert carries_recut_ruling(_task({'files': ['a.py']})) is False

    @pytest.mark.parametrize('value', [
        {'ruling_id': RULING_ID, 'ruled_at': RULED_AT}, 'garbage', None, 7,
    ])
    def test_key_presence_carries_any_value(self, value: object):
        assert carries_recut_ruling(_task({RECUT_RULING_KEY: value})) is True

    def test_json_string_metadata_is_read(self):
        assert carries_recut_ruling(_task(json.dumps(_ruled()))) is True

    def test_unreadable_blob_is_carried_so_the_gate_can_skip_loudly(self):
        assert carries_recut_ruling(_task('not json')) is True


class TestReadRecutRuling:
    def test_absent_is_silent(self, caplog: pytest.LogCaptureFixture):
        with caplog.at_level(logging.WARNING, logger='orchestrator.recut_ruling'):
            reading = read_recut_ruling(_task({'files': []}))
        assert reading.state is RecutState.ABSENT
        assert reading.ruling is None
        assert caplog.records == []

    def test_unreadable_blob_skips_with_warning(self, caplog: pytest.LogCaptureFixture):
        with caplog.at_level(logging.WARNING, logger='orchestrator.recut_ruling'):
            reading = read_recut_ruling(_task('not json'))
        assert reading.state is RecutState.SKIP
        assert '2896' in caplog.text
        assert 'no ruling was read' in caplog.text

    @pytest.mark.parametrize('metadata', [_ruled(), json.dumps(_ruled())],
                             ids=['dict', 'json-string'])
    def test_pending(self, metadata: object):
        reading = read_recut_ruling(_task(metadata))
        assert reading.state is RecutState.PENDING
        assert reading.ruling == RULING

    @pytest.mark.parametrize('ruled_at', ['2026-08-30T00:00:00', '2026-08-30'],
                             ids=['naive-is-utc', 'date-only'])
    def test_ruled_at_shapes(self, ruled_at: str):
        reading = read_recut_ruling(
            _task({RECUT_RULING_KEY: {'ruling_id': RULING_ID, 'ruled_at': ruled_at}})
        )
        assert reading.state is RecutState.PENDING
        assert reading.ruling == RULING

    def test_satisfied_by_matching_execution_record(self):
        reading = read_recut_ruling(
            _task(_ruled(**{RECUT_EXECUTED_KEY: {'ruling_id': RULING_ID}}))
        )
        assert reading.state is RecutState.SATISFIED
        assert reading.ruling == RULING

    def test_newer_ruling_is_pending_again(self):
        reading = read_recut_ruling(
            _task(_ruled(**{RECUT_EXECUTED_KEY: {'ruling_id': 'esc-2896-1/OLD'}}))
        )
        assert reading.state is RecutState.PENDING

    @pytest.mark.parametrize(('metadata', 'field'), [
        pytest.param({RECUT_RULING_KEY: 'esc-2896-3'}, RECUT_RULING_KEY, id='non-dict'),
        pytest.param({RECUT_RULING_KEY: {'ruled_at': RULED_AT}}, 'ruling_id',
                     id='missing-ruling-id'),
        pytest.param({RECUT_RULING_KEY: {'ruling_id': '  ', 'ruled_at': RULED_AT}},
                     'ruling_id', id='blank-ruling-id'),
        pytest.param({RECUT_RULING_KEY: {'ruling_id': 3, 'ruled_at': RULED_AT}},
                     'ruling_id', id='non-str-ruling-id'),
        pytest.param({RECUT_RULING_KEY: {'ruling_id': RULING_ID}}, 'ruled_at',
                     id='missing-ruled-at'),
        pytest.param({RECUT_RULING_KEY: {'ruling_id': RULING_ID, 'ruled_at': 'last week'}},
                     'ruled_at', id='unparseable-ruled-at'),
        pytest.param(_ruled(**{RECUT_EXECUTED_KEY: 'done'}), RECUT_EXECUTED_KEY,
                     id='non-dict-executed'),
        pytest.param(_ruled(**{RECUT_EXECUTED_KEY: {'executed_at': RULED_AT}}),
                     RECUT_EXECUTED_KEY, id='executed-without-ruling-id'),
        pytest.param(_ruled(**{RECUT_EXECUTED_KEY: {'ruling_id': 9}}),
                     RECUT_EXECUTED_KEY, id='executed-non-str-ruling-id'),
    ])
    def test_malformed_names_the_field(self, metadata: dict[str, Any], field: str):
        reading = read_recut_ruling(_task(metadata))
        assert reading.state is RecutState.MALFORMED
        assert field in reading.problem


class TestRulingToEnforce:
    def test_pending_returns_the_ruling(self):
        assert ruling_to_enforce(_task(_ruled())) == RULING

    @pytest.mark.parametrize('metadata', [
        pytest.param(None, id='absent'),
        pytest.param(_ruled(**{RECUT_EXECUTED_KEY: {'ruling_id': RULING_ID}}),
                     id='satisfied'),
        pytest.param('not json', id='skip'),
    ])
    def test_nothing_to_enforce(self, metadata: object):
        assert ruling_to_enforce(_task(metadata)) is None

    def test_malformed_raises(self):
        with pytest.raises(RecutRulingUnreadable, match='ruled_at'):
            ruling_to_enforce(_task({RECUT_RULING_KEY: {'ruling_id': RULING_ID}}))


class TestExecutionRecord:
    @pytest.mark.parametrize('parked', [PARKED, None], ids=['parked', 'nothing-parked'])
    def test_record_satisfies_the_ruling(self, parked: ParkedIncarnation | None):
        record = execution_record(RULING, parked, EXECUTED_AT)
        metadata = json.loads(json.dumps({**_ruled(), RECUT_EXECUTED_KEY: record}))
        assert read_recut_ruling(_task(metadata)).state is RecutState.SATISFIED

    def test_record_fields(self):
        record = execution_record(RULING, PARKED, EXECUTED_AT)
        assert record == {
            'ruling_id': RULING_ID,
            'ruled_at': RULING.ruled_at.isoformat(),
            'executed_at': EXECUTED_AT.isoformat(),
            'parked_branch': PARKED.parked_branch,
            'parked_tip': PARKED.parked_tip,
            'quarantined_worktree': PARKED.quarantined_worktree,
            'relocated_meta_roots': list(PARKED.relocated_meta_roots),
        }

    def test_record_with_nothing_parked(self):
        record = execution_record(RULING, None, EXECUTED_AT)
        assert record['parked_branch'] is None
        assert record['parked_tip'] is None
        assert record['quarantined_worktree'] is None
        assert record['relocated_meta_roots'] == []


class TestRecutRulingViolation:
    def test_is_a_runtime_error_naming_ruling_and_evidence(self):
        evidence = ('branch task/2896 exists', 'lane _lane-3 holds task/2896')
        err = RecutRulingViolation(RULING, evidence)
        assert isinstance(err, RuntimeError)
        assert err.ruling == RULING
        assert err.evidence == evidence
        text = str(err)
        assert RULING_ID in text
        assert RULING.ruled_at.isoformat() in text
        for item in evidence:
            assert item in text


class _RecordingOps:
    """A PriorIncarnationOps that records each call into a shared list."""

    def __init__(
        self,
        calls: list[tuple[Any, ...]],
        *,
        parked: ParkedIncarnation | None = PARKED,
        park_error: Exception | None = None,
        evidence: tuple[str, ...] = (),
    ) -> None:
        self.calls = calls
        self.parked = parked
        self.park_error = park_error
        self.evidence = evidence

    async def park_prior_incarnation(
        self, branch_name: str, *, reason: str,
    ) -> ParkedIncarnation | None:
        self.calls.append(('park', branch_name, reason))
        if self.park_error is not None:
            raise self.park_error
        return self.parked

    async def prior_incarnation_evidence(self, branch_name: str) -> tuple[str, ...]:
        self.calls.append(('evidence', branch_name))
        return self.evidence


def _refusal() -> MetadataWriteFailed:
    """The raise ``Scheduler.update_task`` makes when the task store refuses the write."""
    return MetadataWriteFailed.refused(
        '5516', {'error': 'refused', 'error_type': 'LockCharterViolation'},
    )


def _persist(
    calls: list[tuple[Any, ...]], *, error: Exception | None = None,
) -> AsyncMock:
    async def _record(patch: dict[str, Any]) -> None:
        calls.append(('persist', patch))
        if error is not None:
            raise error

    return AsyncMock(side_effect=_record)


@pytest.mark.asyncio
class TestEnforceRecutRuling:
    @pytest.mark.parametrize('metadata', [
        pytest.param(None, id='absent'),
        pytest.param('not json', id='skip'),
        pytest.param(_ruled(**{RECUT_EXECUTED_KEY: {'ruling_id': RULING_ID}}),
                     id='satisfied'),
    ])
    async def test_nothing_to_execute_proceeds(self, metadata: object):
        calls: list[tuple[Any, ...]] = []
        result = await enforce_recut_ruling(
            _task(metadata), ops=_RecordingOps(calls), persist=_persist(calls),
            now=EXECUTED_AT,
        )
        assert result.verdict is GateVerdict.PROCEED
        assert calls == []

    async def test_malformed_refuses_without_touching_anything(self):
        calls: list[tuple[Any, ...]] = []
        result = await enforce_recut_ruling(
            _task({RECUT_RULING_KEY: {'ruling_id': RULING_ID}}),
            ops=_RecordingOps(calls), persist=_persist(calls), now=EXECUTED_AT,
        )
        assert result.verdict is GateVerdict.REFUSED and result.refused
        assert 'ruled_at' in result.reason
        assert calls == []

    async def test_pending_parks_then_verifies_then_persists(self):
        calls: list[tuple[Any, ...]] = []
        result = await enforce_recut_ruling(
            _task(_ruled()), ops=_RecordingOps(calls), persist=_persist(calls),
            now=EXECUTED_AT,
        )
        record = execution_record(RULING, PARKED, EXECUTED_AT)
        assert [call[0] for call in calls] == ['park', 'evidence', 'persist']
        assert calls[0][1] == '2896' and RULING_ID in calls[0][2]
        assert calls[1] == ('evidence', '2896')
        assert calls[2] == ('persist', {RECUT_EXECUTED_KEY: record})
        merged = _task({**_ruled(), **calls[2][1]})
        assert read_recut_ruling(merged).state is RecutState.SATISFIED
        assert result.verdict is GateVerdict.EXECUTED and result.executed
        assert result.parked == PARKED
        assert result.ruling == RULING

    async def test_integer_task_id_is_the_bare_branch_name(self):
        calls: list[tuple[Any, ...]] = []
        await enforce_recut_ruling(
            {'id': 2896, 'metadata': _ruled()}, ops=_RecordingOps(calls),
            persist=_persist(calls), now=EXECUTED_AT,
        )
        assert calls[0][1] == '2896'

    async def test_nothing_parked_still_records_execution(self):
        calls: list[tuple[Any, ...]] = []
        result = await enforce_recut_ruling(
            _task(_ruled()), ops=_RecordingOps(calls, parked=None),
            persist=_persist(calls), now=EXECUTED_AT,
        )
        assert calls[-1] == (
            'persist', {RECUT_EXECUTED_KEY: execution_record(RULING, None, EXECUTED_AT)},
        )
        assert result.verdict is GateVerdict.EXECUTED
        assert result.parked is None

    async def test_park_failure_refuses_and_records_nothing(self):
        calls: list[tuple[Any, ...]] = []
        result = await enforce_recut_ruling(
            _task(_ruled()),
            ops=_RecordingOps(calls, park_error=RuntimeError('worktree move failed')),
            persist=_persist(calls), now=EXECUTED_AT,
        )
        assert result.verdict is GateVerdict.REFUSED
        assert RULING_ID in result.reason and 'worktree move failed' in result.reason
        assert [call[0] for call in calls] == ['park']

    async def test_surviving_evidence_refuses_and_records_nothing(self):
        calls: list[tuple[Any, ...]] = []
        evidence = ('branch task/2896 exists at abc', 'lane /pool/_lane-1 is assigned to 2896')
        result = await enforce_recut_ruling(
            _task(_ruled()), ops=_RecordingOps(calls, evidence=evidence),
            persist=_persist(calls), now=EXECUTED_AT,
        )
        assert result.verdict is GateVerdict.REFUSED
        for item in evidence:
            assert item in result.reason
        assert [call[0] for call in calls] == ['park', 'evidence']

    @pytest.mark.parametrize('error', [
        pytest.param(_refusal(), id='refused'),
        pytest.param(RuntimeError('store down'), id='raises'),
    ])
    async def test_persist_failure_refuses_naming_the_parked_ref(self, error: Exception):
        calls: list[tuple[Any, ...]] = []
        gate = await enforce_recut_ruling(
            _task(_ruled()), ops=_RecordingOps(calls),
            persist=_persist(calls, error=error), now=EXECUTED_AT,
        )
        assert gate.verdict is GateVerdict.REFUSED
        assert PARKED.parked_branch is not None
        assert PARKED.parked_branch in gate.reason
        assert 're-dispatch is safe' in gate.reason


ISSUED = RecutRuling(ruling_id='esc-5516-3', ruled_at=datetime(2026, 10, 30, 9, 15, tzinfo=UTC))
OLDER = RecutRuling(ruling_id='esc-5516-1', ruled_at=datetime(2026, 10, 1, tzinfo=UTC))
NEWER = RecutRuling(ruling_id='esc-5516-9', ruled_at=datetime(2026, 10, 31, tzinfo=UTC))


class TestRulingPatch:
    def test_patch_reads_back_as_the_pending_ruling(self):
        patch = ruling_patch(ISSUED)
        assert list(patch) == [RECUT_RULING_KEY]
        task = {'id': '5516', 'metadata': patch}
        reading = read_recut_ruling(task)
        assert reading.state is RecutState.PENDING
        assert reading.ruling == ISSUED
        assert reading.ruling is not None and reading.ruling.ruled_at.tzinfo is not None
        assert ruling_to_enforce(task) == ISSUED

    def test_patch_survives_json_round_trip(self):
        metadata = json.loads(json.dumps(ruling_patch(ISSUED)))
        assert ruling_to_enforce({'id': '5516', 'metadata': metadata}) == ISSUED

    def test_execution_record_satisfies_the_issued_ruling(self):
        metadata = {
            **ruling_patch(ISSUED),
            RECUT_EXECUTED_KEY: execution_record(ISSUED, None, EXECUTED_AT),
        }
        task = {'id': '5516', 'metadata': metadata}
        assert read_recut_ruling(task).state is RecutState.SATISFIED
        assert ruling_to_enforce(task) is None

    def test_newer_issued_ruling_over_an_older_execution_is_pending(self):
        metadata = {
            RECUT_EXECUTED_KEY: execution_record(OLDER, PARKED, EXECUTED_AT),
            **ruling_patch(ISSUED),
        }
        task = {'id': '5516', 'metadata': metadata}
        assert read_recut_ruling(task).state is RecutState.PENDING
        assert ruling_to_enforce(task) == ISSUED


@pytest.mark.asyncio
class TestIssueRuling:
    async def test_durable_write_returns_none(self):
        persist = AsyncMock(return_value=None)
        assert await issue_ruling(ISSUED, persist=persist) is None
        persist.assert_awaited_once_with(ruling_patch(ISSUED))

    async def test_store_refusing_returns_a_reason_naming_the_refusal(self):
        failure = await issue_ruling(ISSUED, persist=AsyncMock(side_effect=_refusal()))
        assert isinstance(failure, str)
        assert 'LockCharterViolation' in failure

    async def test_store_raising_returns_a_reason_naming_the_exception(self):
        failure = await issue_ruling(
            ISSUED, persist=AsyncMock(side_effect=RuntimeError('store down')),
        )
        assert isinstance(failure, str)
        assert 'store down' in failure


class TestIssuedRulingWasDropped:
    def test_ruling_still_carried_is_not_dropped(self):
        assert not issued_ruling_was_dropped({'metadata': ruling_patch(ISSUED)}, ISSUED)

    def test_ruling_gone_without_its_execution_is_dropped(self):
        assert issued_ruling_was_dropped({'metadata': {'files': ['a.py']}}, ISSUED)

    def test_ruling_gone_after_its_execution_is_not_dropped(self):
        metadata = {RECUT_EXECUTED_KEY: execution_record(ISSUED, PARKED, EXECUTED_AT)}
        assert not issued_ruling_was_dropped({'metadata': metadata}, ISSUED)

    def test_ruling_gone_after_an_older_execution_is_dropped(self):
        metadata = {RECUT_EXECUTED_KEY: execution_record(OLDER, PARKED, EXECUTED_AT)}
        assert issued_ruling_was_dropped({'metadata': metadata}, ISSUED)

    def test_a_newer_ruling_in_its_place_is_not_dropped(self):
        assert not issued_ruling_was_dropped({'metadata': ruling_patch(NEWER)}, ISSUED)

    def test_a_newer_executed_ruling_in_its_place_is_not_dropped(self):
        metadata = {
            **ruling_patch(NEWER),
            RECUT_EXECUTED_KEY: execution_record(NEWER, PARKED, EXECUTED_AT),
        }
        assert not issued_ruling_was_dropped({'metadata': metadata}, ISSUED)

    def test_an_older_pending_ruling_in_its_place_is_dropped(self):
        assert issued_ruling_was_dropped({'metadata': ruling_patch(OLDER)}, ISSUED)

    def test_an_older_executed_ruling_in_its_place_is_dropped(self):
        metadata = {
            **ruling_patch(OLDER),
            RECUT_EXECUTED_KEY: execution_record(OLDER, PARKED, EXECUTED_AT),
        }
        assert issued_ruling_was_dropped({'metadata': metadata}, ISSUED)

    def test_a_malformed_ruling_in_its_place_is_left_to_the_gate(self):
        metadata = {RECUT_RULING_KEY: {'ruling_id': 'esc-5516-1'}}
        assert not issued_ruling_was_dropped({'metadata': metadata}, ISSUED)

    def test_unreadable_metadata_is_not_read_as_dropped(self):
        assert not issued_ruling_was_dropped({'metadata': 'not-json{'}, ISSUED)


@pytest.mark.asyncio
class TestReassertRuling:
    async def test_a_carried_ruling_is_not_rewritten(self):
        persist = AsyncMock(return_value=None)
        task = {'id': '5516', 'metadata': ruling_patch(ISSUED)}
        assert await reassert_ruling(task, ISSUED, persist=persist) is None
        persist.assert_not_awaited()

    async def test_an_older_ruling_restored_in_its_place_is_overwritten(self):
        persist = AsyncMock(return_value=None)
        metadata = {
            **ruling_patch(OLDER),
            RECUT_EXECUTED_KEY: execution_record(OLDER, PARKED, EXECUTED_AT),
        }
        task = {'id': '5516', 'metadata': metadata}
        assert await reassert_ruling(task, ISSUED, persist=persist) is None
        persist.assert_awaited_once_with(ruling_patch(ISSUED))

    async def test_a_failed_re_issue_returns_the_reason(self):
        persist = AsyncMock(side_effect=_refusal())
        task = {'id': '5516', 'metadata': {}}
        failure = await reassert_ruling(task, ISSUED, persist=persist)
        assert isinstance(failure, str)
        assert 'LockCharterViolation' in failure


class TestRecutSupersession:
    @pytest.mark.parametrize('task', [
        {'id': '2896'},
        {'id': '2896', 'metadata': None},
        {'id': '2896', 'metadata': _ruled()},
    ], ids=['no-metadata', 'metadata-none', 'no-execution-record'])
    def test_no_execution_record_reads_as_none(self, task: dict[str, Any]):
        assert recut_supersession(task) is None

    def test_reads_back_what_execution_record_writes(self):
        task = _task({RECUT_EXECUTED_KEY: execution_record(RULING, PARKED, EXECUTED_AT)})
        assert recut_supersession(task) == RecutSupersession(
            parked_branch=PARKED.parked_branch, executed_at=EXECUTED_AT,
        )

    def test_nothing_parked_still_carries_the_execution_time(self):
        task = _task({RECUT_EXECUTED_KEY: execution_record(RULING, None, EXECUTED_AT)})
        assert recut_supersession(task) == RecutSupersession(
            parked_branch=None, executed_at=EXECUTED_AT,
        )

    @pytest.mark.parametrize('executed_at', [None, 'not-a-date'], ids=['missing', 'unparseable'])
    def test_unreadable_execution_time_keeps_the_parked_branch_and_warns(
        self, executed_at: object, caplog: pytest.LogCaptureFixture,
    ):
        record = execution_record(RULING, PARKED, EXECUTED_AT)
        if executed_at is None:
            del record['executed_at']
        else:
            record['executed_at'] = executed_at
        with caplog.at_level(logging.WARNING, logger='orchestrator.recut_ruling'):
            supersession = recut_supersession(_task({RECUT_EXECUTED_KEY: record}))
        assert supersession == RecutSupersession(
            parked_branch=PARKED.parked_branch, executed_at=None,
        )
        assert any(
            rec.levelno == logging.WARNING and '2896' in rec.getMessage()
            for rec in caplog.records
        )

    @pytest.mark.parametrize('record', ['garbage', 7, ['a']], ids=['str', 'int', 'list'])
    def test_a_record_that_is_not_an_object_reads_as_none(self, record: object):
        assert recut_supersession(_task({RECUT_EXECUTED_KEY: record})) is None


class TestRecutSupersessionSupersedes:
    PARKED_REF = 'task/2896-20260901T123000Z'
    OTHER_REF = 'task/2896-skip-attempt'

    def _executed(self) -> RecutSupersession:
        return RecutSupersession(parked_branch=self.PARKED_REF, executed_at=EXECUTED_AT)

    def test_the_parked_ref_is_superseded_even_when_committed_later(self):
        later = EXECUTED_AT + timedelta(days=1)
        assert self._executed().supersedes(self.PARKED_REF, later)

    @pytest.mark.parametrize('tip_committed_at', [
        EXECUTED_AT - timedelta(seconds=1), EXECUTED_AT,
    ], ids=['before', 'at'])
    def test_another_ref_committed_by_the_execution_is_superseded(
        self, tip_committed_at: datetime,
    ):
        assert self._executed().supersedes(self.OTHER_REF, tip_committed_at)

    def test_another_ref_committed_after_the_execution_is_not(self):
        later = EXECUTED_AT + timedelta(seconds=1)
        assert not self._executed().supersedes(self.OTHER_REF, later)

    def test_without_an_execution_time_only_the_parked_ref_is_superseded(self):
        supersession = RecutSupersession(parked_branch=self.PARKED_REF, executed_at=None)
        earlier = EXECUTED_AT - timedelta(days=1)
        assert supersession.supersedes(self.PARKED_REF, earlier)
        assert not supersession.supersedes(self.OTHER_REF, earlier)


_STORED_PLACE = '1700000000.0'


def _queued_metadata(**extra: Any) -> dict[str, Any]:
    """A pending ruling over a branch started on queued work, whose first enqueue is stored."""
    return {
        **_ruled(),
        'retry_ledger': {'merge_first_enqueued_at': _STORED_PLACE, 'consecutive_merge_thrash': 2},
        EARLY_START_METADATA_KEY: early_start_mark(),
        **extra,
    }


class _AppliedStore:
    """A persist that applies each patch to one metadata dict with shallow merge semantics."""

    def __init__(self, metadata: dict[str, Any], *, refuse: Callable[[dict[str, Any]], bool] = lambda _p: False) -> None:
        self.metadata = dict(metadata)
        self.patches: list[dict[str, Any]] = []
        self._refuse = refuse

    async def __call__(self, patch: dict[str, Any]) -> None:
        self.patches.append(patch)
        if self._refuse(patch):
            raise _refusal()
        self.metadata.update(patch)


def _refuses_the_mark(patch: dict[str, Any]) -> bool:
    return EARLY_START_METADATA_KEY in patch


@pytest.mark.asyncio
class TestARecutClearsTheFirstEnqueueTime:
    """Row 47 (plans/start-on-queued-work-prd.md 5.7): a re-cut clears the stored first-enqueue time."""

    async def _execute(self, store: _AppliedStore) -> GateVerdict:
        result = await enforce_recut_ruling(
            _task(dict(store.metadata)), ops=_RecordingOps([], evidence=()),
            persist=store, now=EXECUTED_AT,
        )
        return result.verdict

    async def test_the_place_is_the_next_submissions(self):
        store = _AppliedStore(_queued_metadata())

        assert await self._execute(store) is GateVerdict.EXECUTED

        ledger = store.metadata['retry_ledger']
        assert ledger['merge_first_enqueued_at'] is None
        assert ledger['consecutive_merge_thrash'] == 2
        assert store.metadata[RECUT_EXECUTED_KEY]['ruling_id'] == RULING_ID
        assert first_enqueued_at('D', {'metadata': store.metadata}, now=5.0) == 5.0

    async def test_the_clear_rides_the_execution_patch(self):
        store = _AppliedStore(_queued_metadata())

        await self._execute(store)

        [execution] = [p for p in store.patches if RECUT_EXECUTED_KEY in p]
        assert execution['retry_ledger']['merge_first_enqueued_at'] is None

    async def test_a_legacy_top_level_place_is_cleared_too(self):
        store = _AppliedStore(_queued_metadata(merge_first_enqueued_at=_STORED_PLACE))

        await self._execute(store)

        assert store.metadata['merge_first_enqueued_at'] is None
        assert first_enqueued_at('D', {'metadata': store.metadata}, now=5.0) == 5.0

    async def test_a_task_with_no_stored_place_gets_no_ledger_write(self):
        store = _AppliedStore(_ruled())

        assert await self._execute(store) is GateVerdict.EXECUTED

        assert all('retry_ledger' not in patch for patch in store.patches)
        assert all('merge_first_enqueued_at' not in patch for patch in store.patches)


@pytest.mark.asyncio
class TestARecutDropsTheEarlyStartMark:
    async def test_the_mark_reads_dropped_after_execution(self):
        store = _AppliedStore(_queued_metadata())

        result = await enforce_recut_ruling(
            _task(dict(store.metadata)), ops=_RecordingOps([]), persist=store, now=EXECUTED_AT,
        )

        assert result.verdict is GateVerdict.EXECUTED
        assert has_early_start_mark(store.metadata) is False

    async def test_a_refused_mark_write_still_executes(self):
        store = _AppliedStore(_queued_metadata(), refuse=_refuses_the_mark)

        result = await enforce_recut_ruling(
            _task(dict(store.metadata)), ops=_RecordingOps([]), persist=store, now=EXECUTED_AT,
        )

        assert result.verdict is GateVerdict.EXECUTED
        assert store.metadata[RECUT_EXECUTED_KEY]['ruling_id'] == RULING_ID
        assert store.metadata['retry_ledger']['merge_first_enqueued_at'] is None

    async def test_an_unmarked_task_gets_no_mark_write(self):
        store = _AppliedStore(_ruled())

        await enforce_recut_ruling(
            _task(dict(store.metadata)), ops=_RecordingOps([]), persist=store, now=EXECUTED_AT,
        )

        assert all(EARLY_START_METADATA_KEY not in patch for patch in store.patches)


@pytest.mark.asyncio
class TestTheExecutionInMemory:
    """The dispatch's own copy of the task holds what the execution cleared in the store, and nothing else."""

    async def _executed(self, store: _AppliedStore) -> tuple[dict[str, Any], dict[str, Any]]:
        task = _task(dict(store.metadata))
        result = await enforce_recut_ruling(task, ops=_RecordingOps([]), persist=store, now=EXECUTED_AT)
        assert result.verdict is GateVerdict.EXECUTED
        return task, result.with_execution(task)

    async def test_the_cleared_place_and_the_dropped_mark_are_mirrored(self):
        store = _AppliedStore(_queued_metadata(merge_first_enqueued_at=_STORED_PLACE))

        _, mirrored = await self._executed(store)

        assert first_enqueued_at('D', mirrored, now=5.0) == 5.0
        assert mirrored['metadata']['retry_ledger'] == store.metadata['retry_ledger']
        assert has_early_start_mark(mirrored['metadata']) is False

    async def test_a_refused_mark_write_leaves_the_mark_as_the_store_does(self):
        store = _AppliedStore(_queued_metadata(), refuse=_refuses_the_mark)

        _, mirrored = await self._executed(store)

        assert has_early_start_mark(store.metadata) is True
        assert has_early_start_mark(mirrored['metadata']) is True
        assert first_enqueued_at('D', mirrored, now=5.0) == 5.0

    async def test_the_pending_ruling_stays_for_worktree_creation_to_enforce(self):
        store = _AppliedStore(_queued_metadata())

        _, mirrored = await self._executed(store)

        assert RECUT_EXECUTED_KEY not in mirrored['metadata']
        assert ruling_to_enforce(mirrored) == RULING

    async def test_a_task_with_nothing_to_clear_is_returned_as_is(self):
        store = _AppliedStore(_ruled())

        task, mirrored = await self._executed(store)

        assert mirrored is task

    async def test_a_proceed_clears_nothing(self):
        task = _task({})

        result = await enforce_recut_ruling(task, ops=_RecordingOps([]), persist=AsyncMock(), now=EXECUTED_AT)

        assert result.verdict is GateVerdict.PROCEED
        assert result.with_execution(task) is task


_NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)


@pytest.mark.asyncio
class TestTheAutomaticIssuer:
    """A dependency the task was built on will never land: the task is re-cut (PRD 5.8)."""

    async def test_the_issued_ruling_is_the_one_to_enforce(self):
        ruling = built_on_dependency_ruling(task_id='D', dependency='P', now=_NOW)
        store = _AppliedStore({})

        assert isinstance(ruling, RecutRuling)
        assert await issue_ruling(ruling, persist=store) is None
        assert ruling_to_enforce({'id': 'D', 'metadata': store.metadata}) == ruling
        assert ruling.ruled_at == _NOW
        assert 'D' in ruling.ruling_id and 'P' in ruling.ruling_id

    async def test_two_rulings_for_one_task_are_distinct(self):
        first = built_on_dependency_ruling(task_id='D', dependency='P', now=_NOW)
        second = built_on_dependency_ruling(task_id='D', dependency='P', now=_NOW)

        assert first.ruling_id != second.ruling_id

    async def test_with_ruling_carries_it_into_a_copy(self):
        ruling = built_on_dependency_ruling(task_id='D', dependency='P', now=_NOW)
        task = {'id': 'D', 'metadata': {'files': ['a.py']}}

        ruled = with_ruling(task, ruling)

        assert carries_recut_ruling(ruled)
        assert ruling_to_enforce(ruled) == ruling
        assert task == {'id': 'D', 'metadata': {'files': ['a.py']}}
