"""The stale-premise judge and sweep for dependency_capability escalations (task 3048).

A ``dependency_capability`` L2 blocks a dependent because a cited dependency
was terminal while a check it declares failed on main.  The judge tests drive
pure functions over Escalation values and plain task-row dicts.  The sweep
tests run over a real EscalationQueue and EventStore, with an in-file fake
task store that records the reads the sweep asks for.
"""

from __future__ import annotations

import json
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
from typing import Any

import pytest
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.dep_capability_premise import (
    PremiseState,
    PremiseVerdict,
    StalePremiseSweep,
    is_premise_record,
    judge_premise,
)
from orchestrator.event_store import EventStore, EventType

CHECK_NAME = 'bare-literal-rejected-by-nominal-overload'


def _record(**overrides: Any) -> Escalation:
    fields: dict[str, Any] = {
        'id': 'esc-5413-1',
        'task_id': '5413',
        'agent_role': 'orchestrator-scheduler',
        'severity': 'critical',
        'category': 'dependency_capability',
        'summary': 'dependency 5408 has not delivered its capability',
        'level': 2,
        'delivered_check_owner': {'task_id': '5408', 'check_name': CHECK_NAME, 'sidecar': None},
        **overrides,
    }
    return Escalation(**fields)


def _dependent(*deps: Any) -> dict[str, Any]:
    return {'id': '5413', 'dependencies': list(deps)}


def _dep_row(checks: Any) -> dict[str, Any]:
    return {'id': '5408', 'status': 'done', 'metadata': {'delivered_checks': checks}}


def _declaring_row() -> dict[str, Any]:
    return _dep_row([{'name': CHECK_NAME, 'kind': 'command', 'command': 'true'}])


class TestJudgePremise:
    def test_incident_shape_edge_rewired_away_is_edge_removed(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5409, 5476), dep_status='done', dep_row=None,
        )
        assert verdict.state is PremiseState.EDGE_REMOVED
        assert verdict.withdrawn is True
        assert verdict.cited_dep == '5408'
        assert verdict.check_name == CHECK_NAME
        assert verdict.current_deps == ('5409', '5476')

    def test_reopened_dep_is_dep_reopened(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='pending', dep_row=None,
        )
        assert verdict.state is PremiseState.DEP_REOPENED
        assert verdict.withdrawn is True
        assert verdict.dep_status == 'pending'
        assert verdict.current_deps == ('5408', '5409')

    @pytest.mark.parametrize(
        'checks',
        [
            pytest.param([], id='emptied'),
            pytest.param([{'name': 'another-check', 'kind': 'command'}], id='renamed-away'),
        ],
    )
    def test_dep_no_longer_declaring_the_check_is_check_undeclared(self, checks):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='done',
            dep_row=_dep_row(checks),
        )
        assert verdict.state is PremiseState.CHECK_UNDECLARED
        assert verdict.withdrawn is True

    def test_edge_present_dep_done_check_declared_is_intact(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='done',
            dep_row=_declaring_row(),
        )
        assert verdict.state is PremiseState.INTACT
        assert verdict.withdrawn is False

    def test_any_terminal_status_keeps_the_premise(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408), dep_status='cancelled',
            dep_row=_declaring_row(),
        )
        assert verdict.state is PremiseState.INTACT
        assert verdict.withdrawn is False

    def test_json_string_metadata_is_read_not_misjudged_as_empty(self):
        row = _declaring_row()
        row['metadata'] = json.dumps(row['metadata'])
        verdict = judge_premise(
            _record(), dependent=_dependent(5408), dep_status='done', dep_row=row,
        )
        assert verdict.state is PremiseState.INTACT

    @pytest.mark.parametrize(
        ('dependent', 'dep_status', 'dep_row'),
        [
            pytest.param(None, 'done', None, id='dependent-row-missing'),
            pytest.param({'id': '5413'}, 'done', None, id='dependent-row-lacks-dependencies'),
            pytest.param(_dependent(5408), None, None, id='dep-status-missing'),
            pytest.param(_dependent(5408), 'done', None, id='dep-row-missing'),
            pytest.param(
                _dependent(5408), 'done', {'id': '5408', 'status': 'done'},
                id='dep-row-lacks-metadata',
            ),
            pytest.param(
                _dependent(5408), 'done', _dep_row(['not-a-dict', {'name': 'other'}]),
                id='only-unreadable-entry-could-be-the-check',
            ),
            pytest.param(
                _dependent(5408), 'done', {'id': '5408', 'metadata': '{not json'},
                id='metadata-unreadable',
            ),
        ],
    )
    def test_unreadable_evidence_never_withdraws(self, dependent, dep_status, dep_row):
        verdict = judge_premise(
            _record(), dependent=dependent, dep_status=dep_status, dep_row=dep_row,
        )
        assert verdict.state is PremiseState.UNREADABLE
        assert verdict.withdrawn is False

    def test_verdict_is_a_frozen_value(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5409), dep_status='done', dep_row=None,
        )
        assert isinstance(verdict, PremiseVerdict)
        pytest.raises(FrozenInstanceError, setattr, verdict, 'state', PremiseState.INTACT)


class TestIsPremiseRecord:
    def test_the_filed_record_is_a_premise_record(self):
        assert is_premise_record(_record()) is True

    @pytest.mark.parametrize(
        'overrides',
        [
            pytest.param({'category': 'task_failure'}, id='other-category'),
            pytest.param({'agent_role': 'orchestrator-deterministic'}, id='other-role'),
            pytest.param({'delivered_check_owner': None}, id='owner-less'),
            pytest.param({'status': 'dismissed'}, id='not-pending'),
            pytest.param({'members': ['esc-9999-1']}, id='cluster-parent'),
        ],
    )
    def test_other_records_are_not_premise_records(self, overrides):
        assert is_premise_record(replace(_record(), **overrides)) is False


class FakeTaskStore:
    def __init__(
        self,
        rows: dict[str, dict[str, Any]],
        *,
        statuses_error: Exception | None = None,
    ) -> None:
        self._rows = rows
        self._statuses_error = statuses_error
        self.get_task_calls: list[str] = []
        self.get_statuses_calls: list[list[str]] = []

    async def get_task(self, task_id: str, /) -> dict | None:
        self.get_task_calls.append(task_id)
        return self._rows.get(task_id)

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        self.get_statuses_calls.append(sorted(ids))
        if self._statuses_error is not None:
            return {}, self._statuses_error
        return {tid: row['status'] for tid, row in self._rows.items() if tid in ids}, None


def _premise_store(
    *,
    dependent_deps: list[int],
    dep_status: str = 'done',
    dep_checks: list[Any] | None = None,
    **kwargs: Any,
) -> FakeTaskStore:
    dep_row = _declaring_row() if dep_checks is None else _dep_row(dep_checks)
    return FakeTaskStore(
        {
            '5413': {'id': '5413', 'status': 'blocked', 'dependencies': dependent_deps},
            '5408': {**dep_row, 'status': dep_status},
            '5409': {'id': '5409', 'status': 'pending'},
            '5476': {'id': '5476', 'status': 'pending'},
        },
        **kwargs,
    )


def _rewired_store(**kwargs: Any) -> FakeTaskStore:
    return _premise_store(dependent_deps=[5409, 5476], **kwargs)


def _intact_store() -> FakeTaskStore:
    return _premise_store(dependent_deps=[5408, 5409])


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def event_store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', 'run-test')


def _file(queue: EscalationQueue, **overrides: Any) -> Escalation:
    record = _record(**overrides)
    queue.submit(record)
    return record


async def _sweep(
    queue: EscalationQueue, store: FakeTaskStore, event_store: EventStore,
    records: list[Escalation] | None = None,
) -> frozenset[str]:
    sweep = StalePremiseSweep(queue=queue, store=store, event_store=event_store)
    return await sweep.run(queue.get_pending() if records is None else records)


def _resolved_events(event_store: EventStore) -> list[dict]:
    return event_store.fetch_events_by_type(EventType.escalation_resolved)


def _still_pending(queue: EscalationQueue, esc_id: str) -> bool:
    record = queue.get(esc_id)
    return record is not None and record.status == 'pending'


_WITHDRAWALS = [
    pytest.param(
        {'dependent_deps': [5409, 5476]},
        {'premise': 'edge-removed', 'current_deps': ['5409', '5476'], 'dep_status': 'done'},
        'task 5413 no longer depends on task 5408',
        ['5413'],
        id='edge-removed',
    ),
    pytest.param(
        {'dependent_deps': [5408, 5409], 'dep_status': 'pending'},
        {'premise': 'dep-reopened', 'current_deps': ['5408', '5409'], 'dep_status': 'pending'},
        'task 5408 is now pending',
        ['5413'],
        id='dep-reopened',
    ),
    pytest.param(
        {'dependent_deps': [5408, 5409], 'dep_checks': []},
        {'premise': 'check-undeclared', 'current_deps': ['5408', '5409'], 'dep_status': 'done'},
        f'task 5408 no longer declares check {CHECK_NAME!r}',
        ['5413', '5408'],
        id='check-undeclared',
    ),
]


@pytest.mark.asyncio
class TestStalePremiseSweep:
    @pytest.mark.parametrize(('store_shape', 'premise', 'clause', 'task_reads'), _WITHDRAWALS)
    async def test_a_withdrawn_premise_dismisses_the_record_as_stale_premise(
        self, queue, event_store, store_shape, premise, clause, task_reads,
    ):
        _file(queue)
        store = _premise_store(**store_shape)

        closed = await _sweep(queue, store, event_store)

        assert closed == frozenset({'esc-5413-1'})
        record = queue.get('esc-5413-1')
        assert record is not None
        assert record.status == 'dismissed'
        assert record.resolution_class == 'stale-premise'
        assert record.resolution_action == 'resume'
        assert record.resolved_by == 'harness-escalation-revalidation-sweep'
        assert record.resolution is not None
        for needle in ('stale-premise', clause, *premise['current_deps']):
            assert needle in record.resolution
        (event,) = _resolved_events(event_store)
        assert event['task_id'] == '5413'
        assert event['data'] == {
            'escalation_id': 'esc-5413-1',
            'cited_dep': '5408',
            'check_name': CHECK_NAME,
            'category': 'dependency_capability',
            'resolution_class': 'stale-premise',
            'level': 2,
            **premise,
        }
        assert store.get_task_calls == task_reads

    async def test_intact_premise_leaves_the_record_untouched(self, queue, event_store):
        before = _file(queue)

        closed = await _sweep(queue, _intact_store(), event_store)

        assert closed == frozenset()
        after = queue.get('esc-5413-1')
        assert after is not None
        assert (after.status, after.amendments, after.updated_at) == (
            'pending', [], before.updated_at,
        )
        assert _resolved_events(event_store) == []

    async def test_a_pending_l2_parent_holds_its_member(self, queue, event_store):
        _file(queue)
        _file(
            queue, id='esc-9000-1', task_id='9000', agent_role='orchestrator',
            category='design_concern', severity='blocking', delivered_check_owner=None,
            members=['esc-5413-1'], root_cause='one cause',
        )

        closed = await _sweep(queue, _rewired_store(), event_store)

        assert closed == frozenset()
        assert _still_pending(queue, 'esc-5413-1')
        assert _resolved_events(event_store) == []

    async def test_a_declared_pin_holds_the_record(self, queue, event_store):
        _file(queue)
        assert queue.declare_pin(
            'esc-5413-1', declared_by=['operator-gate'], reason='kept open on purpose',
        ) is not None

        closed = await _sweep(queue, _rewired_store(), event_store)

        assert closed == frozenset()
        assert _still_pending(queue, 'esc-5413-1')
        assert _resolved_events(event_store) == []

    async def test_a_failed_status_read_holds_the_record(self, queue, event_store):
        _file(queue)
        store = _rewired_store(statuses_error=RuntimeError('task store unreachable'))

        closed = await _sweep(queue, store, event_store)

        assert closed == frozenset()
        assert _still_pending(queue, 'esc-5413-1')
        assert _resolved_events(event_store) == []

    async def test_a_non_premise_record_is_ignored_without_any_read(
        self, queue, event_store, monkeypatch,
    ):
        _file(
            queue, id='esc-777-1', task_id='777', agent_role='orchestrator',
            category='task_failure', severity='blocking', level=1,
            delivered_check_owner=None,
        )
        parent_scans: list[list[str]] = []
        monkeypatch.setattr(
            queue, 'pending_l2_parents', lambda ids: parent_scans.append(list(ids)) or {},
        )
        store = _rewired_store()

        closed = await _sweep(queue, store, event_store)

        assert closed == frozenset()
        assert (parent_scans, store.get_statuses_calls, store.get_task_calls) == ([], [], [])
        assert _still_pending(queue, 'esc-777-1')

    async def test_a_record_another_closer_resolved_first_is_not_claimed(
        self, queue, event_store,
    ):
        stale = _file(queue)
        queue.resolve(
            'esc-5413-1', 'a human got there first', resolved_by='interactive',
            resolution_class='actionable',
        )

        closed = await _sweep(queue, _rewired_store(), event_store, records=[stale])

        assert closed == frozenset()
        record = queue.get('esc-5413-1')
        assert record is not None
        assert (record.resolved_by, record.resolution_class) == ('interactive', 'actionable')
        assert _resolved_events(event_store) == []
