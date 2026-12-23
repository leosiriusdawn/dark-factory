"""The escalation server runs its ladder tools' refusals through ``ladder_gates`` tables.

Boundary row 17: ``create_server(resolve_gates=...)`` is the injection seam; an
injected gate's refusal surfaces with the gate's name and nothing is written; the
record disposition is the action row's, read before any gate. ``promote_to_l2``'s refusals name
their gate too, its caller gates run before argument validation, and a fold that
loses its race is re-judged as a create. Driven through the public tool surface;
observed through ``queue.get``, the queue's files and the resolve callback.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _filing_tools import call_promote
from _ladder_fixtures import EVAL_FIXTURE_ID, SWEEP_EVIDENCE
from _resolve_issue_call import call_resolve_issue

from escalation import server as escalation_server
from escalation.action_effects import RecordDisposition
from escalation.authority import watcher_connection_headers
from escalation.ladder_gates import (
    RESOLVE_GATES,
    Gate,
    Refusal,
    ResolveGateInput,
)
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

def extra_gate(_ctx: ResolveGateInput) -> Refusal | None:
    return Refusal(gate='extra_gate', code='extra_refused', facts={'error': 'x'})


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def fired(queue: EscalationQueue) -> list[ResolutionEvent]:
    calls: list[ResolutionEvent] = []
    queue.set_resolve_callback(calls.append)
    return calls


def _server(queue: EscalationQueue, gates: tuple[Gate[ResolveGateInput], ...] | None = None):
    if gates is None:
        return create_server(queue, startup_sweep=False)
    return create_server(queue, startup_sweep=False, resolve_gates=gates)


def _recording(
    gate: Gate[ResolveGateInput], seen: list[str],
) -> Gate[ResolveGateInput]:
    def wrapper(ctx: ResolveGateInput) -> Refusal | None:
        seen.append(gate.__name__)
        return gate(ctx)
    wrapper.__name__ = gate.__name__
    return wrapper


async def _close(server: Any, rec: Escalation, action: str = 'close_only') -> dict[str, Any]:
    return await call_resolve_issue(
        server, escalation_id=rec.id, resolution=f'{action} it', action=action,
    )


class TestAnInjectedGate:
    async def test_its_refusal_surfaces_with_its_name_and_nothing_is_written(
        self, queue, fired,
    ) -> None:
        rec = seed_escalation(queue, level=0, task_id='9181')
        server = _server(queue, (*RESOLVE_GATES, extra_gate))

        result = await _close(server, rec)

        assert result == {'error': 'x', 'code': 'extra_refused', 'gate': 'extra_gate'}
        stored = queue.get(rec.id)
        assert stored is not None
        assert stored.status == 'pending'
        assert stored.resolution_action is None
        assert fired == []


class TestTableOrder:
    async def test_a_passing_resolve_asks_every_gate_in_table_order(self, queue) -> None:
        rec = seed_escalation(queue, level=0, task_id='9181')
        seen: list[str] = []
        server = _server(queue, tuple(_recording(gate, seen) for gate in RESOLVE_GATES))

        result = await _close(server, rec)

        assert result['status'] == 'dismissed', result
        assert seen == [gate.__name__ for gate in RESOLVE_GATES]

    async def test_a_refusal_stops_the_table(self, queue) -> None:
        rec = seed_escalation(queue, level=0, task_id='9181')
        seen: list[str] = []
        gates = [_recording(gate, seen) for gate in RESOLVE_GATES]
        gates.insert(2, _recording(extra_gate, seen))
        server = _server(queue, tuple(gates))

        result = await _close(server, rec)

        assert result['gate'] == 'extra_gate'
        assert seen == [RESOLVE_GATES[0].__name__, RESOLVE_GATES[1].__name__, 'extra_gate']


class TestRecordDisposition:
    @pytest.mark.parametrize(('action', 'disposition'), [
        ('park', RecordDisposition.KEEP_OPEN_AT_L2),
        ('close_only', RecordDisposition.ARCHIVE_DISMISSED),
        ('resume', RecordDisposition.ARCHIVE_RESOLVED),
    ])
    async def test_the_rows_disposition_is_read_before_any_gate(
        self, queue, action, disposition,
    ) -> None:
        rec = seed_escalation(queue, level=1, task_id='9181')
        seen: list[RecordDisposition | None] = []

        def first(ctx: ResolveGateInput) -> Refusal | None:
            seen.append(ctx.record_disposition)
            return None

        server = _server(queue, (first, *RESOLVE_GATES))
        await _close(server, rec, action)

        assert seen == [disposition]


class TestRealRefusalsNameTheirGate:
    async def test_an_illegal_action(self, queue) -> None:
        rec = seed_escalation(queue, level=0, task_id='9181')

        result = await _close(_server(queue), rec, 'bogus')

        assert result['code'] == 'illegal_transition'
        assert result['gate'] == 'table_b'

    async def test_parking_an_info_record(self, queue) -> None:
        rec = seed_escalation(queue, level=1, task_id='9181', severity='info')

        result = await _close(_server(queue), rec, 'park')

        assert result['code'] == 'park_on_info'
        assert result['gate'] == 'action_preconditions'
        assert result['precondition'] == 'not_info_severity'


class TestTheCarveOut:
    @pytest.fixture
    def as_watcher(self, monkeypatch: pytest.MonkeyPatch) -> None:
        headers = {key.lower(): value for key, value in watcher_connection_headers().items()}
        monkeypatch.setattr(escalation_server, 'get_http_headers', lambda: headers)

    def _sweep_l2(self, queue: EscalationQueue) -> Escalation:
        return seed_escalation(
            queue, level=2, task_id='main-sweep', agent_role='orchestrator-main-sweep',
            category='infra_issue',
        )

    @pytest.mark.usefixtures('as_watcher')
    async def test_an_allowlisted_close_with_its_evidence_is_applied(self, queue) -> None:
        rec = self._sweep_l2(queue)

        result = await call_resolve_issue(
            _server(queue), escalation_id=rec.id, resolution=SWEEP_EVIDENCE,
            action='close_only', resolution_class='benign',
        )

        assert result.get('status') == 'dismissed', result

    @pytest.mark.usefixtures('as_watcher')
    async def test_anything_but_close_only_is_level_forbidden(self, queue) -> None:
        rec = self._sweep_l2(queue)

        result = await call_resolve_issue(
            _server(queue), escalation_id=rec.id, resolution=SWEEP_EVIDENCE,
            action='resume', resolution_class='benign',
        )

        assert result['code'] == 'level_forbidden'
        assert result['gate'] == 'capability_ceiling'


# ---------------------------------------------------------------------------
# promote_to_l2
# ---------------------------------------------------------------------------

def _promote_args(member_ids: list[str], **overrides: Any) -> dict[str, Any]:
    return {
        'task_id': '9181',
        'agent_role': 'escalation-watcher-auto',
        'member_ids': member_ids,
        'root_cause': 'ladder gate wiring cluster',
        'evidence': 'two L1s share one cause',
        'options': ['A: fix it', 'B: leave it'],
        'summary': 'ladder gate wiring cluster',
        **overrides,
    }


def _queue_files(queue: EscalationQueue) -> set[Path]:
    return {path for path in queue.queue_dir.rglob('*') if path.is_file()}


def _level_two_ids(queue: EscalationQueue) -> list[str]:
    return [esc.id for esc in queue.get_pending() if esc.level == 2]


def _zero_progress_alarm(queue: EscalationQueue, sentinel: str) -> Escalation:
    # The shape tests/test_server.py::_seed_zero_progress_alarm files.
    return seed_escalation(
        queue, level=1, task_id=sentinel, agent_role='orchestrator-zero-progress-requeue',
        category='risk_identified', summary='zero-progress requeue alarm',
    )


class TestPromoteRefusalsNameTheirGate:
    @pytest.mark.parametrize('member_ids', [None, []])
    async def test_an_unpermitted_identity_is_refused_before_argument_validation(
        self, queue, monkeypatch: pytest.MonkeyPatch, member_ids,
    ) -> None:
        if member_ids is None:
            member_ids = [seed_escalation(queue, level=1, task_id='9181').id]
        monkeypatch.setattr(
            escalation_server, 'get_http_headers',
            lambda: {'x-escalation-identity': 'not-a-promote-identity'},
        )

        result = await call_promote(_server(queue), **_promote_args(member_ids))

        assert result['code'] == 'level_forbidden'
        assert result['gate'] == 'promote_identity'

    async def test_an_eval_lane_task_id_reads_and_writes_nothing(
        self, queue, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        member = seed_escalation(queue, level=1, task_id='9181')
        server = _server(queue)
        before = _queue_files(queue)
        reads: list[str] = []
        for name in ('get', 'find_pending_l2_by_root_cause', 'pending_l2_parents'):
            monkeypatch.setattr(queue, name, lambda *args, _name=name, **kwargs: reads.append(_name))

        result = await call_promote(
            server, **_promote_args([member.id], task_id=EVAL_FIXTURE_ID),
        )

        assert result['code'] == 'eval_lane_contained'
        assert result['gate'] == 'eval_lane_task'
        assert reads == []
        assert _queue_files(queue) == before

    async def test_members_all_in_another_l2_are_already_clustered(self, queue) -> None:
        member = seed_escalation(queue, level=1, task_id='9181')
        server = _server(queue)
        first = await call_promote(server, **_promote_args([member.id]))
        assert first['status'] == 'created', first

        result = await call_promote(
            server, **_promote_args([member.id], root_cause='another cause entirely'),
        )

        assert result['code'] == 'members_already_clustered'
        assert result['gate'] == 'already_clustered'


class TestTheFoldRace:
    async def test_a_lost_fold_is_re_judged_as_a_create(
        self, queue, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first_sentinel = '__zero_progress_requeue__5469'
        first_member = _zero_progress_alarm(queue, first_sentinel)
        second_member = _zero_progress_alarm(queue, '__zero_progress_requeue__7000')
        server = _server(queue)
        created = await call_promote(
            server, **_promote_args([first_member.id], task_id=first_sentinel),
        )
        assert created['status'] == 'created', created
        monkeypatch.setattr(queue, 'add_members_to_l2', lambda esc_id, ids, **kwargs: None)

        result = await call_promote(
            server, **_promote_args([second_member.id], task_id='5469'),
        )

        assert result['code'] == 'sentinel_task_id_required', result
        assert result['gate'] == 'sentinel_task_id'
        assert _level_two_ids(queue) == [created['id']]
