"""The escalation server runs its ladder tools' refusals through ``ladder_gates`` tables.

Boundary row 17: ``create_server(resolve_gates=...)`` is the injection seam; an
injected gate's refusal surfaces with the gate's name and nothing is written; the
park/archive branch is chosen before any gate. Driven through the public tool
surface; observed through ``queue.get`` and the resolve callback.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue

from escalation import server as escalation_server
from escalation.authority import watcher_connection_headers
from escalation.ladder_gates import (
    RESOLVE_GATES,
    Gate,
    Refusal,
    ResolveBranch,
    ResolveGateInput,
)
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

# The superseded_main_sweep carve-out class, as tests/test_authority.py shapes it.
_SWEEP_EVIDENCE = (
    'Superseded by newer main-sweep escalation esc-main-sweep-b2c3d4e5f6a7-1; '
    'main advanced and verifies clean; swept SHA of this record is-ancestor '
    'of the clean tip.'
)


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


class TestBranch:
    @pytest.mark.parametrize(('action', 'branch'), [
        ('park', ResolveBranch.PARK),
        ('close_only', ResolveBranch.ARCHIVE),
        ('resume', ResolveBranch.ARCHIVE),
    ])
    async def test_the_branch_is_chosen_before_any_gate(self, queue, action, branch) -> None:
        rec = seed_escalation(queue, level=1, task_id='9181')
        branches: list[ResolveBranch] = []

        def first(ctx: ResolveGateInput) -> Refusal | None:
            branches.append(ctx.branch)
            return None

        server = _server(queue, (first, *RESOLVE_GATES))
        await _close(server, rec, action)

        assert branches == [branch]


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
        assert result['gate'] == 'park_on_info'


class TestTheCarveOut:
    @pytest.fixture
    def as_watcher(self, monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
        headers = {key.lower(): value for key, value in watcher_connection_headers().items()}
        monkeypatch.setattr(escalation_server, 'get_http_headers', lambda: headers)
        return lambda: None

    def _sweep_l2(self, queue: EscalationQueue) -> Escalation:
        return seed_escalation(
            queue, level=2, task_id='main-sweep', agent_role='orchestrator-main-sweep',
            category='infra_issue',
        )

    async def test_an_allowlisted_close_with_its_evidence_is_applied(
        self, queue, as_watcher,
    ) -> None:
        rec = self._sweep_l2(queue)

        result = await call_resolve_issue(
            _server(queue), escalation_id=rec.id, resolution=_SWEEP_EVIDENCE,
            action='close_only', resolution_class='benign',
        )

        assert result.get('status') == 'dismissed', result

    async def test_anything_but_close_only_is_level_forbidden(self, queue, as_watcher) -> None:
        rec = self._sweep_l2(queue)

        result = await call_resolve_issue(
            _server(queue), escalation_id=rec.id, resolution=_SWEEP_EVIDENCE,
            action='resume', resolution_class='benign',
        )

        assert result['code'] == 'level_forbidden'
        assert result['gate'] == 'capability_ceiling'
