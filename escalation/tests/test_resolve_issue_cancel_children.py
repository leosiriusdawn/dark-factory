"""resolve_issue(action='abandon') carries children / superseded_by through a pre-flight.

Contract: plans/cancel-with-children-prd.md §4.12 steps 1-3 (rows 20, 24 and 33, server
halves; row 21, persistence). The harness probe is a stub here: the real probe through a
real Harness is orchestrator/tests/test_abandon_preflight.py.
"""

from __future__ import annotations

import types
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue
from fastmcp import FastMCP
from shared.cancel_dispositions import CancelChildrenRefusalCode
from shared.testing_cancel_children import EVAL_WORKTREE

from escalation.abandon_children import (
    AbandonDispositions,
    Clear,
    PreflightVerdict,
    Refused,
    UnverifiedCause,
    WouldRefuse,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server
from escalation.store_identity import StoreIdentity

HEAD_TASK, MEMBER_TASK, CLOSED_TASK, EVAL_MEMBER_TASK = '100', '101', '102', '103'
CHILDREN = {'12': {'action': 'repoint', 'onto': [30]}, '13': {'action': 'keep'}}
UNDISPOSITIONED = {
    'success': False,
    'error': CancelChildrenRefusalCode.UNDISPOSITIONED.value,
    'error_type': CancelChildrenRefusalCode.UNDISPOSITIONED.error_type,
    'task_id': HEAD_TASK,
    'undispositioned': ['12'],
    'hint': 'decide 12',
}
PARENT_TERMINAL = {
    'success': False,
    'error': CancelChildrenRefusalCode.PARENT_TERMINAL.value,
    'error_type': CancelChildrenRefusalCode.PARENT_TERMINAL.error_type,
    'task_id': HEAD_TASK,
    'status': 'cancelled',
    'hint': 'late path, then close_only',
}


class _Probe:
    """A harness's cancel_children_blocker: records each call, answers what it is told."""

    def __init__(self, answer: Callable[[], object]) -> None:
        self.calls: list[tuple[tuple[str, ...], AbandonDispositions]] = []
        self._answer = answer

    def __call__(
        self, task_ids: Sequence[str], dispositions: AbandonDispositions
    ) -> object:
        self.calls.append((tuple(task_ids), dispositions))
        return self._answer()


def _answering(verdict: PreflightVerdict) -> _Probe:
    return _Probe(lambda: verdict)


def _raising() -> object:
    raise RuntimeError('harness loop gone')


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _server(queue: EscalationQueue, tmp_path: Path, harness: Any) -> FastMCP:
    return create_server(
        queue,
        harness=harness,
        store_identity=StoreIdentity(
            kind='project', queue_dir=queue.queue_dir, project_id='dark_factory',
            project_root=tmp_path,
        ),
    )


def _harness(probe: _Probe) -> types.SimpleNamespace:
    return types.SimpleNamespace(cancel_children_blocker=probe)


def _l2(queue: EscalationQueue) -> tuple[Escalation, Escalation]:
    member = seed_escalation(queue, level=1, task_id=MEMBER_TASK)
    head = seed_escalation(queue, level=2, task_id=HEAD_TASK, members=[member.id])
    return head, member


async def _abandon(server: FastMCP, escalation_id: str, **kwargs: Any) -> dict[str, Any]:
    kwargs.setdefault('action', 'abandon')
    return await call_resolve_issue(
        server, escalation_id=escalation_id, resolution='superseded by 30',
        resolution_class='actionable', **kwargs,
    )


def _status(queue: EscalationQueue, escalation_id: str) -> str:
    record = queue.get(escalation_id)
    assert record is not None
    return record.status


@pytest.mark.asyncio
class TestShapeRefusal:
    async def test_a_malformed_map_is_refused_before_the_probe(self, queue, tmp_path):
        head, _ = _l2(queue)
        probe = _answering(Clear())

        result = await _abandon(
            _server(queue, tmp_path, _harness(probe)), head.id,
            children={'12': {'action': 'shelve'}},
        )

        assert result['code'] == CancelChildrenRefusalCode.INVALID.value
        assert result['error'] == CancelChildrenRefusalCode.INVALID.value
        assert result['reason_code'] == 'unknown_action'
        assert probe.calls == []
        assert _status(queue, head.id) == 'pending'

    async def test_children_on_another_action_are_refused(self, queue, tmp_path):
        head, _ = _l2(queue)

        result = await _abandon(
            _server(queue, tmp_path, None), head.id, action='close_only', children=CHILDREN,
        )

        assert result['code'] == CancelChildrenRefusalCode.INVALID.value
        assert result['field'] == 'action'
        assert _status(queue, head.id) == 'pending'


@pytest.mark.asyncio
class TestPreflightRefusal:
    @pytest.mark.parametrize('payload', [UNDISPOSITIONED, PARENT_TERMINAL], ids=['row20', 'row33'])
    async def test_a_refusal_is_returned_verbatim_and_writes_nothing(
        self, queue, tmp_path, payload
    ):
        head, member = _l2(queue)
        probe = _answering(Refused(payload))

        result = await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        assert result == {**payload, 'code': payload['error']}
        assert _status(queue, head.id) == 'pending'
        assert _status(queue, member.id) == 'pending'

    @pytest.mark.parametrize(
        ('probe', 'cause'),
        [
            (_Probe(_raising), UnverifiedCause.RAISED),
            (_Probe(lambda: 'clear'), UnverifiedCause.NOT_A_VERDICT),
        ],
        ids=['raises', 'not_a_verdict'],
    )
    async def test_an_unanswered_probe_fails_closed(self, queue, tmp_path, probe, cause):
        head, _ = _l2(queue)

        result = await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        assert result['code'] == CancelChildrenRefusalCode.UNVERIFIED.value
        assert result['error_type'] == CancelChildrenRefusalCode.UNVERIFIED.error_type
        assert result['cause'] == cause.value
        assert result['task_id'] == HEAD_TASK
        assert _status(queue, head.id) == 'pending'


@pytest.mark.asyncio
class TestPreflightPasses:
    async def test_observe_mode_resolves_and_reports_the_would_refuse(self, queue, tmp_path):
        head, _ = _l2(queue)
        probe = _answering(WouldRefuse(UNDISPOSITIONED))

        result = await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        assert 'code' not in result
        assert result['cancel_children_would_refuse'] == UNDISPOSITIONED
        assert _status(queue, head.id) == 'dismissed'

    async def test_the_record_persists_what_the_human_decided(self, queue, tmp_path):
        head, member = _l2(queue)
        probe = _answering(Clear())

        result = await _abandon(
            _server(queue, tmp_path, _harness(probe)), head.id,
            children=CHILDREN, superseded_by=[30],
        )

        [(_, dispositions)] = probe.calls
        archived = queue.get(head.id)
        assert archived is not None and archived.status == 'dismissed'
        assert archived.children == dispositions.children_json()
        assert archived.children == {
            '12': {'action': 'repoint', 'onto': [30], 'reason': None},
            '13': {'action': 'keep', 'reason': None},
        }
        assert archived.superseded_by == [30]
        assert 'cancel_children_would_refuse' not in result
        cascaded = queue.get(member.id)
        assert cascaded is not None and cascaded.status == 'dismissed'
        assert cascaded.children is None
        assert cascaded.superseded_by is None

    async def test_the_probe_sees_the_head_and_its_pending_members(self, queue, tmp_path):
        member = seed_escalation(queue, level=1, task_id=MEMBER_TASK)
        closed = seed_escalation(queue, level=1, task_id=CLOSED_TASK)
        same_task = seed_escalation(queue, level=1, task_id=HEAD_TASK)
        queue.resolve(closed.id, 'already handled', resolution_class='benign')
        head = seed_escalation(
            queue, level=2, task_id=HEAD_TASK, members=[member.id, closed.id, same_task.id],
        )
        probe = _answering(Clear())

        await _abandon(
            _server(queue, tmp_path, _harness(probe)), head.id,
            children=CHILDREN, superseded_by=[30],
        )

        [(task_ids, dispositions)] = probe.calls
        assert task_ids == (HEAD_TASK, MEMBER_TASK)
        assert isinstance(dispositions, AbandonDispositions)
        assert dispositions.superseded_by == (30,)
        assert dispositions.children_json() == {
            '12': {'action': 'repoint', 'onto': [30], 'reason': None},
            '13': {'action': 'keep', 'reason': None},
        }

    async def test_an_eval_lane_member_is_not_probed(self, queue, tmp_path):
        member = seed_escalation(queue, level=1, task_id=MEMBER_TASK)
        eval_member = seed_escalation(
            queue, level=1, task_id=EVAL_MEMBER_TASK, worktree=EVAL_WORKTREE,
        )
        head = seed_escalation(
            queue, level=2, task_id=HEAD_TASK, members=[member.id, eval_member.id],
        )
        probe = _answering(Clear())

        await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        [(task_ids, _)] = probe.calls
        assert task_ids == (HEAD_TASK, MEMBER_TASK)

    async def test_an_eval_lane_head_is_not_probed(self, queue, tmp_path):
        member = seed_escalation(queue, level=1, task_id=MEMBER_TASK)
        head = seed_escalation(
            queue, level=2, task_id=HEAD_TASK, worktree=EVAL_WORKTREE, members=[member.id],
        )
        probe = _answering(Refused(UNDISPOSITIONED))

        result = await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        assert probe.calls == []
        assert 'code' not in result
        assert _status(queue, head.id) == 'dismissed'

    async def test_a_harness_without_the_probe_proceeds(self, queue, tmp_path):
        head, _ = _l2(queue)

        result = await _abandon(
            _server(queue, tmp_path, types.SimpleNamespace()), head.id, children=CHILDREN,
        )

        assert 'code' not in result
        assert 'task_status_effect' not in result
        assert _status(queue, head.id) == 'dismissed'


@pytest.mark.asyncio
class TestNoOrchestrator:
    async def test_an_abandon_says_it_cancels_nothing_and_keeps_the_map(self, queue, tmp_path):
        head, _ = _l2(queue)

        result = await _abandon(_server(queue, tmp_path, None), head.id, children=CHILDREN)

        assert result['task_status_effect'] == 'none_no_orchestrator'
        archived = queue.get(head.id)
        assert archived is not None and archived.status == 'dismissed'
        assert archived.children is not None and set(archived.children) == {'12', '13'}

    async def test_another_action_carries_no_task_status_effect(self, queue, tmp_path):
        head, _ = _l2(queue)

        result = await _abandon(_server(queue, tmp_path, None), head.id, action='close_only')

        assert 'task_status_effect' not in result


@pytest.mark.asyncio
class TestProbeNotConsulted:
    @pytest.mark.parametrize('action', ['resume', 'restart', 'close_only'])
    async def test_other_actions_never_probe(self, queue, tmp_path, action):
        head, _ = _l2(queue)
        probe = _answering(Refused(UNDISPOSITIONED))

        result = await _abandon(
            _server(queue, tmp_path, _harness(probe)), head.id, action=action,
        )

        assert 'code' not in result
        assert probe.calls == []

    async def test_an_already_closed_record_is_not_probed(self, queue, tmp_path):
        head, _ = _l2(queue)
        queue.resolve(head.id, 'handled', dismiss=True, resolution_class='benign')
        probe = _answering(Refused(UNDISPOSITIONED))

        result = await _abandon(_server(queue, tmp_path, _harness(probe)), head.id)

        assert 'code' not in result
        assert probe.calls == []
