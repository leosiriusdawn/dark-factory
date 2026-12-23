"""``EscalationQueue.resolve``'s opt-in guard, called under the record's lock (task 8477).

The guard is handed the pending record as read under ``escalation_id_lock``
before anything is written, and refuses by raising. Its one production caller
is ``escalation/src/escalation/server.py::resolve_issue``, which re-judges the
identity gate there; these tests pin the queue half through the public seam.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _escalation_seed import seed_escalation

from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue, ResolveOutcome, blank_resolve_outcome

_EXECUTOR = 'orchestrator-escalation-executor'


class _Refused(Exception):
    """The test guard's refusal."""


def _refuse(_record: Escalation) -> None:
    raise _Refused('refused under the lock')


def test_a_raising_guard_propagates_and_writes_nothing(tmp_path: Path) -> None:
    queue = EscalationQueue(tmp_path / 'esc')
    seeded = seed_escalation(queue, level=1, task_id='8477')
    events: list[ResolutionEvent] = []
    queue.set_resolve_callback(events.append)
    out: ResolveOutcome = {**blank_resolve_outcome(), 'applied': True, 'prior_status': 'stale'}

    with pytest.raises(_Refused):
        queue.resolve(seeded.id, 'text', dismiss=True, resolved_by='x', outcome=out, guard=_refuse)

    stored = queue.get(seeded.id)
    assert stored is not None
    assert stored.status == 'pending'
    assert stored.resolved_by is None
    copies = sorted(queue.queue_dir.rglob(f'{seeded.id}.json'))
    assert copies == [queue.queue_dir / f'{seeded.id}.json'], 'no archive copy'
    assert events == []
    assert out == blank_resolve_outcome()


def test_the_guard_is_handed_the_stored_record_not_a_caller_snapshot(tmp_path: Path) -> None:
    """The record changed since it was seeded; the guard sees the stored one.

    That the read happens under the lock is pinned by the server's race tests
    (``test_policy_table_boundary.py::TestIdentityGateHoldsUnderTheLock``).
    """
    queue = EscalationQueue(tmp_path / 'esc')
    seeded = seed_escalation(queue, level=1, task_id='8477')
    claimed = queue.claim_policy_class(
        seeded.id, policy_class='landing_provenance', claimed_by=_EXECUTOR,
        refuse=lambda _r: None,
    )
    assert claimed.record is not None
    seen: list[Escalation] = []

    queue.resolve(seeded.id, 'text', dismiss=True, resolved_by='x', guard=seen.append)

    (handed,) = seen
    assert handed.claimed_at == claimed.record.claimed_at


def test_a_guard_that_returns_lets_the_close_apply(tmp_path: Path) -> None:
    queue = EscalationQueue(tmp_path / 'esc')
    seeded = seed_escalation(queue, level=1, task_id='8477')
    out = blank_resolve_outcome()

    queue.resolve(
        seeded.id, 'text', dismiss=True, resolved_by='x', outcome=out, guard=lambda _r: None,
    )

    assert out['applied'] is True
    stored = queue.get(seeded.id)
    assert stored is not None
    assert stored.status == 'dismissed'


def test_the_guard_is_not_called_on_an_already_terminal_record(tmp_path: Path) -> None:
    queue = EscalationQueue(tmp_path / 'esc')
    seeded = seed_escalation(queue, level=1, task_id='8477')
    first = queue.resolve(seeded.id, 'first', dismiss=True, resolved_by='x')
    assert first is not None
    called: list[str] = []

    again = queue.resolve(
        seeded.id, 'second', dismiss=True, resolved_by='y',
        guard=lambda record: called.append(record.id),
    )

    assert called == []
    assert again is not None
    assert (again.status, again.resolution, again.resolved_by) == ('dismissed', 'first', 'x')


def test_the_member_cascade_does_not_carry_the_guard(tmp_path: Path) -> None:
    queue = EscalationQueue(tmp_path / 'esc')
    members = [seed_escalation(queue, level=1, task_id='8477') for _ in range(2)]
    l2 = seed_escalation(queue, level=2, task_id='8477', members=[m.id for m in members])
    guarded: list[str] = []

    queue.resolve(
        l2.id, 'text', dismiss=True, resolved_by='x', resolution_class='benign',
        guard=lambda record: guarded.append(record.id),
    )

    assert guarded == [l2.id]
    for member in members:
        stored = queue.get(member.id)
        assert stored is not None
        assert stored.status == 'dismissed'
