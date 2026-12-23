"""GraphitiBackend's identity lock excludes across processes (task 13035, PRD boundary rows 1-7).

Every acquiring side runs in a real child process (_identity_lock_processes);
the parent only spawns, reads lines, probes holds and reaps, each wait bounded
by the child's own time. Children print outcomes as JSON lines and append their
graph writes and hold boundaries to one shared events file.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from _identity_hold_children import finish, read_line, reap
from _identity_lock_processes import (
    FOREIGN_WAIT_PREFIX,
    first_line,
    outcomes,
    read_events,
    reap_fresh,
    release,
    spawn_role,
)

from fused_memory.backends.identity_holds import default_namespace, held_names, hold_name, try_hold

pytestmark = [pytest.mark.medium]

_REFUSE_BOUND_S = '0.2'
_UNREACHED_BOUND_S = '60'
_CANCEL_AFTER_S = '0.3'
_PROBE_ATTEMPTS = 10_000

Spawn = Callable[..., subprocess.Popen[str]]


@pytest.fixture
def ns() -> str:
    return default_namespace()


@pytest.fixture
def events(tmp_path: Path) -> Path:
    return tmp_path / 'events'


@pytest.fixture
def spawn() -> Iterator[Spawn]:
    """spawn_role, with every child finished at teardown whatever the test's outcome."""
    children: list[subprocess.Popen[str]] = []

    def _spawn(role: str, *args: str) -> subprocess.Popen[str]:
        child = spawn_role(role, *args)
        children.append(child)
        return child

    yield _spawn
    for child in children:
        finish(child)


def _holder(spawn: Spawn, ns: str, group: str, events: Path) -> subprocess.Popen[str]:
    child = spawn('hold', ns, group, str(events), 'H')
    assert outcomes(first_line(child)) == [{'outcome': 'held', 'pid': child.pid}]
    return child


def _end_hold(holder: subprocess.Popen[str]) -> None:
    release(holder)
    assert reap(holder) == 0


def _take_free(name: str) -> None:
    """Bind *name* within a bounded number of attempts, no sleeping, then release it.

    A poller only ever binds for an instant between its sleeps, so a name it is
    not sitting on is free on almost every attempt.
    """
    for _ in range(_PROBE_ATTEMPTS):
        probe = try_hold(name)
        if probe is not None:
            probe.release()
            return
    pytest.fail(f'{name!r} stayed bound for {_PROBE_ATTEMPTS} attempts')


@pytest.mark.timing(reason='the MAINTENANCE acquire bound expiring is the refusal under test')
def test_row1_a_bounded_move_refuses_naming_the_other_process(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    holder = _holder(spawn, ns, 'g', events)

    mover = spawn('move', ns, 'g', str(events), 'M', _REFUSE_BOUND_S)
    assert reap_fresh(mover) == 0
    (outcome,) = outcomes(finish(mover))

    assert outcome['outcome'] == 'busy'
    assert outcome['error'] == 'IdentityLockBusy'
    assert outcome['group_id'] == 'g'
    assert outcome['holder_pid'] == holder.pid
    assert outcome['waited_s'] >= float(_REFUSE_BOUND_S)
    assert [line for line in read_events(events) if line.startswith('M ')] == []
    _end_hold(holder)


def test_row2_a_waiting_move_runs_after_the_hold_and_never_interleaves(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    holder = _holder(spawn, ns, 'g', events)
    mover = spawn('move', ns, 'g', str(events), 'M', _UNREACHED_BOUND_S)

    assert first_line(mover).startswith(FOREIGN_WAIT_PREFIX)
    _end_hold(holder)
    assert reap(mover) == 0

    assert outcomes(finish(mover)) == [{'outcome': 'done'}]
    assert read_events(events) == ['H enter', 'H exit', 'M query']


def test_row3_a_killed_holder_leaves_no_hold(spawn: Spawn, ns: str, events: Path) -> None:
    holder = _holder(spawn, ns, 'g', events)

    holder.kill()
    reap(holder)

    assert hold_name(ns, 'g') not in [name for name, _ in held_names(ns)]
    mover = spawn('move', ns, 'g', str(events), 'M', _UNREACHED_BOUND_S)
    assert reap_fresh(mover) == 0
    assert outcomes(finish(mover)) == [{'outcome': 'done'}]


def _requesters(
    spawn: Spawn, ns: str, events: Path, inside: str,
) -> list[subprocess.Popen[str]]:
    """R1 asking for g1 then g2 and R2 for g2 then g1, both ready; *inside* is the request role's."""
    first = spawn('request', ns, str(events), 'R1', inside, 'g1', 'g2')
    second = spawn('request', ns, str(events), 'R2', inside, 'g2', 'g1')
    for requester in (first, second):
        assert outcomes(first_line(requester)) == [{'outcome': 'ready'}]
    return [first, second]


def _all_done(requesters: list[subprocess.Popen[str]]) -> None:
    for requester in requesters:
        assert reap(requester) == 0
        assert outcomes(finish(requester))[-1] == {'outcome': 'done'}


def test_row4a_opposite_orders_exclude_each_other_and_both_complete(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    first, second = _requesters(spawn, ns, events, 'pause')

    release(first)
    assert outcomes(read_line(first)) == [{'outcome': 'entered'}]
    release(second)
    assert read_line(second).startswith(FOREIGN_WAIT_PREFIX)
    release(first)
    assert outcomes(read_line(second)) == [{'outcome': 'entered'}]
    release(second)
    _all_done([first, second])

    assert read_events(events) == ['R1 enter', 'R1 exit', 'R2 enter', 'R2 exit']


def test_row4b_waiting_requesters_do_not_sit_on_the_free_group(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    holder = _holder(spawn, ns, 'g2', events)
    requesters = _requesters(spawn, ns, events, 'through')

    for requester in requesters:
        release(requester)
    for requester in requesters:
        assert read_line(requester).startswith(FOREIGN_WAIT_PREFIX)
    _take_free(hold_name(ns, 'g1'))
    _end_hold(holder)
    _all_done(requesters)


@pytest.mark.timing(reason='the acquire bound expiring on a second backend is the refusal under test')
def test_row5_two_backends_in_one_process_exclude_each_other(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    child = spawn('two_backends', ns, 'g', str(events), _REFUSE_BOUND_S)
    assert reap_fresh(child) == 0
    waits, reenters = outcomes(finish(child))

    assert waits['outcome'] == 'busy'
    assert waits['error'] == 'IdentityLockBusy'
    assert waits['holder_pid'] == waits['pid'] == child.pid
    assert reenters == {
        'case': 'a_reenters_through_b',
        'outcome': 'refused',
        'error': 'IdentityLockReentry',
        'group_id': 'g',
    }


def test_row6_a_lower_group_under_a_hold_is_refused_and_left_free(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    child = spawn('order', ns, str(events))
    assert reap_fresh(child) == 0

    assert outcomes(finish(child)) == [{
        'outcome': 'refused',
        'error': 'IdentityLockOrder',
        'group_id': 'a',
        'held': ['b'],
        'a_free_afterwards': True,
    }]


@pytest.mark.timing(reason='the cancellation deadline cutting an unbounded wait short is the behaviour under test')
def test_row7_a_cancelled_wait_leaks_nothing_and_holds_nothing(
    spawn: Spawn, ns: str, events: Path,
) -> None:
    holder = _holder(spawn, ns, 'g', events)
    waiter = spawn('cancel', ns, 'g', str(events), _CANCEL_AFTER_S)

    (cancelled,) = outcomes(first_line(waiter))
    assert cancelled['outcome'] == 'cancelled'
    assert cancelled['after'] == cancelled['before']
    _end_hold(holder)

    probe = try_hold(hold_name(ns, 'g'))
    assert probe is not None
    probe.release()
    assert waiter.poll() is None
