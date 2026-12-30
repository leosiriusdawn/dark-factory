"""A raw identity write site refuses while another process holds its graph (task 13037, PRD boundary row 13).

Each site runs in a real child process (_identity_lock_processes' raw_site role)
under a MAINTENANCE acquire bound. The holder is another real child. Children
print outcomes as JSON lines and append their graph writes to one shared events
file, so a refused site is seen to write nothing.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from _identity_hold_children import finish, reap
from _identity_lock_processes import (
    first_line,
    outcomes,
    read_events,
    reap_fresh,
    release,
    spawn_role,
)

from fused_memory.backends.identity_holds import default_namespace

pytestmark = [pytest.mark.medium]

_REFUSE_BOUND_S = '0.2'
_UNREACHED_BOUND_S = '60'

Spawn = Callable[..., subprocess.Popen[str]]

SITES = [
    pytest.param('rekey', ['M query'] * 3, id='rekey'),
    pytest.param('junk_key', ['M delete'], id='junk_key'),
    pytest.param('purge', ['M query'], id='purge'),
]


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


def _site_writes(events: Path) -> list[str]:
    return [line for line in read_events(events) if line.startswith('M ')]


@pytest.mark.timing(reason='the MAINTENANCE acquire bound expiring is the refusal under test')
@pytest.mark.parametrize(('site', 'writes'), SITES)
def test_a_raw_site_refuses_naming_the_other_process_and_writes_nothing(
    spawn: Spawn, ns: str, events: Path, site: str, writes: list[str],
) -> None:
    holder = spawn('hold', ns, 'g', str(events), 'H')
    assert outcomes(first_line(holder)) == [{'outcome': 'held', 'pid': holder.pid}]

    mover = spawn('raw_site', ns, 'g', str(events), 'M', _REFUSE_BOUND_S, site)
    assert reap_fresh(mover) == 0
    (outcome,) = outcomes(finish(mover))

    assert outcome['outcome'] == 'busy'
    assert outcome['error'] == 'IdentityLockBusy'
    assert outcome['group_id'] == 'g'
    assert outcome['holder_pid'] == holder.pid
    assert outcome['waited_s'] >= float(_REFUSE_BOUND_S)
    assert _site_writes(events) == []
    release(holder)
    assert reap(holder) == 0


@pytest.mark.parametrize(('site', 'writes'), SITES)
def test_a_raw_site_on_a_free_graph_writes(
    spawn: Spawn, ns: str, events: Path, site: str, writes: list[str],
) -> None:
    mover = spawn('raw_site', ns, 'g', str(events), 'M', _UNREACHED_BOUND_S, site)
    assert reap_fresh(mover) == 0

    assert outcomes(finish(mover)) == [{'outcome': 'done'}]
    assert _site_writes(events) == writes
