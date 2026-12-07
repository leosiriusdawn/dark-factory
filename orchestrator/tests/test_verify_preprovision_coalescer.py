"""PreprovisionCoalescer: one cold pre-provision per continuous use of a worktree.

Driven through the public seam only (``in_use``, ``provision_once``, ``len``)
on a fake clock, so every TTL boundary is reached by advancing the clock rather
than by sleeping.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from orchestrator.verify_preprovision_coalescer import PreprovisionCoalescer

TTL = 300.0
DEFECT = 'followup:5656:esc-5656-5-preprovision-ttl'


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, secs: float) -> None:
        self.now += secs


class RecordingProvision:
    def __init__(self, result: bool = True) -> None:
        self.calls = 0
        self.result = result

    async def __call__(self) -> bool:
        self.calls += 1
        return self.result


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def coalescer(clock: FakeClock) -> PreprovisionCoalescer:
    return PreprovisionCoalescer(ttl=TTL, clock=clock)


def _worktree(tmp_path: Path, name: str = 'wt') -> Path:
    path = tmp_path / name
    path.mkdir()
    return path


@pytest.mark.asyncio
@pytest.mark.parametrize('result', [True, False])
async def test_first_provision_runs_and_returns_its_result(
    coalescer: PreprovisionCoalescer, tmp_path: Path, result: bool,
):
    provision = RecordingProvision(result)

    assert await coalescer.provision_once(_worktree(tmp_path), provision) is result
    assert provision.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('first_result', [True, False])
async def test_provision_within_ttl_is_skipped_even_after_a_failure(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path, first_result: bool,
):
    wt = _worktree(tmp_path)
    provision = RecordingProvision(first_result)
    await coalescer.provision_once(wt, provision)

    clock.advance(TTL - 1)
    assert await coalescer.provision_once(wt, provision) is True
    assert provision.calls == 1


@pytest.mark.asyncio
async def test_idle_worktree_past_ttl_reprovisions(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    provision = RecordingProvision()
    await coalescer.provision_once(wt, provision)

    clock.advance(TTL + 1)
    assert await coalescer.provision_once(wt, provision) is True
    assert provision.calls == 2


@pytest.mark.asyncio
@pytest.mark.defect(DEFECT)
async def test_in_use_worktree_past_ttl_is_never_reprovisioned(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    provision = RecordingProvision()
    with coalescer.in_use(wt):
        await coalescer.provision_once(wt, provision)
        clock.advance(TTL + 1)
        assert await coalescer.provision_once(wt, provision) is True

    assert provision.calls == 1


@pytest.mark.asyncio
async def test_use_begun_while_fresh_inherits_the_provision(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    provision = RecordingProvision()
    await coalescer.provision_once(wt, provision)

    clock.advance(TTL - 1)
    with coalescer.in_use(wt):
        clock.advance(TTL + 1)
        assert await coalescer.provision_once(wt, provision) is True

    assert provision.calls == 1


@pytest.mark.asyncio
async def test_closed_use_does_not_extend_the_marker(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    provision = RecordingProvision()
    with coalescer.in_use(wt):
        await coalescer.provision_once(wt, provision)
        clock.advance(TTL + 1)

    assert await coalescer.provision_once(wt, provision) is True
    assert provision.calls == 2


@pytest.mark.asyncio
async def test_concurrent_callers_share_one_provision(
    coalescer: PreprovisionCoalescer, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    calls = 0
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocking_provision() -> bool:
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return True

    first = asyncio.create_task(coalescer.provision_once(wt, blocking_provision))
    await entered.wait()
    second = asyncio.create_task(coalescer.provision_once(wt, blocking_provision))
    for _ in range(5):
        await asyncio.sleep(0)
    release.set()

    assert await asyncio.gather(first, second) == [True, True]
    assert calls == 1


@pytest.mark.asyncio
async def test_symlink_shares_the_worktree_marker(
    coalescer: PreprovisionCoalescer, tmp_path: Path,
):
    wt = _worktree(tmp_path)
    link = tmp_path / 'link'
    link.symlink_to(wt, target_is_directory=True)
    provision = RecordingProvision()

    await coalescer.provision_once(wt, provision)
    assert await coalescer.provision_once(link, provision) is True
    assert provision.calls == 1


@pytest.mark.asyncio
async def test_raising_provision_propagates_and_marks_nothing_done(
    coalescer: PreprovisionCoalescer, tmp_path: Path,
):
    wt = _worktree(tmp_path)

    async def broken_provision() -> bool:
        raise RuntimeError('uv exploded')

    with pytest.raises(RuntimeError, match='uv exploded'):
        await coalescer.provision_once(wt, broken_provision)

    provision = RecordingProvision()
    assert await coalescer.provision_once(wt, provision) is True
    assert provision.calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(('age_of_a', 'tracked'), [(TTL + 1, 1), (TTL - 1, 2)])
async def test_stale_idle_entries_are_evicted(
    coalescer: PreprovisionCoalescer, clock: FakeClock, tmp_path: Path,
    age_of_a: float, tracked: int,
):
    await coalescer.provision_once(_worktree(tmp_path, 'a'), RecordingProvision())

    clock.advance(age_of_a)
    await coalescer.provision_once(_worktree(tmp_path, 'b'), RecordingProvision())

    assert len(coalescer) == tracked


def test_negative_ttl_is_rejected():
    with pytest.raises(ValueError, match='-1'):
        PreprovisionCoalescer(ttl=-1)
