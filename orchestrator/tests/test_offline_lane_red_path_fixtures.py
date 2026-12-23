"""The red-path lane fixture's own contract (``_offline_lane_red_path_fixtures``): its stalled episode save."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
from collections.abc import Callable
from typing import ParamSpec, TypeVar

import pytest
from _lane_episode_fakes import Clock
from _offline_lane_red_path_fixtures import (
    LANE_COMMAND,
    RED_A,
    A,
    RedPathLane,
    Run,
    lane_test_timeout,
    stall_episode_saves,
)

from orchestrator.offline_lane_episode_state import CommandRecord, EpisodeStore

P = ParamSpec('P')
T = TypeVar('T')


class ThreadPerSubmit(concurrent.futures.ThreadPoolExecutor):
    """An executor that runs every call on a thread it starts for that call; shutting down with wait joins them all."""

    def __init__(self) -> None:
        super().__init__(max_workers=1)
        self.threads: list[threading.Thread] = []

    def submit(
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs,
    ) -> concurrent.futures.Future[T]:
        future: concurrent.futures.Future[T] = concurrent.futures.Future()

        def run() -> None:
            if not future.set_running_or_notify_cancel():
                return
            try:
                result = fn(*args, **kwargs)
            except BaseException as exc:
                future.set_exception(exc)
            else:
                future.set_result(result)

        thread = threading.Thread(target=run, name=f'thread-per-submit-{len(self.threads)}')
        self.threads.append(thread)
        thread.start()
        return future

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        if wait:
            for thread in self.threads:
                thread.join()
        super().shutdown(wait=wait, cancel_futures=cancel_futures)


@pytest.mark.asyncio
async def test_a_save_attempted_under_the_stall_is_in_flight_until_the_stall_ends_then_refused(tmp_path):
    store = EpisodeStore(tmp_path, clock=Clock())

    with stall_episode_saves() as attempted:
        save = asyncio.ensure_future(asyncio.to_thread(store.save, CommandRecord.empty(LANE_COMMAND.name)))
        await attempted.wait()
        assert not save.done()

    with pytest.raises(OSError):
        await save
    assert store.commands() == []


@pytest.mark.asyncio
async def test_a_save_on_the_loop_thread_under_the_stall_fails_at_once_instead_of_freezing_the_loop(tmp_path):
    store = EpisodeStore(tmp_path, clock=Clock())

    with stall_episode_saves() as attempted, pytest.raises(AssertionError, match='on the loop thread'):
        store.save(CommandRecord.empty(LANE_COMMAND.name))

    assert not attempted.is_set()
    assert store.commands() == []


@pytest.mark.asyncio
@pytest.mark.medium
@pytest.mark.usefixtures('code_default_config')
@pytest.mark.timeout(lane_test_timeout(drives=2))
async def test_a_drive_held_on_a_stalled_save_stops_the_worker_mid_save_when_the_save_runs_on_a_fresh_thread(
    tmp_path, monkeypatch,
):
    lane = await RedPathLane.open(tmp_path, monkeypatch)
    await lane.advance(RED_A, RED_A)
    asyncio.get_running_loop().set_default_executor(ThreadPerSubmit())

    with stall_episode_saves() as attempted:
        await lane.rerun(Run(passed=(A,)), until=attempted)

    live = lane.episode(A)
    assert live is not None
    assert live.ended_at is None
