"""A one-worker default executor whose worker a row can hold, so a job submitted meanwhile stays queued.

A cancellation can drop an ``asyncio.to_thread`` job only while the job is
still queued: one already running finishes regardless. So a row that pins the
``asyncio.shield`` around a worker-thread hop holds the loop's one worker,
waits until the hop's job is queued behind it, and cancels then. Without the
shield, that cancellation cancels the queued job and it never runs.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, ParamSpec, TypeVar

_P = ParamSpec('_P')
_T = TypeVar('_T')


class HeldWorker(ThreadPoolExecutor):
    """One worker, which :meth:`hold` occupies until :meth:`release`.

    :attr:`queued` is the future of the first job submitted while the worker
    is held, and :attr:`job_queued` is set when it is submitted.
    ``asyncio.to_thread`` submits from the loop thread, so the event is set
    there.
    """

    def __init__(self) -> None:
        super().__init__(max_workers=1, thread_name_prefix='held-worker')
        self._gate = threading.Event()
        self._held = False
        self.queued: Future[Any] | None = None
        self.job_queued = asyncio.Event()

    def hold(self) -> None:
        """Occupy the one worker, so every job submitted from now on waits behind it."""
        super().submit(self._gate.wait)
        self._held = True

    def release(self) -> None:
        """Free the worker; the queued jobs then run in order."""
        self._gate.set()

    def submit(self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> Future[_T]:
        future = super().submit(fn, *args, **kwargs)
        if self._held and self.queued is None:
            self.queued = future
            self.job_queued.set()
        return future


def install_held_worker() -> HeldWorker:
    """Make a fresh :class:`HeldWorker` the running loop's default executor.

    Install it before the code under test hops to a thread, so every hop in
    the row reaches it. The row must :meth:`HeldWorker.release` it in a
    ``finally``: the loop's executor shutdown waits for a held worker.
    """
    worker = HeldWorker()
    asyncio.get_running_loop().set_default_executor(worker)
    return worker
