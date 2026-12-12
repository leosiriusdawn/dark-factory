"""Drive the REAL ``orchestrator.verify.run_verification`` on the virtual clock.

``shared/src/shared/testing_virtual_clock.py``'s loop refuses executor and
thread work, and a verify leg does three pieces of such I/O around its command:
``orchestrator/pytest_temp_root.py::private_pytest_temp_root`` allocates and
removes the leg's pytest temp root on an executor,
``verify_event_channel.py::allocate_verify_event_log_off_loop`` creates, reads
and removes the leg's event channel on one, and
``verify.py::_report_ruff_config_escape`` probes ruff's config on a thread.
``virtual_clock_leg_io`` stands in for all three with in-loop doubles. None
sits inside a leg's timed window, so no stub moves a leg's ``duration_secs``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch

from orchestrator.pytest_temp_root import PytestTempRoot
from orchestrator.verify_event_channel import (
    VerifyEventChannel,
    VerifyEventLog,
    allocate_verify_event_log,
)

EscapeProbe = Callable[[Path], Awaitable[None]]


@contextlib.asynccontextmanager
async def _unallocated_temp_root():
    yield PytestTempRoot(None)


@dataclass(frozen=True)
class _InLoopEventLog(VerifyEventLog):
    async def read_off_loop(self) -> VerifyEventChannel:
        return self.read()


@contextlib.asynccontextmanager
async def _in_loop_event_log(*, role: str) -> AsyncIterator[VerifyEventLog]:
    with allocate_verify_event_log(role=role) as event_log:
        yield _InLoopEventLog(event_log.path, event_log.verify_id)


async def _no_escape_probe(worktree: Path) -> None:
    return None


@contextlib.contextmanager
def virtual_clock_leg_io(escape_probe: EscapeProbe | None = None) -> Iterator[None]:
    """Patch a leg's off-loop I/O with in-loop doubles; *escape_probe* replaces the ruff probe.

    The temp root double yields ``PytestTempRoot(None)``, the type's own
    "allocation failed" shape, whose ``export_into`` passes the env through.
    The event channel double runs the synchronous allocator, so the leg still
    gets a real channel file.
    """
    with (
        patch('orchestrator.verify.private_pytest_temp_root', _unallocated_temp_root),
        patch('orchestrator.verify.allocate_verify_event_log_off_loop', _in_loop_event_log),
        patch(
            'orchestrator.verify._report_ruff_config_escape',
            side_effect=escape_probe or _no_escape_probe,
        ),
    ):
        yield
