"""Whether a lane test's failing evidence is explained by starvation of the idle-priority lane.

A test's failing evidence is explained by starvation when every run it failed in
shows a test-harness wall-clock bound firing in a window the lane measured as
starved. The lane measures each sub-run's window itself, as the host PSI some-stall
totals read before and after it. The rule, the threshold and its measurement basis
are ``plans/offline-lane-red-path-prd.md`` D6, as amended by task 12679.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Final, TypeAlias

from shared.junit_cases import is_pytest_timeout_message
from shared.psi import parse_pressure_totals, read_pressure

from orchestrator.offline_lane_nextest import is_nextest_timeout
from orchestrator.offline_lane_records import RunRecord, WindowPressure

STARVED_CPU_SOME_PERCENT: Final = 30.0

_HARNESS_TIMEOUT_EXCEPTIONS: Final = (
    'shared.testing_own_time.OwnTimeExceeded',
    'shared.testing_own_time.WallLimitExceeded',
    'textual.pilot.WaitForScreenTimeout',
)
_HARNESS_TIMEOUT_EXCEPTION = re.compile(
    '(?:' + '|'.join(re.escape(name) for name in _HARNESS_TIMEOUT_EXCEPTIONS) + ')(?::|$)'
)
_MICROSECONDS_PER_SECOND: Final = 1_000_000


@dataclass(frozen=True)
class HostStallSnapshot:
    """The host's cumulative CPU and IO some stall, in microseconds, at a monotonic instant."""

    at_secs: float
    cpu_some_us: int
    io_some_us: int


PressureMeter: TypeAlias = Callable[[], HostStallSnapshot]


def _some_total(read: Callable[[str], str], name: str) -> int:
    totals = parse_pressure_totals(read(name))
    if totals is None:
        raise ValueError(f'host {name} pressure carries no stall total')
    return totals['some_total']


def host_pressure_totals(
    *,
    read: Callable[[str], str] = read_pressure,
    clock: Callable[[], float] = time.monotonic,
) -> HostStallSnapshot:
    """The host's some-stall totals now.

    Raises OSError for an unreadable pressure file and ValueError for one carrying no
    total; ``orchestrator/src/orchestrator/offline_lane_runs.py::launch`` logs any meter
    failure and records the sub-run with no reading.
    """
    cpu = _some_total(read, 'cpu')
    io = _some_total(read, 'io')
    return HostStallSnapshot(at_secs=clock(), cpu_some_us=cpu, io_some_us=io)


def _percent(stall_us: int, elapsed_us: float) -> float:
    return min(100.0, 100.0 * stall_us / elapsed_us)


def window_pressure(before: HostStallSnapshot | None, after: HostStallSnapshot | None) -> WindowPressure | None:
    """The mean stall percentages between two readings; None when they do not bound a window."""
    if before is None or after is None:
        return None
    elapsed_us = (after.at_secs - before.at_secs) * _MICROSECONDS_PER_SECOND
    cpu_us = after.cpu_some_us - before.cpu_some_us
    io_us = after.io_some_us - before.io_some_us
    if elapsed_us <= 0 or cpu_us < 0 or io_us < 0:
        return None
    return WindowPressure(cpu_some_percent=_percent(cpu_us, elapsed_us), io_some_percent=_percent(io_us, elapsed_us))


def starved(pressure: WindowPressure | None) -> bool:
    return pressure is not None and pressure.cpu_some_percent >= STARVED_CPU_SOME_PERCENT


def is_harness_timeout(first_line: str) -> bool:
    """Whether a failure's first line is a test-harness wall-clock bound firing, not a product timeout.

    The numeric leg's bound is cargo-nextest's per-test terminate-after, its ``TIMEOUT`` status line.
    """
    return (
        is_pytest_timeout_message(first_line)
        or is_nextest_timeout(first_line)
        or _HARNESS_TIMEOUT_EXCEPTION.match(first_line) is not None
    )


def _failure_lines(run: RunRecord, node: str) -> list[str]:
    return [failure.first_line for failure in run.failures if failure.node == node]


def explained_by_starvation(node: str, runs: Iterable[RunRecord | None]) -> bool:
    """Whether *node* failed in at least one of *runs*, each time a harness timeout in a starved window."""
    failed_in = [(run, lines) for run in runs if run is not None and (lines := _failure_lines(run, node))]
    return bool(failed_in) and all(
        starved(run.pressure) and all(is_harness_timeout(line) for line in lines) for run, lines in failed_in
    )
