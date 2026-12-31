"""The later runs of a unit that failed at its first attempt although its recording held
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6 The later runs): whether another is made and
for how long, how each one ended, and when two of them agree.

``run`` makes up to MAX_LATER_RUNS of them at once, before it returns the failure, and they stop when
two agree. The compiled client asks for each through ``df_verify_units.py later-run``, which is grant
here, performs what it grants, stops a run at its limit and journals how it ended; it decides nothing.
divergence.py reads what they say.

They begin only when every run that may still be needed fits, at the length of the longer of the first
attempt and the recorded run, into what is left of three bounds: the time the project's runner gives
the unit, the command's own limit, and SESSION_SECONDS for the session. So no lane budget changes and
a failure does not become a timeout (INV-16). A run may take its share of what is left, at least that
longest run and at most cap of it, since an ordinary run may be a little longer than the one before.
"""
from __future__ import annotations

import fcntl
import os
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from df_child_trace import program_started

from orchestrator.verify_cache.units import decide, journal
from orchestrator.verify_cache.units.documents import LaterRunOutcome, load_session

#: How many later runs a unit gets at most: enough for two to agree, one more having been stopped or
#: having said the opposite.
MAX_LATER_RUNS: Final = 3
#: What all the later runs of one session may take together (A8.6).
SESSION_SECONDS: Final = 600.0
#: What one later run costs beside its test: the call that grants it, on a loaded host, and the kill,
#: which the client gives up on after this long.
OVERHEAD_SECONDS: Final = 5.0
_CAP_TIMES: Final = 3
_CAP_SECONDS: Final = 10.0


@dataclass(frozen=True)
class FirstAttempt:
    """A failed first attempt asking for a later run: its unit and directory, how long it took, the time
    its runner gives the unit (None: unlimited) and how much of that has passed, and the temporary
    directory the run would have."""

    test_unit: str
    unit_dir: str
    seconds: float
    limit_seconds: float | None
    elapsed_seconds: float
    unit_temp: str


@dataclass(frozen=True)
class Granted:
    """The run is made, and stopped after *limit_seconds*."""

    limit_seconds: float


@dataclass(frozen=True)
class Refused:
    """No further run is made: too little time is left, as *reason* says."""

    reason: str


@dataclass(frozen=True)
class Settled:
    """No further run is needed: two agreed, or all have been made."""


def cap(longest_seconds: float) -> float:
    """The most a run may take however much time is left: a small multiple of the longest run, so one
    unit's runs do not take the session's whole time while another unit fails."""
    return _CAP_TIMES * longest_seconds + _CAP_SECONDS


def share(left_seconds: float, longest_seconds: float, runs: int) -> float | None:
    """How long the next run may take when *runs* may still be needed and *left_seconds* are left: its
    part, between *longest_seconds* and its cap; None when they do not all fit."""
    if runs * (longest_seconds + OVERHEAD_SECONDS) > left_seconds:
        return None
    return min(max(longest_seconds, left_seconds / runs - OVERHEAD_SECONDS), cap(longest_seconds))


def outcomes(session_dir: Path, unit_dir: str, records: Iterable[journal.Record]) -> tuple[LaterRunOutcome, ...]:
    """How each later run of the unit in *unit_dir* that *records* say ended did so, in order. Whether a
    run started its test is read from its trace: the tracer exits 1 when it cannot start one, as a
    test that fails may."""
    return tuple(
        _outcome(session_dir, record) for record in records
        if isinstance(record, journal.LaterRunEnded) and record.unit_dir == unit_dir
    )


def _outcome(session_dir: Path, ended: journal.LaterRunEnded) -> LaterRunOutcome:
    if ended.stopped:
        return LaterRunOutcome.STOPPED
    directory = journal.later_run_directory(session_dir, ended.unit_dir, ended.number)
    if not program_started(directory / journal.TRACE):
        return LaterRunOutcome.NOT_STARTED
    return LaterRunOutcome.PASSED if ended.exit_code == 0 else LaterRunOutcome.FAILED


def agreed(ended: Sequence[LaterRunOutcome]) -> LaterRunOutcome | None:
    """How two of the later runs both ended, passed or failed; None while no two did. A run that was
    stopped or never started counts for neither side."""
    return next((side for side in (LaterRunOutcome.PASSED, LaterRunOutcome.FAILED) if ended.count(side) >= 2), None)


def grant(session_dir: Path, attempt: FirstAttempt, number: int, now: datetime) -> Granted | Refused | Settled:
    """Whether the later run *number* of *attempt*'s unit is made. One that is has its directory, with
    its limit in seconds as text under LATER_LIMIT, and its LaterRunGranted record. Grants of one session
    take turns, so together they never take more than SESSION_SECONDS. ValueError naming the unit when
    *number* is not the next, or its decision holds no recording; OSError or DocumentError when the
    decision or the session cannot be read."""
    with _taking_turns(session_dir):
        records = journal.later_run_records(session_dir)
        made = sum(1 for record in records
                   if isinstance(record, journal.LaterRunGranted) and record.unit_dir == attempt.unit_dir)
        if number != made + 1:
            raise ValueError(f'later run {number} of {attempt.test_unit!r} is asked for after {made}')
        if number > MAX_LATER_RUNS or agreed(outcomes(session_dir, attempt.unit_dir, records)) is not None:
            return Settled()
        runs, longest = MAX_LATER_RUNS - made, _longest_seconds(session_dir, attempt)
        left = _least_left(session_dir, attempt, records, now)
        limit = share(left.seconds, longest, runs)
        if limit is None:
            needed = runs * (longest + OVERHEAD_SECONDS)
            return Refused(f'{left.seconds:.1f}s are left of {left.bound}, and {runs} runs may need {needed:.1f}s')
        _hand_over(session_dir, journal.LaterRunGranted(attempt.unit_dir, number, limit, attempt.unit_temp))
        return Granted(limit)


@dataclass(frozen=True)
class _Left:
    """What is left of one bound on the later runs, which *bound* names for a reader."""

    seconds: float
    bound: str


def _longest_seconds(session_dir: Path, attempt: FirstAttempt) -> float:
    recorded = decide.recorded_seconds(session_dir, attempt.test_unit)
    if recorded is None:
        raise ValueError(f'the decision of {attempt.test_unit!r} holds no recording a later run could settle')
    return max(attempt.seconds, recorded)


def _least_left(
    session_dir: Path, attempt: FirstAttempt, records: Sequence[journal.LaterRun], now: datetime,
) -> _Left:
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    bounds = [
        _Left((session.command_ends_at - now).total_seconds(), "the command's own limit"),
        _Left(SESSION_SECONDS - _taken_seconds(records), "the session's ten minutes for later runs"),
    ]
    if attempt.limit_seconds is not None:
        bounds.append(_Left(attempt.limit_seconds - attempt.elapsed_seconds, "--limit, the unit's own time"))
    return min(bounds, key=lambda left: left.seconds)


def _taken_seconds(records: Sequence[journal.LaterRun]) -> float:
    """What the session's later runs took, each that has not ended counted at all it may take."""
    taken: dict[tuple[str, int], float] = {}
    for record in records:
        seconds = record.limit_seconds if isinstance(record, journal.LaterRunGranted) else record.wall_seconds
        taken[record.unit_dir, record.number] = seconds
    return sum(taken.values())


def _hand_over(session_dir: Path, granted: journal.LaterRunGranted) -> None:
    """Makes the run's directory with its limit, then journals it: a call that fails part way exits
    non-zero, and the client then makes no run."""
    directory = journal.later_run_directory(session_dir, granted.unit_dir, granted.number)
    directory.mkdir()
    (directory / journal.LATER_LIMIT).write_text(f'{granted.limit_seconds:.6f}')
    journal.append(session_dir, granted)


@contextmanager
def _taking_turns(session_dir: Path) -> Iterator[None]:
    descriptor = os.open(session_dir / journal.LATER_RUNS_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)
