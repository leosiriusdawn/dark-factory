"""What a two-host drift check concludes from its legs (task 11000).

The drift check runs one commit's full gate on the dispatching host and on a
remote. A disagreement counts only once the failing leg has failed again on
its own host at the same commit; a leg that ended without a verdict concludes
nothing. ``conclude`` holds those rules, symmetric in which host failed, and
reaches the hosts only through the ``DivergenceProbe`` port.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from orchestrator.verify import VerifyResult


class DriftLeg(StrEnum):
    """Which host a drift-check run belongs to."""

    LOCAL = 'local'
    REMOTE = 'remote'


class DriftOutcome(StrEnum):
    """What one drift check concluded."""

    AGREED = 'agreed'
    DIVERGED = 'diverged'
    FLAKED = 'flaked'
    FIXED_SINCE = 'fixed_since'
    NO_RESULT = 'no_result'


class NoResultReason(StrEnum):
    """Why a drift check concluded nothing."""

    LEG_INCOMPLETE = 'leg_incomplete'
    RERUN_UNAVAILABLE = 'rerun_unavailable'
    RERUN_INCOMPLETE = 'rerun_incomplete'
    RUNNER_UNAVAILABLE = 'runner_unavailable'
    NO_ELIGIBLE_REMOTE = 'no_eligible_remote'


@dataclass(frozen=True)
class DriftLegRun:
    """One full-gate run of a drift leg on its host at one commit."""

    leg: DriftLeg
    host: str
    sha: str
    passed: bool
    category: str
    incomplete_causes: tuple[str, ...]

    @property
    def completed(self) -> bool:
        """Whether the run reached a verdict; an unrecorded completion counts as reached."""
        return self.passed or not self.incomplete_causes

    @classmethod
    def of(cls, leg: DriftLeg, host: str, sha: str, result: VerifyResult) -> DriftLegRun:
        return cls(
            leg=leg,
            host=host,
            sha=sha,
            passed=result.passed,
            category=result.category,
            incomplete_causes=tuple(str(cause) for cause in result.incomplete_causes or ()),
        )

    def to_wire(self) -> dict[str, Any]:
        return {
            'leg': str(self.leg),
            'host': self.host,
            'sha': self.sha,
            'passed': self.passed,
            'category': self.category,
            'completed': self.completed,
            'incomplete_causes': list(self.incomplete_causes),
        }


class DivergenceProbe(Protocol):
    """The drift check's way back to a host after its first legs have ended."""

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        """*leg*'s full gate on its own host at *sha*, with that host's slot held.

        None when the host's slot or a lane at *sha* could not be had.
        """
        ...

    async def descendant_tip(self, sha: str) -> str | None:
        """The current main tip when it strictly descends from *sha*, else None."""
        ...


@dataclass(frozen=True)
class DriftFinding:
    """One drift check's outcome and every run behind it."""

    outcome: DriftOutcome
    merge_sha: str
    local: DriftLegRun | None
    remote: DriftLegRun | None
    rerun: DriftLegRun | None = None
    tip_run: DriftLegRun | None = None
    reason: NoResultReason | None = None

    @property
    def failing(self) -> DriftLegRun | None:
        """The first run that failed where the other leg passed, or None."""
        if self.local is None or self.remote is None or self.local.passed == self.remote.passed:
            return None
        return self.remote if self.local.passed else self.local

    def event_data(self) -> dict[str, Any]:
        """The payload shared by every drift_check_* outcome event."""
        return {
            'merge_sha': self.merge_sha,
            'local_runner': _host(self.local),
            'remote_runner': _host(self.remote),
            'local': _wire(self.local),
            'remote': _wire(self.remote),
            'rerun': _wire(self.rerun),
            'tip_run': _wire(self.tip_run),
            'reason': None if self.reason is None else str(self.reason),
        }


def _host(run: DriftLegRun | None) -> str | None:
    return None if run is None else run.host


def _wire(run: DriftLegRun | None) -> dict[str, Any] | None:
    return None if run is None else run.to_wire()


async def _run_again(probe: DivergenceProbe, run: DriftLegRun, sha: str) -> DriftLegRun | None:
    result = await probe.rerun(run.leg, sha)
    return None if result is None else DriftLegRun.of(run.leg, run.host, sha, result)


async def conclude(
    merge_sha: str,
    local: DriftLegRun,
    remote: DriftLegRun,
    *,
    probe: DivergenceProbe,
) -> DriftFinding:
    """Conclude one drift check from its first two legs.

    A disagreement re-runs the failing leg once on its own host at
    *merge_sha*: a pass there FLAKED. A second completed failure is then
    run at the main tip when that tip descends from *merge_sha*: a pass
    there FIXED_SINCE, anything else DIVERGED.
    """
    found = functools.partial(DriftFinding, merge_sha=merge_sha, local=local, remote=remote)
    if not (local.completed and remote.completed):
        return found(DriftOutcome.NO_RESULT, reason=NoResultReason.LEG_INCOMPLETE)
    if local.passed == remote.passed:
        return found(DriftOutcome.AGREED)
    failing = remote if local.passed else local
    rerun = await _run_again(probe, failing, merge_sha)
    if rerun is None:
        return found(DriftOutcome.NO_RESULT, reason=NoResultReason.RERUN_UNAVAILABLE)
    if not rerun.completed:
        return found(DriftOutcome.NO_RESULT, rerun=rerun, reason=NoResultReason.RERUN_INCOMPLETE)
    if rerun.passed:
        return found(DriftOutcome.FLAKED, rerun=rerun)
    tip_run = await _run_at_descendant_tip(probe, failing)
    if tip_run is not None and tip_run.passed:
        return found(DriftOutcome.FIXED_SINCE, rerun=rerun, tip_run=tip_run)
    return found(DriftOutcome.DIVERGED, rerun=rerun, tip_run=tip_run)


async def _run_at_descendant_tip(probe: DivergenceProbe, failing: DriftLegRun) -> DriftLegRun | None:
    tip = await probe.descendant_tip(failing.sha)
    return None if tip is None else await _run_again(probe, failing, tip)
