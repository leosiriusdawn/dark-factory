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

from escalation.models import Escalation

from orchestrator.verify import VerifyResult

# The drift escalation's dedup namespace: one open L1 at a time.
DRIFT_ESCALATION_TASK_ID = '__drift__'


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


def divergence_escalation(finding: DriftFinding, *, escalation_id: str) -> Escalation:
    """The L1 escalation for a DIVERGED *finding*, attributed to the host that failed."""
    failing, passing = _divergent_pair(finding)
    runs = [run for run in (finding.local, finding.remote, finding.rerun, finding.tip_run) if run]
    return Escalation(
        id=escalation_id,
        task_id=DRIFT_ESCALATION_TASK_ID,
        agent_role='orchestrator-drift-detector',
        severity='blocking',
        level=1,
        category='verify_drift_divergence',
        summary=(
            f'Drift: {failing.host} ({failing.leg}) failed {finding.merge_sha} twice, '
            f'both runs completed, category {failing.category!r}; the {passing.leg} leg passed'
        ),
        detail=(
            f'The {failing.leg} host {failing.host!r} failed the full gate at '
            f'{finding.merge_sha}, category {failing.category!r}, and failed its '
            f'same-commit re-run; both runs completed, so each reached a verdict. '
            f'The {passing.leg} host {passing.host!r} passed. Runs: '
            + '; '.join(_describe(run) for run in runs)
            + '.'
            + _suppression_note(runs)
        ),
        suggested_action=_suggested_action(failing, passing),
    )


def _divergent_pair(finding: DriftFinding) -> tuple[DriftLegRun, DriftLegRun]:
    failing = finding.failing
    if finding.outcome is not DriftOutcome.DIVERGED or failing is None:
        raise ValueError(f'divergence_escalation needs a DIVERGED finding, got {finding.outcome}')
    passing = finding.remote if failing is finding.local else finding.local
    assert passing is not None
    return failing, passing


def _describe(run: DriftLegRun) -> str:
    return f'{run.leg} on {run.host} at {run.sha}: passed={run.passed} category={run.category!r}'


def _suppression_note(runs: list[DriftLegRun]) -> str:
    # The literal is matched, not imported: verify.py names this category in a
    # sentinel path, and a rename there degrades to "footnote not shown", never
    # to a lost signal, since every run's category is listed verbatim.
    if not any(run.category == 'merge_flake_suppressed' for run in runs):
        return ''
    return (
        ' A category of "merge_flake_suppressed" means that run\'s green came from '
        'an isolated flake-suppression rerun (verify.apply_merge_flake_suppression), '
        'not a clean first-pass run; weigh that when deciding which host is wrong.'
    )


def _suggested_action(failing: DriftLegRun, passing: DriftLegRun) -> str:
    if failing.leg is DriftLeg.REMOTE:
        return (
            f'Re-prove {failing.host} via run_verdict_parity; it stays in the merge '
            'pool meanwhile.'
        )
    return (
        f'Investigate why {failing.host} fails this commit\'s gate twice where '
        f'{passing.host} passes. If the failure is real, {passing.host}\'s green was '
        'false: compare the two hosts\' runs. If it fails only on '
        f'{failing.host}, fix {failing.host}\'s environment.'
    )
