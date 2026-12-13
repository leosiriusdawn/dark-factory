"""The overtaken-claim adjudicator's alarms, and where they are filed.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7, "Alarms".
Five conditions, each a pure function with a minimum sample, return an
:class:`Alarm` or ``None``. :class:`AlarmFiler` files one into the home
project's escalation queue at level 1 through ``file_folded_escalation``,
folded under an anchor no other filer uses, so a repeat while the first is
pending adds no second record. After switch-on these are the only route from
this mechanism to a human.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from fused_memory.config.schema import OvertakenClaimsConfig
from fused_memory.maintenance.overtaken_claim_adjudicator import AdjudicatorIdentity
from fused_memory.maintenance.overtaken_claim_calibration import KindStanding, WriteStanding
from fused_memory.maintenance.overtaken_claim_candidates import ClaimKind, ClaimVerdict
from fused_memory.middleware._folded_escalation import file_folded_escalation

logger = logging.getLogger(__name__)

AGENT_ROLE = 'fused-memory/overtaken-claims'

BATCH_FAILURES_ANCHOR = 'overtaken-claims-batch-failures'
UNCLEAR_SHARE_ANCHOR = 'overtaken-claims-unclear-share'
OVERTAKEN_BAND_ANCHOR = 'overtaken-claims-overtaken-band'
BACKLOG_ANCHOR = 'overtaken-claims-backlog'
WRITES_WITHHELD_ANCHOR = 'overtaken-claims-writes-withheld'

_WITHHOLDING_STANDINGS = frozenset({WriteStanding.IDENTITY_UNMATCHED, WriteStanding.UNCALIBRATED})


@dataclass(frozen=True)
class Alarm:
    anchor: str
    summary: str
    detail: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'detail', MappingProxyType(dict(self.detail)))


@dataclass(frozen=True)
class AlarmThresholds:
    unclear_share_ceiling: float
    share_alarm_min_verdicts: int
    backlog_alarm_runs: int

    @classmethod
    def from_config(cls, config: OvertakenClaimsConfig) -> AlarmThresholds:
        return cls(
            unclear_share_ceiling=config.unclear_share_ceiling,
            share_alarm_min_verdicts=config.share_alarm_min_verdicts,
            backlog_alarm_runs=config.backlog_alarm_runs,
        )


def _identity(identity: AdjudicatorIdentity) -> dict[str, str]:
    return {'model': identity.model, 'prompt_sha256': identity.prompt_sha256}


def _share(verdicts: Sequence[ClaimVerdict], verdict: ClaimVerdict) -> float:
    return sum(1 for seen in verdicts if seen is verdict) / len(verdicts)


def batch_failure_alarm(storm: Mapping[str, Any] | None) -> Alarm | None:
    """The adjudicator's failure-streak storm, which stopped this run's judging."""
    if storm is None:
        return None
    return Alarm(
        anchor=BATCH_FAILURES_ANCHOR,
        summary=(
            f"overtaken-claims: {storm.get('count')} consecutive judge batches failed "
            f"(threshold {storm.get('threshold')}); the run stopped judging"
        ),
        detail=dict(storm),
    )


def unclear_share_alarm(
    kind: ClaimKind, verdicts: Sequence[ClaimVerdict], thresholds: AlarmThresholds,
) -> Alarm | None:
    if len(verdicts) < thresholds.share_alarm_min_verdicts:
        return None
    share = _share(verdicts, ClaimVerdict.UNCLEAR)
    if share <= thresholds.unclear_share_ceiling:
        return None
    return Alarm(
        anchor=UNCLEAR_SHARE_ANCHOR,
        summary=(
            f'overtaken-claims: {share:.0%} of {kind} verdicts were unclear, '
            f'above the {thresholds.unclear_share_ceiling:.0%} ceiling'
        ),
        detail={
            'kind': kind.value, 'unclear_share': share, 'ceiling': thresholds.unclear_share_ceiling,
            'verdicts': len(verdicts), 'min_verdicts': thresholds.share_alarm_min_verdicts,
        },
    )


def overtaken_band_alarm(
    kind: ClaimKind,
    verdicts: Sequence[ClaimVerdict],
    standing: KindStanding,
    thresholds: AlarmThresholds,
) -> Alarm | None:
    """The overtaken share outside the band the kind's calibration record allows."""
    record = standing.record
    if record is None or len(verdicts) < thresholds.share_alarm_min_verdicts:
        return None
    share = _share(verdicts, ClaimVerdict.OVERTAKEN)
    low, high = record.overtaken_share_band
    if low <= share <= high:
        return None
    return Alarm(
        anchor=OVERTAKEN_BAND_ANCHOR,
        summary=(
            f'overtaken-claims: {share:.0%} of {kind} verdicts were overtaken, '
            f'outside the calibrated band {low:.0%}-{high:.0%}'
        ),
        detail={
            'kind': kind.value, 'overtaken_share': share, 'band': [low, high],
            'verdicts': len(verdicts), 'min_verdicts': thresholds.share_alarm_min_verdicts,
            'identity': _identity(record.identity),
        },
    )


def backlog_alarm(
    kind: ClaimKind, backlogs_newest_first: Sequence[int], thresholds: AlarmThresholds,
) -> Alarm | None:
    """Each of the last *backlog_alarm_runs* runs ended with candidates left over."""
    window = list(backlogs_newest_first[:thresholds.backlog_alarm_runs])
    if len(window) < thresholds.backlog_alarm_runs or not all(count > 0 for count in window):
        return None
    return Alarm(
        anchor=BACKLOG_ANCHOR,
        summary=(
            f'overtaken-claims: {kind} candidates exceeded the per-run cap '
            f'for {len(window)} runs running'
        ),
        detail={'kind': kind.value, 'runs': len(window), 'backlogs_newest_first': window},
    )


def writes_withheld_alarm(
    kind: ClaimKind, standing: KindStanding, identity: AdjudicatorIdentity, withheld: int,
) -> Alarm | None:
    """A kind switched on whose current identity no calibration record holds, and that withheld writes."""
    if standing.standing not in _WITHHOLDING_STANDINGS or withheld < 1:
        return None
    return Alarm(
        anchor=WRITES_WITHHELD_ANCHOR,
        summary=(
            f'overtaken-claims: {withheld} {kind} writes withheld; the adjudicator identity '
            f'is {standing.standing}'
        ),
        detail={
            'kind': kind.value, 'standing': standing.standing.value, 'withheld': withheld,
            'identity': _identity(identity),
            'recorded_identities': [_identity(held) for held in standing.recorded_identities],
        },
    )


def render_alarm_detail(detail: Mapping[str, Any]) -> str:
    """Sorted ``key: value`` lines; a non-string value renders as JSON."""
    return '\n'.join(
        f'{key}: {value if isinstance(value, str) else json.dumps(value, sort_keys=True)}'
        for key, value in sorted(detail.items())
    )


@dataclass(frozen=True)
class _AlarmRoute:
    category: str
    suggested_action: str
    severity: str = 'blocking'
    dedupe: bool = True


_RUNBOOK = "OPERATIONS.md section 'Overtaken-claim adjudicator'"

_ROUTES: Mapping[str, _AlarmRoute] = MappingProxyType({
    BATCH_FAILURES_ANCHOR: _AlarmRoute(
        category='infra_issue',
        suggested_action=(
            'Read the run report and the failed judgments of the newest run in '
            'overtaken_claims.db; check the judge model is reachable, then re-run '
            f'`fused-memory/scripts/overtaken_claims.py sweep`. See {_RUNBOOK}.'
        ),
    ),
    UNCLEAR_SHARE_ANCHOR: _AlarmRoute(
        category='risk_identified',
        suggested_action=(
            'Review the unclear verdicts of the newest run in overtaken_claims.db. Improve the '
            'brief or raise overtaken_claims.unclear_share_ceiling, then re-run '
            f'`fused-memory/scripts/overtaken_claims.py sweep`. See {_RUNBOOK}.'
        ),
    ),
    OVERTAKEN_BAND_ANCHOR: _AlarmRoute(
        category='risk_identified',
        suggested_action=(
            'Review the overtaken verdicts of the newest run against the calibration record; '
            'if the judge drifted, switch the kind off in overtaken_claims.writes and '
            f'recalibrate. Run `fused-memory/scripts/overtaken_claims.py sweep --dry-run` to compare. See {_RUNBOOK}.'
        ),
    ),
    BACKLOG_ANCHOR: _AlarmRoute(
        category='risk_identified',
        suggested_action=(
            'Raise overtaken_claims.max_adjudications_per_run or run '
            f'`fused-memory/scripts/overtaken_claims.py sweep` again to drain it. See {_RUNBOOK}.'
        ),
    ),
    WRITES_WITHHELD_ANCHOR: _AlarmRoute(
        category='risk_identified',
        suggested_action=(
            'The adjudicator model or brief changed since its calibration ruling. Recalibrate '
            'and record the new identity in fused-memory/calibration/overtaken_claims_calibration.json, '
            'or switch the kind off; `fused-memory/scripts/overtaken_claims.py sweep --dry-run` '
            f'shows the standing. See {_RUNBOOK}.'
        ),
    ),
})


class AlarmFiler:
    """Files an :class:`Alarm` into *project_root*'s queue, folded under its anchor; never raises."""

    def __init__(self, project_root: str | None, log: logging.Logger = logger) -> None:
        self._project_root = project_root
        self._log = log

    def __call__(self, alarm: Alarm) -> str | None:
        try:
            route = _ROUTES[alarm.anchor]
            return file_folded_escalation(
                self._project_root,
                anchor_task_id=alarm.anchor,
                agent_role=AGENT_ROLE,
                category=route.category,
                severity=route.severity,
                summary=alarm.summary,
                detail=render_alarm_detail(alarm.detail),
                suggested_action=route.suggested_action,
                logger=self._log,
                log_label='overtaken_claims',
                level=1,
                dedupe=route.dedupe,
            )
        except Exception:  # an alarm that cannot be filed must not end the sweep
            self._log.exception('overtaken_claims: could not file the %s alarm', alarm.anchor)
            return None
