"""File one info L0 escalation per delivered_check premise overdue for a recheck (task 4700).

A premise is the dated claim a world-claim check rests on; its shape and age
rule live in ``shared/src/shared/delivered_check_premise.py``. This module owns
only the filing and its dedupe, and never touches a verdict: an overdue premise
warns and never blocks (``docs/task-authoring.md`` §3.3).

:data:`PREMISE_RECHECK_ROLE` is deliberately absent from
``escalation.classify.INFO_L0_MECHANICAL_ROLES``, so
``escalation/src/escalation/disposition.py::route_info_l0`` hands the record to
the curator instead of closing it as status-info.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, Final

from escalation.categories import EscalationCategory
from escalation.models import Escalation, EvidenceEntry
from escalation.queue import EscalationQueue
from shared.capability_manifest import CHECK_SUBJECT_FIELD
from shared.declared_checks import declared_checks
from shared.delivered_check_premise import OverduePremise, overdue_premise
from shared.elision import elide_at_word

logger = logging.getLogger(__name__)

__all__ = ['PREMISE_RECHECK_ROLE', 'PremiseRecheckWarner', 'premise_recheck_fingerprint']

PREMISE_RECHECK_ROLE: Final = 'orchestrator-delivered-check-premise'
_SUMMARY_CHARS: Final = 200


def premise_recheck_fingerprint(task_id: str, check_name: str, as_of: str) -> str:
    """The opaque dedupe key of one warning; compared for equality, never parsed."""
    return f'delivered-check-premise:{task_id}:{check_name}:{as_of}'


@dataclass(frozen=True)
class _OverdueCheck:
    dep_id: str
    check: Mapping[str, Any]
    overdue: OverduePremise


class PremiseRecheckWarner:
    """Warns once per (task, check name, ``as_of``) while its record is in the queue or archive.

    ``_warned`` memoises the keys known to be filed and is pruned on every call
    to the keys overdue in that call, so it stays bounded. The keys it lacks
    are looked up in the queue, archive included, with one lookup per task per
    call, before anything is filed.
    """

    def __init__(self) -> None:
        self._warned: set[str] = set()

    def warn(
        self,
        queue: EscalationQueue | None,
        checked_deps: Mapping[str, Mapping[str, Any]],
        *,
        today: date,
        recheck_after_days: int,
        main_sha: str,
    ) -> tuple[str, ...]:
        """File a warning for every newly overdue premise in *checked_deps*; return the filed ids. Never raises."""
        overdue = _overdue_checks(checked_deps, today=today, recheck_after_days=recheck_after_days)
        self._warned &= overdue.keys()
        if queue is None:
            return ()
        unwarned_by_dep: dict[str, dict[str, _OverdueCheck]] = {}
        for fingerprint, item in overdue.items():
            if fingerprint not in self._warned:
                unwarned_by_dep.setdefault(item.dep_id, {})[fingerprint] = item
        filed: list[str] = []
        for dep_id, unwarned in unwarned_by_dep.items():
            filed.extend(
                self._file_unless_filed(
                    queue,
                    dep_id,
                    unwarned,
                    recheck_after_days=recheck_after_days,
                    main_sha=main_sha,
                )
            )
        return tuple(filed)

    def _file_unless_filed(
        self,
        queue: EscalationQueue,
        dep_id: str,
        unwarned: Mapping[str, _OverdueCheck],
        *,
        recheck_after_days: int,
        main_sha: str,
    ) -> list[str]:
        try:
            prior = queue.get_by_task(dep_id, agent_role=PREMISE_RECHECK_ROLE)
        except Exception:
            logger.warning(
                'Failed to look up delivered_check premise warnings for task %s',
                dep_id,
                exc_info=True,
            )
            return []
        already_filed = unwarned.keys() & {record.dedupe_fingerprint for record in prior}
        self._warned |= already_filed
        filed: list[str] = []
        for fingerprint, item in unwarned.items():
            if fingerprint in already_filed:
                continue
            escalation_id = self._file(
                queue, fingerprint, item, recheck_after_days=recheck_after_days, main_sha=main_sha
            )
            if escalation_id is not None:
                filed.append(escalation_id)
        return filed

    def _file(
        self,
        queue: EscalationQueue,
        fingerprint: str,
        item: _OverdueCheck,
        *,
        recheck_after_days: int,
        main_sha: str,
    ) -> str | None:
        try:
            escalation = _render_escalation(
                queue.make_id(item.dep_id),
                item,
                fingerprint=fingerprint,
                recheck_after_days=recheck_after_days,
                main_sha=main_sha,
            )
            queue.submit(escalation)
        except Exception:
            logger.warning(
                'Failed to file delivered_check premise warning %s', fingerprint, exc_info=True
            )
            return None
        self._warned.add(fingerprint)
        return escalation.id


def _overdue_checks(
    checked_deps: Mapping[str, Mapping[str, Any]], *, today: date, recheck_after_days: int
) -> dict[str, _OverdueCheck]:
    found: dict[str, _OverdueCheck] = {}
    for dep_id, dep in checked_deps.items():
        for check in declared_checks(dep.get('metadata')).checks:
            overdue = overdue_premise(check, today=today, recheck_after_days=recheck_after_days)
            if overdue is None:
                continue
            fingerprint = premise_recheck_fingerprint(
                dep_id, overdue.check_name, overdue.premise.as_of
            )
            found[fingerprint] = _OverdueCheck(dep_id=dep_id, check=check, overdue=overdue)
    return found


def _render_escalation(
    escalation_id: str,
    item: _OverdueCheck,
    *,
    fingerprint: str,
    recheck_after_days: int,
    main_sha: str,
) -> Escalation:
    name = item.overdue.check_name
    premise = item.overdue.premise
    age = item.overdue.age_days
    summary = (
        f'delivered_check {name!r} on task {item.dep_id}: premise is {age} days old '
        f'(as_of {premise.as_of}) — recheck it'
    )
    detail = '\n'.join([
        f'Task {item.dep_id} declares delivered_check {name!r} ({_describe_check(item.check)}).',
        f'Its premise states: {premise.stated!r}',
        f'The premise was verified as of {premise.as_of}, {age} days ago; the recheck '
        f'threshold is {recheck_after_days} days (delivered_checks.premise_recheck_after_days).',
        f'Observed at main@{main_sha}.',
        '',
        "The check's verdict and its dependents' dispatch were NOT changed: an overdue "
        'premise warns and never blocks.',
        '',
        'Remedy: re-verify the stated claim against main. If it still holds, re-date '
        'premise.as_of on BOTH the task record (update_task) and its capability-manifest '
        'sidecar. If the claim rotted, fix or drop the check. See docs/task-authoring.md §3.3.',
    ])
    evidence: EvidenceEntry = {
        'observation': (
            f'premise {premise.stated!r} as_of {premise.as_of} is {age} days old, past the '
            f'{recheck_after_days}-day recheck threshold'
        ),
        'measured_at': f'main@{main_sha}',
        'ref': f'delivered_check:{name}',
    }
    return Escalation(
        id=escalation_id,
        task_id=item.dep_id,
        agent_role=PREMISE_RECHECK_ROLE,
        severity='info',
        category=EscalationCategory.RISK_IDENTIFIED,
        summary=elide_at_word(summary, _SUMMARY_CHARS),
        detail=detail,
        suggested_action='recheck_delivered_check_premise',
        level=0,
        evidence=[evidence],
        dedupe_fingerprint=fingerprint,
    )


def _describe_check(check: Mapping[str, Any]) -> str:
    kind = check.get('kind')
    subject_field = CHECK_SUBJECT_FIELD.get(kind) if isinstance(kind, str) else None
    subject = (
        f', {subject_field} {check.get(subject_field)!r}' if subject_field is not None else ''
    )
    return f'kind {kind!r}, expect {check.get("expect")!r}{subject}'
