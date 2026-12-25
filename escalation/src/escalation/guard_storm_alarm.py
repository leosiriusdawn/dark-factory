"""File a boundary guard's burst alarm through the filing door, at most once per open burst.

A guard's storm escape (``shared.boundary_storm_escape``) fires at most once
per window and leaves dedup to its sink, because only the sink can see the
queue. A defect running for hours would otherwise file one record per hour.
:func:`file_storm_once` files through :class:`escalation.filing.EscalationFiler`
under ``FilingPolicy.open_l1`` keyed on the alarm's category and role, so every
fire folds into the single open alarm until an operator resolves it (INV-4),
noting on it any outcome it does not yet name. A :class:`GuardStormAlarm` names
whose alarm it is, so each guard on a server shares this one filer.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from shared.boundary_storm_escape import storm_outcome_label

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingFailed,
    FilingPolicy,
    Subject,
    Suppressed,
    expect_written,
)
from escalation.queue import EscalationQueue

__all__ = ['GuardStormAlarm', 'file_storm_once']

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GuardStormAlarm:
    """One guard's burst alarm: what it is about, who it is, and what it says.

    *anchor* is the subject the alarm is filed about (a Sentinel member: the
    condition is the harness's, not any one caller task's). *category* and
    *agent_role* together are the alarm's identity, the pair the dedup policy
    matches. *condition* closes the summary line, and *suggested_action* tells
    the reader where to start.
    """

    anchor: Subject
    category: EscalationCategory
    agent_role: str
    condition: str
    suggested_action: str


async def file_storm_once(
    filer: EscalationFiler, alarm: GuardStormAlarm, record: Mapping[str, Any],
) -> str | None:
    """File *alarm* for the burst *record* describes, unless it is already open.

    Returns the id of the open alarm, newly filed or folded into.

    The open-record test is "is MY alarm already open", never "is anything
    pending on this anchor": ``FilingPolicy.open_l1`` matches the alarm's
    category and agent role at level 1, the level the alarm is always filed
    at. ``fused_memory/server/markup_tripwire.py`` records the cost of the
    category-blind test: it "filed nothing 2026-08-16..2026-08-19 while 41
    rejections occurred" because another producer held its anchor open.

    A failed ``open_l1`` filing (``FilingFailed``: its dedup read or its
    write raised) falls THROUGH to filing with ``FilingPolicy.none()``: losing
    duplicate suppression is strictly better than losing the alarm for an
    active defect. So does a burst that cannot be noted on the open alarm
    (:func:`_folded`).

    Level 1 and 'blocking': a rate alarm about a condition, not a hold on any
    one caller's payload. Unstamped by design (task 3550): the filer is
    lookup-less and the anchor is no store task, so no task-workflow
    incarnation filed it.
    """
    draft = EscalationDraft(
        subject=alarm.anchor,
        agent_role=alarm.agent_role,
        severity='blocking',
        category=alarm.category,
        summary=f'{_burst_line(record)} — {alarm.condition}',
        detail='\n'.join(f'{key}={record[key]!r}' for key in sorted(record)),
        suggested_action=alarm.suggested_action,
    )
    try:
        outcome = await filer.file(
            draft, FilingPolicy.open_l1(category=alarm.category, agent_role=alarm.agent_role),
        )
    except FilingFailed:
        logger.exception(
            '%s: the open_l1 storm filing failed (its dedup read or its write); filing '
            'the burst under NoDedup rather than dropping the alarm', alarm.agent_role,
        )
    else:
        if not isinstance(outcome, Suppressed):
            return expect_written(outcome, f'{alarm.agent_role} storm alarm filing under open_l1')
        if await asyncio.to_thread(_folded, filer.queue, alarm, outcome.open_id, record):
            return outcome.open_id
    return expect_written(
        await filer.file(draft, FilingPolicy.none()),
        f'{alarm.agent_role} storm alarm filing under NoDedup',
    )


def _outcome_phrase(record: Mapping[str, Any]) -> str:
    """How an alarm's text names a burst's outcome: one rendering, to write it and to find it."""
    return f' {storm_outcome_label(record)} MCP call(s) '


def _burst_line(record: Mapping[str, Any]) -> str:
    return (
        f'{record.get("count")}{_outcome_phrase(record)}in {record.get("window_seconds")}s '
        f'for project={record.get("project")!r}'
    )


def _folded(
    queue: EscalationQueue, alarm: GuardStormAlarm, open_id: str,
    record: Mapping[str, Any],
) -> bool:
    """Fold *record* into the open alarm *open_id*; False when its new outcome could not be noted there.

    Blocking (a re-read and an amend), so it runs on a worker thread.

    The open alarm's summary names the outcome it was filed for, and that is
    what an operator acts on. A burst of ANOTHER outcome (a resolver that went
    from slow to down) folded in silently would leave the alarm naming only the
    first, so it is appended to the alarm as an amendment and logged at
    WARNING. A burst whose outcome the alarm already names folds at INFO.

    A note that cannot land (the re-read or the amend raised, or the alarm
    closed or vanished after the filer found it open) returns False, so the
    burst is filed as an alarm of its own.
    """
    try:
        open_alarm = queue.get(open_id)
    except Exception:
        logger.exception(
            '%s: could not re-read the open alarm %s; filing the burst as an alarm of its own',
            alarm.agent_role, open_id,
        )
        return False
    if open_alarm is None or open_alarm.status != 'pending':
        return False
    phrase = _outcome_phrase(record)
    named = [open_alarm.summary, *(note.get('summary', '') for note in open_alarm.amendments)]
    if any(phrase in text for text in named):
        logger.info(
            '%s: %s already open (storm %r now); not duplicating',
            alarm.agent_role, open_alarm.id, dict(record),
        )
        return True
    logger.warning(
        '%s: %s is open naming another outcome; noting this %s burst on it (storm %r)',
        alarm.agent_role, open_alarm.id, storm_outcome_label(record), dict(record),
    )
    try:
        noted = queue.amend(
            open_alarm.id, summary=f'also folded in: {_burst_line(record)}',
            agent_role=alarm.agent_role,
        )
    except Exception:
        logger.exception(
            '%s: could not note the burst on %s; filing it as an alarm of its own',
            alarm.agent_role, open_alarm.id,
        )
        return False
    return noted['status'] in ('amended', 'repeat_framing')
