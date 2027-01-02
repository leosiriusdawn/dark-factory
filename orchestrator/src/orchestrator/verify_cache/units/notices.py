"""Who the test-unit cache's loop tells what (plans/verify-result-cache-prd-a8-recorded-runs.md A8.6
Telling Leo, Storms, The canary; R1's streak).

A change of a class's state is one record at level 2, the only level that reaches Leo. It asks for
nothing. Every other notice is a fault of the loop's own, at level 1, at most one open for each kind
and class or host. What there is to tell is a row written with the change itself (state_rows.py), and
the row goes once its record is filed. So a dispatcher that dies in between, or has no escalation
queue yet, loses none: the next admission files it. Filing a row twice files nothing new while its
first record is open.
"""
from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingPolicy,
    SentinelSubject,
    Unpersisted,
)
from escalation.models import Sentinel

from orchestrator.verify_cache.units.state import Notice, NoticeKind
from orchestrator.verify_cache.units.store import TestUnitStore

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

#: The prefix stamps an 'urgent' record level 2.
_ROLE: Final = 'orchestrator-test-unit-cache'
_ASKS_FOR_NOTHING: Final = 'This record asks for nothing and can be closed unread.'
_SUGGESTED: Final[Mapping[NoticeKind, str]] = MappingProxyType({
    NoticeKind.RETURNED_OFTEN: 'Look at the tasks filed for its missed inputs and wrong builds: do their fixes hold?',
    NoticeKind.STORM: '`orchestrator verify-cache units status` prints its pins and their tasks. Look for one cause behind them.',
    NoticeKind.NOT_PAYING: 'Set its switch to off in the project\'s orchestrator config, unless more of its recordings can '
                           'be made to hold.',
    NoticeKind.CANARY_FAILING: 'Find out on that host which half of the canary fails: a tracer that cannot start, or '
                               'one that misses what it should see.',
    NoticeKind.CACHE_UNUSABLE: 'Read the faults in the test_unit field of those verify events, and fix what they name.',
})


@dataclass(frozen=True)
class NoticeFiling:
    """Files the loop's notices about *project* with the queue *queue* gives, None while there is none."""

    queue: Callable[[], EscalationQueue | None]
    project: str

    async def file_pending(self, store: TestUnitStore) -> None:
        """File every notice *store* holds and forget it there. One that cannot be filed is logged and stays."""
        pending = await store.pending_notices()
        queue = self.queue()
        if queue is None:
            return
        filer = EscalationFiler(queue)
        for waiting in pending:
            try:
                outcome = await filer.file(self._draft(waiting.notice), _policy(waiting.notice))
                if isinstance(outcome, Unpersisted):
                    logger.warning('verify_cache.units.notice_not_persisted %s: %s', waiting.notice.headline, outcome)
                    continue
                await store.notice_filed(waiting.notice_id)
            except Exception as exc:
                logger.warning('verify_cache.units.notice_not_filed %s: %s', waiting.notice.headline, exc)

    def _draft(self, notice: Notice) -> EscalationDraft:
        summary = f'Test-unit cache of {self.project}: {notice.headline}'
        subject = SentinelSubject(Sentinel.TEST_UNIT_CACHE, notice.subject)
        if notice.kind is NoticeKind.STATE_CHANGED:
            return EscalationDraft(
                subject=subject, agent_role=_ROLE, severity='urgent', category=EscalationCategory.TEST_UNIT_CACHE_STATE,
                summary=summary, detail=f'{notice.text}\n\n{_ASKS_FOR_NOTHING}', root_cause=summary,
            )
        return EscalationDraft(
            subject=subject, agent_role=_ROLE, severity='blocking', category=EscalationCategory.TEST_UNIT_CACHE_FAULT,
            summary=summary, detail=f'At {notice.at.isoformat()}. {notice.text}', suggested_action=_SUGGESTED[notice.kind],
            dedupe_fingerprint=f'{notice.kind}:{notice.subject}',
        )


def _policy(notice: Notice) -> FilingPolicy:
    if notice.kind is NoticeKind.STATE_CHANGED:
        return FilingPolicy.born_at_l2()
    return FilingPolicy.open_l1(category=EscalationCategory.TEST_UNIT_CACHE_FAULT, same_fingerprint=True)
