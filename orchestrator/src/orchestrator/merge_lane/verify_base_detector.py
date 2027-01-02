"""The §5.3 verify-base detector: what counts as a dispatch-time divergence,
and how one is escalated.

The rule, and which bases it exempts, is plans/two-layer-merge-queue-prd.md §5.3
as amended by task 9482.  It is a DETECTOR, not an invariant: it is judged once,
when the verify is dispatched, against that moment's main, and a hit is recorded
and escalated but never refused.  Refusing would be enforcement at dispatch, which
esc-3206-3 ruled out; the soundness property belongs to INV-3, which voids a
verdict built on a dead base at adoption.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from escalation.categories import EscalationCategory
from escalation.models import Escalation

from orchestrator.event_store import EventType
from orchestrator.merge_lane.pipeline_items import (
    RealMergeItem,
    RemergeBase,
    SpeculativeItem,
    VerifyBaseDivergence,
    VerifyBaseDivergenceKind,
    fell_to_main,
)

VERIFY_BASE_DIVERGENCE_SENTINEL = '__merge_verify_base_divergence__'


def detect_verify_base_divergence(
    item: SpeculativeItem,
    expected_tip: str,
    *,
    live_tip: str | None = None,
    base_landed: bool | None,
    verify_depth: int,
    observed_at: float,
) -> VerifyBaseDivergence | None:
    """The divergence *item* commits by verifying on an unlanded base off both
    *expected_tip* and the base policy's *live_tip*, or None.

    *base_landed* is the dispatch's own answer to "does main contain the
    base?".  A landed base is never a divergence; an undecided one (None) is
    judged unlanded (PRD §5.3 as amended by task 9482).

    Only a real merge has a verify base.  A recovery re-merge that fell to
    main targets main by construction, so it is carved out (PRD §5.3; task
    8524 narrowed the carve-out to that case, plans/merge-lane-policy-prd.md D1).
    One re-anchored on a live tip is judged like any stacked dispatch, and a
    hit on it is its own kind.  The live tip may sit below the frozen-prefix
    tip when the newest frontier entry cannot land (task 11002), so a base on
    either is no divergence; the frozen-prefix tip stays the recorded one.
    """
    if (
        base_landed is True
        or not isinstance(item, RealMergeItem)
        or not item.base_sha
        or fell_to_main(item.remerge_base)
    ):
        return None
    base = item.base_sha.strip()
    if base == expected_tip.strip() or (live_tip is not None and base == live_tip.strip()):
        return None
    return VerifyBaseDivergence(
        request_id=item.request.request_id,
        task_id=item.request.task_id,
        base_sha=item.base_sha,
        expected_tip=expected_tip,
        verify_depth=verify_depth,
        observed_at=observed_at,
        base_landed=base_landed,
        kind=_kind_of(item.remerge_base),
    )


def _kind_of(anchor: RemergeBase | None) -> VerifyBaseDivergenceKind:
    if anchor is not None and anchor.speculative:
        return VerifyBaseDivergenceKind.REANCHORED_OFF_TIP
    return VerifyBaseDivergenceKind.OFF_FROZEN_TIP


class L1Filing(StrEnum):
    """What became of one hit's L1, as its event row records it."""

    FILED = 'filed'
    COVERED_BY_OPEN_L1 = 'covered_by_open_l1'
    #: There was no queue, or the filing raised.
    NOT_FILED = 'not_filed'


def alarm_verify_base_divergence(
    escalation_queue: Any,
    divergence: VerifyBaseDivergence,
    *,
    event_store: Any = None,
) -> None:
    """Record *divergence* as an event row, and file it as an L1 unless one is
    already open for the sentinel.

    The row is written even when the filing raises, and the error then
    propagates.  Observation only: the verify it describes runs on regardless.
    """
    filing, escalation_id = L1Filing.NOT_FILED, None
    try:
        filing, escalation_id = _file_l1(escalation_queue, divergence, event_store)
    finally:
        if event_store is not None:
            event_store.emit(
                EventType.merge_verify_base_divergence,
                task_id=VERIFY_BASE_DIVERGENCE_SENTINEL,
                data={
                    **divergence.to_wire(),
                    'l1': filing.value,
                    'escalation_id': escalation_id,
                },
            )


def _file_l1(
    escalation_queue: Any, divergence: VerifyBaseDivergence, event_store: Any,
) -> tuple[L1Filing, str | None]:
    """File *divergence*'s L1 if none is open: what became of it, and its id."""
    if escalation_queue is None:
        return L1Filing.NOT_FILED, None
    sentinel = VERIFY_BASE_DIVERGENCE_SENTINEL
    if escalation_queue.has_open_l1(sentinel):
        return L1Filing.COVERED_BY_OPEN_L1, None
    wire = divergence.to_wire()
    esc = Escalation(
        id=escalation_queue.make_id(sentinel),
        task_id=sentinel,
        agent_role='orchestrator-merge-verify-base-detector',
        severity='blocking',
        level=1,
        category=EscalationCategory.MERGE_VERIFY_BASE_DIVERGENCE,
        summary=(
            f'Merge verify dispatched on an unlanded base off both the frozen-prefix '
            f'and live tips ({divergence.kind.value}): '
            f'{divergence.request_id} (task {divergence.task_id}) verifies on '
            f'{divergence.base_sha!r}, expected {divergence.expected_tip!r}'
        ),
        detail=(
            'A real verify started on an unlanded base that was neither the '
            'frozen-prefix tip nor the newest live tip at dispatch (PRD §5.3).  '
            'base_landed is False when main did not contain the base, and None '
            'when git could not decide, which is judged unlanded.  The record, '
            "also in the lane's "
            "snapshot()['verify_base_divergences']:\n\n"
            + '\n'.join(f'- {key}: {value!r}' for key, value in wire.items())
            + '\n\nEvery hit, including those this L1 covers while it is open, has '
            'a runs.db merge_verify_base_divergence row with task_id '
            f"{sentinel}: read the rows since this L1's created_at.  A base on "
            'main is recorded on the merge_verify row (base_relation main or '
            'older_main) and never escalated.\n\n'
            'The verify was not refused and the lane changed nothing '
            '(esc-3206-3).  If the verdict is built on a dead base, INV-3 '
            'voids it at adoption.'
        ),
        suggested_action=(
            'Triage which of four sources produced the hit.\n'
            '(1) base_landed is None: git could not decide.  Run `git merge-base '
            '--is-ancestor <base_sha> main`; if main contains the base, the hit '
            'is benign.\n'
            '(2) base_sha is a commit the INV-3 dead-base ledger holds: the '
            'dispatch-time dead-base re-merge missed it (the class of task '
            '8933).\n'
            '(3) base_sha is the commit of a frontier entry below the live tip, '
            'or of no frontier entry: the item was built on a non-live '
            "speculative base.  Read its merge_verify row's anchor_reason "
            '(no_permit means it verified as built for want of a permit) and '
            'find the path that built it.\n'
            '(4) kind is reanchored_off_tip: a recovery re-merge whose '
            're-anchored tip died, was vacated or was superseded between '
            're-merge and dispatch (plans/merge-lane-policy-prd.md D12).'
        ),
    )
    escalation_queue.submit(esc)
    if event_store is not None:
        event_store.emit(
            EventType.escalation_created,
            task_id=esc.task_id,
            data={
                **wire,
                'escalation_id': esc.id,
                'category': str(esc.category),
                'summary': esc.summary,
            },
        )
    return L1Filing.FILED, esc.id
