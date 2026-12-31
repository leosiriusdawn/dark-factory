"""The blind readers proven live on a synthetic pair (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

One fixed pair, never store content, on which a reader is asked the three
frozen questions: :func:`synthetic_rendering` renders it once through the
deployed δ2 renderer, and :func:`synthetic_item` is the pair as one question
shows it.

:func:`prove_readers` is what a BASELINE epoch's audit run asks. The
readers judge no separation in BASELINE (PRD §4), and a quiet one may have
none, yet the gate that ends it needs them live
(``maintenance/triage_gates.py::_baseline``). A reader that answers all three
questions without a fault leaves one proof in the audit ledger, never a receipt
or a reading, so nothing synthetic reaches a cohort or a count.

:func:`recently_proven` is the one rule of how long a proof counts. The
evaluation (``server/triage_evaluation.py``) and the watch findings
(``maintenance/triage_rollout_status.py``) both read it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Final

from fused_memory.maintenance.triage_audit_calls import CallsEnded, ReaderCalls
from fused_memory.maintenance.triage_audit_ledger import RunOutcome
from fused_memory.maintenance.triage_audit_render import (
    EarlierRecord,
    RendererCommand,
    RenderFault,
    Rendering,
    RenderRefused,
    Separation,
    counterfactual_renderings,
    worst_rendering,
)
from fused_memory.maintenance.triage_readers import Question, ReaderId, ReaderItem

__all__ = ['READER_PROOF_RECENCY', 'prove_readers', 'recently_proven', 'synthetic_item', 'synthetic_rendering']

#: How long a baseline's proof keeps its reader live. The gate reads it once, on day seven, and an
#: unproven reader ends the epoch, so it spans several scheduled audit runs.
READER_PROOF_RECENCY: Final = timedelta(hours=24)

SYNTHETIC_ITEM: Final = 'preflight-synthetic'
SYNTHETIC_PARENT: Final = (
    'Restart the ingest worker after changing its queue size so the new size takes effect.'
)
SYNTHETIC_CHILD: Final = (
    'The ingest worker restart also clears its retry backlog, so drain the backlog first.'
)
SYNTHETIC_PROJECT: Final = 'preflight'
#: A fixed date, so the preview label reads as a live one does.
SYNTHETIC_CREATED_AT: Final = '2026-01-01T00:00:00+00:00'


async def synthetic_rendering(renderer: RendererCommand, *, text_cap: int) -> Rendering:
    """The read a RENDERED question shows of the synthetic pair; :class:`RenderRefused` when there is none."""
    earlier = EarlierRecord(
        SYNTHETIC_PROJECT, 'preflight-earlier', text=SYNTHETIC_PARENT, created_at=SYNTHETIC_CREATED_AT,
    )
    separation = Separation(
        'preflight-source', child_text=SYNTHETIC_CHILD, preview=True, created_at=SYNTHETIC_CREATED_AT,
    )
    worst = worst_rendering(await counterfactual_renderings(
        earlier, None, [separation], renderer=renderer, text_cap=text_cap,
    ))
    if worst is None:
        raise RenderRefused(RenderFault.RENDERER_FAILED, 'no search read')
    return worst


def synthetic_item(question: Question, rendering: Rendering | None) -> ReaderItem:
    """The synthetic pair as *question* asks it; only RENDERED reads *rendering*, and it needs one."""
    if question is not Question.RENDERED:
        return ReaderItem(SYNTHETIC_ITEM, child_text=SYNTHETIC_CHILD, parent_text=SYNTHETIC_PARENT)
    if rendering is None:
        raise ValueError('a RENDERED question is asked on a rendering')
    return ReaderItem(
        SYNTHETIC_ITEM, child_text=SYNTHETIC_CHILD, rendered_text=rendering.text,
        preview_ids=rendering.preview_ids,
    )


def recently_proven(proofs: Mapping[ReaderId, datetime], now: datetime) -> frozenset[ReaderId]:
    """The readers whose proof in *proofs* (``AuditLedger.reader_proofs``) still counts at *now*."""
    return frozenset(reader for reader, at in proofs.items() if now - at <= READER_PROOF_RECENCY)


async def prove_readers(calls: ReaderCalls, epoch_id: str, rendering: Rendering) -> RunOutcome:
    """Ask each reader every question on the synthetic pair, and record a proof in *epoch_id* of each that answers all.

    A reader's first fault, or first question it could not be asked, ends its
    questions for the run and leaves its earlier proof as it was.
    """
    try:
        for reader in ReaderId:
            if await _answers_every_question(calls, reader, rendering):
                await asyncio.to_thread(calls.ledger.record_reader_proof, epoch_id, reader, at=calls.clock())
                calls.counts['proven'] += 1
    except CallsEnded as ended:
        return ended.outcome
    return RunOutcome.COMPLETED


async def _answers_every_question(calls: ReaderCalls, reader: ReaderId, rendering: Rendering) -> bool:
    for question in Question:
        outcome = await calls.ask(reader, question, synthetic_item(question, rendering))
        if outcome is None:
            return False
        if outcome.fault is not None:
            calls.counts['faults'] += 1
            return False
    return True
