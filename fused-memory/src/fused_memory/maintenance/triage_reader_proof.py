"""The synthetic pair the blind readers are proven on (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

One fixed pair, never store content, on which a reader is asked the three
frozen questions: :func:`synthetic_rendering` renders it once through the
deployed δ2 renderer, and :func:`synthetic_item` is the pair as one question
shows it.
"""

from __future__ import annotations

from typing import Final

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
from fused_memory.maintenance.triage_readers import Question, ReaderItem

__all__ = ['synthetic_item', 'synthetic_rendering']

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
