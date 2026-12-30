"""A record kind ``orchestrator.mcp.markup_sink`` does not recognise is still filed.

Silently discarding a record kind is the fail-soft the markup-containment PRD
ends. A kind the middleware grows LATER must reach an operator regardless, so
the sink files it as residue under the registration site's own fallback
category and summary.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _markup_helpers import closer
from _markup_sink_rig import LossRecorder, RecordingQueue
from escalation.filing import EscalationFiler

from orchestrator.mcp import markup_sink, plan_tools

pytestmark = pytest.mark.medium

SPEC = plan_tools.MARKUP_SINK_SPEC
RAW = 'the caller payload ' + closer('decision') + ' and its tail'


class TestAnUnrecognisedRecordKindIsStillFiled:
    @pytest.mark.asyncio
    async def test_it_is_filed_under_the_fallback_vocabulary(self, tmp_path: Path):
        """Driven straight at the sink: no middleware today can emit tomorrow's record.

        The record carries neither ``category`` nor ``summary``, the shape a
        future emitter is least likely to get right, so both fallbacks are
        exercised.
        """
        worktree = tmp_path / 'wt'
        queue = RecordingQueue(tmp_path / 'queue')
        sink = markup_sink.make_escalation_sink(
            worktree=worktree,
            spec=SPEC,
            subject_task_id=lambda: worktree.name,
            loss_sink=LossRecorder(),
            resolve_root=lambda _worktree: tmp_path,
            open_channel=lambda _root: EscalationFiler(queue),
        )

        esc_id = await sink({
            'error_type': 'mcp_markup_something_new',
            'tool': 'add_design_decision',
            'field': 'decision',
            'raw_value': RAW,
        })

        (esc,) = queue.submitted
        assert esc.id == esc_id
        assert esc.category == markup_sink.ESCALATION_FALLBACK_CATEGORY
        assert SPEC.fallback_summary in esc.summary
        assert RAW in esc.detail, (
            'an unfamiliar record still carries a payload — filing it without '
            'that payload would discard the very thing worth keeping'
        )
        assert [e.id for e in queue.get_by_task(SPEC.residue_anchor_task_id)] == [esc_id], (
            'filed as residue under its own anchor'
        )
