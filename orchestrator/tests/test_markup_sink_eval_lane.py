"""An eval cell's markup records are contained by the filing door, never left pending (task 6479).

plan-tools is injected into every eval cell. Its records reach the queue
``markup_sink.resolve_project_root`` names, which for an eval cell is the eval
worktree root's rather than production's (task 15046). The sink gates nothing
itself: it files through ``escalation/src/escalation/filing.py::EscalationFiler``,
whose eval-lane step writes the record resolved ``close_only``, and a residue
asks for that at every level. These tests drive the public sink against a real
``EscalationQueue`` under ``tmp_path``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _markup_sink_rig import LossRecorder
from escalation.filing import SentinelSubject, subject_for
from escalation.models import EVAL_LANE_CONTAINMENT_RESOLVER, Escalation, is_harness_sentinel_role
from escalation.queue import EscalationQueue
from shared.mcp_markup_middleware import MARKUP_STORM_ERROR_TYPE, MARKUP_UNREPAIRABLE_ERROR_TYPE
from shared.project_layout import escalation_queue_dir

from orchestrator.mcp import markup_sink, plan_tools, verdict_tools

PRODUCTION_SUBJECT = '6479'

SPEC = plan_tools.MARKUP_SINK_SPEC

#: Every registration site's own spec: each one's residue must keep the
#: middleware's level 2 through the door.
EVERY_SPEC = pytest.mark.parametrize(
    'spec', [plan_tools.MARKUP_SINK_SPEC, verdict_tools.MARKUP_SINK_SPEC],
    ids=['plan-tools', 'verdict-tools'],
)


def _residue_record() -> dict[str, Any]:
    return {
        'error_type': MARKUP_UNREPAIRABLE_ERROR_TYPE,
        'category': 'mcp_markup_residue',
        'owner': 'l2-escalation-watcher',
        'level': 2,
        'tool': 'add_design_decision',
        'field': 'decision',
        'matched_pattern': 'x',
        'agent_id': None,
        'project': None,
        'raw_value': 'the caller payload',
        'summary': 'Unrepairable MCP envelope markup in add_design_decision.decision',
        'suggested_action': 'Recover the raw_value.',
    }


def _storm_record() -> dict[str, Any]:
    return {
        'error_type': MARKUP_STORM_ERROR_TYPE,
        'count': 7,
        'threshold': 5,
        'window_seconds': 3600,
        'outcome': 'repaired',
        'project': None,
        'callers': [],
    }


def _unrecognised_record() -> dict[str, Any]:
    """A kind the middleware grew later, declaring no level: it is filed as residue entering at level 0."""
    return {
        'error_type': 'mcp_markup_some_later_kind',
        'tool': 'add_design_decision',
        'field': 'decision',
        'raw_value': 'the caller payload',
    }


RECORD_KINDS = pytest.mark.parametrize(
    'record', [_residue_record, _storm_record, _unrecognised_record],
    ids=['residue', 'storm', 'unrecognised-level-0'],
)


def _sibling_eval_worktree(tmp_path: Path) -> Path:
    return tmp_path / 'proj-eval-worktrees' / 'df_task_2430_adv_plan' / 'run-c2fbbe84'


def _legacy_eval_worktree(tmp_path: Path) -> Path:
    return tmp_path / 'proj' / '.eval-worktrees' / 'df_task_2339' / 'run-ac3ab562'


def _task_worktree(tmp_path: Path) -> Path:
    return tmp_path / 'proj' / '.worktrees' / '6479'


#: Each eval worktree layout ``shared.eval_lane.eval_lane_provenance`` recognises.
#: The door reads the record's own ``task_id``, which is the server's anchor,
#: and its worktree, so the worktree is the signal: every eval cell runs under
#: ``orchestrator/src/orchestrator/evals/snapshots.py::eval_worktree_root``.
EVAL_LANE_PROVENANCE = pytest.mark.parametrize(
    'worktree', [_sibling_eval_worktree, _legacy_eval_worktree],
    ids=['sibling-eval-worktree', 'legacy-eval-worktree'],
)


def _queue_dir(root: Path) -> Path:
    return escalation_queue_dir(root)


def _queue(root: Path) -> EscalationQueue:
    return EscalationQueue(_queue_dir(root))


def _pending(root: Path) -> list[Escalation]:
    return _queue(root).get_pending()


def _sink(
    tmp_path: Path, worktree: Path, subject: str, losses: LossRecorder | None = None,
    spec: markup_sink.MarkupSinkSpec = SPEC,
):
    return markup_sink.make_escalation_sink(
        worktree=worktree,
        spec=spec,
        subject_task_id=lambda: subject,
        resolve_root=lambda _wt: tmp_path,
        loss_sink=LossRecorder() if losses is None else losses,
    )


class TestAnEvalLaneRecordIsContainedByTheDoor:
    @EVAL_LANE_PROVENANCE
    @RECORD_KINDS
    @pytest.mark.asyncio
    async def test_the_sink_answers_one_record_written_resolved_close_only(
        self,
        tmp_path: Path,
        worktree: Callable[[Path], Path],
        record: Callable[[], dict[str, Any]],
    ):
        losses = LossRecorder()

        filed = await _sink(tmp_path, worktree(tmp_path), PRODUCTION_SUBJECT, losses)(record())

        queue = _queue(tmp_path)
        assert isinstance(filed, str)
        filed_under_an_anchor = [
            esc.id
            for anchor in (SPEC.residue_anchor_task_id, SPEC.storm_anchor_task_id)
            for esc in queue.get_by_task(anchor)
        ]
        assert filed_under_an_anchor == [filed]
        contained = queue.get(filed)
        assert contained is not None
        assert contained.status == 'resolved'
        assert contained.resolution_action == 'close_only'
        assert contained.resolved_by == EVAL_LANE_CONTAINMENT_RESOLVER
        assert queue.get_pending() == []
        assert losses.records == [], 'a contained record was filed, not lost'


class TestAProductionRecordStillFiles:
    @EVERY_SPEC
    @pytest.mark.asyncio
    async def test_a_residue_files_one_pending_level_2_record_under_its_anchor(
        self, tmp_path: Path, spec: markup_sink.MarkupSinkSpec,
    ):
        worktree = _task_worktree(tmp_path)

        filed = await _sink(tmp_path, worktree, PRODUCTION_SUBJECT, spec=spec)(_residue_record())

        assert isinstance(filed, str)
        [escalation] = _pending(tmp_path)
        assert escalation.id == filed
        assert escalation.level == 2
        assert escalation.severity == 'critical'
        # None: the door kept the requested severity rather than downgrading it.
        assert escalation.original_severity is None
        assert is_harness_sentinel_role(escalation.agent_role)
        assert escalation.task_id == spec.residue_anchor_task_id
        assert isinstance(subject_for(escalation.task_id), SentinelSubject)
        assert escalation.worktree == str(worktree)

    @pytest.mark.asyncio
    async def test_a_burst_alarm_files_one_pending_record_under_its_anchor(
        self, tmp_path: Path,
    ):
        worktree = _task_worktree(tmp_path)

        filed = await _sink(tmp_path, worktree, PRODUCTION_SUBJECT)(_storm_record())

        assert isinstance(filed, str)
        [escalation] = _pending(tmp_path)
        assert escalation.id == filed
        assert escalation.level == markup_sink.MARKUP_STORM_LEVEL
        assert escalation.severity == 'blocking'
        assert escalation.task_id == SPEC.storm_anchor_task_id
