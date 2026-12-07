"""Stage 3: read-only cross-system integrity check."""

from __future__ import annotations

import logging

from fused_memory.models.reconciliation import (
    ReconciliationEvent,
    StageReport,
    Watermark,
)
from fused_memory.reconciliation.citation_verifier import STAGE_STAT_PREFIX
from fused_memory.reconciliation.cli_stage_runner import (
    STAGE3_DISALLOWED,
    STAGE3_REPORT_SCHEMA,
)
from fused_memory.reconciliation.cross_run_citation_scan import scan_cross_run_citations
from fused_memory.reconciliation.dangling_citation import build_dangling_citation_finding
from fused_memory.reconciliation.flag_dedup import (
    filter_contamination_ceiling_findings,
    filter_false_phantom_task_creation_flags,
    filter_task_count_snapshot_findings,
)
from fused_memory.reconciliation.known_projects_section import render_known_projects_section
from fused_memory.reconciliation.prompts import PROJECT_ID_GUIDELINE
from fused_memory.reconciliation.prompts.stage3 import STAGE3_SYSTEM_PROMPT
from fused_memory.reconciliation.stage_report_format import (
    format_flagged_items,
    format_stage_report,
)
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.task_filter import (
    FilteredTaskTree,
    available_tree,
    detect_task_dump_contamination,
)

logger = logging.getLogger(__name__)


class IntegrityCheck(BaseStage):
    """Stage 3: Read-only cross-system consistency verification."""

    # Active task tree — injected by harness before run() (mirrors Stage 1/2 wiring).
    # Used by record_task_dump_spot_check to spot-check the cached task dump source.
    filtered_task_tree: FilteredTaskTree | None = None

    def get_system_prompt(self) -> str:
        return STAGE3_SYSTEM_PROMPT

    def get_disallowed_tools(self) -> list[str]:
        return STAGE3_DISALLOWED

    def get_report_schema(self) -> dict:
        return STAGE3_REPORT_SCHEMA

    async def run(
        self,
        events: list[ReconciliationEvent],
        watermark: Watermark,
        prior_reports: list[StageReport],
        run_id: str,
        model: str | None = None,
    ) -> StageReport:
        """Execute Stage 3 and post-process with task-dump spot-check.

        Calls super().run() first (LLM agent + report extraction), then:
        1. Applies filter_task_count_snapshot_findings() to drop false-positive
           findings that a task-count snapshot is missing or stale (no project
           keeps one).  Records
           report.stats['task_count_snapshot_findings_dropped'] = before - after.
        2. Applies filter_false_phantom_task_creation_flags() to drop
           phantom-tasks_created findings corroborated by a task that was
           legitimately created in a different known project via cross-project
           routing.  Records
           report.stats['phantom_task_creation_findings_dropped'] = before - after.
        3. Applies filter_contamination_ceiling_findings() to suppress
           false-positive missing_knowledge/memory_stale findings asserting a
           retired Stage-1 task-ID contamination-ceiling guardrail memory is
           missing or stale, for projects whose ceiling is retired-by-design
           (e.g. autopilot_video; task 2818/2826).  Records
           report.stats['contamination_ceiling_findings_dropped'] = before - after.
        4. Calls scan_cross_run_citations() and appends one finding per
           confirmed-absent mem0 citation on a settled run's finding, recording
           the scan's stage3_cross_run_* stats (task 5749).
        5. Calls record_task_dump_spot_check() to record a non-destructive
           observability stat when the cached task tree contains contamination
           signals.

        Mirrors MemoryConsolidator.run() override structure (Stage 1).
        """
        report = await super().run(
            events, watermark, prior_reports, run_id, model=model,
        )

        # Layer 3 (finding-side) gate for task-count snapshot false positives.
        # Mirrors the filter_stale_count_snapshot_corrections idiom in
        # stages/memory_consolidator.py::MemoryConsolidator.run.
        if report.items_flagged:
            _before = len(report.items_flagged)
            report.items_flagged = filter_task_count_snapshot_findings(report.items_flagged)
            report.stats['task_count_snapshot_findings_dropped'] = (
                _before - len(report.items_flagged)
            )
        else:
            report.stats['task_count_snapshot_findings_dropped'] = 0

        # Layer 3 (finding-side) gate for false phantom-tasks_created findings
        # (task-2525): drop a finding only when a cited task is positively
        # confirmed present in a different known project (cross-project routing).
        if report.items_flagged:
            _before = len(report.items_flagged)
            report.items_flagged = await filter_false_phantom_task_creation_flags(
                taskmaster=self.taskmaster,
                known_projects=self.known_projects,
                flags=report.items_flagged,
            )
            report.stats['phantom_task_creation_findings_dropped'] = (
                _before - len(report.items_flagged)
            )
        else:
            report.stats['phantom_task_creation_findings_dropped'] = 0

        # Layer 3 (finding-side) gate for retired-contamination-ceiling false
        # positives (task 2818/2826): for projects whose Stage-1 task-ID
        # contamination ceiling is retired-by-design, drop
        # missing_knowledge/memory_stale findings asserting the (correctly absent)
        # ceiling guardrail memory is missing or stale.  Mirrors the two gates
        # above.
        if report.items_flagged:
            _before = len(report.items_flagged)
            report.items_flagged = filter_contamination_ceiling_findings(
                report.items_flagged, project_id=self.project_id
            )
            report.stats['contamination_ceiling_findings_dropped'] = (
                _before - len(report.items_flagged)
            )
        else:
            report.stats['contamination_ceiling_findings_dropped'] = 0

        scan = await scan_cross_run_citations(
            self.journal, self.memory, project_id=self.project_id
        )
        report.items_flagged.extend(build_dangling_citation_finding(r) for r in scan.dangling)
        report.stats.update(scan.as_stats(STAGE_STAT_PREFIX[self.stage_id]))

        self.record_task_dump_spot_check(report)
        return report

    def record_task_dump_spot_check(self, report: StageReport) -> None:
        """Spot-check the harness-injected filtered_task_tree for contamination signals.

        If self.filtered_task_tree is set and was really fetched, builds a synthetic raw-dump dict from the
        tree's task lists, runs detect_task_dump_contamination against it, and — when
        contamination is detected — records report.stats['task_dump_spot_check'] and
        emits a WARNING for operator triage.

        Non-destructive: never empties the task tree or affects subsequent stages.
        Only records the stat key when contaminated=True (clean cycles leave stats
        untouched, matching the Stage 1 census-inconsistency pattern).
        """
        tree = available_tree(self.filtered_task_tree)
        if tree is None:
            return

        # Build a synthetic dump from the tree's task lists, stamping self.project_id so
        # the dump mirrors what get_tasks now returns (task-1661 envelope stamp).
        #
        # Note on project_mismatch signal: through this code path the dump is always
        # stamped with self.project_id and compared against the same value, so
        # project_mismatch can never be non-None here.  The stamped-project_id mismatch
        # signal is delegated to the Stage-3 LLM via the prompt's cross_project_routing
        # guard (stage3.py).  The title-plausibility heuristic (step_pattern_title_ids)
        # remains the active in-process signal.
        raw_tasks = list(tree.active_tasks) + list(tree.done_tasks) + list(tree.cancelled_tasks)
        dump: dict = {'project_id': self.project_id, 'tasks': raw_tasks}

        result = detect_task_dump_contamination(dump, expected_project_id=self.project_id)
        if not result['contaminated']:
            return

        stat_payload = {
            'contaminated': True,
            'project_mismatch': result.get('project_mismatch'),
            'step_pattern_title_ids': result.get('step_pattern_title_ids', []),
        }
        report.stats['task_dump_spot_check'] = stat_payload
        logger.warning(
            'reconciliation.task_dump_contamination',
            extra={
                'project_id': self.project_id,
                'project_mismatch': result.get('project_mismatch'),
                'step_pattern_title_ids': result.get('step_pattern_title_ids', []),
            },
        )

    async def assemble_payload(
        self,
        events: list[ReconciliationEvent],
        watermark: Watermark,
        prior_reports: list[StageReport],
    ) -> str:
        stage1_report = prior_reports[0] if len(prior_reports) > 0 else None
        stage2_report = prior_reports[1] if len(prior_reports) > 1 else None

        flagged = []
        if stage1_report:
            flagged.extend(stage1_report.items_flagged)
        if stage2_report:
            flagged.extend(stage2_report.items_flagged)

        flagged_text = format_flagged_items(flagged, run_stage='stage3')
        known_projects_section = render_known_projects_section(
            self.known_projects, current_project_id=self.project_id
        )

        return f"""## Stage 3: Cross-System Integrity Check
## Project: {self.project_id}

### Stage 1 Report
{format_stage_report(stage1_report)}

### Stage 2 Report
{format_stage_report(stage2_report)}

### Items Flagged for Cross-System Verification ({len(flagged)})
{flagged_text}{known_projects_section}

## Your Task
Verify consistency across all three systems:
1. Spot-check: do recently modified tasks align with current memory state?
2. Spot-check: do recently written memories align with task state?
3. For flagged items: investigate and classify as consistent/inconsistent.
4. Record each inconsistency with `mcp__recon-report__add_finding`. Inconsistencies found here \
will be addressed in the next cycle's Stage 1 and Stage 2.

{PROJECT_ID_GUIDELINE.format(project_id=self.project_id)}
Use project_root="{self.project_root}" for tasks scoped to this project.
"""
