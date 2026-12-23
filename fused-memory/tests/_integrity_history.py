"""Seed the completed runs the Stage-3 finding-persistence count reads.

Each seeded run is a completed full run whose ``integrity_check`` report flags
the given findings with no agent launched. That is the typed ``not_launched``
report a short-circuited remediation pass records
(``fused_memory/reconciliation/harness.py::ReconciliationHarness._run_remediation_pass``).
It is written through the journal's own writer, so a seed depends on the typed
run record alone. The legacy stored shapes the journal still decodes are pinned
once, in ``tests/reconciliation/test_run_record.py``.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from fused_memory.models.reconciliation import (
    ReconciliationRun,
    RunStatus,
    RunType,
    StageAgentOutcome,
    StageId,
    StageReport,
)
from fused_memory.recon_state.journal import ReconciliationJournal


async def seed_integrity_run(
    journal: ReconciliationJournal,
    *,
    project_id: str,
    started_at: datetime,
    findings: Sequence[dict[str, Any]],
) -> str:
    """Start and complete one run of *project_id* whose integrity_check report
    flags *findings*; return its id."""
    run = ReconciliationRun(
        id=str(uuid.uuid4()),
        project_id=project_id,
        run_type=RunType.full,
        trigger_reason='buffer_size:1',
        started_at=started_at,
        events_processed=1,
        status=RunStatus.running,
    )
    await journal.start_run(run)
    run.stage_reports[StageId.integrity_check] = StageReport(
        stage=StageId.integrity_check,
        started_at=started_at,
        completed_at=started_at,
        items_flagged=list(findings),
        agent_outcome=StageAgentOutcome.not_launched,
    )
    await journal.update_run_stage_reports(run)
    await journal.complete_run(run.id, RunStatus.completed)
    return run.id


async def seed_integrity_history(
    journal: ReconciliationJournal,
    findings: Sequence[dict[str, Any]],
    *,
    runs: int,
    project_id: str,
) -> None:
    """Seed *runs* such runs flagging *findings*, a minute apart, the newest
    two minutes before now."""
    base_time = datetime.now(UTC) - timedelta(minutes=runs + 1)
    for i in range(runs):
        await seed_integrity_run(
            journal,
            project_id=project_id,
            started_at=base_time + timedelta(minutes=i),
            findings=findings,
        )
