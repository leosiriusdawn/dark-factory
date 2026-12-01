"""The level-0 sweeps' shared test scene: a Harness holding a real EscalationQueue,
and the aged level-0 escalation those sweeps act on.

Imported by bare module name (``from _l0_sweep_harness import ...``), matching
the flat-test-helper convention of ``_orch_helpers.py``.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from _curator_fake import FakeCurator
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.harness import Harness


def pending_l0(
    esc_id: str,
    *,
    task_id: str,
    pending_secs: float,
    now: datetime,
    level: int = 0,
    severity: str = 'blocking',
    timestamp: str | None = None,
) -> Escalation:
    """An escalation filed *pending_secs* before *now*.

    It carries no filing_claimant_run_id, so escalation.pins treats it as a
    queue handoff rather than a record its filing incarnation still owns.
    """
    return Escalation(
        id=esc_id,
        task_id=task_id,
        agent_role='implementer',
        severity=severity,
        category='design_concern',
        summary='stuck',
        timestamp=timestamp or (now - timedelta(seconds=pending_secs)).isoformat(),
        level=level,
    )


def l0_sweep_harness(config, queue_dir: Path) -> Harness:
    """A real Harness over *config* with a real EscalationQueue at *queue_dir*.

    Its other collaborators are mocked: no task is dispatched or held, every
    task row reads in-progress, and an aged info L0 is routed through a fake
    curator. The caller pins its own sweep thresholds on *config*.
    """
    config.orphan_l0_reaper_enabled = True
    config.info_l0_router_enabled = True
    config.info_l0_router_ticket_timeout_secs = 900.0
    config.info_l0_router_max_conversions_per_sweep = 20

    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        harness = Harness(config)

    harness.scheduler.is_actively_held = MagicMock(return_value=False)
    harness.scheduler.get_task = AsyncMock(
        return_value={'status': 'in-progress', 'metadata': {}},
    )
    harness.scheduler.dispatch_tool = FakeCurator()
    harness._escalation_queue = EscalationQueue(queue_dir)
    return harness
