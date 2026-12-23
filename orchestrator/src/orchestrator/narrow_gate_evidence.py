"""The evidence a narrow merge gate needs before a remote host's verdict on it counts (task 14033).

Two refusals, one per side of the wire (docs/narrow-merge-gate.md):

- :func:`worktree_miss` is the remote host's own check of its checkout before it runs a narrow
  plan: the checkout is the commit it was sent, and every file the plan scopes to is there.
  Incident 83336a32 (a 0 ms pass on a clobbered worktree) is a host-local hazard, so the host that
  runs the plan applies ``verify.py::narrow_merge_gate_decision``'s checks to its own checkout.
- :func:`remote_verdict_miss` is the dispatcher's refusal of the verdict that comes back. It
  replaces the local-only guard against incident 966f23a6's trivial remote pass: a verdict is on
  the plan it was sent (either colour), and a pass shows a green unit per planned command and junit
  rows for each pytest test leg that ran. ``verify_runner.py::RemoteRunner.run_merge_verify``
  raises ``RunnerUnavailable(kind='no_verdict')`` on a miss, before any cache settlement.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from shared.junit_cases import CaseOutcome

from orchestrator.leg_timings import LegCaseTimings
from orchestrator.narrow_gate_delta import read_head
from orchestrator.narrow_gate_wire import NarrowGateWire
from orchestrator.verify import VerifyResult
from orchestrator.verify_cmd import ToolKind
from orchestrator.verify_evidence import (
    GREEN_OUTCOMES,
    Leg,
    UnitOutcome,
    module_leg_name,
    plan_hash,
)
from orchestrator.verify_plan import PlannedRun, VerifyPlan, planned_run_leg

_NODE_ID_SEPARATOR = '::'


async def worktree_miss(worktree: Path, merge_sha: str, plan: VerifyPlan) -> str | None:
    """Why *worktree* cannot run *plan* as the narrow gate of *merge_sha*; None when it can."""
    head = await read_head(worktree)
    if head != merge_sha:
        return f'checkout HEAD is {head or "unreadable"}, not the merge {merge_sha}'
    absent = await asyncio.to_thread(_absent_targets, worktree, plan)
    if absent:
        return f'planned target(s) absent from the checkout: {", ".join(absent)}'
    return None


def _absent_targets(worktree: Path, plan: VerifyPlan) -> list[str]:
    targets = dict.fromkeys(
        target.split(_NODE_ID_SEPARATOR, 1)[0] for run in plan.runs for target in run.scoped_targets
    )
    return [target for target in targets if not (worktree / target).is_file()]


def remote_verdict_miss(wire: NarrowGateWire, result: VerifyResult) -> str | None:
    """Why *result* is no verdict on the narrow plan *wire* carried; None when it is one.

    Either colour must be on the plan sent: the same narrow resolution and plan hash. A pass also
    needs a green unit per planned command, and junit rows for each pytest test leg whose unit ran
    rather than replayed. A row the junit projection cut below its timing floor counts as executed:
    the cut keeps only a count, so it cannot tell a fast case from a skipped one.
    """
    ran = result.narrow_gate.value if result.narrow_gate is not None else 'full_gate'
    if ran != wire.resolution.value:
        return f'the verdict ran {ran}, not the {wire.resolution.value} it was sent'
    if plan_hash(result.plan) != plan_hash(wire.plan.to_dict()):
        return f'the verdict is on another plan than the {wire.resolution.value} plan it was sent'
    if not result.passed:
        return None
    units = {unit.unit: unit.outcome for unit in result.units or ()}
    for run in wire.plan.runs:
        miss = _command_miss(run, units, result.case_timings or ())
        if miss is not None:
            return miss
    return None


def _command_miss(
    run: PlannedRun, units: dict[str, UnitOutcome], timings: tuple[LegCaseTimings, ...],
) -> str | None:
    leg = planned_run_leg(run)
    if run.cmd is None or leg is None:
        return None
    name = module_leg_name(run.module_prefix, leg)
    outcome = units.get(name)
    if outcome is None:
        return f'no unit {name} for its planned command'
    if outcome not in GREEN_OUTCOMES:
        return f'unit {name} is {outcome.value} under a pass'
    if leg is not Leg.TEST or run.cmd.tool is not ToolKind.PYTEST or outcome is UnitOutcome.CACHE_HIT:
        return None
    tables = [t.table for t in timings if (t.module_prefix or '') == run.module_prefix]
    if not tables:
        return f'no junit table for the pytest leg {name} that ran'
    executed = sum(
        table.rows_below_floor + sum(case.outcome is not CaseOutcome.SKIPPED for case in table.cases)
        for table in tables
    )
    if not executed:
        return f'the junit of the pytest leg {name} shows no executed case'
    return None
