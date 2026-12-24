"""The read-only ``merge-test-schedule plan --tip`` report: what the schedule would run on a tip, and why.

It plans as a record-only (log) dispatch would, whatever the configured mode, and its header says so. It opens
the schedule store read-only, never creates it and calls none of its writers. It reads the flake ledger only
from a runs.db that already exists, through ``flake_ledger.read_occurrences``, which provisions the ledger's
tables there as every ledger entry point does.
Contract: plans/rotating-merge-test-schedule-prd.md §6.2 and §6.3 (leaf A1).
"""
from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import (
    PRICED_CLASSES,
    FileClass,
    Mode,
    ModelFit,
    RunReason,
)
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    select_or_unavailable,
)
from orchestrator.merge_test_schedule.state import (
    ModeState,
    ScheduleStore,
    effective_mode,
    read_mode_state,
    read_model_fit,
    read_snapshot,
    recent_red_rows,
    schedule_db_path,
)
from orchestrator.verify_plan import effective_merge_module_configs

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

_REQUEST_ID = 'plan-cli'


def plan_report(config: OrchestratorConfig, tip: str, now: datetime) -> list[str]:
    """The report's lines for *tip*, planned as one request on its merge-base with main."""
    return asyncio.run(_plan_report(config, tip, now))


async def _plan_report(config: OrchestratorConfig, tip: str, now: datetime) -> list[str]:
    project_root = Path(config.project_root)
    schedule = config.merge_test_schedule
    store = ScheduleStore(schedule_db_path(project_root))
    git = GitCli(project_root, config.git.main_branch)
    fit = await read_model_fit(store)
    header = [*_header(schedule.mode, await read_mode_state(store)), *_fit_lines(fit, now)]
    tree = await asyncio.to_thread(_tree_for_tip, git, tip)
    if isinstance(tree, ScheduleUnavailable):
        return [*header, _unavailable_line(tree)]
    modules = effective_merge_module_configs(config, list(config.module_configs_or_empty.values()))
    since = now - timedelta(days=schedule.older_red_days)
    flake_rows = await asyncio.to_thread(recent_red_rows, project_root, since)
    snapshot = await read_snapshot(
        store, git, flake_rows, tree, 0, modules, frozenset(), False, now, config=schedule,
    )
    planned = select_or_unavailable(Mode.LOG, snapshot, fit, schedule.schedule_params())
    tree_line = f'tip {tree.verified_commit} on root {tree.root_commit}'
    if isinstance(planned, ScheduleUnavailable):
        return [*header, tree_line, _unavailable_line(planned)]
    assert isinstance(snapshot, ScheduleSnapshot)  # a selection is planned only from a snapshot
    return [*header, tree_line, *_selection_lines(planned, new_members=snapshot.new_members)]


def _tree_for_tip(git: GitCli, tip: str) -> TestedTree | ScheduleUnavailable:
    sha = git.resolve_commit(tip)
    head = git.main_head()
    root = None if sha is None or head is None else git.merge_base(head, sha)
    if sha is None or root is None:
        return ScheduleUnavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED,
            f'--tip {tip} does not resolve to a commit sharing history with {git.main_ref}',
        )
    own = TreeMember(request_id=_REQUEST_ID, task_id=_REQUEST_ID, merge_commit=sha, tip=None, own=True)
    return TestedTree(base_commit=root, root_commit=root, members=(own,))


def _header(configured: Mode, state: ModeState | ScheduleUnavailable) -> list[str]:
    effective = (
        effective_mode(configured, state).value
        if isinstance(state, ModeState)
        else f'unknown ({state.reason.value}: {state.detail})'
    )
    return [
        f'merge test schedule: configured mode {configured.value}, effective mode {effective}',
        'plan shown as a record-only (log) dispatch would make it; a record-only dispatch still runs every file',
    ]


def _fit_lines(fit: ModelFit | ScheduleUnavailable, now: datetime) -> list[str]:
    if isinstance(fit, ScheduleUnavailable):
        return [f'fit: {fit.reason.value} ({fit.detail})']
    age_hours = (now - fit.fitted_at).total_seconds() / 3600
    flake = (
        'flake rate: absent (no executions in the outcome store)'
        if fit.flake_rate is None
        else f'flake rate: {len(fit.flake_rate)} files, {sum(1 for rate in fit.flake_rate.values() if rate > 0)} above zero'
    )
    return [
        f'fit {fit.fit_id}, fitted {fit.fitted_at.isoformat()}, {age_hours:.1f} h old; '
        f'full run {fit.full_run_seconds:.1f} s; {len(fit.seconds)} files timed',
        flake,
        'hazard per file per request:',
        *(f'  {cls.value}: {fit.hazard[cls]:.2e} from {fit.catches[cls]} catches' for cls in PRICED_CLASSES),
    ]


def _unavailable_line(unavailable: ScheduleUnavailable) -> str:
    return f'plan unavailable: {unavailable.reason.value} ({unavailable.detail}); every file runs'


def _selection_lines(selection: MergeTestSelection, *, new_members: int) -> list[str]:
    left_out = [decision for decision in selection.decisions if decision.run is None]
    return [
        f'fit {selection.fit_id}, cursor {selection.cursor}, new members {new_members}, '
        f'enumeration {selection.enumeration_digest[:12]}, {len(selection.decisions)} files',
        'by reason:',
        *_by_reason(selection.decisions),
        'by class:',
        *_by_class(selection.decisions),
        f'left out: {len(left_out)}',
        *(f'  {d.path}  {d.cls.value}  {d.value:+.2f}  {d.seconds:.1f}' for d in left_out),
    ]


def _by_reason(decisions: Sequence[FileDecision]) -> list[str]:
    files: Counter[RunReason] = Counter()
    seconds: defaultdict[RunReason, float] = defaultdict(float)
    for decision in decisions:
        if decision.run is not None:
            files[decision.run] += 1
            seconds[decision.run] += decision.seconds
    return [f'  {reason.value}: {files[reason]} files, {seconds[reason]:.1f} s' for reason in RunReason if files[reason]]


def _by_class(decisions: Sequence[FileDecision]) -> list[str]:
    total = Counter(decision.cls for decision in decisions)
    run = Counter(decision.cls for decision in decisions if decision.run is not None)
    return [f'  {cls.value}: {run[cls]} of {total[cls]} files run' for cls in FileClass if total[cls]]
