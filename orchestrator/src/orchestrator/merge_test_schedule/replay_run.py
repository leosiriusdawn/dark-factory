"""Plan a replayed selection on one tree and run its scheduled test legs, timed, as the plain pass runs its legs.

Like for like with verify_cache/observed_pass.py::_plain_pass: one leg at a time, in module_env_overlay's
environment (task 12428 amendment; plans/rotating-merge-test-schedule-prd.md section 6.4).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache import audit_run
from orchestrator.verify_cache.audit_run import ModuleRun
from orchestrator.verify_cmd import render
from orchestrator.verify_evidence import Leg
from orchestrator.verify_exclusion import LeftOut
from orchestrator.verify_plan import (
    PlannedRun,
    ScopeKind,
    derive_verify_plan,
    effective_merge_module_configs,
    merge_breadth_is_full,
    planned_run_leg,
)

#: pytest.ExitCode.NO_TESTS_COLLECTED: a module whose every collected file was left out.
PYTEST_NO_TESTS_COLLECTED = 5


@dataclass(frozen=True)
class ScheduledLeg:
    """One module's SCHEDULED test run of a replayed selection."""

    mc: ModuleConfig
    run: PlannedRun

    @property
    def test_command(self) -> str:
        """The run's command as the gate executes a run that is not FULL_SUITE: rendered."""
        if self.run.cmd is None:
            raise ValueError(f'module {self.mc.prefix!r}: a scheduled run carries no command')
        return render(self.run.cmd)


@dataclass(frozen=True)
class NotReplayable:
    reason: str


@dataclass(frozen=True)
class ReplayedLeg:
    module_run: ModuleRun
    excluded: tuple[str, ...]
    wall_seconds: float

    @property
    def cpu_seconds(self) -> float:
        return self.module_run.cpu.user + self.module_run.cpu.system

    @property
    def collected_nothing(self) -> bool:
        """The leg left files out and its session ended with pytest's no-tests exit, naming no failure: every
        file it collects was left out. A no-tests exit from a leg that left nothing out is a red leg: the
        command collected nothing at that commit for some other reason."""
        run = self.module_run
        return (
            bool(self.excluded)
            and run.ended is EndedBy.EXIT
            and run.returncode == PYTEST_NO_TESTS_COLLECTED
            and not run.failures
        )


def scheduled_test_runs(
    tree: Path, config: OrchestratorConfig, enumeration: Sequence[str], left_out: LeftOut,
) -> tuple[ScheduledLeg, ...] | NotReplayable:
    """Each module's SCHEDULED test leg of the full-breadth merge plan of *tree* leaving out *left_out*, by prefix."""
    if not merge_breadth_is_full(config):
        return NotReplayable(
            f'merge_verify_breadth is {config.merge_verify_breadth!r}, not full, so no merge verify ran a '
            'full-breadth plan to replay',
        )
    modules = sorted(
        effective_merge_module_configs(config, list(config.module_configs_or_empty.values())),
        key=lambda mc: mc.prefix,
    )
    plan = derive_verify_plan(list(enumeration), modules, config, _tree_reader(tree), role='merge', selection=left_out)
    by_prefix = {mc.prefix: mc for mc in modules}
    return tuple(
        ScheduledLeg(by_prefix[run.module_prefix], run)
        for run in plan.runs
        if planned_run_leg(run) is Leg.TEST and run.scope_kind is ScopeKind.SCHEDULED
    )


async def run_legs(
    tree: Path,
    config: OrchestratorConfig,
    legs: Sequence[ScheduledLeg],
    *,
    clock: Callable[[], datetime],
    log_dir: Path,
) -> tuple[ReplayedLeg, ...]:
    """Run *legs* on *tree* in order, each timed by *clock*, its output in *log_dir*."""
    replayed: list[ReplayedLeg] = []
    for leg in legs:
        began = clock()
        module_run = await audit_run.run_module(
            tree,
            dataclasses.replace(leg.mc, test_command=leg.test_command),
            audit_run.module_env_overlay(config, leg.mc),
            audit_run.module_timeout(config, leg.mc),
            log_dir,
        )
        replayed.append(ReplayedLeg(module_run, leg.run.excluded_targets, (clock() - began).total_seconds()))
    return tuple(replayed)


def _tree_reader(tree: Path) -> Callable[[str], str | None]:
    """A planner file reader over *tree*: a path's text, None when it is no file there."""

    def read(path: str) -> str | None:
        target = tree / path
        return target.read_text(errors='replace') if target.is_file() else None

    return read
