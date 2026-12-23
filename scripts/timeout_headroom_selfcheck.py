"""Nightly self-check: do the archived verify runs still fit the per-test ceilings and the leg budgets sized from them?

Two checks, each judged from the durable verify archive alone:

* PER-TEST HEADROOM.  For every anchor in
  ``shared.testing_ceiling_anchors.registered_anchors``, the worst per-test
  total of any member row (its closest timeout mark, read at that run's own
  tree, admits it) must not exceed the ceiling divided by
  ``UNDER_LOAD_HEADROOM_FACTOR``.  Censored rows (xdist worker crashes) and
  timed-out rows (pytest-timeout kills) carry no duration of their own: they
  are listed, never judged.  So are the rows a registered retirement
  (``shared.testing_ceiling_anchors.registered_retirements``) covers, which
  measured code since replaced.  The archive's per-test rows include the
  timings tables remote runners ship back for their legs: those rows are
  judged with the local ones, and each anchor's worst is also reported per
  runner.
* LEG BUDGET.  Every registered verify leg whose collectable tests spell an
  anchored ceiling must declare ``verify_command_timeout_secs >=
  min_leg_budget_for_ceiling(W, ceiling)``, the ceiling being the longest one
  they spell (``shared.testing_ceiling_anchors.longest_spelled_ceiling``) and W
  the leg's longest green ``test`` command in the archive, of any role and any
  command, except the runs a registered leg-run retirement
  (:func:`registered_leg_retirements`) covers.  The recorded W lives in
  ``tests/scripts/test_module_verify_budgets.py`` and is cited, never read.

Each breach is one :class:`Finding`, filed as an ``escalate_info`` in the
opaque slot :meth:`Finding.slot` names.  The slot carries the bound but not
the required value, so a re-size re-arms the check while a window worst that
drifts up or down under an unchanged bound is never raised twice.
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import Enum, StrEnum
from pathlib import Path
from typing import Any

import _checkout as _checkout
import mcp_servers
from _report_stats import parse_instant
from junit_case_marks import CaseMarks, Unresolved
from mcp_servers import ToolCall
from orchestrator.config import load_config
from orchestrator.verify_plan import FileKind, classify_file
from shared.junit_cases import CaseOutcome, JunitCase
from shared.mcp_session import McpCallError, tool_records
from shared.project_layout import default_project_root
from shared.safe_io import atomic_write_text
from shared.testing_ceiling_anchors import (
    CeilingAnchor,
    RetiredMeasurement,
    evidence_floor_secs,
    longest_spelled_ceiling,
    min_leg_budget_for_ceiling,
    registered_anchors,
    registered_retirements,
    required_ceiling_secs,
)
from shared.testing_timeout_headroom import UNDER_LOAD_HEADROOM_FACTOR
from shared.testing_timeout_markers import TimeoutSite
from verify_budget_census import Corpus, Record, load_records, sanitise_prefix
from verify_log_junits import JunitCorpus, JunitRun, TreeSource, read_runs

__all__ = [
    'AGENT_ROLE',
    'RECORDED_LEG_WORST_HOME',
    'AnchorEvidence',
    'AnchorReport',
    'FailureStage',
    'Finding',
    'FindingKind',
    'GreenRun',
    'LegEvidence',
    'LegFacts',
    'LegReport',
    'LegRuns',
    'LegStatus',
    'Observation',
    'Ports',
    'Report',
    'RetiredLegRuns',
    'RunConfig',
    'RunResult',
    'WorstRow',
    'green_leg_runs',
    'judge_anchors',
    'judge_legs',
    'leg_ceilings',
    'main',
    'registered_leg_budgets',
    'registered_leg_retirements',
    'run',
]

RECORDED_LEG_WORST_HOME = 'tests/scripts/test_module_verify_budgets.py::MEASURED_MODULE_SUITE_WORST_SECS'
_SLOT_PREFIX = 'timeout-headroom'
_LOCAL_RUNNER_LABEL = 'local'


class FindingKind(StrEnum):
    """Which check a finding breaches."""

    PER_TEST_HEADROOM = 'per_test_headroom'
    LEG_BUDGET = 'leg_budget'


class LegStatus(StrEnum):
    """A registered leg's standing under the leg-budget check."""

    OK = 'ok'
    BREACH = 'breach'
    NO_RUN = 'no_run'
    NO_ANCHORED_CEILING = 'no_anchored_ceiling'


@dataclass(frozen=True)
class Observation:
    """One kept junit row, the closest timeout mark it ran under at its run's tree, and its run's verify leg prefix."""

    run: JunitRun
    case: JunitCase
    closest: TimeoutSite | None
    leg: str

    def is_retired_by(self, retirements: Iterable[RetiredMeasurement]) -> bool:
        return any(r.covers(self.leg, self.case.classname, self.run.stamp) for r in retirements)


@dataclass(frozen=True)
class WorstRow:
    """The evidence a junit row contributes: its duration, its outcome, where to find it and the remote runner that ran it, if any."""

    seconds: float
    outcome: CaseOutcome
    task_id: str
    attempt: int
    leg: str | None
    test_id: str
    junit_path: str
    tree_sha: str
    tree_source: TreeSource
    runner: str | None

    @classmethod
    def of(cls, observation: Observation) -> WorstRow:
        run, case = observation.run, observation.case
        return cls(
            seconds=case.seconds,
            outcome=case.outcome,
            task_id=run.task_id,
            attempt=run.attempt,
            leg=run.infix,
            test_id=f'{case.classname}::{case.name}',
            junit_path=str(run.path),
            tree_sha=run.tree.sha,
            tree_source=run.tree.source,
            runner=run.runner,
        )


@dataclass(frozen=True)
class GreenRun:
    """A leg's longest green ``test`` command in the summary corpus."""

    infix: str
    seconds: float
    task_id: str
    attempt: int
    summary_path: str
    cmd: str
    role: str | None
    # The remote runner that ran the leg (scripts/verify_budget_census.py::RecordPath.runner), None for this host.
    runner: str | None


def _require_leg_retirement(holds: bool, invariant: str, field: str, value: object) -> None:
    if not holds:
        raise ValueError(f'a leg-run retirement {invariant}; got {field}={value!r}')


@dataclass(frozen=True)
class RetiredLegRuns:
    """The green runs of one verify leg started before ``before``, which measured the leg before its definition changed.

    ``leg`` is the verify leg prefix (``orchestrator``, ``tests/scripts``);
    ``replaced_by`` a citation of the change, for display only: a leg report
    carries it, and the cut, for each retirement that covered one of its runs.
    """

    leg: str
    before: datetime
    replaced_by: str

    def __post_init__(self) -> None:
        _require_leg_retirement(bool(self.leg), 'names its verify leg', 'leg', self.leg)
        _require_leg_retirement(self.before.tzinfo is not None, 'is cut at an aware instant', 'before', self.before)
        _require_leg_retirement(bool(self.replaced_by), 'cites what changed the leg', 'replaced_by', self.replaced_by)

    def covers(self, infix: str, started_at: datetime | None) -> bool:
        """True iff a run of the leg archived under *infix*, started at *started_at*, measured the leg before it changed.

        A run of unknown age is never retired.
        """
        return infix == sanitise_prefix(self.leg) and started_at is not None and started_at < self.before

    def record(self) -> dict[str, Any]:
        """The retirement as JSON-ready data."""
        return {'leg': self.leg, 'before': self.before.isoformat(), 'replaced_by': self.replaced_by}


@dataclass(frozen=True)
class AnchorEvidence:
    """Why an anchor's ceiling no longer clears its observed worst member."""

    anchor_id: str
    ceiling_secs: float
    headroom_factor: int
    recorded_worst_secs: float
    recorded_worst_home: str
    observed_worst_secs: float
    required_ceiling_secs: int
    worst_row: WorstRow

    @property
    def kind(self) -> FindingKind:
        return FindingKind.PER_TEST_HEADROOM

    @property
    def subject(self) -> str:
        return self.anchor_id

    @property
    def bound(self) -> float:
        return self.ceiling_secs

    @property
    def required(self) -> int:
        return self.required_ceiling_secs


@dataclass(frozen=True)
class LegEvidence:
    """Why a leg's budget no longer outlasts its slowest green run plus the longest anchored ceiling its tests hold."""

    prefix: str
    budget_secs: int
    held_anchor_id: str
    held_ceiling_secs: float
    observed_worst_green_secs: float
    required_budget_secs: int
    recorded_worst_home: str
    worst_run: GreenRun

    @property
    def kind(self) -> FindingKind:
        return FindingKind.LEG_BUDGET

    @property
    def subject(self) -> str:
        """The leg's archive infix, the one file-name component its summaries carry (``tests_scripts``)."""
        return sanitise_prefix(self.prefix)

    @property
    def bound(self) -> float:
        return self.budget_secs

    @property
    def required(self) -> int:
        return self.required_budget_secs


def _plain(items: list[tuple[str, Any]]) -> dict[str, Any]:
    return {key: value.value if isinstance(value, Enum) else value for key, value in items}


def _slot_number(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def _require_one_file_name_component(slot: str) -> None:
    if '/' in slot or '\0' in slot:
        raise ValueError(
            'an escalation slot is one file-name component, because the escalation server '
            f'mints esc-<slot> files from it; got slot {slot!r}'
        )


@dataclass(frozen=True)
class Finding:
    """One breach.  Kind, subject, bound and required are read from its evidence, never stored twice."""

    evidence: AnchorEvidence | LegEvidence

    def __post_init__(self) -> None:
        _require_one_file_name_component(self.slot())

    @property
    def kind(self) -> FindingKind:
        return self.evidence.kind

    @property
    def subject(self) -> str:
        return self.evidence.subject

    @property
    def bound(self) -> float:
        return self.evidence.bound

    @property
    def required(self) -> int:
        return self.evidence.required

    def slot(self) -> str:
        """The opaque escalation slot ``timeout-headroom:<kind>:<subject>:<bound>``; compared, never parsed.

        ``<subject>`` is the anchor id or the leg's archive infix.  ``required``
        is left out because it follows the sliding window's worst in both
        directions; it travels in the record instead.
        """
        return f'{_SLOT_PREFIX}:{self.kind}:{self.subject}:{_slot_number(self.bound)}'

    def record(self) -> dict[str, Any]:
        """The finding as JSON-ready data."""
        return {
            'kind': self.kind.value,
            'subject': self.subject,
            'bound': self.bound,
            'required': self.required,
            'slot': self.slot(),
            'evidence': asdict(self.evidence, dict_factory=_plain),
        }


@dataclass(frozen=True)
class AnchorReport:
    """One anchor's night: ``members`` counts its judged rows, the timed rows at or above the read floor that no registered retirement covers.

    ``worst_by_runner`` holds each runner's worst judged member, the local
    host (runner None) first, then by runner name; ``worst`` is the worst of
    them all, the one the finding judges.  ``retired`` lists the timed rows a
    retirement covers, which count towards none of these.
    """

    anchor_id: str
    ceiling_secs: float
    admissible_worst_secs: float
    members: int
    worst: WorstRow | None
    worst_by_runner: tuple[WorstRow, ...]
    censored: tuple[WorstRow, ...]
    timed_out: tuple[WorstRow, ...]
    retired: tuple[WorstRow, ...]
    finding: Finding | None

    def record(self) -> dict[str, Any]:
        """The report as JSON-ready data."""
        return {
            'anchor_id': self.anchor_id,
            'ceiling_secs': self.ceiling_secs,
            'admissible_worst_secs': self.admissible_worst_secs,
            'members': self.members,
            'worst': None if self.worst is None else asdict(self.worst, dict_factory=_plain),
            'worst_by_runner': [asdict(row, dict_factory=_plain) for row in self.worst_by_runner],
            'censored': [asdict(row, dict_factory=_plain) for row in self.censored],
            'timed_out': [asdict(row, dict_factory=_plain) for row in self.timed_out],
            'retired': [asdict(row, dict_factory=_plain) for row in self.retired],
            'slot': None if self.finding is None else self.finding.slot(),
        }


@dataclass(frozen=True)
class LegReport:
    """One registered leg's night, and how many green runs it was judged on and how many a leg retirement covers.

    ``retired_by`` names each retirement that covered at least one run. A leg
    whose every green run is retired has no worst run, so it is NO_RUN, never OK.
    """

    prefix: str
    budget_secs: int
    held_ceiling: CeilingAnchor | None
    worst_run: GreenRun | None
    judged_runs: int
    retired_runs: int
    retired_by: tuple[RetiredLegRuns, ...]
    required_budget_secs: int | None
    status: LegStatus
    finding: Finding | None

    def record(self) -> dict[str, Any]:
        """The report as JSON-ready data."""
        return {
            'prefix': self.prefix,
            'budget_secs': self.budget_secs,
            'held_ceiling': None
            if self.held_ceiling is None
            else {'anchor_id': self.held_ceiling.anchor_id, 'ceiling_secs': self.held_ceiling.ceiling_secs},
            'worst_run': None if self.worst_run is None else asdict(self.worst_run),
            'judged_runs': self.judged_runs,
            'retired_runs': self.retired_runs,
            'retired_by': [retirement.record() for retirement in self.retired_by],
            'required_budget_secs': self.required_budget_secs,
            'status': self.status.value,
            'slot': None if self.finding is None else self.finding.slot(),
        }


def judge_anchors(
    anchors: Iterable[CeilingAnchor],
    observations: Iterable[Observation],
    retirements: Iterable[RetiredMeasurement],
) -> tuple[AnchorReport, ...]:
    """Judge every anchor against the observations its population admits, listing the timed ones *retirements* cover."""
    retired_by = tuple(retirements)
    current: list[Observation] = []
    retired: list[Observation] = []
    for observation in observations:
        if observation.case.outcome.has_duration and observation.is_retired_by(retired_by):
            retired.append(observation)
        else:
            current.append(observation)
    return tuple(_judge_anchor(anchor, tuple(current), tuple(retired)) for anchor in anchors)


def _judge_anchor(
    anchor: CeilingAnchor, current: tuple[Observation, ...], retired: tuple[Observation, ...]
) -> AnchorReport:
    members = [o for o in current if anchor.population.admits(o.closest)]
    judged = [o for o in members if o.case.outcome.has_duration]
    retired_members = [o for o in retired if anchor.population.admits(o.closest)]
    worst = WorstRow.of(_longest(judged)) if judged else None
    finding = None
    if worst is not None and worst.seconds > anchor.admissible_worst_secs:
        finding = Finding(
            AnchorEvidence(
                anchor_id=anchor.anchor_id,
                ceiling_secs=anchor.ceiling_secs,
                headroom_factor=UNDER_LOAD_HEADROOM_FACTOR,
                recorded_worst_secs=anchor.measured_worst_secs,
                recorded_worst_home=anchor.provenance,
                observed_worst_secs=worst.seconds,
                required_ceiling_secs=required_ceiling_secs(worst.seconds),
                worst_row=worst,
            )
        )
    return AnchorReport(
        anchor_id=anchor.anchor_id,
        ceiling_secs=anchor.ceiling_secs,
        admissible_worst_secs=anchor.admissible_worst_secs,
        members=len(judged),
        worst=worst,
        worst_by_runner=_worst_by_runner(judged),
        censored=_rows_of(members, CaseOutcome.CENSORED),
        timed_out=_rows_of(members, CaseOutcome.TIMED_OUT),
        retired=tuple(WorstRow.of(o) for o in retired_members),
        finding=finding,
    )


def _longest(timed: Iterable[Observation]) -> Observation:
    return max(timed, key=lambda o: o.case.seconds)


def _worst_by_runner(timed: Iterable[Observation]) -> tuple[WorstRow, ...]:
    by_runner: dict[str | None, list[Observation]] = {}
    for observation in timed:
        by_runner.setdefault(observation.run.runner, []).append(observation)
    return tuple(WorstRow.of(_longest(by_runner[runner])) for runner in sorted(by_runner, key=_local_first))


def _local_first(runner: str | None) -> tuple[bool, str]:
    return (runner is not None, runner or '')


def _rows_of(members: Iterable[Observation], outcome: CaseOutcome) -> tuple[WorstRow, ...]:
    return tuple(WorstRow.of(o) for o in members if o.case.outcome is outcome)


def _real_duration(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value) and value > 0


def _is_green_test(command: object) -> bool:
    if not isinstance(command, dict):
        return False
    rc = command.get('rc')
    return (
        command.get('label') == 'test'
        and isinstance(rc, int)
        and not isinstance(rc, bool)
        and rc == 0
        and command.get('timed_out') is False
        and _real_duration(command.get('duration_secs'))
    )


@dataclass(frozen=True)
class LegRuns:
    """One leg's green ``test`` commands in the summary corpus: how many were judged, how many a leg retirement covers, and the longest judged one.

    ``retired_by`` holds each retirement that covered at least one of them.
    """

    judged: int
    retired: int
    worst: GreenRun | None
    retired_by: tuple[RetiredLegRuns, ...] = ()


@dataclass
class _LegTally:
    judged: int = 0
    retired: int = 0
    worst: GreenRun | None = None
    retired_by: list[RetiredLegRuns] = field(default_factory=list)


def green_leg_runs(
    corpus: Corpus, infixes: Iterable[str], retirements: Iterable[RetiredLegRuns]
) -> dict[str, LegRuns]:
    """Per wanted infix with a green ``test`` command, of any record, role, runner and command, its :class:`LegRuns`.

    A command a retirement in *retirements* covers, judged by its own
    ``started_at``, is counted retired and never competes for the worst.
    """
    wanted = frozenset(infixes)
    retired_by = tuple(retirements)
    tallies: dict[str, _LegTally] = {}
    for record in corpus.records:
        infix = record.where.module_prefix
        commands = record.payload.get('commands')
        if infix not in wanted or not isinstance(commands, list):
            continue
        for command in filter(_is_green_test, commands):
            tally = tallies.setdefault(infix, _LegTally())
            covering = next((r for r in retired_by if r.covers(infix, _started_at(command))), None)
            if covering is not None:
                tally.retired += 1
                if covering not in tally.retired_by:
                    tally.retired_by.append(covering)
                continue
            tally.judged += 1
            run = _green_run(infix, record, command)
            if tally.worst is None or run.seconds > tally.worst.seconds:
                tally.worst = run
    return {infix: LegRuns(t.judged, t.retired, t.worst, tuple(t.retired_by)) for infix, t in tallies.items()}


def _started_at(command: Mapping[str, Any]) -> datetime | None:
    stamp = command.get('started_at')
    return parse_instant(stamp) if isinstance(stamp, str) else None


def _green_run(infix: str, record: Record, command: Mapping[str, Any]) -> GreenRun:
    return GreenRun(
        infix=infix,
        seconds=float(command['duration_secs']),
        task_id=record.where.task_id,
        attempt=record.where.attempt,
        summary_path=str(record.where.path),
        cmd=str(command.get('cmd', '')),
        role=record.role,
        runner=record.where.runner,
    )


def judge_legs(
    budgets: Mapping[str, int],
    ceilings: Mapping[str, CeilingAnchor | None],
    runs: Mapping[str, LegRuns],
) -> tuple[LegReport, ...]:
    """Judge every registered leg's budget against the longest anchored ceiling it holds; *runs* is keyed by the leg's sanitised infix."""
    return tuple(
        _judge_leg(prefix, budgets[prefix], ceilings.get(prefix), runs.get(sanitise_prefix(prefix)))
        for prefix in sorted(budgets)
    )


_NO_RUNS = LegRuns(judged=0, retired=0, worst=None)


def _judge_leg(prefix: str, budget: int, held: CeilingAnchor | None, runs: LegRuns | None) -> LegReport:
    runs = _NO_RUNS if runs is None else runs
    worst_run = runs.worst

    def report(required: int | None, status: LegStatus, finding: Finding | None) -> LegReport:
        return LegReport(
            prefix, budget, held, worst_run, runs.judged, runs.retired, runs.retired_by, required, status, finding
        )

    if held is None:
        return report(None, LegStatus.NO_ANCHORED_CEILING, None)
    if worst_run is None:
        return report(None, LegStatus.NO_RUN, None)
    required = min_leg_budget_for_ceiling(worst_run.seconds, held.ceiling_secs)
    if budget >= required:
        return report(required, LegStatus.OK, None)
    finding = Finding(
        LegEvidence(
            prefix=prefix,
            budget_secs=budget,
            held_anchor_id=held.anchor_id,
            held_ceiling_secs=held.ceiling_secs,
            observed_worst_green_secs=worst_run.seconds,
            required_budget_secs=required,
            recorded_worst_home=RECORDED_LEG_WORST_HOME,
            worst_run=worst_run,
        )
    )
    return report(required, LegStatus.BREACH, finding)


# ---------------------------------------------------------------------------
# Run: measure, judge, then file each finding whose slot has no history.

AGENT_ROLE = 'timeout-headroom-selfcheck'
ORCHESTRATOR_CONFIG = 'dark-factory-orchestrator.yaml'
ARCHIVE_PATH = 'data/verify-logs'
STAMP_PATH = 'data/timeout-headroom-selfcheck/state.json'
DRY_RUN_COMMAND = 'uv run --no-sync --project shared python scripts/timeout_headroom_selfcheck.py --dry-run'
ESCALATION_TIMEOUT_SECS = 30
_UNRESOLVED_EXAMPLES = 20


class FailureStage(StrEnum):
    """Where a run stopped before it could measure or act."""

    CONFIG = 'config'
    TREE = 'tree'
    ARCHIVE = 'archive'
    ESCALATION = 'escalation'
    UNEXPECTED = 'unexpected'


class SelfcheckFailure(Exception):
    """A stage that could not complete; everything before it is still reported."""

    def __init__(self, stage: FailureStage, detail: str) -> None:
        super().__init__(f'{stage}: {detail}')
        self.stage = stage
        self.detail = detail


@dataclass(frozen=True)
class Failure:
    stage: FailureStage
    detail: str

    @classmethod
    def of(cls, exc: Exception) -> Failure:
        """A :class:`SelfcheckFailure`'s own stage, else :attr:`FailureStage.UNEXPECTED`."""
        if isinstance(exc, SelfcheckFailure):
            return cls(exc.stage, exc.detail)
        return cls(FailureStage.UNEXPECTED, f'{type(exc).__name__}: {exc}')


@dataclass(frozen=True)
class RunConfig:
    """Which checkout's code, junit archive and stamp a run uses; ``dry_run`` files and stamps nothing."""

    project_root: Path
    archive_root: Path
    stamp_path: Path
    dry_run: bool = False

    @classmethod
    def for_project(cls, project_root: Path, *, dry_run: bool) -> RunConfig:
        return cls(project_root, project_root / ARCHIVE_PATH, project_root / STAMP_PATH, dry_run)


@dataclass(frozen=True)
class Ports:
    """Where a run writes: the escalation server."""

    escalation: ToolCall


@dataclass(frozen=True)
class LegFacts:
    """Every registered verify leg's budget, the longest anchored ceiling each leg's tests hold, and the registered retirements of its runs."""

    budgets: Mapping[str, int]
    ceilings: Mapping[str, CeilingAnchor | None]
    retirements: tuple[RetiredLegRuns, ...] = ()


@dataclass(frozen=True)
class CorpusTally:
    """How much of the archive the run read, and what it could not attribute.

    ``remote_runs`` counts the runs each remote runner shipped back as a
    timings table; ``coarse_runs`` counts those cut at a floor above the
    read floor, whose rows between the two were never shipped.
    """

    runs: int
    remote_runs: Mapping[str, int]
    coarse_runs: int
    rows_kept: int
    rows_below_floor: int
    read_floor_secs: float
    tree_sources: Mapping[str, int]
    skipped: tuple[tuple[str, str], ...]
    unresolved: int
    unresolved_examples: tuple[tuple[str, str], ...]

    def record(self) -> dict[str, Any]:
        record = asdict(self)
        record['tree_sources'] = dict(self.tree_sources)
        record['remote_runs'] = dict(self.remote_runs)
        record['skipped'] = [{'path': path, 'reason': reason} for path, reason in self.skipped]
        record['unresolved_examples'] = [
            {'test_id': test_id, 'reason': reason} for test_id, reason in self.unresolved_examples
        ]
        return record


@dataclass(frozen=True)
class Report:
    """One night's measurement: every anchor and every registered leg, judged."""

    anchors: tuple[AnchorReport, ...]
    legs: tuple[LegReport, ...]
    corpus: CorpusTally

    @property
    def findings(self) -> tuple[Finding, ...]:
        return tuple(
            report.finding for report in (*self.anchors, *self.legs) if report.finding is not None
        )

    def record(self) -> dict[str, Any]:
        return {
            'anchors': [report.record() for report in self.anchors],
            'legs': [report.record() for report in self.legs],
            'corpus': self.corpus.record(),
        }


@dataclass(frozen=True)
class RunResult:
    """What a run measured, filed and skipped, or the stage it failed at."""

    measured_at: datetime
    dry_run: bool
    report: Report | None
    filed: tuple[str, ...] = ()
    skipped: tuple[str, ...] = ()
    failure: Failure | None = None

    @property
    def ok(self) -> bool:
        return self.failure is None

    @property
    def findings(self) -> tuple[Finding, ...]:
        return () if self.report is None else self.report.findings

    def record(self) -> dict[str, Any]:
        return {
            'ok': self.ok,
            'dry_run': self.dry_run,
            'measured_at': self.measured_at.isoformat(),
            'failure': None if self.failure is None else asdict(self.failure, dict_factory=_plain),
            'findings': [finding.record() for finding in self.findings],
            'filed': list(self.filed),
            'skipped': list(self.skipped),
            'report': None if self.report is None else self.report.record(),
        }

    def lines(self) -> list[str]:
        if self.report is None:
            return []
        lines = [_anchor_line(report) for report in self.report.anchors]
        lines += [_leg_line(report) for report in self.report.legs]
        corpus = self.report.corpus
        remote = ', '.join(f'{runner} {count}' for runner, count in corpus.remote_runs.items()) or 'none'
        lines.append(
            f'read {corpus.runs} junit runs ({len(corpus.skipped)} unreadable), kept '
            f'{corpus.rows_kept} rows at >= {corpus.read_floor_secs}s, {corpus.unresolved} unresolved; '
            f'remote runs: {remote}, {corpus.coarse_runs} cut coarser than the read floor'
        )
        lines.append(f'filed: {list(self.filed)}; skipped (slot has history): {list(self.skipped)}')
        return lines


def _anchor_line(report: AnchorReport) -> str:
    worst = 'no member' if report.worst is None else f'worst {report.worst.seconds}s ({report.worst.test_id})'
    per_runner = ', '.join(
        f'{_LOCAL_RUNNER_LABEL if row.runner is None else row.runner} {row.seconds}s' for row in report.worst_by_runner
    )
    verdict = 'ok' if report.finding is None else f'BREACH {report.finding.slot()}'
    return (
        f'anchor {report.anchor_id}: ceiling {report.ceiling_secs}s admits {report.admissible_worst_secs}s; '
        f'{report.members} members, {worst} (per runner: {per_runner or "none"}), {len(report.censored)} censored, '
        f'{len(report.timed_out)} timed out, {len(report.retired)} retired: {verdict}'
    )


def _leg_line(report: LegReport) -> str:
    run = report.worst_run
    retired = f'{report.retired_runs} retired' + ''.join(
        f' before {retirement.before.isoformat()} ({retirement.replaced_by})' for retirement in report.retired_by
    )
    worst = (
        f'no green run ({report.judged_runs} judged, {retired})' if run is None
        else f'W {run.seconds:.2f}s ({_LOCAL_RUNNER_LABEL if run.runner is None else run.runner}) '
        f'of {report.judged_runs} judged green runs, {retired}'
    )
    held = report.held_ceiling
    holds = 'no anchored ceiling' if held is None else f'holds {held.anchor_id} {held.ceiling_secs:g}s'
    return (
        f'leg {report.prefix}: budget {report.budget_secs}s, {worst}, {holds}, '
        f'needs {report.required_budget_secs}: {report.status}'
    )


def run(config: RunConfig, ports: Ports, now: datetime, *, legs: LegFacts) -> RunResult:
    """Measure the archive, judge it, and file every finding whose slot has no escalation history.

    Whatever stops a run, its result names the stage, and a real run stamps it.
    """
    try:
        result = _measure_and_file(config, ports, now, legs)
    except Exception as exc:
        result = RunResult(now, config.dry_run, None, failure=Failure.of(exc))
    return _stamped(config, result)


def _measure_and_file(config: RunConfig, ports: Ports, now: datetime, legs: LegFacts) -> RunResult:
    report = measure(config, legs)
    if config.dry_run:
        return RunResult(now, True, report)
    filed: list[str] = []
    skipped: list[str] = []
    failure = None
    try:
        for finding in report.findings:
            if _slot_has_history(ports.escalation, finding.slot()):
                skipped.append(finding.slot())
            else:
                _file(ports.escalation, finding, now)
                filed.append(finding.slot())
    except SelfcheckFailure as exc:
        failure = Failure.of(exc)
    return RunResult(now, False, report, tuple(filed), tuple(skipped), failure)


def measure(config: RunConfig, legs: LegFacts) -> Report:
    """Read the archive at each run's own tree and judge every anchor and leg; reads only."""
    if not config.archive_root.is_dir():
        raise SelfcheckFailure(FailureStage.ARCHIVE, f'{config.archive_root} is not a directory')
    anchors = registered_anchors()
    floor = evidence_floor_secs(anchors)
    head = _head_sha(config.project_root)
    prefixes = {sanitise_prefix(prefix): prefix for prefix in legs.budgets}
    try:
        with CaseMarks(config.project_root) as marks:
            corpus = read_runs(
                config.archive_root, min_seconds=floor, commit_exists=marks.commit_exists, head_sha=head
            )
            observations, unresolved = _observe(corpus, marks, prefixes)
    except OSError as exc:
        raise SelfcheckFailure(FailureStage.ARCHIVE, f'{type(exc).__name__}: {exc}') from exc
    leg_runs = green_leg_runs(load_records([config.project_root]), prefixes, legs.retirements)
    return Report(
        anchors=judge_anchors(anchors, observations, registered_retirements()),
        legs=judge_legs(legs.budgets, legs.ceilings, leg_runs),
        corpus=_tally(corpus, floor, unresolved),
    )


def _observe(
    corpus: JunitCorpus, marks: CaseMarks, prefixes: Mapping[str, str]
) -> tuple[tuple[Observation, ...], tuple[tuple[str, str], ...]]:
    observations: list[Observation] = []
    unresolved: list[tuple[str, str]] = []
    for junit_run in corpus.runs:
        leg_prefix = prefixes.get(junit_run.infix or '', junit_run.infix or '')
        for case in junit_run.cases:
            closest = marks.closest(junit_run.tree.sha, leg_prefix, case)
            if isinstance(closest, Unresolved):
                unresolved.append((f'{case.classname}::{case.name}', closest.reason))
            else:
                observations.append(Observation(junit_run, case, closest, leg_prefix))
    return tuple(observations), tuple(unresolved)


def _tally(corpus: JunitCorpus, floor: float, unresolved: tuple[tuple[str, str], ...]) -> CorpusTally:
    return CorpusTally(
        runs=len(corpus.runs),
        remote_runs=dict(sorted(Counter(run.runner for run in corpus.runs if run.runner is not None).items())),
        coarse_runs=sum(1 for junit_run in corpus.runs if junit_run.retained_floor_secs > floor),
        rows_kept=sum(len(junit_run.cases) for junit_run in corpus.runs),
        rows_below_floor=sum(junit_run.rows_below_floor for junit_run in corpus.runs),
        read_floor_secs=floor,
        tree_sources=dict(Counter(junit_run.tree.source.value for junit_run in corpus.runs)),
        skipped=tuple((str(skip.path), skip.reason) for skip in corpus.skipped),
        unresolved=len(unresolved),
        unresolved_examples=unresolved[:_UNRESOLVED_EXAMPLES],
    )


def _head_sha(project_root: Path) -> str:
    try:
        return _git(project_root, 'rev-parse', 'HEAD').strip()
    except (OSError, subprocess.CalledProcessError) as exc:
        raise SelfcheckFailure(FailureStage.TREE, f'cannot read HEAD of {project_root}: {exc}') from exc


def _git(root: Path, *args: str) -> str:
    return subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True, text=True).stdout


def _answer(port: ToolCall, tool: str, args: dict[str, object]) -> object:
    try:
        return port(tool, args)
    except Exception as exc:
        raise SelfcheckFailure(FailureStage.ESCALATION, f'{tool} failed: {type(exc).__name__}: {exc}') from exc


def _call(port: ToolCall, tool: str, args: dict[str, object]) -> Mapping[str, object]:
    answer = _answer(port, tool, args)
    if not isinstance(answer, Mapping) or 'error' in answer:
        raise SelfcheckFailure(FailureStage.ESCALATION, f'{tool} answered {answer!r}')
    return answer


def _records(port: ToolCall, tool: str, args: dict[str, object]) -> list[object]:
    """A list-annotated tool's record list; ``shared.mcp_session.tool_records``'s refusal is a :class:`SelfcheckFailure`."""
    try:
        return tool_records(tool, _answer(port, tool, args))
    except McpCallError as exc:
        raise SelfcheckFailure(FailureStage.ESCALATION, str(exc)) from exc


def _slot_has_history(escalation: ToolCall, slot: str) -> bool:
    return bool(_records(escalation, 'get_task_escalations', {'task_id': slot, 'compact': True}))


@dataclass(frozen=True)
class _Body:
    summary: str
    remedy: str
    observation: str
    ref: str


def _body(finding: Finding) -> _Body:
    evidence = finding.evidence
    if isinstance(evidence, AnchorEvidence):
        row = evidence.worst_row
        return _Body(
            summary=(
                f'Per-test ceiling {evidence.anchor_id} ({evidence.ceiling_secs:g}s) no longer clears its '
                f'observed worst member {row.seconds}s x {evidence.headroom_factor}: needs '
                f'{evidence.required_ceiling_secs}s'
            ),
            remedy=(
                f'Re-size the ceiling to at least {evidence.required_ceiling_secs}s, or make {row.test_id} '
                f'cheaper; then re-anchor the recorded worst at {evidence.recorded_worst_home} with an addendum '
                'to plans/pytest-per-test-timeout-measurement-2026-09-17.md.'
            ),
            observation=(
                f'{row.test_id} took {row.seconds}s ({row.outcome}) in task {row.task_id} attempt {row.attempt} leg '
                f'{row.leg} at {row.tree_sha} ({row.tree_source})'
                + ('' if row.runner is None else f' on runner {row.runner}')
            ),
            ref=row.junit_path,
        )
    green = evidence.worst_run
    return _Body(
        summary=(
            f'Verify leg {evidence.prefix} budgets {evidence.budget_secs}s, below '
            f'min_leg_budget_for_ceiling({green.seconds:.2f}s, {evidence.held_ceiling_secs:g}s) = {evidence.required_budget_secs}s'
        ),
        remedy=(
            f"Raise {evidence.prefix}/orchestrator.yaml's verify_command_timeout_secs to at least "
            f'{evidence.required_budget_secs}, and record the new worst green run at '
            f'{evidence.recorded_worst_home}.'
        ),
        observation=(
            f'green test command took {green.seconds:.2f}s in task {green.task_id} attempt '
            f'{green.attempt} (role {green.role})'
            + ('' if green.runner is None else f' on runner {green.runner}')
            + f': {green.cmd}'
        ),
        ref=green.summary_path,
    )


def _file(escalation: ToolCall, finding: Finding, now: datetime) -> None:
    body = _body(finding)
    detail = (
        f'{body.summary}.\n\nThis slot is filed once per kind, subject and bound; a re-size re-arms it. '
        f'Re-measure with `{DRY_RUN_COMMAND}`.\n\n'
        f'{json.dumps(finding.record(), indent=2, sort_keys=True)}'
    )
    args: dict[str, object] = {
        'task_id': finding.slot(),
        'agent_role': AGENT_ROLE,
        'category': 'risk_identified',
        'summary': body.summary,
        'detail': detail,
        'suggested_action': body.remedy,
        'evidence': [{'observation': body.observation, 'measured_at': now.isoformat(), 'ref': body.ref}],
    }
    _call(escalation, 'escalate_info', args)


def _stamped(config: RunConfig, result: RunResult) -> RunResult:
    if not config.dry_run:
        atomic_write_text(config.stamp_path, json.dumps(result.record(), indent=2, sort_keys=True) + '\n', mkdir=True)
    return result


# ---------------------------------------------------------------------------
# Adapters over the production config and the escalation server, and the CLI.


def registered_leg_budgets(project_root: Path) -> dict[str, int]:
    """Each registered module leg's ``verify_command_timeout_secs``, falling through to the root budget."""
    config = load_config(project_root / ORCHESTRATOR_CONFIG)
    root_budget = config.verify_command_timeout_secs
    return {
        prefix: int(module.verify_command_timeout_secs if module.verify_command_timeout_secs is not None else root_budget)
        for prefix, module in config.module_configs_or_empty.items()
    }


def leg_ceilings(project_root: Path, prefixes: Iterable[str]) -> dict[str, CeilingAnchor | None]:
    """The longest anchored ceiling each of *prefixes*' collectable tests holds, None for a leg holding none."""
    return {prefix: longest_spelled_ceiling(_collectable_test_sources(project_root, prefix)) for prefix in prefixes}


def _collectable_test_sources(project_root: Path, prefix: str) -> Iterator[str | None]:
    for path in _git(project_root, 'ls-files', '-z', '--', f'{prefix}/*.py').split('\0'):
        if path and classify_file(path, None) is FileKind.COLLECTABLE_TEST:
            yield _source_or_none(project_root / path)


def _source_or_none(path: Path) -> str | None:
    try:
        return path.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError):
        return None


# The landing of the last orchestrator-suite trim task (281752502f, 'Merge task/13883 into main'); rationale in OPERATIONS.md §'Timeout headroom self-check'.
_TASK_13883_MERGED = datetime(2026, 12, 14, 23, 11, 58, tzinfo=UTC)


def registered_leg_retirements() -> tuple[RetiredLegRuns, ...]:
    """Every registered leg-run retirement, one per leg: a later redefinition of a leg moves its ``before``."""
    return (
        RetiredLegRuns(
            'orchestrator', _TASK_13883_MERGED, 'tasks 13878-13883 (orchestrator-suite trim programme), registered by 13848'
        ),
    )


def read_leg_facts(project_root: Path) -> LegFacts:
    """:func:`registered_leg_budgets`, :func:`leg_ceilings` and :func:`registered_leg_retirements`, or a CONFIG failure."""
    try:
        budgets = registered_leg_budgets(project_root)
        return LegFacts(budgets, leg_ceilings(project_root, budgets), registered_leg_retirements())
    except Exception as exc:
        raise SelfcheckFailure(FailureStage.CONFIG, f'{type(exc).__name__}: {exc}') from exc


def escalation_url(project_root: Path) -> str:
    """The escalation server's MCP URL from *project_root*'s orchestrator config, or a CONFIG failure."""
    try:
        return mcp_servers.escalation_url(project_root)
    except mcp_servers.EscalationUnconfigured as exc:
        raise SelfcheckFailure(FailureStage.CONFIG, str(exc)) from exc


def _no_escalation(tool: str, arguments: dict[str, object]) -> Mapping[str, object]:
    raise RuntimeError(f'a dry run calls no escalation tool, but {tool} was called')


def build_ports(project_root: Path, *, escalation_mcp_url: str | None) -> Ports:
    """The escalation server over the real transport; None takes the project's configured URL."""
    return Ports(
        escalation=mcp_servers.tool_call(
            escalation_mcp_url or escalation_url(project_root),
            client_name=AGENT_ROLE,
            timeout=ESCALATION_TIMEOUT_SECS,
        )
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Re-measure the per-test ceiling anchors and the family leg budgets against the verify archive.',
        epilog='Exit 0: the run completed and stamped its result. Exit 2: it could not measure or act.',
    )
    parser.add_argument('--project-root', type=Path, default=None, help="the main checkout (default: this checkout's)")
    parser.add_argument('--dry-run', action='store_true', help='measure and report; file and stamp nothing')
    parser.add_argument('--json', action='store_true', help='print the structured result instead of report lines')
    parser.add_argument(
        '--escalation-url', default=None, help="escalation MCP URL (default: from the project's orchestrator config)"
    )
    return parser


def _selfcheck(args: argparse.Namespace, now: datetime) -> RunResult:
    config = RunConfig.for_project(args.project_root or default_project_root(), dry_run=args.dry_run)
    try:
        legs = read_leg_facts(config.project_root)
        ports = (
            Ports(escalation=_no_escalation)
            if config.dry_run
            else build_ports(config.project_root, escalation_mcp_url=args.escalation_url)
        )
    except SelfcheckFailure as exc:
        return _stamped(config, RunResult(now, config.dry_run, None, failure=Failure.of(exc)))
    return run(config, ports, now, legs=legs)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        result = _selfcheck(args, datetime.now(UTC))
    except Exception as exc:
        print(f'timeout_headroom_selfcheck.py: could not run: {type(exc).__name__}: {exc}', file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(result.record(), indent=2, sort_keys=True))
    else:
        for line in result.lines():
            print(line)
    if result.failure is not None:
        print(
            f'timeout_headroom_selfcheck.py: failed at {result.failure.stage}: {result.failure.detail}',
            file=sys.stderr,
        )
    return 0 if result.ok else 2


if __name__ == '__main__':
    raise SystemExit(main())
