"""The observed pass: once a day, every audit module's test leg run under the verify cache's observer,
its record written to the observation store (plans/verify-result-cache-prd-a7-per-test.md leaf O6b).

The lane runs it as a generic command and reads its output with verify.py::parse_pytest_failures,
so every line is a '# ' comment naming no test, and it exits 0 unless the pass could not run or
left no usable record. It never reports a red test to the lane: it only collects observations.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Awaitable, Callable, Collection, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify_cache.audit_run import (
    ModuleRun,
    audit_modules,
    module_env_overlay,
    module_timeout,
    unlinked,
)
from orchestrator.verify_cache.observation_store import (
    MalformedPassRecord,
    ModuleNotRun,
    ModulePass,
    NotRunReason,
    ObservationStore,
    Observed,
    PassObservation,
    PassRecord,
    PassRun,
    RunDirectory,
    ShimBuilt,
    ShimNotBuilt,
    StoreMissing,
    TestRef,
    Unusable,
    Usable,
    observation_dir,
    usability,
)

#: Mirrors of df_verify_cache_plugin.py's names, which cannot import this package;
#: test_verify_cache_observed_pass.py::TestContract pins their equality.
OBSERVE_ENV = 'DF_VERIFY_CACHE_OBSERVE'
OBSERVE_DIR_ENV = 'DF_VERIFY_CACHE_OBSERVE_DIR'
TRACER_SHIM_ENV = 'DF_VERIFY_CACHE_TRACER_SHIM'

EXIT_COULD_NOT_RUN = 1

#: How many observed passes may start inside one interval without a usable one before the command stops trying.
MAX_STARTS_PER_INTERVAL = 2

#: An observed leg's session limit over the audit's for the same module: observing measured 1.16x
#: in-process and about 1.26x to 1.62x on test time that starts children.
OBSERVED_LIMIT_FACTOR = 1.5

#: Of the lane's run bound, what the lane's launch before this process, the record write and the exit take.
EXIT_ALLOWANCE_SECS = 300.0

#: Of the lane's run bound, what is kept for the re-runs after the last observed leg.
RERUN_RESERVE_SECS = 1500.0

PASS_MARGIN_SECS = EXIT_ALLOWANCE_SECS + RERUN_RESERVE_SECS

Shim = ShimBuilt | ShimNotBuilt


@dataclass(frozen=True)
class ObservedPassInputs:
    tree: Path
    config: OrchestratorConfig
    store: ObservationStore | StoreMissing
    every_hours: float

    @property
    def interval(self) -> timedelta:
        return timedelta(hours=self.every_hours)


class LegRunner(Protocol):
    """One module's observed test leg, as audit_run.run_module runs it on the tree."""

    async def __call__(self, mc: ModuleConfig, env: dict[str, str], timeout: float, log_dir: Path) -> ModuleRun: ...


@dataclass(frozen=True)
class RerunResult:
    """An unobserved re-run's module sessions, and each asked-for test it could not run."""

    runs: tuple[ModuleRun, ...]
    unrunnable: tuple[TestRef, ...]


class Rerunner(Protocol):
    """The unobserved, serial re-run of *refs*, each module's session bounded by *limit* seconds."""

    async def __call__(self, refs: Sequence[TestRef], limit: float, log_dir: Path) -> RerunResult: ...


@dataclass(frozen=True)
class ObservedPassSeams:
    """Every process boundary the command crosses, so its decisions can be driven without one."""

    clock: Callable[[], datetime]
    head: Callable[[], str]
    provision: Callable[[], Awaitable[bool]]
    build_shim: Callable[[Path], Shim]
    run_leg: LegRunner
    rerun: Rerunner


class _CouldNotRun(Exception):
    """The pass cannot go on; the message says why."""


@dataclass(frozen=True)
class _NotDue:
    next_due: datetime


@dataclass(frozen=True)
class _BoundReached:
    starts: tuple[datetime, ...]
    next_start: datetime


@dataclass(frozen=True)
class _Due:
    pass


def _decide(
    records: Sequence[PassRecord], starts: Sequence[datetime], interval: timedelta, now: datetime,
) -> _NotDue | _BoundReached | _Due:
    """Whether a pass is due at *now*: not while the newest usable one is inside *interval*, and not
    when MAX_STARTS_PER_INTERVAL passes already started inside it without one."""
    usable = [record for record in records if isinstance(usability(record), Usable)]
    if usable and now < usable[-1].started_at + interval:
        return _NotDue(usable[-1].started_at + interval)
    recent = tuple(start for start in starts if now - interval < start <= now)
    if len(recent) >= MAX_STARTS_PER_INTERVAL:
        return _BoundReached(recent, recent[-MAX_STARTS_PER_INTERVAL] + interval)
    return _Due()


@dataclass(frozen=True)
class Budget:
    """The lane's run bound, counted from the command's own start, so provisioning comes out of it as measured."""

    started_at: datetime
    lane_bound_secs: float

    @classmethod
    def of(cls, config: OrchestratorConfig, started_at: datetime) -> Budget:
        return cls(started_at, config.git.offline_lane_run_timeout_secs)

    def fits(self, limit: float, now: datetime) -> bool:
        """Whether an observed leg limited to *limit* seconds, started at *now*, ends before the legs' deadline."""
        legs_deadline = self.started_at + timedelta(seconds=self.lane_bound_secs - PASS_MARGIN_SECS)
        return limit <= (legs_deadline - now).total_seconds()

    def rerun_limit(self, module_limit: float, now: datetime) -> float:
        """A re-run's session limit at *now*: its module's own, or what is left before the exit allowance."""
        exit_deadline = self.started_at + timedelta(seconds=self.lane_bound_secs - EXIT_ALLOWANCE_SECS)
        return min(module_limit, (exit_deadline - now).total_seconds())


def observed_limit(config: OrchestratorConfig, mc: ModuleConfig) -> float:
    return OBSERVED_LIMIT_FACTOR * module_timeout(config, mc)


def pass_order(modules: Sequence[ModuleConfig], previous: PassRecord | None) -> tuple[ModuleConfig, ...]:
    """*modules*, those *previous* (the newest observed record) left not run or not completed first, each group in order."""
    if previous is None or previous.observation is None:
        return tuple(modules)
    behind = {module.module for module in previous.modules if not module.completed}
    behind |= {module.module for module in previous.observation.not_run}
    return (*(mc for mc in modules if mc.prefix in behind), *(mc for mc in modules if mc.prefix not in behind))


def observed_env(config: OrchestratorConfig, mc: ModuleConfig, observations: Path, shim: Shim) -> dict[str, str]:
    """What *mc*'s observed leg gets on top of the gate's environment: the audit's overlay, the observer
    on and writing into *observations*, and the child-trace shim when one was built."""
    env = {**module_env_overlay(config, mc), OBSERVE_ENV: '1', OBSERVE_DIR_ENV: str(observations)}
    if isinstance(shim, ShimBuilt):
        env[TRACER_SHIM_ENV] = str(shim.path)
    return env


@dataclass(frozen=True)
class _RunOutcome:
    """One observed run's module sessions, the modules it did not run, those that left observations, and
    the session that stopped it when the observer did not start."""

    runs: tuple[ModuleRun, ...]
    not_run: tuple[ModuleNotRun, ...]
    left_observations: frozenset[str]
    observer_absent: ModuleRun | None

    @property
    def passes(self) -> tuple[ModulePass, ...]:
        return tuple(ModulePass(run.module, run.cpu, run.ended, run.completed) for run in self.runs)


async def observe_run(inputs: ObservedPassInputs, seams: ObservedPassSeams) -> int:
    """Run an observed pass of *inputs*' tree when one is due and write its record to the store.

    0 when no pass is due or the pass left a usable record; EXIT_COULD_NOT_RUN when it could
    not run, or ran and left no usable record.
    """
    try:
        return await _observe(inputs, seams, seams.clock())
    except _CouldNotRun as exc:
        say(f'the observed pass could not run: {exc}')
        return EXIT_COULD_NOT_RUN


async def _observe(inputs: ObservedPassInputs, seams: ObservedPassSeams, started_at: datetime) -> int:
    store = _usable_store(inputs.store)
    records, starts = _history(store)
    decision = _decide(records, starts, inputs.interval, started_at)
    if isinstance(decision, _NotDue):
        say(f'the observed pass is not due: the newest usable one is inside the interval; next due {_iso(decision.next_due)}')
        return 0
    if isinstance(decision, _BoundReached):
        raise _CouldNotRun(
            f'the retry bound is reached: {len(decision.starts)} passes started in the last {inputs.every_hours:g} hours '
            f'without a usable one; the next may start {_iso(decision.next_start)}',
        )
    if not await seams.provision():
        return EXIT_COULD_NOT_RUN
    run_dir = _start_pass(store, started_at)
    shim = await asyncio.to_thread(seams.build_shim, run_dir / 'shim')
    observed = [record for record in records if record.observed is Observed.YES]
    context = _PassContext(inputs, seams, run_dir, shim, Budget.of(inputs.config, started_at))
    modules = pass_order(audit_modules(inputs.config), observed[-1] if observed else None)
    first = await _run_observed(context, PassRun.FIRST, modules)
    observation = PassObservation(
        shim=shim, not_run=first.not_run, left_observations=first.left_observations, failed_only_observed=frozenset(),
        failed_unobserved_too=frozenset(), rerun_without_verdict=frozenset(), no_longer_observed=frozenset(),
        second=None,
    )
    record = _write_record(store, run_dir, seams, started_at, first.passes, observation)
    _summarise(record, run_dir)
    if first.observer_absent is not None:
        absent = first.observer_absent
        say(f'the observer did not start in {absent.module} (see {absent.log_path}); the pass stopped there')
        return EXIT_COULD_NOT_RUN
    return _verdict(record)


def _usable_store(store: ObservationStore | StoreMissing) -> ObservationStore:
    if isinstance(store, StoreMissing):
        raise _CouldNotRun(store.reason)
    return store


def _history(store: ObservationStore) -> tuple[tuple[PassRecord, ...], tuple[datetime, ...]]:
    try:
        return store.records(), store.observed_pass_starts()
    except (MalformedPassRecord, OSError) as exc:
        raise _CouldNotRun(f'the store {store.root} cannot be read: {exc}') from exc


def _start_pass(store: ObservationStore, started_at: datetime) -> Path:
    """The new pass's directory, marked started, once the store is pruned; problems pruning go to its store.log."""
    pruned = store.prune(started_at)
    try:
        run_dir = store.start_observed_pass(started_at)
    except OSError as exc:
        raise _CouldNotRun(f'no pass can start in the store {store.root}: {exc}') from exc
    notes = RunDirectory(run_dir, started_at, store)
    for path, why in pruned.failed:
        notes.note(f'could not prune {path}: {why}')
    return run_dir


@dataclass(frozen=True)
class _PassContext:
    """What every observed leg of one pass shares."""

    inputs: ObservedPassInputs
    seams: ObservedPassSeams
    run_dir: Path
    shim: Shim
    budget: Budget

    @property
    def config(self) -> OrchestratorConfig:
        return self.inputs.config


async def _run_observed(context: _PassContext, run: PassRun, modules: Sequence[ModuleConfig]) -> _RunOutcome:
    """Each of *modules*' test legs in turn, observed into its own directory, when its limit fits the budget.

    Until some module completes with observations, the first whose session completed and left none
    shows that the observer did not start, so the run stops there: only a completed session proves
    that tests ran.
    """
    log_dir = _made(context.run_dir / 'logs' / run.value)
    runs: list[ModuleRun] = []
    not_run: list[ModuleNotRun] = []
    left: set[str] = set()
    for index, mc in enumerate(modules):
        limit = observed_limit(context.config, mc)
        if not context.budget.fits(limit, context.seams.clock()):
            not_run.append(ModuleNotRun(mc.prefix, NotRunReason.BUDGET))
            continue
        observations = _made(observation_dir(context.run_dir, run, mc.prefix))
        env = observed_env(context.config, mc, observations, context.shim)
        module_run = await context.seams.run_leg(mc, env, limit, log_dir)
        runs.append(module_run)
        if _holds_a_file(observations):
            left.add(mc.prefix)
        elif module_run.completed and not _observer_proven(runs, left):
            not_run += [ModuleNotRun(rest.prefix, NotRunReason.STOPPED) for rest in modules[index + 1:]]
            return _RunOutcome(tuple(runs), tuple(not_run), frozenset(left), module_run)
    return _RunOutcome(tuple(runs), tuple(not_run), frozenset(left), None)


def _observer_proven(runs: Sequence[ModuleRun], left: Collection[str]) -> bool:
    """Whether some module of *runs* completed its session and left observations."""
    return any(run.completed and run.module in left for run in runs)


def _made(directory: Path) -> Path:
    try:
        directory.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise _CouldNotRun(f'cannot make {directory}: {exc}') from exc
    return directory


def _holds_a_file(directory: Path) -> bool:
    return any(path.is_file() for path in directory.iterdir())


def _write_record(
    store: ObservationStore,
    run_dir: Path,
    seams: ObservedPassSeams,
    started_at: datetime,
    modules: tuple[ModulePass, ...],
    observation: PassObservation,
) -> PassRecord:
    try:
        record = PassRecord(seams.head(), Observed.YES, started_at, modules, observation)
        store.write_record(run_dir, record)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise _CouldNotRun(f'no pass record written to the store {store.root}: {exc}') from exc
    return record


def _summarise(record: PassRecord, run_dir: Path) -> None:
    observation = record.observation
    assert observation is not None
    say(f'observed pass started {_iso(record.started_at)} at {record.head}; pass directory {run_dir}')
    say(f'run: {_listed(module.module for module in record.modules)}')
    say(f'completed: {_listed(module.module for module in record.modules if module.completed)}')
    say(f'not run: {_listed(f"{module.module} ({module.reason.value})" for module in observation.not_run)}')
    say(f'left observations: {_listed(sorted(observation.left_observations))}')
    say(_shim_line(observation.shim))
    say(
        f'failed only under observation: {len(observation.failed_only_observed)}; '
        f'failed unobserved too: {len(observation.failed_unobserved_too)}; '
        f're-run without a verdict: {len(observation.rerun_without_verdict)}; '
        f'no longer observed: {len(observation.no_longer_observed)}',
    )


def _shim_line(shim: Shim) -> str:
    if isinstance(shim, ShimBuilt):
        return f'children traced through {shim.path}'
    return f'children not traced: {shim.reason}'


def _verdict(record: PassRecord) -> int:
    verdict = usability(record)
    if isinstance(verdict, Usable):
        say(f'usable: {verdict.usable} of {verdict.modules} modules completed and left observations')
        return 0
    assert isinstance(verdict, Unusable)
    say('unusable: not more than half of the modules completed and left observations')
    for reason in verdict.missing:
        say(f'  {reason}')
    return EXIT_COULD_NOT_RUN


def _listed(names: Iterable[str]) -> str:
    items = list(names)
    return ', '.join(items) if items else 'none'


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat()


def say(line: str) -> None:
    """Print *line* as comments with no node separator, so the lane's failure parse reads nothing from it."""
    for part in line.splitlines() or ['']:
        print(f'# {unlinked(part)}', flush=True)
