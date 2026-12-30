"""The observed pass: once a day, every audit module's test leg run under the verify cache's observer,
its record written to the observation store (plans/verify-result-cache-prd-a7-per-test.md leaf O6b).

One due pass in ``plain_every`` runs plain instead: every module once, without the observer, the re-run
or the second run, its wall seconds and CPU the baseline for what observing costs (A7.22).

The lane runs it as a generic command and reads its output with verify.py::parse_pytest_failures,
so every line is a '# ' comment naming no test, and it exits 0 unless the pass could not run or
left no usable record; a refusal at the retry bound exits the lane's no-verdict status when the lane reads it.
It never reports a red test to the lane: it only collects observations.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import subprocess
import sys
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from shared.lane_probe import NO_VERDICT_EXIT_STATUS

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.deployed_sha import checkout_head
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify_cache.audit_nodes import PytestNode
from orchestrator.verify_cache.audit_run import (
    AuditSelection,
    ModuleRun,
    audit_modules,
    gate_path,
    module_env_overlay,
    module_timeout,
    provision,
    run_module,
    run_selected_modules,
    select_runs,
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
    PassStart,
    RunDirectory,
    SecondRun,
    Shim,
    ShimBuilt,
    ShimNotBuilt,
    StoredPass,
    StoreMissing,
    TestRef,
    Unusable,
    Usable,
    Writer,
    observation_dir,
    observed_usability,
    usability,
)
from orchestrator.verify_cache.plain_every import (
    PLAIN_EVERY_DEFAULT,
    PLAIN_NEVER,
    checked_plain_every,
)

#: Mirrors of df_verify_cache_plugin.py's names, which cannot import this package;
#: test_verify_cache_observed_pass.py::TestContract pins their equality.
OBSERVE_ENV = 'DF_VERIFY_CACHE_OBSERVE'
OBSERVE_DIR_ENV = 'DF_VERIFY_CACHE_OBSERVE_DIR'
TRACER_SHIM_ENV = 'DF_VERIFY_CACHE_TRACER_SHIM'

EXIT_COULD_NOT_RUN = 1

#: How many passes of either kind may start inside one interval without a usable one before the command stops
#: trying.
MAX_STARTS_PER_INTERVAL = 2

#: An observed leg's session limit over the audit's for the same module: observing measured 1.16x
#: in-process and about 1.26x to 1.62x on test time that starts children.
OBSERVED_LIMIT_FACTOR = 1.5

#: Of the lane's run bound, what the lane's launch before this process, the record write and the exit take.
EXIT_ALLOWANCE_SECS = 300.0

#: Of the lane's run bound, what is kept for the re-runs after the last observed leg.
RERUN_RESERVE_SECS = 1500.0

PASS_MARGIN_SECS = EXIT_ALLOWANCE_SECS + RERUN_RESERVE_SECS

#: How many newest observed passes in a row must flag a test as failing only under observation
#: before later passes leave it out of their observed legs.
NO_LONGER_OBSERVED_AFTER = 3

#: How often a pass runs its modules observed a second time at the same head, so a key that holds only
#: at one tree is sampled twice there.
SECOND_RUN_EVERY = timedelta(days=7)

_ADDOPTS_ENV = 'PYTEST_ADDOPTS'


@dataclass(frozen=True)
class ObservedPassInputs:
    tree: Path
    config: OrchestratorConfig
    store: ObservationStore | StoreMissing
    every_hours: float
    plain_every: int = PLAIN_EVERY_DEFAULT
    lane_reads_no_verdict: bool = False

    def __post_init__(self) -> None:
        checked_plain_every(self.plain_every)

    @property
    def interval(self) -> timedelta:
        return timedelta(hours=self.every_hours)


class LegRunner(Protocol):
    """One module's test leg of either kind, as audit_run.run_module runs it on the tree."""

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
    observed: Observed


def _decide(
    stored: Sequence[StoredPass], starts: Sequence[PassStart], interval: timedelta, now: datetime, plain_every: int,
) -> _NotDue | _BoundReached | _Due:
    """Whether a pass is due at *now*, and of which kind: not while this command's newest usable pass of
    either kind is inside *interval*, and not when MAX_STARTS_PER_INTERVAL passes of either kind already
    started inside it without one. The audit's records count for none."""
    usable = [
        each.record for each in stored
        if each.record.writer is Writer.OBSERVE_RUN and isinstance(usability(each.record), Usable)
    ]
    if usable and now < usable[-1].started_at + interval:
        return _NotDue(usable[-1].started_at + interval)
    recent = tuple(start.started_at for start in starts if now - interval < start.started_at <= now)
    if len(recent) >= MAX_STARTS_PER_INTERVAL:
        return _BoundReached(recent, recent[-MAX_STARTS_PER_INTERVAL] + interval)
    return _Due(_due_kind(usable, starts, plain_every))


def _due_kind(usable: Sequence[PassRecord], starts: Sequence[PassStart], plain_every: int) -> Observed:
    """The one rule for which due pass runs plain, given this command's *usable* passes and every pass start,
    both oldest first.

    Never when *plain_every* is PLAIN_NEVER; not when the two newest starts were both plain, so a plain pass
    that keeps failing cannot stop observation; otherwise when the plain_every - 1 newest usable passes were
    all observed.
    """
    if plain_every == PLAIN_NEVER:
        return Observed.YES
    newest_two = starts[-2:]
    if len(newest_two) == 2 and all(start.observed is Observed.NO for start in newest_two):
        return Observed.YES
    window = usable[-(plain_every - 1):]
    if len(window) == plain_every - 1 and all(record.observed is Observed.YES for record in window):
        return Observed.NO
    return Observed.YES


@dataclass(frozen=True)
class Budget:
    """The lane's run bound, counted from the command's own start, so provisioning comes out of it as measured."""

    started_at: datetime
    lane_bound_secs: float

    @classmethod
    def of(cls, config: OrchestratorConfig, started_at: datetime) -> Budget:
        return cls(started_at, config.git.offline_lane_run_timeout_secs)

    def fits(self, limit: float, now: datetime) -> bool:
        """Whether a leg of either kind limited to *limit* seconds, started at *now*, ends before the legs' deadline."""
        legs_deadline = self.started_at + timedelta(seconds=self.lane_bound_secs - PASS_MARGIN_SECS)
        return limit <= (legs_deadline - now).total_seconds()

    def rerun_limit(self, module_limit: float, now: datetime) -> float:
        """A re-run's session limit at *now*: its module's own, or what is left before the exit allowance."""
        exit_deadline = self.started_at + timedelta(seconds=self.lane_bound_secs - EXIT_ALLOWANCE_SECS)
        return min(module_limit, (exit_deadline - now).total_seconds())


def observed_limit(config: OrchestratorConfig, mc: ModuleConfig) -> float:
    return OBSERVED_LIMIT_FACTOR * module_timeout(config, mc)


def pass_order(modules: Sequence[ModuleConfig], previous: PassRecord | None) -> tuple[ModuleConfig, ...]:
    """*modules*, those *previous* (the newest record of the same kind) left not run or not completed first, each group in order."""
    if previous is None:
        return tuple(modules)
    behind = {module.module for module in previous.modules if not module.completed}
    behind |= {module.module for module in previous.not_run}
    return (*(mc for mc in modules if mc.prefix in behind), *(mc for mc in modules if mc.prefix not in behind))


def no_longer_observed(observed: Sequence[PassRecord]) -> frozenset[TestRef]:
    """The tests the next pass leaves out of its observed legs: those the newest of the *observed* records
    left out, and those whose only_observed_streak reached NO_LONGER_OBSERVED_AFTER."""
    window = [record.observation for record in observed[-NO_LONGER_OBSERVED_AFTER:] if record.observation is not None]
    carried = window[-1].no_longer_observed if window else frozenset()
    newest = observed[-1].observation if observed else None
    candidates = newest.failed_only_observed if newest is not None else frozenset()
    return carried | frozenset(ref for ref in candidates if only_observed_streak(observed, ref) >= NO_LONGER_OBSERVED_AFTER)


def only_observed_streak(observed: Sequence[PassRecord], ref: TestRef) -> int:
    """How many of the newest *observed* records in a row flagged *ref* as failing only under observation;
    a record with no observation breaks the run."""
    streak = 0
    for record in reversed(observed):
        if record.observation is None or ref not in record.observation.failed_only_observed:
            break
        streak += 1
    return streak


def second_run_due(records: Sequence[PassRecord], now: datetime) -> bool:
    """Whether a pass at *now* runs a second time: no record of *records* inside SECOND_RUN_EVERY sampled one."""
    return not any(_sampled_twice(record) and now - record.started_at < SECOND_RUN_EVERY for record in records)


def _sampled_twice(record: PassRecord) -> bool:
    """Whether *record* is a usable pass whose second run left observations; any other one is retried anyway
    or sampled nothing, so it must not hold off the week's second run."""
    observation = record.observation
    if observation is None or observation.second is None or not observation.second.left_observations:
        return False
    return isinstance(observed_usability(record), Usable)


def observed_env(
    config: OrchestratorConfig, mc: ModuleConfig, observations: Path, shim: Shim, deselected: Collection[str] = (),
) -> dict[str, str]:
    """What *mc*'s observed leg gets on top of the gate's environment: the audit's overlay, the observer
    on and writing into *observations*, the child-trace shim when one was built, and pytest told to
    deselect each of *deselected* after whatever options the overlay or this process already give it."""
    env = {**module_env_overlay(config, mc), OBSERVE_ENV: '1', OBSERVE_DIR_ENV: str(observations)}
    if isinstance(shim, ShimBuilt):
        env[TRACER_SHIM_ENV] = str(shim.path)
    if deselected:
        given = env.get(_ADDOPTS_ENV, os.environ.get(_ADDOPTS_ENV, ''))
        ours = (shlex.quote(f'--deselect={test}') for test in sorted(deselected))
        env[_ADDOPTS_ENV] = ' '.join(part for part in (given, *ours) if part)
    return env


class _Rerun(StrEnum):
    """What an unobserved re-run of a test that failed under observation found."""

    ONLY_OBSERVED = 'only_observed'
    UNOBSERVED_TOO = 'unobserved_too'
    NO_VERDICT = 'no_verdict'


def _rerun_verdict(ref: TestRef, result: RerunResult) -> _Rerun:
    """It passed when its module's re-run session completed and did not name it."""
    if ref in result.unrunnable:
        return _Rerun.NO_VERDICT
    session = next((run for run in result.runs if run.module == ref.module), None)
    if session is None or not session.completed:
        return _Rerun.NO_VERDICT
    named = {failure.node_id for failure in session.failures}
    return _Rerun.UNOBSERVED_TOO if ref.test in named else _Rerun.ONLY_OBSERVED


@dataclass(frozen=True)
class RerunSelection:
    """An unobserved re-run's narrowed modules, each bounded by the re-run's limit, and the refs it cannot run."""

    selection: AuditSelection
    unrunnable: tuple[TestRef, ...]


def rerun_selection(tree: Path, config: OrchestratorConfig, refs: Sequence[TestRef], limit: float) -> RerunSelection:
    """*refs* as the audit's narrowed re-run form (audit_run.select_runs), each module's session limited to *limit*."""
    asked = {str(PytestNode(ref.module, ref.test)): ref for ref in refs}
    selection = select_runs(tree, config, list(asked))
    bounded = tuple(replace(mc, verify_command_timeout_secs=limit) for mc in selection.modules)
    return RerunSelection(replace(selection, modules=bounded), tuple(asked[item.node] for item in selection.unrunnable))


async def rerun_unobserved(
    tree: Path, config: OrchestratorConfig, refs: Sequence[TestRef], limit: float, log_dir: Path,
) -> RerunResult:
    """Re-run *refs* on *tree* unobserved and serially, as the lane's narrowed confirm runs them."""
    if not refs:
        return RerunResult((), ())
    chosen = rerun_selection(tree, config, refs, limit)
    runs = await run_selected_modules(tree, config, chosen.selection, log_dir)
    return RerunResult(tuple(runs), chosen.unrunnable)


@dataclass(frozen=True)
class _TimedRun:
    """One leg's module session and the wall seconds it took."""

    run: ModuleRun
    wall_seconds: float

    @property
    def module_pass(self) -> ModulePass:
        run = self.run
        return ModulePass(run.module, run.cpu, run.ended, run.completed, wall_seconds=self.wall_seconds)


@dataclass(frozen=True)
class _RunOutcome:
    """One run's timed module sessions, the modules it did not run, those that left observations, and
    the session that stopped it when the observer did not start."""

    legs: tuple[_TimedRun, ...]
    not_run: tuple[ModuleNotRun, ...]
    left_observations: frozenset[str]
    observer_absent: ModuleRun | None

    @property
    def runs(self) -> tuple[ModuleRun, ...]:
        return tuple(leg.run for leg in self.legs)

    @property
    def passes(self) -> tuple[ModulePass, ...]:
        return tuple(leg.module_pass for leg in self.legs)


async def observe_run(inputs: ObservedPassInputs, seams: ObservedPassSeams) -> int:
    """Run a pass of *inputs*' tree when one is due, observed or, one in ``plain_every``, plain (A7.22),
    and write its record to the store.

    0 when no pass is due or the pass, of either kind, left a usable record; EXIT_COULD_NOT_RUN when
    it could not run, or ran and left no usable record. A refusal at the retry bound is NO_VERDICT_EXIT_STATUS when
    the lane reads it, else EXIT_COULD_NOT_RUN: each start that failed was already red on its own lane pass.
    """
    try:
        return await _observe(inputs, seams, seams.clock())
    except _CouldNotRun as exc:
        say(f'the pass could not run: {exc}')
        return EXIT_COULD_NOT_RUN


async def _observe(inputs: ObservedPassInputs, seams: ObservedPassSeams, started_at: datetime) -> int:
    store = _usable_store(inputs.store)
    stored, starts = _history(store)
    records = tuple(each.record for each in stored)
    decision = _decide(stored, starts, inputs.interval, started_at, inputs.plain_every)
    if isinstance(decision, _NotDue):
        say(f'the pass is not due: the newest usable one is inside the interval; next due {_iso(decision.next_due)}')
        return 0
    if isinstance(decision, _BoundReached):
        say(
            f'the pass did not run: the retry bound is reached: {len(decision.starts)} passes started in the last '
            f'{inputs.every_hours:g} hours without a usable one; the next may start {_iso(decision.next_start)}',
        )
        return NO_VERDICT_EXIT_STATUS if inputs.lane_reads_no_verdict else EXIT_COULD_NOT_RUN
    modules = audit_modules(inputs.config)
    if not modules:
        raise _CouldNotRun(f'no module under {inputs.tree} declares a test command')
    if not await seams.provision():
        return EXIT_COULD_NOT_RUN
    run_dir = _start_pass(store, started_at, decision.observed)
    context = _PassContext(inputs, seams, store, run_dir, started_at, Budget.of(inputs.config, started_at))
    if decision.observed is Observed.NO:
        return await _plain_pass(context, modules, records)
    return await _observed_pass(context, modules, records)


async def _plain_pass(context: _PassContext, modules: Sequence[ModuleConfig], records: Sequence[PassRecord]) -> int:
    """Each module's leg once, unobserved, newest plain pass's stragglers first; no re-run and no second run."""
    plain = [record for record in records if record.observed is Observed.NO and record.writer is Writer.OBSERVE_RUN]
    first = await _run_legs(context, _Plain(), PassRun.FIRST, pass_order(modules, plain[-1] if plain else None))
    record = _write_record(context, first, None)
    _summarise_plain(record, first, context.run_dir)
    return _verdict(record)


async def _observed_pass(context: _PassContext, modules: Sequence[ModuleConfig], records: Sequence[PassRecord]) -> int:
    shim = await asyncio.to_thread(context.seams.build_shim, context.run_dir / 'shim')
    observed = [record for record in records if record.observed is Observed.YES]
    mode = _Observing(shim, no_longer_observed(observed))
    first = await _run_legs(context, mode, PassRun.FIRST, pass_order(modules, observed[-1] if observed else None))
    reruns = await _rerun_failures(context, first.runs)
    second = await _second_run(context, mode, first, records)
    observation = PassObservation(
        shim=shim,
        left_observations=first.left_observations,
        failed_only_observed=reruns.flagged(_Rerun.ONLY_OBSERVED),
        failed_unobserved_too=reruns.flagged(_Rerun.UNOBSERVED_TOO),
        rerun_without_verdict=reruns.flagged(_Rerun.NO_VERDICT),
        no_longer_observed=mode.deselected,
        second=second,
    )
    record = _write_record(context, first, observation)
    _summarise(record, context.run_dir)
    if first.observer_absent is not None:
        absent = first.observer_absent
        say(f'the observer did not start in {absent.module} (see {absent.log_path}); the pass stopped there')
        return EXIT_COULD_NOT_RUN
    return _verdict(record)


def _usable_store(store: ObservationStore | StoreMissing) -> ObservationStore:
    if isinstance(store, StoreMissing):
        raise _CouldNotRun(store.reason)
    return store


def _history(store: ObservationStore) -> tuple[tuple[StoredPass, ...], tuple[PassStart, ...]]:
    try:
        return store.passes(), store.pass_starts()
    except (MalformedPassRecord, OSError) as exc:
        raise _CouldNotRun(f'the store {store.root} cannot be read: {exc}') from exc


def _start_pass(store: ObservationStore, started_at: datetime, observed: Observed) -> Path:
    """The new pass's directory, marked started with its kind, once the store is pruned; problems pruning go to its store.log."""
    pruned = store.prune(started_at)
    try:
        run_dir = store.start_pass(started_at, observed)
    except OSError as exc:
        raise _CouldNotRun(f'no pass can start in the store {store.root}: {exc}') from exc
    notes = RunDirectory(run_dir, started_at, store)
    for path, why in pruned.failed:
        notes.note(f'could not prune {path}: {why}')
    return run_dir


@dataclass(frozen=True)
class _PassContext:
    """What every leg of one pass shares."""

    inputs: ObservedPassInputs
    seams: ObservedPassSeams
    store: ObservationStore
    run_dir: Path
    started_at: datetime
    budget: Budget

    @property
    def config(self) -> OrchestratorConfig:
        return self.inputs.config


@dataclass(frozen=True)
class _Observing:
    """An observed run's legs: each limited to its observed limit and observed into its own directory,
    with the shim and without the tests no longer observed."""

    shim: Shim
    deselected: frozenset[TestRef]

    def limit(self, config: OrchestratorConfig, mc: ModuleConfig) -> float:
        return observed_limit(config, mc)

    def prepared(self, context: _PassContext, run: PassRun, mc: ModuleConfig) -> tuple[dict[str, str], Path | None]:
        observations = _made(observation_dir(context.run_dir, run, mc.prefix))
        deselected = frozenset(ref.test for ref in self.deselected if ref.module == mc.prefix)
        return observed_env(context.config, mc, observations, self.shim, deselected), observations


@dataclass(frozen=True)
class _Plain:
    """A plain pass's legs: each limited to its module's own limit, with the gate's overlay and nothing observed."""

    def limit(self, config: OrchestratorConfig, mc: ModuleConfig) -> float:
        return module_timeout(config, mc)

    def prepared(self, context: _PassContext, run: PassRun, mc: ModuleConfig) -> tuple[dict[str, str], Path | None]:
        return module_env_overlay(context.config, mc), None


async def _run_legs(
    context: _PassContext, mode: _Observing | _Plain, run: PassRun, modules: Sequence[ModuleConfig],
) -> _RunOutcome:
    """Each of *modules*' test legs in turn, set up by *mode*, when its limit fits the budget, each timed.

    For an observed run, until some module leaves observations, the first whose session completed and
    left none shows that the observer did not start, so the run stops there: only a completed session
    proves that tests ran, and any observation file proves that the observer started.
    """
    log_dir = _made(context.run_dir / 'logs' / run.value)
    legs: list[_TimedRun] = []
    not_run: list[ModuleNotRun] = []
    left: set[str] = set()
    for index, mc in enumerate(modules):
        limit = mode.limit(context.config, mc)
        if not context.budget.fits(limit, context.seams.clock()):
            not_run.append(ModuleNotRun(mc.prefix, NotRunReason.BUDGET))
            continue
        env, observations = mode.prepared(context, run, mc)
        began = context.seams.clock()
        module_run = await context.seams.run_leg(mc, env, limit, log_dir)
        legs.append(_TimedRun(module_run, (context.seams.clock() - began).total_seconds()))
        if observations is None:
            continue
        if _holds_a_file(observations):
            left.add(mc.prefix)
        elif module_run.completed and not left:
            not_run += [ModuleNotRun(rest.prefix, NotRunReason.STOPPED) for rest in modules[index + 1:]]
            return _RunOutcome(tuple(legs), tuple(not_run), frozenset(left), module_run)
    return _RunOutcome(tuple(legs), tuple(not_run), frozenset(left), None)


@dataclass(frozen=True)
class _Reruns:
    verdicts: Mapping[TestRef, _Rerun]

    def flagged(self, verdict: _Rerun) -> frozenset[TestRef]:
        return frozenset(ref for ref, found in self.verdicts.items() if found is verdict)


async def _second_run(
    context: _PassContext, mode: _Observing, first: _RunOutcome, records: Sequence[PassRecord],
) -> SecondRun | None:
    """When due, every module that completed its first run with observations, observed again in first-run
    order at the same head, under the same budget and with no re-runs; None when not due or none qualifies."""
    by_prefix = {mc.prefix: mc for mc in audit_modules(context.config)}
    again = [
        by_prefix[run.module] for run in first.runs if run.completed and run.module in first.left_observations
    ]
    if not again or not second_run_due(records, context.started_at):
        return None
    outcome = await _run_legs(context, mode, PassRun.SECOND, again)
    return SecondRun(outcome.passes, outcome.not_run, outcome.left_observations)


async def _rerun_failures(context: _PassContext, runs: Sequence[ModuleRun]) -> _Reruns:
    """Each test an observed session named as failing, re-run unobserved per module, whatever ended that
    session; a module is never re-run whole. A re-run the budget has no time left for reaches no verdict."""
    modules = {mc.prefix: mc for mc in audit_modules(context.config)}
    log_dir = context.run_dir / 'logs' / 'rerun'
    verdicts: dict[TestRef, _Rerun] = {}
    for run in runs:
        refs = tuple(dict.fromkeys(TestRef(run.module, failure.node_id) for failure in run.failures))
        if not refs:
            continue
        limit = context.budget.rerun_limit(module_timeout(context.config, modules[run.module]), context.seams.clock())
        result = await context.seams.rerun(refs, limit, _made(log_dir)) if limit > 0 else RerunResult((), refs)
        verdicts.update((ref, _rerun_verdict(ref, result)) for ref in refs)
    return _Reruns(verdicts)


def _made(directory: Path) -> Path:
    try:
        directory.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise _CouldNotRun(f'cannot make {directory}: {exc}') from exc
    return directory


def _holds_a_file(directory: Path) -> bool:
    return any(path.is_file() for path in directory.iterdir())


def _write_record(context: _PassContext, first: _RunOutcome, observation: PassObservation | None) -> PassRecord:
    """The pass's record, observed when it has an *observation*, written into its directory."""
    observed = Observed.NO if observation is None else Observed.YES
    try:
        record = PassRecord(
            context.seams.head(), observed, context.started_at, first.passes, observation,
            not_run=first.not_run, writer=Writer.OBSERVE_RUN,
        )
        context.store.write_record(context.run_dir, record)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise _CouldNotRun(f'no pass record written to the store {context.store.root}: {exc}') from exc
    return record


def _summarise_plain(record: PassRecord, first: _RunOutcome, run_dir: Path) -> None:
    say(
        f'plain pass (no observer: the baseline for what observing costs) started {_iso(record.started_at)} '
        f'at {record.head}; pass directory {run_dir}',
    )
    for leg in first.legs:
        failing = len(leg.run.failures)
        say(
            f'{leg.run.module}: {leg.wall_seconds:g}s wall; CPU {leg.run.cpu.user:g}s user, {leg.run.cpu.system:g}s system; '
            f'{failing} failing test{"" if failing == 1 else "s"}',
        )
    say(f'not run: {_listed(f"{module.module} ({module.reason.value})" for module in record.not_run)}')


def _summarise(record: PassRecord, run_dir: Path) -> None:
    observation = record.observation
    assert observation is not None
    say(f'observed pass started {_iso(record.started_at)} at {record.head}; pass directory {run_dir}')
    say(f'run: {_listed(module.module for module in record.modules)}')
    say(f'completed: {_listed(module.module for module in record.modules if module.completed)}')
    say(f'not run: {_listed(f"{module.module} ({module.reason.value})" for module in record.not_run)}')
    say(f'left observations: {_listed(sorted(observation.left_observations))}')
    say(_shim_line(observation.shim))
    say(_second_line(observation.second))
    say(
        f'failed only under observation: {len(observation.failed_only_observed)}; '
        f'failed unobserved too: {len(observation.failed_unobserved_too)}; '
        f're-run without a verdict: {len(observation.rerun_without_verdict)}; '
        f'no longer observed: {len(observation.no_longer_observed)}',
    )


def _second_line(second: SecondRun | None) -> str:
    if second is None:
        return 'second run: none'
    completed = (module.module for module in second.modules if module.completed)
    return (
        f'second run at the same head: run {_listed(module.module for module in second.modules)}; '
        f'completed {_listed(completed)}; '
        f'not run {_listed(f"{module.module} ({module.reason.value})" for module in second.not_run)}; '
        f'left observations {_listed(sorted(second.left_observations))}'
    )


def _shim_line(shim: Shim) -> str:
    if isinstance(shim, ShimBuilt):
        return f'children traced through {shim.path}'
    return f'children not traced: {shim.reason}'


def _verdict(record: PassRecord) -> int:
    counted = 'completed and left observations' if record.observed is Observed.YES else 'completed'
    verdict = usability(record)
    if isinstance(verdict, Usable):
        say(f'usable: {verdict.usable} of {verdict.modules} modules {counted}')
        return 0
    assert isinstance(verdict, Unusable)
    say(f'unusable: not more than half of the modules {counted}')
    for reason in verdict.missing:
        say(f'  {reason}')
    return EXIT_COULD_NOT_RUN


def _listed(names: Iterable[str]) -> str:
    items = list(names)
    return ', '.join(items) if items else 'none'


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat()


def say(line: str) -> None:
    """Print *line* as comments with no node separator, so the lane's failure parse reads nothing from it, and with
    what UTF-8 cannot encode escaped, so an undecodable byte in an observed command or path cannot end the run."""
    for part in line.splitlines() or ['']:
        print(f'# {unlinked(part)}'.encode('utf-8', 'backslashreplace').decode('utf-8'), flush=True)


#: How long the shim's compile may take before the pass goes on with children untraced.
SHIM_BUILD_TIMEOUT_SECS = 300.0

_SHIM_BUILD_SCRIPT = 'df_child_trace.py'


def build_shim_in(tree: Path, directory: Path) -> Shim:
    """The child-trace shim built into *directory* by *tree*'s own df_child_trace.py --build-shim, with the
    gate's PATH; why not, when it cannot be."""
    script = tree / _SHIM_BUILD_SCRIPT
    if not script.is_file():
        return ShimNotBuilt(f'{script} does not exist')
    env = {**os.environ, 'PATH': gate_path(os.environ.get('PATH', ''))}
    try:
        built = subprocess.run(
            [sys.executable, str(script), '--build-shim', str(directory)],
            cwd=tree, env=env, capture_output=True, text=True, timeout=SHIM_BUILD_TIMEOUT_SECS, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return ShimNotBuilt(f'{script} --build-shim did not finish: {exc}')
    if built.returncode != 0:
        reason = next((line for line in built.stderr.splitlines() if line.strip()), f'exit {built.returncode}')
        return ShimNotBuilt(reason)
    return ShimBuilt(Path(built.stdout.strip()))


def real_seams(tree: Path, config: OrchestratorConfig) -> ObservedPassSeams:
    """The command's seams on *tree*: the wall clock, its head, the gate's provision and leg runner, the
    tree's own shim build, and the audit's narrowed unobserved re-run."""

    async def provisioned() -> bool:
        return await provision(tree, config)

    async def run_leg(mc: ModuleConfig, env: dict[str, str], timeout: float, log_dir: Path) -> ModuleRun:
        return await run_module(tree, mc, env, timeout, log_dir)

    async def rerun(refs: Sequence[TestRef], limit: float, log_dir: Path) -> RerunResult:
        return await rerun_unobserved(tree, config, refs, limit, log_dir)

    return ObservedPassSeams(
        clock=lambda: datetime.now(UTC),
        head=lambda: checkout_head(tree),
        provision=provisioned,
        build_shim=lambda directory: build_shim_in(tree, directory),
        run_leg=run_leg,
        rerun=rerun,
    )


class CheckVerdict(StrEnum):
    PASS = 'pass'
    NOT_YET = 'not yet'
    FAIL = 'fail'
    ERROR = 'error'


_CHECK_EXITS = {
    CheckVerdict.PASS: 0,
    CheckVerdict.NOT_YET: os.EX_TEMPFAIL,
    CheckVerdict.FAIL: 1,
    CheckVerdict.ERROR: 1,
}


@dataclass(frozen=True)
class CheckFinding:
    """What the store says of the newest observed pass: the verdict, why, and which pass it read."""

    verdict: CheckVerdict
    reasons: tuple[str, ...]
    head: str | None = None
    started_at: datetime | None = None
    usable: int | None = None
    missing: tuple[str, ...] = ()

    def note(self, max_chars: int) -> str:
        """This finding as compact JSON of at most *max_chars*, dropping missing modules from the end, counted."""
        shown = list(self.missing)
        reason = self.reasons[0] if self.reasons else None
        while True:
            note = json.dumps(self._payload(shown, reason), separators=(',', ':'))
            if len(note) <= max_chars:
                return note
            if shown:
                shown.pop()
            elif reason:
                reason = reason[: len(reason) // 2]
            else:
                return json.dumps({'verdict': self.verdict.value}, separators=(',', ':'))

    def _payload(self, shown: Sequence[str], reason: str | None) -> dict[str, object]:
        return {
            'verdict': self.verdict.value,
            'head': self.head,
            'started_at': None if self.started_at is None else _iso(self.started_at),
            'usable': self.usable,
            'missing': list(shown),
            'more': len(self.missing) - len(shown),
            'reason': reason,
        }


def check_observed_pass(store: ObservationStore | StoreMissing) -> CheckFinding:
    """Whether the newest observed pass in *store* is usable; not yet when there is none."""
    if isinstance(store, StoreMissing):
        return CheckFinding(CheckVerdict.ERROR, (store.reason,))
    try:
        records = store.records()
    except (MalformedPassRecord, OSError) as exc:
        return CheckFinding(CheckVerdict.ERROR, (f'the store {store.root} cannot be read: {exc}',))
    observed = [record for record in records if record.observed is Observed.YES]
    if not observed:
        return CheckFinding(CheckVerdict.NOT_YET, (f'no observed pass in the store {store.root} yet',))
    newest = observed[-1]
    verdict = observed_usability(newest)
    if isinstance(verdict, Usable):
        reason = f'the newest observed pass is usable: {verdict.usable} of {verdict.modules} modules'
        return CheckFinding(CheckVerdict.PASS, (reason,), newest.head, newest.started_at, verdict.usable)
    assert isinstance(verdict, Unusable)
    reasons = ('the newest observed pass is unusable', *verdict.missing)
    return CheckFinding(CheckVerdict.FAIL, reasons, newest.head, newest.started_at, missing=verdict.missing)


def run_check(store: ObservationStore | StoreMissing) -> int:
    """Print the check's reasons, one per line, then its compact JSON note; 0 pass, 75 not yet, 1 otherwise."""
    finding = check_observed_pass(store)
    for reason in finding.reasons:
        say(reason)
    print(finding.note(PREDICATE_NOTE_MAX_PAYLOAD_CHARS), flush=True)
    return _CHECK_EXITS[finding.verdict]
