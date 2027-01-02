"""Lever-C drift check: one commit's full gate on the local host and on a remote (task 11001).

Every ``verify_drift_check_every_n_lands``-th counted landing makes one check
owed (``drift_check_owed``), never more than one.  The next landing resting on
a remote host's merge verify whose commit is on main settles it:
:class:`DriftCheck` samples that commit (``drift_check_sampled``).  When the
gate breadth is full, the remote verdict is accepted as that host's leg;
otherwise that leg runs too.

The legs run through :class:`~orchestrator.verify_runner.DriftDetector`, which
compares them and re-runs a failing leg once on its own host.  A recorded leg
returns its persisted result.  A leg still owed waits for its host's next free
slot through the :class:`~orchestrator.verify_runner.HostAllocator` claimant
queue, ahead of any queued merge, and holds the slot only while it runs; the
local leg verifies in the lane
:func:`~orchestrator.merge_lane.liveness.drift_check_lane` picks.  A run's
result is recorded before its slot is released.

On a project with a warm-lane pool and a persistent merge lane, the local leg
verifies in ``_merge-verify``, and a passing local run (the leg's own, its
same-commit re-run, or a descendant-tip run) offers the commit it built to the
warm base after its result is recorded, while it still holds its slot and the
lane lease (task 13703).  The promote policy is
``GitOps.promote_warm_base_if_due``'s, which declines any other lane.  A
replayed leg ran nothing and offers nothing.  The legs run in their own task,
so a landing never awaits a promote.  The owed
check, its sample and each leg's result persist through
:class:`~orchestrator.merge_lane.drift_state.DriftStateStore`, so a restart
resumes on the same commit with only the legs still owed (:meth:`DriftCheck.resume`).

Each leg run, re-runs included, archives under
``data/verify-logs/<task_id>/drift/`` (the sampled landing's task) and records
its per-test outcomes as a ``drift_check`` dispatch (task 8927).

A leg honours the halts a merge dispatch honours (operator halt, the restart
drain's admission halt), checked before it claims and again once the slot is
handed over.  A remote leg whose host is quarantined or no longer a verify
host moves to an eligible remote, persisted on the sample.  A halted leg, a
remote leg with no claimable host, or a local leg whose warm lane cannot be
seeded or whose persistent merge-verify lane is busy runs nothing, holds
nothing and stays owed for the next landing.  A remote that raises
RunnerUnavailable is benched before its slot is released.  The env probes
run once at the tick that owes a check, against a remote named without a
lease, so they take no slot.

This module reaches the lane only through :class:`DriftCheckPorts`.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar

from shared.asyncio_tasks import CancelRounds, cancel_all_within_rounds
from shared.project_layout import verify_logs_dir

from orchestrator.drift_conclusion import DriftLeg, DriftOutcome
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import (
    GitOps,
    MergeVerifyLeaseContended,
    MergeVerifyLeaseHeld,
    WarmSeedUnavailable,
)
from orchestrator.merge_lane.drift_state import DriftCheckState, DriftSample, DriftStateStore
from orchestrator.merge_lane.host_health import LeaseActivity, LeaseRow
from orchestrator.merge_lane.liveness import drift_check_lane
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.merge_verify_facts import RunnerReason
from orchestrator.verify import VerifyResult, merge_verify_command_budget_secs
from orchestrator.verify_plan import effective_merge_module_configs, merge_breadth_is_full
from orchestrator.verify_runner import (
    DriftCheckResult,
    DriftDetector,
    HostAllocator,
    HostLease,
    HostRetired,
    LocalRunner,
    MergeVerifySpec,
    RunnerUnavailable,
    RunnerUnavailableSink,
    VerifyRunnerPool,
    build_merge_verify_spec,
    run_merge_verify_on,
)

if TYPE_CHECKING:
    from pathlib import Path

    from orchestrator.config import ModuleConfig, OrchestratorConfig
    from orchestrator.merge_lane.ports import VerifyPort
    from orchestrator.warm_base_promote import PromoteDecision

logger = logging.getLogger('orchestrator.merge_lane')

_LegRun = Callable[[str, MergeVerifySpec], Awaitable[VerifyResult]]
_Settle = Callable[[VerifyResult], None]

# The subdirectory of the sampled task's verify-logs directory a drift leg
# archives into, apart from that task's own merge verify (verify.task_archive_dir).
_DRIFT_ARCHIVE_SUBDIR = 'drift'


@dataclass(frozen=True)
class DriftCheckPorts:
    """What the drift check reads from the lane, each resolved when it is used, how it
    waits (*sleep*) before it reports an overdue slot claim, and where a passing local
    leg hands its warm-base promote decision (*on_promote_decision*)."""

    git_ops: Callable[[], GitOps]
    allocator: Callable[[OrchestratorConfig], HostAllocator]
    verifier: Callable[[], VerifyPort]
    event_store: Callable[[], EventStore | None]
    escalation_queue: Callable[[], Any]
    on_unavailable: RunnerUnavailableSink
    halted: Callable[[], bool]
    on_promote_decision: Callable[[PromoteDecision | None, str], Awaitable[object]]
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


class _DriftLegRunner:
    """One drift leg as the VerifyRunner DriftDetector runs: *run* is what running it does."""

    is_local: ClassVar[bool]

    def __init__(self, name: str, run: _LegRun) -> None:
        self.name = name
        self._run = run

    async def health(self) -> bool:
        return True

    async def run_merge_verify(self, merge_sha: str, spec: MergeVerifySpec) -> VerifyResult:
        return await self._run(merge_sha, spec)


class _LocalLegRunner(_DriftLegRunner):
    is_local: ClassVar[bool] = True


class _RemoteLegRunner(_DriftLegRunner):
    is_local: ClassVar[bool] = False


class _DriftLegHeld(Exception):
    """A leg that ran nothing and holds no slot, and stays owed: *reason* says why."""


def _record_nothing(_result: VerifyResult) -> None:
    """A re-run's settle step: it persists nothing."""


async def _never_run(_merge_sha: str, _spec: MergeVerifySpec) -> VerifyResult:
    raise AssertionError('the env check never runs a merge verify')


def _recorded(result: VerifyResult) -> _LegRun:
    """A leg run that runs nothing and returns the leg's recorded *result*."""
    async def run(_merge_sha: str, _spec: MergeVerifySpec) -> VerifyResult:
        return result
    return run


def _accepted_first_leg(verdict: VouchingVerdict, host: str) -> VerifyResult:
    """The landing verify's pass, taken as *host*'s leg: a landing rests only on a green."""
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='',
        summary=f'accepted: request {verdict.request_id} passed its merge verify on {host}',
        failing_leg_categories=[], incomplete_causes=[],
    )


def _sample_for(
    config: OrchestratorConfig, verdict: VouchingVerdict, host: str, task_id: str,
) -> DriftSample:
    """The sample *verdict* settles; its leg is accepted when the gate breadth is full."""
    return DriftSample(
        merge_sha=verdict.merge_sha,
        task_id=task_id,
        request_id=verdict.request_id,
        first_host=host,
        remote=_accepted_first_leg(verdict, host) if merge_breadth_is_full(config) else None,
    )


def _host_line(host: dict) -> str:
    quarantined = ', quarantined' if host['quarantined'] else ''
    return f"{host['name']} ({host['slot_state']}{quarantined})"


def _hosts_line(allocator: HostAllocator) -> str:
    """Each host's slot state and quarantine, as one log fragment."""
    return '; '.join(_host_line(host) for host in allocator.host_states())


def _starved_waits_on(
    sample: DriftSample | None, allocator: HostAllocator, running_on: list[str],
) -> str:
    """What a starved check waits on: a sample to settle it, or its pending legs' hosts.

    *running_on* names the hosts whose slot a leg holds now, so a leg that is
    verifying reads apart from one still waiting for its slot.
    """
    hosts = f'(hosts: {_hosts_line(allocator)})'
    if sample is None:
        return (
            "it is unsampled: no landing has rested on a remote host's verdict on main "
            f'since it fell owed {hosts}'
        )
    legs = [str(leg) for leg in sample.pending_legs]
    running = f'a leg is running on {running_on}' if running_on else 'no leg holds a slot'
    return (
        f'commit {sample.merge_sha} still owes legs {legs}, its remote leg on {sample.remote_host}; '
        f'{running} {hosts}'
    )


def _unclaimable_because(allocator: HostAllocator, host: str) -> str | None:
    """Why remote *host*'s slot cannot be claimed; None when it can.

    A busy or parked host can: its slot is handed over when it frees.  A
    retiring host cannot: it leaves when its running lease is released.
    """
    if allocator.remote_runner(host) is None:
        return 'no longer a verify host'
    if allocator.is_draining(host):
        return 'retiring'
    if allocator.is_quarantined(host):
        return 'quarantined'
    return None


def _owed_remote_leg_unclaimable_because(allocator: HostAllocator, sample: DriftSample) -> str | None:
    """Why *sample*'s owed remote leg cannot claim its host; None when it can or is recorded."""
    if sample.remote is not None:
        return None
    return _unclaimable_because(allocator, sample.remote_host)


def _same_sample(left: DriftSample, right: DriftSample) -> bool:
    return (left.merge_sha, left.request_id) == (right.merge_sha, right.request_id)


@dataclass(frozen=True)
class _SampleRun:
    """One run of a sample's legs: the full gate (task 2886 fix 1b) and the hosts it runs on.

    The spec is built from config alone, so no landing's task scope narrows
    it and a resumed check needs no request.  Its scope is the full gate
    (task_files None), which neither leg narrows to a diff of its host's main
    (verify_runner.py::LocalRunner).
    """

    config: OrchestratorConfig
    sample: DriftSample
    allocator: HostAllocator
    module_configs: list[ModuleConfig]
    spec: MergeVerifySpec

    @classmethod
    def of(cls, config: OrchestratorConfig, sample: DriftSample, allocator: HostAllocator) -> _SampleRun:
        registry = list(config.module_configs_or_empty.values())
        module_configs = effective_merge_module_configs(config, registry)
        spec = build_merge_verify_spec(config, module_configs, task_files=None)
        return cls(config, sample, allocator, module_configs, spec)

    def host(self, leg: DriftLeg) -> str:
        return self.allocator.local_name if leg is DriftLeg.LOCAL else self.sample.remote_host

    @property
    def archive_root(self) -> Path:
        """The project's verify-logs directory, which each leg run archives under."""
        return verify_logs_dir(self.config.project_root)


@dataclass(eq=False)
class _HeldLease:
    """A slot one of the drift check's legs holds, and the sample it runs."""

    lease: HostLease
    sample: DriftSample


@dataclass(frozen=True)
class _DriftLegProbe:
    """:class:`~orchestrator.drift_conclusion.DivergenceProbe` over one sample's hosts.

    A re-run claims its host's next free slot afresh, as a leg's own run does,
    and persists nothing.  An unavailable remote, already benched on its slot,
    re-runs to no verdict.
    """

    run_on_slot: Callable[[DriftLeg, str], Awaitable[VerifyResult]]
    git_ops: GitOps

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        try:
            return await self.run_on_slot(leg, sha)
        except RunnerUnavailable:
            if leg is DriftLeg.LOCAL:
                raise
            return None

    async def descendant_tip(self, sha: str) -> str | None:
        tip = await self.git_ops.get_main_sha()
        if tip != sha and await self.git_ops.is_ancestor_checked(sha, tip) is True:
            return tip
        return None


class DriftCheck:
    """The lane's one drift check: owed by the cadence, sampled from a remote verdict,
    its legs run on claimed host slots."""

    def __init__(self, store: DriftStateStore, ports: DriftCheckPorts) -> None:
        self._store = store
        self._ports = ports
        self._legs: asyncio.Task[None] | None = None
        self._env_checks: set[asyncio.Task[None]] = set()
        self._held: list[_HeldLease] = []

    async def note_landing(
        self,
        config: OrchestratorConfig,
        verdict: VouchingVerdict | None,
        *,
        task_id: str,
        counted: bool,
    ) -> asyncio.Task[None] | None:
        """Count a landing, sample its resting *verdict* when it settles the owed check, run the legs.

        Only a *counted* landing ticks the cadence.  Returns the running legs'
        task, or None when there is nothing to run.  A no-op when Lever C is
        off or the cadence is not positive; never raises.
        """
        every_n = config.verify_drift_check_every_n_lands
        if not config.enabled_verify_runners or every_n <= 0:
            return None
        try:
            state = self._store.load()
            if counted:
                state = self._counted(config, state, verdict, task_id)
            if state.owed and state.sample is None and verdict is not None:
                state = await self._sampled(config, verdict, task_id)
            return self._run_legs(config, state)
        except Exception:
            logger.warning(
                'Drift check bookkeeping failed for task %s; ignoring (detective control)',
                task_id, exc_info=True,
            )
            return None

    def resume(self, config: OrchestratorConfig) -> asyncio.Task[None] | None:
        """Run the legs a persisted sample still owes, as at startup; None when there are none."""
        if not config.enabled_verify_runners or config.verify_drift_check_every_n_lands <= 0:
            return None
        return self._run_legs(config, self._store.load())

    def lease_rows(self, is_quarantined: Callable[[str], bool]) -> list[LeaseRow]:
        """One row per host slot a drift leg holds right now."""
        return [
            LeaseRow(
                host=held.lease.name,
                task_id=held.sample.task_id,
                request_id=held.sample.request_id,
                activity=LeaseActivity.DRIFT_CHECK,
                host_quarantined=is_quarantined(held.lease.name),
            )
            for held in self._held
        ]

    async def stop(self, *, timeout_secs: float) -> CancelRounds:
        """Cancel the running legs and env probes, waiting at most *timeout_secs* in all; a cancelled leg stays owed.

        Returns what each cancel round left running, for the caller to report.
        """
        return await cancel_all_within_rounds(
            [t for t in (self._legs, *self._env_checks) if t is not None], timeout_secs=timeout_secs,
        )

    def _counted(
        self,
        config: OrchestratorConfig,
        state: DriftCheckState,
        verdict: VouchingVerdict | None,
        task_id: str,
    ) -> DriftCheckState:
        ticked = state.after_land(config.verify_drift_check_every_n_lands)
        self._store.save(ticked)
        self._report_if_starved(config, ticked)
        if ticked.owed and not state.owed:
            self._emit(EventType.drift_check_owed, task_id, {
                'merge_sha': None if verdict is None else verdict.merge_sha,
                'land_count': ticked.land_count,
            })
            self._probe_envs(config, task_id)
        return ticked

    def _report_if_starved(self, config: OrchestratorConfig, state: DriftCheckState) -> None:
        if not state.starved(config.verify_drift_check_every_n_lands):
            return
        logger.warning(
            'Drift check starved: owed for %d counted landings past the one that owed it '
            '(cadence %d); %s',
            state.owed_landings, config.verify_drift_check_every_n_lands,
            _starved_waits_on(
                state.sample, self._ports.allocator(config), [held.lease.name for held in self._held],
            ),
        )

    def _probe_envs(self, config: OrchestratorConfig, task_id: str) -> None:
        """Compare the hosts' environments in the background, leasing no slot."""
        allocator = self._ports.allocator(config)
        remote = allocator.unleased_remote()
        if not config.verify_env_probes or remote is None:
            return
        pool = VerifyRunnerPool([_LocalLegRunner(allocator.local_name, _never_run), remote])
        detector = DriftDetector(
            pool,
            event_store=self._ports.event_store(),
            escalation_queue=self._ports.escalation_queue(),
            task_id=task_id,
        )
        task = asyncio.create_task(detector.check_env_safely(config.verify_env_probes), name='drift-check-env-probe')
        self._env_checks.add(task)
        task.add_done_callback(self._env_checks.discard)

    async def _sampled(
        self, config: OrchestratorConfig, verdict: VouchingVerdict, task_id: str,
    ) -> DriftCheckState:
        host = await self._settling_host(config, verdict)
        state = self._store.load()
        if host is None or not state.owed or state.sample is not None:
            return state
        sample = _sample_for(config, verdict, host, task_id)
        state = state.with_sample(sample)
        self._store.save(state)
        self._emit(EventType.drift_check_sampled, task_id, {
            'merge_sha': sample.merge_sha,
            'vouching_request_id': sample.request_id,
            'first_leg_host': sample.first_host,
            'first_leg_accepted': sample.remote is not None,
            'legs_to_run': [str(leg) for leg in sample.pending_legs],
        })
        return state

    async def _settling_host(self, config: OrchestratorConfig, verdict: VouchingVerdict) -> str | None:
        """*verdict*'s host when it is a managed remote and the commit it verified is on main."""
        host = verdict.host
        if host is None or self._ports.allocator(config).remote_runner(host) is None:
            return None
        git_ops = self._ports.git_ops()
        main = await git_ops.get_main_sha()
        if verdict.merge_sha == main or await git_ops.is_ancestor_checked(verdict.merge_sha, main) is True:
            return host
        return None

    def _run_legs(self, config: OrchestratorConfig, state: DriftCheckState) -> asyncio.Task[None] | None:
        if self._legs is not None and not self._legs.done():
            return self._legs
        if state.sample is None:
            return None
        self._legs = asyncio.create_task(
            self._check(config, state.sample), name=f'drift-check-legs-{state.sample.merge_sha[:12]}',
        )
        return self._legs

    async def _check(self, config: OrchestratorConfig, sample: DriftSample) -> None:
        allocator = self._ports.allocator(config)
        try:
            sample = self._move_remote_leg_if_unclaimable(allocator, sample)
            run = _SampleRun.of(config, sample, allocator)
            result = await self._detector(run).check(sample.merge_sha, run.spec, probe=self._probe(run))
        except _DriftLegHeld as held:
            logger.info(
                'Drift check of commit %s held a leg (%s); it stays owed for the next landing',
                sample.merge_sha, held,
            )
            return
        except Exception:
            logger.warning(
                'Drift check of commit %s failed; it stays owed (detective control)',
                sample.merge_sha, exc_info=True,
            )
            return
        self._record_outcome(sample, result)

    def _move_remote_leg_if_unclaimable(self, allocator: HostAllocator, sample: DriftSample) -> DriftSample:
        """*sample* with its owed remote leg moved to an eligible remote when its host cannot be claimed."""
        because = _owed_remote_leg_unclaimable_because(allocator, sample)
        eligible = None if because is None else allocator.unleased_remote()
        if eligible is None:
            return sample
        self._record_move(sample, eligible.name)
        logger.info(
            'Drift check of commit %s moves its remote leg from %s (%s) to %s',
            sample.merge_sha, sample.remote_host, because, eligible.name,
        )
        return sample.remote_moved(eligible.name)

    def _record_move(self, sample: DriftSample, host: str) -> None:
        state = self._store.load()
        if state.sample is not None and _same_sample(state.sample, sample) and state.sample.remote is None:
            self._store.save(state.with_remote_moved(host))

    def _detector(self, run: _SampleRun) -> DriftDetector:
        """The detector over *run*'s legs; a leg benches its own unavailable remote, so the pool has no sink."""
        pool = VerifyRunnerPool(
            [self._leg_runner(run, DriftLeg.LOCAL), self._leg_runner(run, DriftLeg.REMOTE)],
            event_store=self._ports.event_store(),
            task_id=run.sample.task_id,
        )
        return DriftDetector(
            pool,
            event_store=self._ports.event_store(),
            escalation_queue=self._ports.escalation_queue(),
            task_id=run.sample.task_id,
        )

    def _probe(self, run: _SampleRun) -> _DriftLegProbe:
        return _DriftLegProbe(
            run_on_slot=lambda leg, sha: self._on_claimed_slot(run, leg, sha, _record_nothing),
            git_ops=self._ports.git_ops(),
        )

    def _leg_runner(self, run: _SampleRun, leg: DriftLeg) -> _DriftLegRunner:
        recorded = run.sample.leg(leg)
        side = _LocalLegRunner if leg is DriftLeg.LOCAL else _RemoteLegRunner
        if recorded is not None:
            return side(run.host(leg), _recorded(recorded))
        return side(run.host(leg), lambda sha, _spec: self._run_and_record_leg(run, leg, sha))

    async def _run_and_record_leg(self, run: _SampleRun, leg: DriftLeg, sha: str) -> VerifyResult:
        """Run a leg the sample still owes and persist its result; a re-run records nothing."""
        return await self._on_claimed_slot(run, leg, sha, functools.partial(self._record_leg, run.sample, leg))

    async def _on_claimed_slot(
        self, run: _SampleRun, leg: DriftLeg, sha: str, settle: _Settle,
    ) -> VerifyResult:
        """*leg*'s full gate at *sha* on its host's next free slot, held only while it runs.

        *settle* is what the run does with its result while it still holds its slot.
        """
        lease = await self._claim(run, leg)
        held = _HeldLease(lease, run.sample)
        self._held.append(held)
        try:
            if leg is DriftLeg.LOCAL:
                return await self._run_local(run, sha, settle)
            result = await self._run_remote(run, lease, sha)
            settle(result)
            return result
        finally:
            self._held.remove(held)
            await run.allocator.release(lease)

    async def _claim(self, run: _SampleRun, leg: DriftLeg) -> HostLease:
        """*leg*'s host slot, the next one free.

        A halt before or at the hand-over holds the leg, as does a remote that
        is quarantined, retiring or no longer a verify host when the leg claims
        it, or that retires while the leg waits: a quarantined slot is never
        handed over.
        """
        if self._ports.halted():
            raise _DriftLegHeld('the merge queue is halted')
        watcher = asyncio.create_task(self._report_when_overdue(run, leg))
        try:
            lease = await self._claimed(run, leg)
        finally:
            watcher.cancel()
        if self._ports.halted():
            await run.allocator.release(lease)
            raise _DriftLegHeld('the merge queue halted while the leg waited for its slot')
        return lease

    async def _claimed(self, run: _SampleRun, leg: DriftLeg) -> HostLease:
        if leg is DriftLeg.LOCAL:
            return await run.allocator.acquire_local_when_free(lambda: None)
        return await self._claim_remote(run)

    async def _report_when_overdue(self, run: _SampleRun, leg: DriftLeg) -> None:
        """WARN once if *leg*'s claim outlasts the longest command timeout a merge verify can be granted."""
        window = merge_verify_command_budget_secs(run.config, run.module_configs)
        await self._ports.sleep(window)
        host = run.host(leg)
        state = next((h for h in run.allocator.host_states() if h['name'] == host), None)
        logger.warning(
            'Drift check of commit %s: its %s leg has waited %.0fs, one merge verify\'s budget, '
            'for a slot on %s; it still waits and holds no slot',
            run.sample.merge_sha, leg, window,
            host if state is None else _host_line(state),
        )

    async def _claim_remote(self, run: _SampleRun) -> HostLease:
        host = run.sample.remote_host
        because = _unclaimable_because(run.allocator, host)
        if because is not None:
            raise _DriftLegHeld(f'remote {host} is {because}')
        try:
            return await run.allocator.acquire_remote_when_free(host)
        except HostRetired as retired:
            raise _DriftLegHeld(f'remote {host} retired while the leg waited') from retired

    async def _run_remote(self, run: _SampleRun, lease: HostLease, sha: str) -> VerifyResult:
        """The remote leg on its held *lease*; an unavailable host is benched while the slot is still held."""
        try:
            return await run_merge_verify_on(
                lease.runner, sha, run.spec,
                task_id=run.sample.task_id,
                archive_root=run.archive_root,
                archive_subdir=_DRIFT_ARCHIVE_SUBDIR,
                dispatch_reason=RunnerReason.DRIFT_CHECK,
            )
        except RunnerUnavailable as exc:
            self._ports.on_unavailable(lease.name, exc)
            raise

    async def _run_local(self, run: _SampleRun, sha: str, settle: _Settle) -> VerifyResult:
        """The local run at *sha*, settled in its lane; a pass then offers the build of *sha* to the warm base."""
        verifier = self._ports.verifier()
        git_ops = self._ports.git_ops()
        try:
            async with drift_check_lane(git_ops, sha) as wt:
                runner = LocalRunner(
                    wt, run.config, run.module_configs, task_files=None,
                    run_scoped=verifier.run_scoped,
                    run_unscoped=verifier.run_unscoped_typechecks,
                    task_id=run.sample.task_id,
                    archive_root=run.archive_root,
                    archive_subdir=_DRIFT_ARCHIVE_SUBDIR,
                    dispatch_reason=RunnerReason.DRIFT_CHECK,
                )
                result = await runner.run_merge_verify(sha, run.spec)
                settle(result)
                if result.passed:
                    await self._ports.on_promote_decision(await git_ops.promote_warm_base_if_due(wt, sha), sha)
                return result
        except WarmSeedUnavailable as unseeded:
            raise _DriftLegHeld(f'no warm lane could be seeded: {unseeded}') from unseeded
        except (MergeVerifyLeaseContended, MergeVerifyLeaseHeld) as busy:
            raise _DriftLegHeld(f'the persistent merge-verify lane is busy: {busy}') from busy

    def _record_leg(self, sample: DriftSample, leg: DriftLeg, result: VerifyResult) -> None:
        state = self._store.load()
        if state.sample is not None and _same_sample(state.sample, sample) and state.sample.leg(leg) is None:
            self._store.save(state.with_leg(leg, result))

    def _record_outcome(self, sample: DriftSample, result: DriftCheckResult) -> None:
        state = self._store.load()
        if state.sample is None or not _same_sample(state.sample, sample):
            return
        if result.outcome is DriftOutcome.NO_RESULT:
            logger.info(
                'Drift check of commit %s concluded nothing (%s); it stays owed and samples afresh',
                sample.merge_sha, result.reason,
            )
            self._store.save(state.resampled())
            return
        self._store.save(state.concluded())

    def _emit(self, event_type: EventType, task_id: str, data: dict[str, Any]) -> None:
        event_store = self._ports.event_store()
        if event_store is not None:
            event_store.emit(event_type, task_id=task_id, data=data)
