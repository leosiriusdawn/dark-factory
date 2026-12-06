"""Lever-C drift-check detective (MQ-refactor task γ).

The drift-check runner (runs a local and a remote leg concurrently through
:class:`~orchestrator.verify_runner.DriftDetector`, the local leg in the lane
:func:`~orchestrator.merge_lane.liveness.drift_check_lane` picks) and the
land-hook cadence gate; the remote-pool builder lives in
:mod:`orchestrator.verify_hosts`.  A due check that cannot get both host slots,
or a warm lane where a pool is configured, defers, and the gate re-arms it for
the next landing.  The local trust-anchor verifies through the
worker's injected :class:`~orchestrator.merge_lane.ports.VerifyPort`; this
module never imports the worker.

Note: despite both being off-serial-lane detective controls spawned from the
same 'done'-land hook, :func:`_run_drift_check` does NOT call
``_run_cold_shadow_verify`` or ``_run_shadow_compare`` (in
:mod:`orchestrator.merge_lane.shadow`) — drift-check and shadow-compare are
independent sibling detectives, not caller/callee.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from orchestrator.drift_conclusion import DriftLeg, DriftOutcome
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, WarmSeedUnavailable
from orchestrator.merge_lane.liveness import drift_check_lane
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_plan import effective_merge_module_configs
from orchestrator.verify_runner import (
    DriftCheckResult,
    DriftDetector,
    HostAllocator,
    HostLease,
    LocalRunner,
    MergeVerifySpec,
    RunnerUnavailable,
    RunnerUnavailableSink,
    VerifyRunner,
    VerifyRunnerPool,
    build_merge_verify_spec,
)

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig
    from orchestrator.merge_lane.ports import VerifyPort
    from orchestrator.merge_lane.worker import SpeculativeMergeWorker

logger = logging.getLogger('orchestrator.merge_lane')

# How long a due drift check waits for both host slots before it defers.  It
# must outlast the landing merge's own host lease, which
# merge_lane/worker.py::SpeculativeMergeWorker._finalize_inflight releases only
# in its finally, after this land hook, refresh_warm_base and the CAS walk.
_DRIFT_HOST_SETTLE_SECS = 600.0
_DRIFT_HOST_POLL_SECS = 5.0

_Got = TypeVar('_Got')


# ---------------------------------------------------------------------------
# Lever-C drift-check cadence persistence (task 2886 fix 1a)
#
# Modelled on merge_lane/shadow.py::ShadowCompareState and its
# _load_shadow_compare_state / _save_shadow_compare_state.  The drift-check
# land counter was a worker-level in-memory int (``worker._drift_land_count``)
# that the ~8h fleet redeploy resets to 0 before it ever reaches
# ``verify_drift_check_every_n_lands`` (default 20) — which is exactly why the
# drift check has NEVER fired in any runs.db.  Persisting the counter to
# ``project_root/data/orchestrator/drift_check_state.json`` makes the cadence
# survive restarts.  The drift check benches no host, so it has no host state
# to carry across a restart; an open verify_drift_divergence L1 only dedups
# the next divergence's escalation.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class DriftCheckState:
    """Persisted cadence state for the Lever-C drift check.

    Stored as JSON at
    ``config.project_root/data/orchestrator/drift_check_state.json`` so the
    drift-check cadence survives orchestrator restarts (the ~8h fleet redeploy
    otherwise resets the in-memory ``worker._drift_land_count`` before it ever
    reaches ``verify_drift_check_every_n_lands``).

    Fields:
        land_count: Count of successful ('done') lands observed so far.
            Additive across the worker lifetime (never reset or decremented),
            mirroring the in-memory ``worker._drift_land_count`` it supersedes.
        consecutive_deferrals: Consecutive due checks that concluded
            nothing: never ran their legs (:class:`DriftDeferralCause`), or
            ran them to no result (``DriftOutcome.NO_RESULT``).  Greater than
            0 means a check is overdue and fires at the next land; reset only
            when a check concludes with an outcome other than no result.
    """

    land_count: int = 0
    consecutive_deferrals: int = 0

    def is_due(self, every_n: int) -> bool:
        """The firing rule: a cadence multiple, or a deferred check still owed."""
        return self.consecutive_deferrals > 0 or self.land_count % every_n == 0

    def after_land(self) -> DriftCheckState:
        return dataclasses.replace(self, land_count=self.land_count + 1)

    def after_deferral(self) -> DriftCheckState:
        return dataclasses.replace(
            self, consecutive_deferrals=self.consecutive_deferrals + 1,
        )

    def after_conclusion(self) -> DriftCheckState:
        return dataclasses.replace(self, consecutive_deferrals=0)


def _load_drift_check_state(path: Path) -> DriftCheckState:
    """Load the drift-check cadence state from a JSON file.

    Fail-safe: returns a default ``DriftCheckState()`` on any error (file not
    found, unreadable, unparseable JSON, or missing/wrong-typed keys) so the
    orchestrator never fails to start due to a corrupt state file.  A file
    written before ``consecutive_deferrals`` existed loads with 0 deferrals.
    Modelled on merge_lane/shadow.py::_load_shadow_compare_state.

    Args:
        path: Path to the JSON state file (typically
            ``config.project_root/data/orchestrator/drift_check_state.json``).

    Returns:
        The persisted state, or ``DriftCheckState(0)`` on any failure.
    """
    try:
        data = json.loads(path.read_text())
        return DriftCheckState(
            land_count=int(data['land_count']),
            consecutive_deferrals=int(data.get('consecutive_deferrals', 0)),
        )
    except (FileNotFoundError, json.JSONDecodeError, KeyError, TypeError, ValueError):
        return DriftCheckState()


def _save_drift_check_state(path: Path, state: DriftCheckState) -> None:
    """Persist the drift-check cadence state to a JSON file.

    Creates parent directories as needed.  Modelled on
    merge_lane/shadow.py::_save_shadow_compare_state.

    Args:
        path: Destination path for the JSON state file.
        state: The :class:`DriftCheckState` to serialise.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dataclasses.asdict(state)))


def _record_drift_deferral(path: Path | None) -> int:
    """Persist one more consecutive deferral; the new count (1 with no state file)."""
    if path is None:
        return 1
    state = _load_drift_check_state(path).after_deferral()
    _save_drift_check_state(path, state)
    return state.consecutive_deferrals


def _owed_drift_checks(path: Path | None) -> int:
    """The persisted count of consecutive due checks that concluded nothing."""
    if path is None:
        return 0
    return _load_drift_check_state(path).consecutive_deferrals


def _record_drift_conclusion(path: Path | None) -> None:
    """Clear the count once a check concludes with an outcome other than no result."""
    if path is not None:
        _save_drift_check_state(path, _load_drift_check_state(path).after_conclusion())


class _HeldHostLeases:
    """The host-slot leases one drift check still holds; each is released once.

    ``HostAllocator.release`` keys on slot state, not lease identity, so a
    second release of a lease whose slot was since re-acquired would free the
    new occupant.  A lease is forgotten before it is released.
    """

    def __init__(self, allocator: HostAllocator) -> None:
        self._allocator = allocator
        self._held: list[HostLease] = []

    def hold(self, *leases: HostLease | None) -> None:
        self._held.extend(lease for lease in leases if lease is not None)

    def seat(self, lease: HostLease, runner: VerifyRunner) -> None:
        """Put *runner* on held *lease*'s slot, so the end of its leg releases it."""
        self._held[self._held.index(lease)] = dataclasses.replace(lease, runner=runner)

    async def release_leg(self, runner: VerifyRunner) -> None:
        """Release the lease whose runner just ended its leg; idempotent."""
        lease = next((held for held in self._held if held.runner is runner), None)
        if lease is not None:
            self._held.remove(lease)
            await self._allocator.release(lease)

    async def release_remaining(self) -> None:
        while self._held:
            await self._allocator.release(self._held.pop())


async def _try_acquire_drift_hosts(
    allocator: HostAllocator,
) -> tuple[HostLease, HostLease] | None:
    """One all-or-nothing attempt: (local, remote) leases, or None holding neither.

    The local lease claims the slot with no runner yet: the local leg's runner
    needs its worktree, which is built only once both slots are held (see
    :meth:`_HeldHostLeases.seat`), so a busy-slot deferral costs no git work.
    """
    remote = allocator.acquire_remote()
    if remote is None:
        return None
    local = allocator.acquire_local(lambda: None)
    if local is None:
        await allocator.release(remote)
        return None
    return local, remote


async def _within_settle(
    attempt: Callable[[], Awaitable[_Got | None]],
    *,
    settle_secs: float,
    poll_secs: float,
) -> _Got | None:
    """*attempt* retried for *settle_secs* until it gets something; None if it never did.

    ``settle_secs=0`` makes exactly one attempt.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + settle_secs
    while True:
        got = await attempt()
        if got is not None or loop.time() >= deadline:
            return got
        await asyncio.sleep(poll_secs)


async def _acquire_drift_hosts(
    allocator: HostAllocator,
    *,
    settle_secs: float,
    poll_secs: float,
) -> tuple[HostLease, HostLease] | None:
    """Both host slots, retried for *settle_secs*; None if they never came free.

    A waiting check holds no slot.
    """
    return await _within_settle(
        lambda: _try_acquire_drift_hosts(allocator),
        settle_secs=settle_secs, poll_secs=poll_secs,
    )


def _drift_local_runner(
    wt: Path, req: MergeRequest, module_configs: list[ModuleConfig], verifier: VerifyPort,
) -> LocalRunner:
    """The local leg's runner: the whole effective merge set in *wt*, unscoped."""
    return LocalRunner(
        wt, req.config, module_configs, None,
        run_scoped=verifier.run_scoped,
        run_unscoped=verifier.run_unscoped_typechecks,
        task_id=req.task_id,
    )


@dataclass(frozen=True)
class _DriftLegProbe:
    """:class:`~orchestrator.drift_conclusion.DivergenceProbe` over one drift check's hosts.

    A re-run takes its host's slot afresh within the settle window and
    releases it when the run ends: the local leg in a new lane at the re-run
    sha, the remote leg on the runner the check's remote lease named.
    """

    allocator: HostAllocator
    git_ops: GitOps
    req: MergeRequest
    module_configs: list[ModuleConfig]
    spec: MergeVerifySpec
    verifier: VerifyPort
    remote_name: str
    on_unavailable: RunnerUnavailableSink | None
    settle_secs: float
    poll_secs: float

    async def rerun(self, leg: DriftLeg, sha: str) -> VerifyResult | None:
        lease = await _within_settle(
            lambda: self._acquire(leg), settle_secs=self.settle_secs, poll_secs=self.poll_secs,
        )
        if lease is None:
            return None
        try:
            if leg is DriftLeg.LOCAL:
                return await self._run_local(sha)
            return await self._run_remote(lease, sha)
        finally:
            await self.allocator.release(lease)

    async def _acquire(self, leg: DriftLeg) -> HostLease | None:
        if leg is DriftLeg.LOCAL:
            return self.allocator.acquire_local(lambda: None)
        return self.allocator.acquire_remote(name=self.remote_name)

    async def _run_local(self, sha: str) -> VerifyResult | None:
        try:
            async with drift_check_lane(self.git_ops, sha) as wt:
                runner = _drift_local_runner(wt, self.req, self.module_configs, self.verifier)
                return await runner.run_merge_verify(sha, self.spec)
        except WarmSeedUnavailable:
            return None

    async def _run_remote(self, lease: HostLease, sha: str) -> VerifyResult | None:
        try:
            return await lease.runner.run_merge_verify(sha, self.spec)
        except RunnerUnavailable as exc:
            if self.on_unavailable is not None:
                self.on_unavailable(lease.name, exc)
            return None

    async def descendant_tip(self, sha: str) -> str | None:
        tip = await self.git_ops.get_main_sha()
        if tip != sha and await self.git_ops.is_ancestor_checked(sha, tip) is True:
            return tip
        return None


class DriftDeferralCause(Enum):
    """Why a due drift check never ran its legs; ``text`` is how its log line says so."""

    HOST_SLOTS_BUSY = ('host_slots_busy', 'host slots stayed busy')
    NO_WARM_LANE = ('no_warm_lane', 'no warm lane could be seeded')

    text: str

    def __new__(cls, value: str, text: str) -> DriftDeferralCause:
        member = object.__new__(cls)
        member._value_ = value
        member.text = text
        return member


@dataclass(frozen=True)
class _DriftDeferral:
    """A due drift check that never ran its legs: its cause, and what the cause reported."""

    cause: DriftDeferralCause
    detail: str | None = None

    def describe(self) -> str:
        return self.cause.text if self.detail is None else f'{self.cause.text} ({self.detail})'


def _report_drift_deferral(
    event_store: EventStore | None,
    req: MergeRequest,
    merge_commit: str,
    allocator: HostAllocator,
    deferral: _DriftDeferral,
    consecutive: int,
) -> None:
    """Log the deferral (INFO for the first of a run, DEBUG after) and emit its event."""
    hosts = allocator.host_states()
    logger.log(
        logging.INFO if consecutive == 1 else logging.DEBUG,
        'Drift check deferred for task %s / commit %s: %s '
        '(%d consecutive deferral(s)); re-armed for the next landing. Hosts: %s',
        req.task_id, merge_commit, deferral.describe(), consecutive, hosts,
    )
    if event_store is not None:
        event_store.emit(
            EventType.drift_check_deferred,
            task_id=req.task_id,
            data={
                'merge_sha': merge_commit,
                'consecutive_deferrals': consecutive,
                'hosts': hosts,
                'cause': deferral.cause.value,
                'detail': deferral.detail,
            },
        )


def _report_drift_start(req: MergeRequest, merge_commit: str, owed: int) -> None:
    if owed:
        logger.info(
            'Drift check for task %s / commit %s running after %d deferred landing(s)',
            req.task_id, merge_commit, owed,
        )


def _report_drift_no_result(
    req: MergeRequest, merge_commit: str, result: DriftCheckResult, consecutive: int,
) -> None:
    """Log a check that ran to no result; its drift_check_no_result event is already out."""
    logger.info(
        'Drift check for task %s / commit %s concluded nothing (%s); '
        're-armed for the next landing (%d consecutive)',
        req.task_id, merge_commit, result.reason, consecutive,
    )


async def _run_drift_legs(
    wt: Path,
    leases: tuple[HostLease, HostLease],
    held: _HeldHostLeases,
    req: MergeRequest,
    merge_commit: str,
    escalation_queue: Any,
    event_store: EventStore | None,
    *,
    verifier: VerifyPort,
    allocator: HostAllocator,
    git_ops: GitOps,
    on_unavailable: RunnerUnavailableSink | None,
    settle_secs: float,
    poll_secs: float,
) -> DriftCheckResult:
    """Run the local leg in *wt* and the remote leg on its lease, and conclude.

    A failing leg is re-run on its own host through :class:`_DriftLegProbe`.
    """
    local_slot, remote_lease = leases
    # FULL-GATE drift spec (task 2886 fix 1b, PRD §8δ): the drift check
    # re-dispatches this spec to BOTH the local trust-anchor and the
    # eligible remote and alarms on divergence.  Re-dispatching the SAME
    # scoped/no-source spec that produced a trivial pass would trivially
    # pass on both hosts and structurally cannot catch the trivial-pass
    # divergence class.  Forcing task_files=None runs the complete
    # workspace gate (verify.py task_files=None path) on both hosts so a
    # genuine divergence is observable.  This deliberately does NOT
    # derive/scope task_files (unlike merge_lane/post_merge_verify.py::run_post_merge_verify's serial-lane
    # dispatching-host derivation) — the derivation gate is intentionally
    # dropped here.  task_files_tuple stays None so BOTH the spec and the
    # LocalRunner below run the whole suite.  Both legs and the local flake
    # gate share the effective merge set, an empty one widened too, unlike
    # merge_lane/post_merge_verify.py::merge_boundary_module_configs (task 9922).
    task_files_tuple = None
    module_configs = effective_merge_module_configs(req.config, req.module_configs)
    spec = build_merge_verify_spec(req.config, module_configs, task_files_tuple)
    local_runner = _drift_local_runner(wt, req, module_configs, verifier)
    held.seat(local_slot, local_runner)
    pool = VerifyRunnerPool(
        [local_runner, remote_lease.runner],
        event_store=event_store,
        task_id=req.task_id,
        on_unavailable=on_unavailable,
    )

    # Cadence is already enforced upstream in _maybe_run_drift_check
    # (DriftCheckState.is_due).  DriftDetector.should_sample is
    # never called on this path, so omitting every_n_lands here keeps a
    # single source of truth and avoids a dead duplicate cadence value.
    detector = DriftDetector(
        pool,
        event_store=event_store,
        escalation_queue=escalation_queue,
        task_id=req.task_id,
    )
    probe = _DriftLegProbe(
        allocator=allocator, git_ops=git_ops, req=req, module_configs=module_configs,
        spec=spec, verifier=verifier, remote_name=remote_lease.name,
        on_unavailable=on_unavailable, settle_secs=settle_secs, poll_secs=poll_secs,
    )
    await detector.check_env_safely(req.config.verify_env_probes)
    return await detector.check(merge_commit, spec, probe=probe, on_leg_done=held.release_leg)


async def _run_drift_check_once(
    git_ops: GitOps,
    req: MergeRequest,
    merge_commit: str,
    escalation_queue: Any,
    event_store: EventStore | None,
    *,
    verifier: VerifyPort,
    allocator: HostAllocator,
    on_unavailable: RunnerUnavailableSink | None,
    state_path: Path | None,
    host_settle_secs: float,
    host_poll_secs: float,
) -> _DriftDeferral | DriftCheckResult:
    """Acquire both host slots and the local leg's lane, then run both legs.

    Returns the deferral when the check never ran its legs, else what the
    legs concluded.  Every slot it took is released before it returns.
    """
    held = _HeldHostLeases(allocator)
    try:
        leases = await _acquire_drift_hosts(
            allocator, settle_secs=host_settle_secs, poll_secs=host_poll_secs,
        )
        if leases is None:
            return _DriftDeferral(DriftDeferralCause.HOST_SLOTS_BUSY)
        held.hold(*leases)
        async with drift_check_lane(git_ops, merge_commit) as wt:
            _report_drift_start(req, merge_commit, _owed_drift_checks(state_path))
            return await _run_drift_legs(
                wt, leases, held, req, merge_commit,
                escalation_queue, event_store,
                verifier=verifier, allocator=allocator, git_ops=git_ops,
                on_unavailable=on_unavailable,
                settle_secs=host_settle_secs, poll_secs=host_poll_secs,
            )
    except WarmSeedUnavailable as unseeded:
        return _DriftDeferral(DriftDeferralCause.NO_WARM_LANE, str(unseeded))
    finally:
        await held.release_remaining()


async def _run_drift_check(
    git_ops: GitOps,
    req: MergeRequest,
    merge_commit: str,
    escalation_queue: Any,
    event_store: EventStore | None,
    *,
    verifier: VerifyPort,
    allocator: HostAllocator,
    on_unavailable: RunnerUnavailableSink | None = None,
    state_path: Path | None = None,
    host_settle_secs: float = _DRIFT_HOST_SETTLE_SECS,
    host_poll_secs: float = _DRIFT_HOST_POLL_SECS,
) -> None:
    """Drift detective control: run DriftDetector.check on a local and a remote leg.

    Mirrors ``_run_cold_shadow_verify`` / ``_run_shadow_compare`` as an
    off-serial-lane detective control (spawned via :func:`_maybe_run_drift_check`).
    Waits up to *host_settle_secs* for both host slots, then enters the local
    leg's lane (:func:`~orchestrator.merge_lane.liveness.drift_check_lane`:
    warm-seeded where a warm-lane pool is configured, else a cold throwaway
    under its task-3018 lane flock), builds a 2-host pool (local trust-anchor +
    eligible remote), and runs ``DriftDetector.check_env_safely`` and then
    ``check`` with a :class:`_DriftLegProbe`.

    ``check`` records exactly one outcome event.  Agreement is
    ``verdict_parity_ok``.  A disagreement re-runs the failing leg once on its
    own host at the same commit, taking that host's slot afresh: a pass there
    is ``drift_check_flaked``.  A second failure is run at main's tip when main
    has moved on to a descendant: a pass there is ``drift_check_fixed_since``,
    anything else ``drift_check_diverged`` with one deduplicated L1 blocking
    escalation.  A leg without a verdict, a re-run that could not get its host
    or lane, or no eligible remote is ``drift_check_no_result``; that check
    stays owed like a deferral.  No outcome benches a host or halts the queue.

    Each host slot is released the moment its own leg ends; the rest are
    released before the check returns, and the lane removes its own tree.  The
    check DEFERS, running no leg, when the slots never come free or, where a
    pool is configured, no warm lane can be seeded (a deferral there builds no
    cold tree): it records the deferral in *state_path* and emits
    ``drift_check_deferred`` naming its :class:`DriftDeferralCause` and that
    cause's detail, after its slots are released.  Exceptions are caught and
    logged so this detective control never crashes the worker.

    Args:
        git_ops: Live :class:`~orchestrator.git_ops.GitOps` instance.
        req: The :class:`MergeRequest` that just landed (config, task_files, …).
        merge_commit: The just-landed merge commit SHA.
        escalation_queue: Live escalation queue (None-safe: passed to DriftDetector).
        event_store: Optional event store (None-safe: passed to DriftDetector).
        allocator: Worker-lifetime :class:`~orchestrator.verify_runner.HostAllocator`
            (β decision 5), from which both host slots are acquired.
        verifier: The worker's :class:`~orchestrator.merge_lane.ports.VerifyPort`;
            the local trust-anchor runs its scoped verify and unscoped type-checks.
        on_unavailable: Where a remote leg's or re-run's RunnerUnavailable is
            reported (the worker's bench); the check itself has no result.
        state_path: The persisted :class:`DriftCheckState`, where each deferral
            and no-result adds one to the owed count and any other conclusion
            clears it; None counts nothing.
        host_settle_secs: How long to wait for both host slots before
            deferring, and for a re-run's host slot before giving up on it.
        host_poll_secs: How often to retry the slots while waiting.
    """
    try:
        concluded = await _run_drift_check_once(
            git_ops, req, merge_commit, escalation_queue, event_store,
            verifier=verifier, allocator=allocator, on_unavailable=on_unavailable,
            state_path=state_path,
            host_settle_secs=host_settle_secs, host_poll_secs=host_poll_secs,
        )
        if isinstance(concluded, _DriftDeferral):
            _report_drift_deferral(
                event_store, req, merge_commit, allocator, concluded,
                _record_drift_deferral(state_path),
            )
            return
        if concluded.outcome is DriftOutcome.NO_RESULT:
            _report_drift_no_result(
                req, merge_commit, concluded, _record_drift_deferral(state_path),
            )
            return
        _record_drift_conclusion(state_path)
    except Exception:
        logger.warning(
            'Drift check failed for task %s / commit %s; ignoring (detective control)',
            req.task_id, merge_commit,
            exc_info=True,
        )


def _advance_land_count(path: Path | None, in_memory_count: int) -> DriftCheckState:
    """The state with this landing counted, persisted to *path* when there is one.

    The persisted DriftCheckState (task 2886 fix 1a) survives the ~8h fleet
    redeploy that reset the in-memory counter before it ever reached every_n.
    With no *path* (a bare-harness worker) the landing is counted onto
    *in_memory_count* alone, so no deferral can be carried.
    """
    if path is None:
        return DriftCheckState(land_count=in_memory_count).after_land()
    state = _load_drift_check_state(path).after_land()
    _save_drift_check_state(path, state)
    return state


def _spawn_drift_task(
    worker: SpeculativeMergeWorker, coro: Coroutine[Any, Any, None],
) -> asyncio.Task[None] | None:
    """Schedule *coro* with a strong reference held until it finishes."""
    task = asyncio.create_task(coro)
    if not isinstance(task, asyncio.Task):
        # create_task was intercepted (e.g. by a test mock) and did not
        # schedule coro.  Close it here to prevent
        # "coroutine was never awaited" RuntimeWarning from leaking into
        # unrelated tests (pyproject.toml converts those warnings to errors).
        coro.close()
        return None
    # asyncio keeps only a weak ref to Tasks, so without this the drift
    # detective could be GC'd mid-run.  Mirrors _shadow_compare_tasks.
    worker._drift_check_tasks.add(task)
    task.add_done_callback(lambda t: worker._drift_check_tasks.discard(t))
    return task


async def _maybe_run_drift_check(
    worker: SpeculativeMergeWorker,
    git_ops: GitOps,
    req: MergeRequest,
    merge_commit: str,
    *,
    verifier: VerifyPort,
    host_settle_secs: float = _DRIFT_HOST_SETTLE_SECS,
) -> asyncio.Task[None] | None:
    """Cadence gate + off-serial-lane spawn for the Lever C drift detective.

    Called from merge_lane/worker.py::SpeculativeMergeWorker._finalize_inflight
    on every successful ('done') land, immediately after
    ``_maybe_schedule_shadow_compare``.  Returns immediately: the spawned
    drift-check Task when one is due, otherwise None.

    Firing rule: :meth:`DriftCheckState.is_due` — every
    ``config.verify_drift_check_every_n_lands`` lands, and at every land after a
    check that concluded nothing (it deferred, or ran to no result), until one
    concludes.  A due land while a
    drift check is already in flight (running, or waiting for its slots)
    spawns nothing: that check serves it.  No-op when
    ``config.enabled_verify_runners`` is empty (Lever C off) or when
    ``verify_drift_check_every_n_lands`` is 0 or negative (guards against
    ``ZeroDivisionError`` for a mocked/hand-built config that bypasses
    ``OrchestratorConfig``'s ``ge=1`` field validation).

    Args:
        worker: Live :class:`SpeculativeMergeWorker` instance.
        git_ops: Live :class:`~orchestrator.git_ops.GitOps` instance.
        req: The :class:`MergeRequest` that just landed.
        merge_commit: The just-landed merge commit SHA.
        verifier: The worker's :class:`~orchestrator.merge_lane.ports.VerifyPort`,
            handed on to :func:`_run_drift_check`.
        host_settle_secs: How long the spawned check waits for both host slots.
    """
    if not req.config.enabled_verify_runners:
        return None
    every_n = req.config.verify_drift_check_every_n_lands
    if every_n <= 0:
        # OrchestratorConfig enforces ge=1 at construction, but req.config is
        # frequently a MagicMock/hand-built stand-in in tests (and could in
        # principle be mutated post-construction) — guard here too so a
        # misconfigured/mocked 0-or-negative value degrades to "disabled"
        # instead of raising ZeroDivisionError on every land.  Mirrors the
        # every_n > 0 guard in _safety_valve_due (merge_liveness.py).
        return None

    state = _advance_land_count(worker._drift_state_path, worker._drift_land_count)
    worker._drift_land_count = state.land_count
    if not state.is_due(every_n):
        return None
    if worker._drift_check_tasks:
        logger.debug(
            'Drift check due at commit %s is served by the one already in flight',
            merge_commit,
        )
        return None
    return _spawn_drift_task(worker, _run_drift_check(
        git_ops, req, merge_commit,
        worker._escalation_queue, worker._event_store,
        verifier=verifier,
        allocator=worker._ensure_host_allocator(req.config),
        on_unavailable=worker.bench_unavailable_runner,
        state_path=worker._drift_state_path,
        host_settle_secs=host_settle_secs,
    ))
