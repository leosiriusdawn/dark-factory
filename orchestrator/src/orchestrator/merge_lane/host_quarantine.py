"""The merge lane's remote verify hosts: which are benched, why, and when they come back.

``SpeculativeMergeWorker`` composes one :class:`HostQuarantine`, the lane's
only writer of the shared quarantine set and of the per-host
RunnerUnavailable tracker. Every other lane site asks it through a method:
a RunnerUnavailable goes through :meth:`HostQuarantine.bench` or
:meth:`HostQuarantine.quarantine_unreachable`, and the land-time
cross-check's verdict divergence through
:meth:`HostQuarantine.quarantine_divergent`.  The drift check benches no host.
A divergence bench is stored as a reason, not inferred from a missing tracker
entry, so no enrollment order lets a reprobe lift it: only an operator clear
does (Invariant 5, task 5291).

Lane-side, the set leaves this class only into the ``verify_runner.HostAllocator``
it builds (:meth:`HostQuarantine.allocator_over`), which shares it BY
REFERENCE so a bench takes effect on the next acquire without a rebuild.
``HostAllocator.quarantine_and_release`` writes it under verify_runner's own
contract.  When the harness injects the set (task 6670) it also shares it
with the task path's HostPool, which is outside the lane.
"""
from __future__ import annotations

import asyncio
import copy
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal, TypeVar

from orchestrator.config import OrchestratorConfig, VerifyRunnerConfig
from orchestrator.deployed_sha import DeployedSha, resolve_code_checkout
from orchestrator.event_store import EventStore, EventType
from orchestrator.host_disk import HostDiskReading
from orchestrator.merge_lane.gate_reaper_watch import GateReaperWatch, gate_reaper_stale_sentinel
from orchestrator.merge_lane.liveness import (
    _alarm_verify_host_not_admitted,
    _alarm_verify_host_skew,
    _alarm_verify_host_unreachable,
    _clear_bench_alarms_of_an_earlier_process,
    _clear_verify_host_skew,
    _clear_verify_host_unreachable,
    resolve_bench_alarms_on_retire,
)
from orchestrator.merge_lane.ports import ClockPort
from orchestrator.merge_lane.types import (
    UNTRACKED_HOST_WIRE,
    BenchKind,
    QuarantineClass,
    RecoveryEvidence,
    _HostUnavailability,
    quarantine_class,
    replaces_bench,
)
from orchestrator.merge_lane.verify_host_low_disk import (
    alarm_verify_host_low_disk,
    clear_verify_host_low_disk,
    clear_verify_host_low_disk_of_an_earlier_process,
)
from orchestrator.merge_lane.verify_host_low_disk import sentinel as low_disk_sentinel
from orchestrator.remote_gate import GateIdentityPair
from orchestrator.verify_host_power import BatteryPolicy, HostPowerGate
from orchestrator.verify_host_roster import HostChange, HostPlan
from orchestrator.verify_hosts import build_remote_runners, remote_runner_for
from orchestrator.verify_runner import (
    HostAllocator,
    RemoteRunner,
    RunnerUnavailable,
    SshHealthProbe,
)

logger = logging.getLogger('orchestrator.merge_lane')

_Allocator = TypeVar('_Allocator', bound=HostAllocator)


class _ReadmitRefusal(StrEnum):
    """Why a benched host was not re-admitted, worded as the operator clear's ``reason``."""

    PARKED = 'its slot is PARKED and a stale verify may still be running there'
    CANCEL_UNRESOLVED = (
        'a verify whose cancel failed before the host was retired may still be running there'
    )
    BENCH_CHANGED = 'its bench changed while it was being probed'
    SLOT_CHANGED = 'its slot was PARKED again, or it left the pool, while it was being probed'


@dataclass(frozen=True)
class _DivergenceBench:
    """Why and when the land-time cross-check benched a host for verdict divergence (task 7267).

    *reason* names the cross-check that benched it; *benched_at* is the
    :class:`HostQuarantine` clock's reading at the bench.
    """

    reason: str
    benched_at: float

    def to_wire(self, now: float) -> dict[str, Any]:
        """This bench as the heartbeat ``hosts`` block shows it, aged against *now*.

        The keys are :data:`UNTRACKED_HOST_WIRE`'s, as
        ``merge_lane/types.py::_HostUnavailability.to_wire``'s are; a divergence
        bench has no streak, kind, stickiness or gate identity.
        """
        return {
            **UNTRACKED_HOST_WIRE,
            'unavailable_since': self.benched_at,
            'unavailable_secs': max(0.0, now - self.benched_at),
            'reason': self.reason,
        }


class HostQuarantine:
    """The lane's remote verify hosts out of the pool, and the sweep that brings them back.

    Collaborators arrive as frozen values (the clock, the deployed sha, the
    configured host names) or as zero-argument resolvers (the allocator, the
    event store, the escalation queue) that re-read the worker's live
    attribute on every call, because tests re-assign those after
    construction.
    """

    # task 3043 amend (reviewer_comprehensive, efficiency): rate limit for the
    # reprobe sweep's "still unreachable" record.  A host that is permanently
    # gone — a laptop removed from the fleet, the reify 2026-07-25 shape —
    # stays in the RU tracker forever while the worker's reprobe loop sweeps
    # every verify_host_reprobe_interval_s (120 s), so an unconditional INFO
    # per sweep is ~720 identical lines/day.  Unbounded repetition of an
    # UNCHANGING fact is what destroys the greppability the decision logging
    # exists to buy, so the record is INFO for the first few sweeps of an
    # episode, INFO again on any CHANGE (a new streak), and thereafter at most
    # one INFO per period — DEBUG in between, so nothing is ever actually
    # dropped.  Recovery / park-skip / unresolvable-runner records are
    # TRANSITIONS (at most one per episode) and are never throttled.
    # Class attributes so tests can monkeypatch them (mirrors
    # MAX_INFLIGHT_DEAD_VERIFY_ABORTS).
    REPROBE_STILL_DOWN_INFO_SWEEPS: int = 3
    REPROBE_STILL_DOWN_INFO_PERIOD_SECS: float = 1800.0
    # How often the sweep launches the remotes' detached gate AND _merge-*
    # worktree reapers (task 6565 design D2, task 9949): at most hourly.
    GATE_REAP_INTERVAL_SECS: float = 3600.0

    def __init__(
        self,
        *,
        clock: ClockPort,
        allocator: Callable[[], object],
        event_store: Callable[[], EventStore | None],
        escalation_queue: Callable[[], Any],
        deployed_sha: DeployedSha | None,
        verify_hosts: Sequence[str] = (),
        quarantine: set[str] | None = None,
        host_holder_reader: Callable[[], Mapping[str, str]] | None = None,
        on_host_readmitted: Callable[[str], None] | None = None,
        host_task_slots_reader: Callable[[], Mapping[str, int]] | None = None,
    ) -> None:
        self._clock = clock
        self._allocator = allocator
        self._event_store = event_store
        self._escalation_queue = escalation_queue
        # Task 6565: handed to every RemoteRunner this lane builds.
        self._deployed_sha = deployed_sha
        # Task 6565: every verify runner named in config, enabled or not; at
        # start the worker resolves the bench L1s a previous process left
        # open for them.  A host since dropped from config is not covered.
        self._verify_hosts = tuple(verify_hosts)
        # The set of remote runner names out of the verify pool: benched for
        # a RunnerUnavailable (tracked below) or quarantined for verdict
        # divergence by the land-time cross-check (recorded in
        # _divergence_benched below).  The drift check benches no host.
        # None-safe: empty here so bare-worker tests that don't set up
        # remotes stay green.
        #
        # RESTART RE-TRUST WINDOW: an injected *quarantine* is owned by
        # the harness for the PROCESS lifetime (task 6670, PRD
        # plans/remote-task-leg-verify-prd.md decision 4, §12 Q4), shared by
        # reference with the task path's HostPool, so it survives an
        # in-process worker rebuild; the RU tracker below stays this worker's.
        # It still resets to empty on a process restart and nothing persists
        # it, so a remote the cross-check quarantined (remote PASS / local
        # FAIL) is eligible again after a restart.
        self._runner_quarantine: set[str] = set() if quarantine is None else quarantine
        # The verdict-divergence benches.  Membership IS the divergence class
        # (task 5291): only an operator clear lifts it, whatever RU benches
        # come before or after.  The value is the bench's reason and time
        # (task 7267), shown on the host's snapshot row and in the clear's
        # result.  A host already in an injected set carries no reason this
        # lane can read, so it is held as divergence-benched, the class
        # host_states already reported for it (plans/remote-task-leg-verify-prd.md
        # Q4), and maps to None: no reason or time is fabricated for it.
        self._divergence_benched: dict[str, _DivergenceBench | None] = dict.fromkeys(
            self._runner_quarantine,
        )
        # Task 6670: the harness's reader of task-path holds per remote host,
        # shown as task_held_by on the snapshot's host rows, and its hook for
        # a readmission (readmit_host), so the task pool re-offers the host.
        self._host_holder_reader = host_holder_reader
        self._on_host_readmitted = on_host_readmitted
        # Task 11735: the harness's reader of each member's task-verify turns,
        # shown as task_slots on the snapshot's host rows.
        self._host_task_slots_reader = host_task_slots_reader
        # Per-host RunnerUnavailable streak tracker (task 1795).  Keyed by
        # runner name; entries created on first failure, popped on recovery.
        # Used by _record_runner_unavailable / _record_runner_recovered to fire
        # a dedup'd escalation and auto-reprobe on recovery.  None-safe at call
        # sites: only populated when remote runners are configured.
        self._runner_unavailable: dict[str, _HostUnavailability] = {}
        # Alarm thresholds (copies of config knobs set by adopt_config;
        # defaults keep bare-worker tests green).
        self._unreachable_escalate_after_n: int = 3
        self._unreachable_escalate_after_secs: float = 600.0
        self._low_disk_escalate_after_secs: float = 1800.0
        # Task 9050: the battery admission gate, set by adopt_config; None
        # reads no battery, so bare-worker tests keep today's behaviour.
        self._power_gate: HostPowerGate | None = None
        # Rate-limit state for the reprobe sweep's "still unreachable" record
        # (task 3043 amend).  {host: (last_info_at, last_streak, sweeps_seen)}.
        # A host that is permanently gone stays tracked forever and the sweep
        # runs every reprobe interval (120 s), so an unconditional INFO per
        # sweep is ~720 identical lines/day — unbounded repetition of an
        # unchanging fact, which degrades exactly the greppability the
        # decision logging buys.  Written only by the reprobe sweep; popped in
        # lockstep with the tracker entry by _record_runner_recovered, so it
        # cannot outlive the episode it describes.
        self._reprobe_last_info: dict[str, tuple[float, int, int]] = {}
        # When a re-admitted host first left the pool, kept until it gives a
        # verdict (:meth:`note_verdict`): a probe does not show it can verify.
        self._unproven_since: dict[str, float] = {}
        # Skew benches opened per (host, deployed sha) across tracker episodes
        # (task 6565, design D6).  A readmit pops the tracker entry, so the
        # count that makes a host's second skew bench sticky lives here.
        self._skew_benches: dict[tuple[str, str | None], int] = {}
        # The (host, deployed sha) pairs whose disk bench passed its reprobe on
        # a floor-0 reading, which measures nothing (task 7038): the host's next
        # disk bench on that sha is sticky (_open_disk_bench).  Kept across
        # tracker episodes like the skew count.
        self._disk_probes_without_a_floor: set[tuple[str, str | None]] = set()
        # When _reap_idle_gates last launched the remote gate and worktree reapers.
        self._last_gate_reap_at: float | None = None
        # Task 8520: judges each launch's reap-stamp reading per host.
        self._gate_reaper_watch = GateReaperWatch(escalation_queue=escalation_queue)
        # Task 11735: when each draining host was retired, popped when it
        # leaves (:meth:`_forget_dropped_host`) or is enabled again.
        self._draining_since: dict[str, float] = {}
        # The request whose cancel failed on a host that then left the lane, kept
        # under the host's name until a runner of that name finds it has ended.
        self._unresolved_cancels: dict[str, str] = {}

    # ── the pool this lane hands out ─────────────────────────────────────

    def allocator_over(
        self, remotes: Iterable[Any], *, factory: Callable[..., _Allocator] = HostAllocator,
    ) -> _Allocator:
        """A *factory* allocator over *remotes* sharing the quarantine set BY REFERENCE.

        HostAllocator-driven (RunnerUnavailable) and cross-check divergence
        quarantines then share one source of truth, and a bench here stops
        ``acquire_remote`` handing the host out with no allocator rebuild.
        A host the allocator drops is forgotten here (:meth:`_forget_dropped_host`).
        The allocator also gets this lane's clock and the date each benched
        host's outage began, which ``local_last_resort`` ages it by.
        """
        return factory(
            list(remotes), quarantine=self._runner_quarantine, on_dropped=self._forget_dropped_host,
            now=self._clock.now, outage_since=self._outage_since,
        )

    def remote_runners_from(self, config: OrchestratorConfig, cwd: Path) -> list:
        """The config's remote runners, gated on this process's deployed sha.

        A config with enabled runners needs that sha: without it there is no
        gate to dispatch through, and a remote verify must never fall back to
        a shared remote tree (task 6565, design D2).  ``cli.py::run`` refuses
        to start in that state, so this raise is the second line.

        Unfiltered by quarantine (task 6670): the allocator reads the shared
        set at acquire, and a host benched before this build must still get
        a slot, or its row is an orphan the reprobe cannot re-adopt.
        """
        enabled = [r.name for r in config.enabled_verify_runners]
        if not enabled:
            return []
        return build_remote_runners(config, cwd, deployed_sha=self._gate_sha(enabled))

    def runner_builder(
        self, config: OrchestratorConfig, cwd: Path,
    ) -> Callable[[VerifyRunnerConfig], RemoteRunner]:
        """A builder of one runner entry's RemoteRunner (task 11735), gated as :meth:`remote_runners_from` is."""
        code_checkout = resolve_code_checkout()

        def build(entry: VerifyRunnerConfig) -> RemoteRunner:
            return remote_runner_for(
                config, entry, cwd, deployed_sha=self._gate_sha([entry.name]),
                code_checkout=code_checkout,
            )

        return build

    def _gate_sha(self, names: list[str]) -> DeployedSha:
        """The deployed sha every remote this lane builds gates on; raises, naming *names*, without one."""
        if self._deployed_sha is None:
            raise RuntimeError(
                f'merge worker has enabled verify_runners {names} but no deployed '
                'sha to gate them on (task 6565); start it with Harness(deployed_sha=...)'
            )
        return self._deployed_sha

    def adopt_config(self, config: OrchestratorConfig) -> None:
        """Adopt *config*'s alarm thresholds and the battery gate.

        The worker calls it when it builds its allocator, so operator config
        drives production while the ``__init__`` defaults keep bare-worker
        tests green (mirrors the ``_heartbeat_interval_s`` precedent).
        """
        self._unreachable_escalate_after_n = config.verify_host_unreachable_escalate_after_n
        self._unreachable_escalate_after_secs = (
            config.verify_host_unreachable_escalate_after_secs
        )
        self._low_disk_escalate_after_secs = config.verify_host_low_disk_escalate_after_secs
        self._power_gate = HostPowerGate(BatteryPolicy.of(config.verify_host_battery))

    # ── the live roster: a config reload's host plan (task 11735) ────────

    def apply_host_plan(
        self, plan: HostPlan, *, build_runner: Callable[[VerifyRunnerConfig], Any],
    ) -> None:
        """Apply a config reload's host *plan* to the merge lane: admit, undrain, retire, retune.

        The lane's half of plans/verify-host-roster-and-rented-trial-prd.md
        §6.3.  Synchronous, so no acquire runs between plan and apply.  An
        admitted host gets a FREE slot benched in class 'admission'; the next
        reprobe sweep readmits it once ensure-gate passes and it probes clean.
        A retired host leaves at once unless a lease holds it, else it drains
        and leaves when that lease is released.  Refused and unchanged names
        are not touched.  With no allocator built it applies nothing: the
        build reads the reloaded config.
        """
        allocator = self._host_allocator()
        if allocator is None:
            logger.info('host plan not applied to the merge lane: no host allocator is built yet')
            return
        for change in plan.changes:
            self._apply_host_change(allocator, change, build_runner)

    def _apply_host_change(
        self, allocator: HostAllocator, change: HostChange,
        build_runner: Callable[[VerifyRunnerConfig], Any],
    ) -> None:
        match change.action:
            case 'admit':
                self._admit_host(allocator, change, build_runner)
            case 'undrain':
                self._undrain_host(allocator, change.name)
            case 'retire':
                self._retire_host(allocator, change.name)
            case 'retune':
                self._emit_host_event(
                    EventType.verify_host_retuned, change.name,
                    changed_fields=list(change.changed_fields),
                )

    def _admit_host(
        self, allocator: HostAllocator, change: HostChange,
        build_runner: Callable[[VerifyRunnerConfig], Any],
    ) -> None:
        assert change.entry is not None, 'an admit change always carries the entry it admits'
        allocator.admit(build_runner(change.entry))
        self._emit_host_event(EventType.verify_host_admitted, change.name, action='admit')
        self.quarantine_unreachable(
            change.name,
            'admitted by a config reload: benched until ensure-gate passes and it probes clean',
            self._clock.now(), kind='admission',
        )

    def _undrain_host(self, allocator: HostAllocator, name: str) -> None:
        if allocator.undrain(name):
            self._draining_since.pop(name, None)
            self._emit_host_event(EventType.verify_host_admitted, name, action='undrain')

    def _retire_host(self, allocator: HostAllocator, name: str) -> None:
        now = self._clock.now()
        if allocator.retire(name) == 'draining':
            self._draining_since[name] = now
            self._emit_host_event(EventType.verify_host_retiring, name)
            logger.info('verify host %r retiring: it leaves when its running verify releases it', name)

    def _forget_dropped_host(self, runner: Any, parked_at_retire: bool) -> None:
        """The allocator's ``on_dropped`` hook: forget every lane record of *runner*'s host and close its alarms.

        A dropped host is no longer managed, so its tracker entry, divergence
        bench, unproven date, skew count, floor-0 disk probe, still-down throttle and gate-reaper
        track would describe nothing; it leaves the shared quarantine set too.
        Its open bench and gate-reaper alarms are resolved on evidence ``host_retired``.
        One fact outlives it: a request whose cancel failed may still run there,
        so the host, enabled again, takes no verify until that request has ended.
        """
        name = runner.name
        if parked_at_retire and runner.cancelled_request_id is not None:
            self._unresolved_cancels[name] = runner.cancelled_request_id
        since = self._draining_since.pop(name, None)
        self._runner_unavailable.pop(name, None)
        self._unproven_since.pop(name, None)
        self._reprobe_last_info.pop(name, None)
        self._divergence_benched.pop(name, None)
        self._runner_quarantine.discard(name)
        for key in [key for key in self._skew_benches if key[0] == name]:
            del self._skew_benches[key]
        self._disk_probes_without_a_floor -= {
            key for key in self._disk_probes_without_a_floor if key[0] == name
        }
        self._gate_reaper_watch.forget(name)
        self._emit_host_event(
            EventType.verify_host_retired, name,
            drained_secs=0.0 if since is None else max(0.0, self._clock.now() - since),
            parked_at_retire=parked_at_retire,
            resolved_alarms=self._resolve_alarms_on_retire(name),
        )

    def _resolve_alarms_on_retire(self, name: str) -> int | None:
        """How many of *name*'s bench alarms were resolved; None when the queue failed.

        The drop runs inside the allocator's release paths, so a queue fault is
        logged here and never raised into them.
        """
        try:
            return resolve_bench_alarms_on_retire(
                self._escalation_queue(), name,
                other_sentinels=(low_disk_sentinel(name), gate_reaper_stale_sentinel(name)),
            )
        except Exception:
            logger.exception('could not resolve the bench alarms of retired verify host %r', name)
            return None

    def draining_hosts(self) -> frozenset[str]:
        """The hosts retired while a lease held them, still waiting for it to be released."""
        allocator = self._host_allocator()
        return frozenset() if allocator is None else allocator.draining_hosts()

    def _emit_host_event(self, event_type: EventType, host: str, **data: Any) -> None:
        event_store = self._event_store()
        if event_store is not None:
            event_store.emit(event_type, data={'host': host, **data})

    def _ignores_bench(self, host: str, reason: str) -> bool:
        """Whether a bench of *host* is refused: it is draining, or a built allocator does not manage it.

        Such a bench would describe a host leaving, or no longer in, the pool,
        so it records nothing and emits ``verify_host_bench_ignored``.  With no
        allocator built every bench is recorded, so the build can adopt it.
        """
        membership = self._unbenchable_membership(host)
        if membership is None:
            return False
        logger.info('bench of verify host %r ignored, it is %s: %s', host, membership, reason)
        self._emit_host_event(
            EventType.verify_host_bench_ignored, host, membership=membership, reason=reason,
        )
        return True

    def _unbenchable_membership(self, host: str) -> Literal['draining', 'unmanaged'] | None:
        allocator = self._host_allocator()
        if allocator is None:
            return None
        if allocator.is_draining(host):
            return 'draining'
        return 'unmanaged' if allocator.remote_runner(host) is None else None

    # ── reads ────────────────────────────────────────────────────────────

    def _host_allocator(self) -> HostAllocator | None:
        """The worker's live allocator when it is a real HostAllocator, else None.

        The one home of the type gate every allocator read in this class goes
        through.  It is a TYPE check, not a defensive fail-soft: the worker
        only ever builds a real HostAllocator, so in production this is None
        only before one is built.  It exists because tests place ``MagicMock``
        doubles in the worker's ``_host_allocator``; those answer every
        attribute, so duck typing would let them crash or inject garbage.
        """
        allocator = self._allocator()
        return allocator if isinstance(allocator, HostAllocator) else None

    def _health_probe(self, host: str) -> SshHealthProbe | None:
        """The health probe of the RemoteRunner the live allocator holds for *host*, else None."""
        allocator = self._host_allocator()
        return allocator.health_probe(host) if allocator is not None else None

    def is_quarantined(self, name: str) -> bool:
        """Whether *name* is out of the verify pool, for any reason."""
        return name in self._runner_quarantine

    def quarantined_hosts(self) -> frozenset[str]:
        """Every host out of the verify pool, for any reason."""
        return frozenset(self._runner_quarantine)

    def unavailability(self, name: str) -> _HostUnavailability | None:
        """A copy of *name*'s open RunnerUnavailable episode, or None when it has none."""
        entry = self._runner_unavailable.get(name)
        return None if entry is None else copy.copy(entry)

    def unavailable_hosts(self) -> frozenset[str]:
        """Every host with an open RunnerUnavailable episode."""
        return frozenset(self._runner_unavailable)

    # ── per-host RunnerUnavailable tracker (tasks 1795, 6565) ────────────

    def _record_runner_unavailable(
        self, host: str, reason: str, now: float, *,
        kind: BenchKind = 'transport', identity: GateIdentityPair | None = None,
    ) -> bool:
        """Record one RunnerUnavailable of *kind* for *host* and return whether to escalate.

        Creates a new ``_HostUnavailability`` entry on the first call, then
        increments ``streak`` on each subsequent call.  ``first_unavailable_at``
        is fixed to the first-call timestamp so duration can be computed later.

        The entry's kind, reason and identity are set iff :func:`replaces_bench`
        says *kind* replaces the entry's kind (design D6's no-downgrade rule).
        A *kind* that so opens a bench of another :func:`quarantine_class` may
        make it sticky: a 'skew' one counts toward the host's sticky bound
        (:meth:`_open_skew_bench`), and see :meth:`_open_disk_bench`.

        Returns whether the caller should alarm (:meth:`_alarm_due`): the entry's
        :meth:`_HostUnavailability.alarm_due` against this lane's streak and
        time thresholds, the same predicate the reprobe sweep re-asserts
        (task 5290).  The alarm helpers' ``has_open_l1`` dedup prevents
        re-submitting.
        """
        entry = self._runner_unavailable.setdefault(
            host, _HostUnavailability(streak=0, first_unavailable_at=now, reason=reason),
        )
        entry.streak += 1
        if replaces_bench(kind, entry.kind):
            if quarantine_class(kind) != quarantine_class(entry.kind):
                self._open_bench_class(host, entry, quarantine_class(kind))
            entry.kind, entry.reason, entry.identity = kind, reason, identity
        return self._alarm_due(entry, now)

    def _open_bench_class(
        self, host: str, entry: _HostUnavailability, bench_class: QuarantineClass,
    ) -> None:
        if bench_class == 'skew':
            self._open_skew_bench(host, entry)
        elif bench_class == 'disk':
            self._open_disk_bench(host, entry)

    def _alarm_due(self, entry: _HostUnavailability, now: float) -> bool:
        """Whether *entry*'s bench warrants an open L1 now, on this lane's thresholds.

        The streak ladder is the unreachable one; the time threshold is the
        low-disk knob for a 'disk' bench and the unreachable seconds otherwise.
        """
        after_secs = (
            self._low_disk_escalate_after_secs if quarantine_class(entry.kind) == 'disk'
            else self._unreachable_escalate_after_secs
        )
        return entry.alarm_due(
            now, after_n=self._unreachable_escalate_after_n, after_secs=after_secs,
        )

    def _open_skew_bench(self, host: str, entry: _HostUnavailability) -> None:
        """Count a new skew bench of *host* on this deployed sha; the second is sticky.

        Every bench after the first follows a passing probe (a readmit is what
        closed the previous one), so the second bench means the cause survives
        a passing probe: re-admitting again would only spend another verify
        (design D6).  A failing reprobe opens no bench and so never counts.
        """
        key = (host, self._deployed_code_sha())
        self._skew_benches[key] = self._skew_benches.get(key, 0) + 1
        entry.sticky = self._skew_benches[key] >= 2

    def _open_disk_bench(self, host: str, entry: _HostUnavailability) -> None:
        """Make a new disk bench of *host* sticky if it passed a floor-0 disk probe on this deployed sha.

        With no floor the disk reprobe measures nothing and re-admits on its
        first reading, so a host whose disk really is full, benched for a
        disk-full red, would come back at the next sweep, spend one more
        remote verify and be benched again, with no L1 ever due (task 7038).
        The disk bench that follows such a readmission means the cause
        survived it: like the second skew bench (design D6) it is not re-probed,
        files its L1 at once, and waits for an operator clear or a restart.
        With a floor the reprobe is a measurement, so a repeat bench is not sticky.
        """
        entry.sticky = (host, self._deployed_code_sha()) in self._disk_probes_without_a_floor

    def _record_runner_recovered(self, host: str) -> None:
        """Clear the unavailability tracker entry for *host* (idempotent).

        After this call, a subsequent ``_record_runner_unavailable`` starts a
        fresh episode with ``streak=1`` and a new ``first_unavailable_at``.

        The reprobe sweep's still-unreachable rate-limit state is popped in
        lockstep (task 3043 amend), so the next downtime episode for this host
        logs its first sweeps at INFO again instead of inheriting the previous
        episode's throttle.
        """
        self._runner_unavailable.pop(host, None)
        self._reprobe_last_info.pop(host, None)

    def _local_host_name(self) -> str:
        """Name of the local (trust-anchor) host, per the allocator when present.

        Reads :attr:`HostAllocator.local_name` (O(1)) rather than scanning
        ``host_states()`` for the ``is_local`` flag, which materialised one
        dict per host on every call (task 3043 amend).
        """
        allocator = self._host_allocator()
        return 'local' if allocator is None else allocator.local_name

    def quarantine_unreachable(
        self, host: str, reason: str, now: float, *,
        kind: BenchKind = 'transport', identity: GateIdentityPair | None = None,
    ) -> None:
        """Quarantine *host* for a bench of *kind* AND record it (tasks 3043, 6565, 9050).

        The ONE chokepoint every RunnerUnavailable bench goes through, so the
        design-D6 policy (:func:`quarantine_class`, :func:`escalation_policy`,
        no downgrade, the sticky bound) is applied in one place; a skew-class
        bench that takes effect also emits ``verify_host_skew``.  A host already benched for
        verdict divergence opens no episode, since only an operator clear may
        bring it back; it is still (re)added to the shared set, so it is out of
        the pool whatever another writer of that set did meanwhile.

        INV-A — **a host is never removed from the acquirable pool for an
        unreachability reason without a ``_runner_unavailable`` entry.**
        The reprobe sweep (:meth:`sweep`) can only re-adopt hosts it can see in
        that tracker, so a quarantine without a record is a permanent strand:
        the host stops being dispatched to and nothing can ever re-probe it,
        until an orchestrator restart rebuilds the allocator.

        Recovery from task 1795 was gated on a fragile *conjunction* — a host
        was re-adoptable only if it was in BOTH the shared quarantine set and
        the tracker — which three real paths violate: an orphaned verify task
        whose ``RunnerUnavailable`` escapes after the outer coroutine was
        cancelled, a ``cancel_and_release`` that leaves the slot PARKED against
        a down host, and any future quarantine site that forgets to record.
        Funnelling every RU-class quarantine through this ONE method makes the
        invariant checkable by reading a single function instead of auditing N
        call sites for a two-piece state update.

        Order: quarantine first (so ``acquire_remote`` stops handing the host
        out immediately — ``_runner_quarantine`` is shared BY REFERENCE with the
        allocator, so this needs no allocator rebuild and no restart), then
        record, then alarm.  Streak / ``first_unavailable_at`` / reason
        semantics are DELEGATED to :meth:`_record_runner_unavailable` so they
        are identical across this path and the existing RUNNER_UNAVAILABLE
        finalize path, and the L1 alarm keeps the existing
        ``has_open_l1`` dedup (at most one open alarm per host at a time).

        Local is a no-op *for state*: it is the trust anchor, is never
        quarantined, and has no remote to probe for recovery.  It is NOT a
        silent no-op (task 3043 amend): the previous RUNNER_UNAVAILABLE
        finalize path recorded a local lease unconditionally, so returning
        without a word here would make "the trust anchor reported itself
        unavailable" vanish entirely — the silent degradation this repo's
        loud-over-silent norm and the no-silent-fail-soft design invariant
        rule out.  A WARNING keeps the event greppable while preserving the
        never-quarantine-local rule.  None-safe throughout — with no allocator
        the tracker entry is still written, so recovery remains possible once
        one exists.
        """
        if host == self._local_host_name():
            logger.warning(
                'RU-class quarantine requested for the LOCAL trust-anchor host %r '
                '(reason: %s) — ignoring; local is never quarantined',
                host, reason,
            )
            return
        if self._ignores_bench(host, reason):
            return

        self._runner_quarantine.add(host)
        if host in self._divergence_benched:
            logger.info(
                'RU-class bench of %r (%s): already benched for verdict divergence; '
                'no unreachability episode opened', host, reason,
            )
            return

        _should_escalate = self._record_runner_unavailable(
            host, reason, now, kind=kind, identity=identity,
        )
        entry = self._runner_unavailable[host]
        if quarantine_class(kind) == quarantine_class(entry.kind) == 'skew':
            self._emit_skew_bench(host, entry)
        if _should_escalate:
            self._alarm_host(host, entry, now - entry.first_unavailable_at)

    def bench(self, name: str, exc: RunnerUnavailable) -> None:
        """Bench remote *name* for *exc*, by its kind: the ``on_unavailable`` sink.

        Pools, drift checks and the train fallback hand a RunnerUnavailable
        here; it goes through :meth:`quarantine_unreachable`.
        """
        self.quarantine_unreachable(
            name, str(exc), self._clock.now(), kind=exc.kind, identity=exc.identity,
        )

    def quarantine_divergent(self, name: str, reason: str) -> None:
        """Take *name* out of the pool for a verdict divergence: the cross-check's sink.

        The land-time cross-check calls it when a remote's verdict disagrees
        with the local trust anchor's.  It stores the bench and closes any
        open RU, skew or power episode (the host answered with a verdict), so
        the reprobe sweep never re-admits the host on mere reachability
        (Invariant 5): only an operator :meth:`clear` lifts it.

        The bench records *reason* and this clock's time (task 7267), which
        the host's snapshot row and the clear's result show.  A host's first
        recorded bench wins; a host held from an injected set, which has no
        reason, takes the first real one.  A host that is draining, or that a
        built allocator does not manage, is not benched (:meth:`_ignores_bench`).
        """
        if self._ignores_bench(name, reason):
            return
        self._runner_quarantine.add(name)
        if self._divergence_benched.get(name) is None:
            self._divergence_benched[name] = _DivergenceBench(
                reason=reason, benched_at=self._clock.now(),
            )
        if name in self._runner_unavailable:
            self._record_runner_recovered(name)
            logger.info('verdict divergence on %r closed its open unavailability episode', name)

    def _deployed_code_sha(self) -> str | None:
        return self._deployed_sha.sha if self._deployed_sha is not None else None

    def _emit_skew_bench(self, host: str, entry: _HostUnavailability) -> None:
        event_store = self._event_store()
        if event_store is None:
            return
        event_store.emit(EventType.verify_host_skew, data={
            'host': host, 'kind': entry.kind, 'reason': entry.reason,
            'sticky': entry.sticky, 'code_sha': self._deployed_code_sha(),
            'identity': entry.identity.to_wire() if entry.identity is not None else None,
        })

    def _alarm_host(self, host: str, entry: _HostUnavailability, duration_s: float) -> None:
        """File the dedup'd L1 for *host*'s bench, in its quarantine class's category."""
        bench_class = quarantine_class(entry.kind)
        if bench_class == 'admission':
            _alarm_verify_host_not_admitted(
                self._escalation_queue(), host, entry,
                probe=self._health_probe(host), duration_s=duration_s, event_store=self._event_store(),
            )
            return
        if bench_class == 'skew':
            _alarm_verify_host_skew(
                self._escalation_queue(), host, entry,
                code_sha=self._deployed_code_sha(), duration_s=duration_s,
            )
            return
        if bench_class == 'disk':
            alarm_verify_host_low_disk(
                self._escalation_queue(), host, entry,
                probe=self._health_probe(host), duration_s=duration_s,
            )
            return
        _alarm_verify_host_unreachable(
            self._escalation_queue(),
            host,
            entry.reason,
            streak=entry.streak,
            duration_s=duration_s,
            probe=self._health_probe(host),
            event_store=self._event_store(),
        )

    def host_states(self, now: float) -> list[dict]:
        """Per-host slot state + quarantine classification for the worker's ``snapshot()``.

        One dict per host the allocator manages, in allocator order (local
        first), then one per **orphan** RU-tracked host (see below), each with
        a **uniform schema** — every key always present, ``None`` where not
        applicable::

            {name, is_local, slot_state, quarantined, quarantine_class,
             unavailable_since, unavailable_secs, streak, reason,
             kind, sticky, identity, task_held_by, membership, draining_since,
             task_slots}

        *now* is the snapshot's own clock (``time.time()``), passed in so
        ``unavailable_secs`` is measured against the same instant as every
        other relative age in the snapshot (``entries[].age_secs``,
        ``verify_in_progress.age_secs``) rather than against a second,
        slightly-later read of the wall clock.

        The allocator owns slot state and quarantine membership
        (:meth:`~orchestrator.verify_runner.HostAllocator.host_states`); the
        RunnerUnavailable streak tracker is owned here, so the RU enrichment
        is applied here rather than pushed down into the allocator.

        Notes
        -----
        - ``quarantine_class`` of a quarantined host is
          :meth:`_quarantine_class_of`: ``'divergence'`` for a host benched
          for verdict divergence (stored reason) or quarantined untracked,
          cleared only by an operator; else the tracked entry's
          :func:`quarantine_class` — ``'ru'`` (re-probed by ``ssh true``),
          ``'skew'`` (re-probed by ensure-gate, task 6565), ``'power'``
          (readmitted once its battery recharges, task 9050), ``'disk'``
          (re-probed by ``orchestrator host-disk``, task 7038) or
          ``'admission'`` (admitted by a config reload, re-probed by
          ensure-gate and ``probe_clean``, task 11735).  A divergence
          bench never has a tracker entry, the predicate the reprobe sweep
          loops on, and :meth:`probe_host` dispatches on the same function,
          so this snapshot and the reprobe can never disagree.  ``kind``, ``sticky``
          and ``identity`` (``GateIdentityPair.to_wire()``) come from the
          entry too, so a skew bench shows both gate identities.
        - A ``'divergence'`` row's ``reason``, ``unavailable_since`` and
          ``unavailable_secs`` come from its stored bench (task 7267,
          :meth:`_bench_wire`).  They are None for a host held from an
          injected set, and for a set member benched outside this class
          (``HostAllocator.quarantine_and_release``).
        - ``unavailable_since`` / ``unavailable_secs`` / ``streak`` / ``reason``
          are populated whenever the host is RU-tracked, **independent of
          quarantine**, so a host accumulating failures below the quarantine
          threshold is visible too.  ``unavailable_since`` is the absolute
          epoch (for cross-log correlation); ``unavailable_secs`` is the
          derived *relative* downtime — ``max(0.0, now - first_unavailable_at)``
          — which is the operationally interesting form ("how long has this
          host been down") and matches how every other time-valued field in
          the snapshot is expressed.  Clamped at 0 so a clock step backwards
          cannot surface a negative duration.
        - ``membership`` is the allocator's ``'active'`` or ``'draining'``
          (task 11735), None for an orphan; ``draining_since`` is when a
          draining host was retired, else None; ``task_slots`` is the
          harness's reading of the host's task-verify turns, else None.
        - **Orphan RU entries.** A bench recorded before the allocator is
          built is kept for a host the build leaves out (a bench after the
          build of an unmanaged name is ignored, and a dropped host's entry
          is forgotten), so it can keep a live RU streak that no allocator
          slot corresponds to.  Those names are
          appended after the managed hosts with ``slot_state=None``
          (``None`` = "not allocator-managed", keeping the non-null slot
          vocabulary exactly :data:`~orchestrator.verify_runner._SLOT_WIRE`)
          and ``is_local=False``, so an orphaned streak is never invisible —
          that blind spot is the same class of gap this block exists to close.
          Quarantine membership for them is read via
          :meth:`~orchestrator.verify_runner.HostAllocator.is_quarantined`,
          which answers from the shared-by-reference quarantine set and so
          works for names the allocator does not manage —
          :meth:`~orchestrator.verify_runner.HostAllocator.host_states` cannot
          answer it, since an orphan has no slot to report.  Consequence:
          ``len(hosts)`` equals ``occupancy.hosts_total`` **plus** the number
          of orphan entries; with no orphans (the steady state) the two agree.
        - An allocator that is not a HostAllocator reads as none
          (:meth:`_host_allocator`).
        - ``[]`` therefore also means the allocator is not built yet: neither
          ``SpeculativeMergeWorker.ensure_host_allocator`` (its docstring says
          when the harness calls it) nor a dispatched merge verify has built
          it.  Deliberately NOT a fabricated ``local`` entry — an absent
          allocator is a distinct fact from an idle one.
        - ``task_held_by`` is the harness's task-hold reading for the host
          (``'task:<id>[,task:<id>]'``), else None.  It is independent of
          ``slot_state``: a task turn on a remote host takes no merge slot
          (task 6670, hosts are symmetric).
        """
        allocator = self._host_allocator()
        if allocator is None:
            return []
        holders = self._host_holder_reader() if self._host_holder_reader is not None else {}
        task_slots = (
            self._host_task_slots_reader() if self._host_task_slots_reader is not None else {}
        )

        def _entry(name: str, *, is_local: bool, slot_state: str | None,
                   quarantined: bool, membership: str | None) -> dict:
            return {
                'name': name,
                'is_local': is_local,
                'slot_state': slot_state,
                'quarantined': quarantined,
                'quarantine_class': self._quarantine_class_of(name, benched=quarantined),
                **self._bench_wire(name, now),
                'task_held_by': holders.get(name),
                'membership': membership,
                'draining_since': self._draining_since.get(name),
                'task_slots': task_slots.get(name),
            }

        out: list[dict] = [
            _entry(
                st['name'],
                is_local=st['is_local'],
                slot_state=st['slot_state'],
                quarantined=bool(st['quarantined']),
                membership=st['membership'],
            )
            for st in allocator.host_states()
        ]
        # Orphan RU entries: RU-tracked hosts with no allocator slot. Appended
        # after the managed hosts so the allocator's own ordering (local first,
        # then remotes in declaration order) is untouched; sorted for a stable
        # snapshot across calls.
        _managed = {h['name'] for h in out}
        for _orphan in sorted(set(self._runner_unavailable) - _managed):
            out.append(_entry(
                _orphan,
                is_local=False,
                slot_state=None,
                quarantined=allocator.is_quarantined(_orphan),
                membership=None,
            ))
        return out

    def _bench_wire(self, name: str, now: float) -> Mapping[str, Any]:
        """*name*'s bench fields of the ``hosts`` block: one home for host_states and clear.

        A stored divergence bench first, matching :meth:`_quarantine_class_of`'s
        precedence; else the tracker entry; else :data:`UNTRACKED_HOST_WIRE`.
        """
        divergence = self._divergence_benched.get(name)
        if divergence is not None:
            return divergence.to_wire(now)
        entry = self._runner_unavailable.get(name)
        if entry is not None:
            return entry.to_wire(now)
        return UNTRACKED_HOST_WIRE

    def note_verdict(self, name: str) -> None:
        """Host *name* ran a verify to a verdict, so its next bench is dated afresh."""
        self._unproven_since.pop(name, None)

    def _outage_since(self, name: str) -> float | None:
        """When benched *name* was first benched since it last gave a verdict; None when this lane has no date.

        That is the open bench's start, or an earlier bench's when *name* was
        re-admitted since and lost the pool again before giving a verdict:
        else a host that answers every probe and loses every verify would
        never age past ``local_last_resort``'s grace.
        """
        benched_at = self._bench_wire(name, self._clock.now())['unavailable_since']
        return self._unproven_since.get(name, benched_at)

    def _quarantine_class_of(self, name: str, *, benched: bool) -> str | None:
        """*name*'s quarantine class: the one home of the snapshot's and the clear's reading.

        *benched* says whether the host is out of the pool for any reason: the
        snapshot passes the allocator's quarantine flag, the clear also counts
        a tracked host that is not in the set (a PARKED strand, say), which
        then reads as its tracked entry's class.
        """
        if not benched:
            return None
        entry = self._runner_unavailable.get(name)
        if name in self._divergence_benched or entry is None:
            return 'divergence'
        return quarantine_class(entry.kind)

    # ── the reprobe sweep ────────────────────────────────────────────────

    async def sweep(self, now: float) -> None:
        """One reprobe sweep: the worker's reprobe loop runs it every reprobe interval.

        Four steps: :meth:`_bench_low_battery_hosts`, the battery watch, first;
        the tracker-driven :meth:`_reprobe_quarantined_hosts` next, which
        skips the hosts the watch has just benched (their battery was read a
        moment ago), then :meth:`_reprobe_untracked_parked_slots`, the
        backstop for PARKED hosts with no tracker entry, then the at-most-hourly
        :meth:`_reap_idle_gates`: it launches the gate AND ``_merge-*`` worktree
        reapers, and checks each host's gate reaper still completes its runs.

        Each step is fault-isolated: an unexpected exception is logged and
        swallowed (same pattern as the worker's heartbeat loop), so a probe
        bug can neither crash the worker nor disable the other steps.
        """
        just_benched: frozenset[str] = frozenset()
        try:
            just_benched = await self._bench_low_battery_hosts(now)
        except Exception:
            logger.exception('bench_low_battery_hosts: unexpected error in loop')
        try:
            await self._reprobe_quarantined_hosts(now, skip=just_benched)
        except Exception:
            logger.exception('reprobe_quarantined_hosts: unexpected error in loop')
        try:
            await self._reprobe_untracked_parked_slots()
        except Exception:
            logger.exception('reprobe_untracked_parked_slots: unexpected error in loop')
        try:
            await self._reap_idle_gates(self._clock.now())
        except Exception:
            logger.exception('reap_idle_gates: unexpected error in loop')

    async def _bench_low_battery_hosts(self, now: float) -> frozenset[str]:
        """Bench each admitted remote whose battery drains below the floor, as 'power' (task 9050).

        A host already benched is the reprobe's to judge.  A host the battery
        read cannot reach is left alone: the dispatch path still finds a
        transport failure as before.  An in-flight verify is never cancelled.
        The admitted hosts are read concurrently, so one slow host does not
        delay the others, and each is re-checked after its read: a host a
        dispatch benched meanwhile keeps that bench, and one retired meanwhile is
        left alone.  Returns the hosts benched.
        """
        gate = self._power_gate
        allocator = self._host_allocator()
        if gate is None or allocator is None:
            return frozenset()
        admitted = [
            (name, runner) for name in allocator.host_names
            if (runner := allocator.remote_runner(name)) is not None
            and self._is_admitted(allocator, name, runner)
        ]
        refusals = await asyncio.gather(
            *(_admission_refusal_if_reached(gate, name, runner) for name, runner in admitted),
        )
        benched: set[str] = set()
        for (name, runner), reason in zip(admitted, refusals, strict=True):
            if reason is not None and self._is_admitted(allocator, name, runner):
                self.quarantine_unreachable(name, reason, now, kind='power')
                logger.info('power watch: verify host %r benched, it takes no new verify: %s',
                            name, reason)
                benched.add(name)
        return frozenset(benched)

    def _is_admitted(self, allocator: HostAllocator, name: str, runner: Any) -> bool:
        """Whether *name* is in the pool under *runner*: neither tracked unavailable, quarantined nor draining."""
        return (
            allocator.remote_runner(name) is runner
            and name not in self._runner_unavailable and not allocator.is_quarantined(name)
            and not allocator.is_draining(name)
        )

    async def _reprobe_quarantined_hosts(
        self, now: float, *, skip: frozenset[str] = frozenset(),
    ) -> None:
        """Probe each RU-**tracked** remote host but those in *skip*, and re-engage it on recovery.

        Candidacy is **tracker-driven** (task 3043): the sweep iterates
        ``self._runner_unavailable`` and resolves a runner for each tracked
        host, rather than iterating the allocator's quarantine set and then
        requiring a tracker entry.

        Why the inversion.  The old conjunction ("in the quarantine set AND in
        the tracker") made recovery reachable only when two pieces of state
        happened to agree, and three real paths violate that agreement, each
        stranding a host permanently — non-acquirable, yet structurally
        invisible to this sweep:

        - an orphaned inner verify task whose ``RunnerUnavailable`` escapes
          after the outer coroutine was cancelled (in neither);
        - a ``cancel_and_release`` against a down host, which leaves the slot
          PARKED and non-acquirable *without* adding the host to the quarantine
          set (in neither, yet out of the pool);
        - any future quarantine site that forgets to record.

        A single positive condition ("the tracker says this host is
        unavailable, so probe it") covers **both** the RUNNER_UNAVAILABLE
        VerifyResult path and those escaping-exception / PARKED-strand paths.
        The INV-A chokepoint :meth:`quarantine_unreachable` guarantees the
        tracker entry exists for every RU-class removal from the pool.

        Per host (:meth:`_reprobe_host`):

        1. Probes via :meth:`probe_host` — ``runner.health()`` for an 'ru'
           bench, ensure-gate for a 'skew' one, none for a 'power' one; a
           sticky bench is not probed.  A passing probe then passes the
           battery gate (:meth:`_readmit_if_battery_allows`): a host still low
           is held as a 'power' bench (task 9050).
        2. **On success** (host recovered): if the slot is PARKED,
           re-admission additionally requires a clean ``probe_clean()`` —
           PARK means "the cancel RPC failed, so a stale verify may still be
           running there", and freeing the slot on mere reachability could
           double-dispatch onto a host still churning on the previous merge.
           A dirty host, or one whose runner cannot answer the probe, stays
           tracked and parked so the NEXT sweep retries it, as in
           ``HostAllocator.reprobe_parked_slots``.  Otherwise the host is
           **re-admitted** via
           ``allocator.readmit`` — which un-quarantines *and* un-PARKs; plain
           ``clear_quarantine`` cannot recover a PARKED slot, since
           ``acquire_remote`` additionally requires ``_SLOT_FREE`` — then
           :meth:`readmit_host` resets the tracker and resolves the alarms on
           the evidence the probe named.
        3. **On failure** (host still unreachable): re-asserts the alarm while
           :meth:`_HostUnavailability.alarm_due` holds (dedup'd via
           ``has_open_l1``), so a resolve issued while the host still fails its
           probe — on an occupancy read, say — is re-opened on the next sweep:
           recovery is a measurement (the probe), never a proxy (task 5290).
           Probing before alarming avoids a spurious open→immediate-resolve L1
           churn for a host that recovers in the same cycle it would have tripped
           the time-based threshold.

        **Correctness invariant (Invariant 5)**: a host quarantined for
        verdict divergence by the land-time per-land cross-check in the
        post-merge verify (task 2822 fix b) goes through
        :meth:`quarantine_divergent`, which stores the reason and closes any
        open tracker entry; :meth:`quarantine_unreachable` opens none for such
        a host.  So tracker-driven candidacy excludes it in every enrollment
        order (task 5291), and :meth:`readmit_host` refuses it on any evidence
        but an operator clear as a second line.  Clearing it on mere SSH
        reachability would bypass the verdict parity gate; it stays
        quarantined until an operator re-proves the host and clears it.

        The sweep requires a HostAllocator, read through
        :meth:`_host_allocator` like every allocator read in this class.

        The tracker is iterated as a **snapshot** because the sweep mutates it
        (``_record_runner_recovered``).  Each probe awaits, so a snapshot entry
        can close meanwhile (a verdict divergence, an operator clear); such a
        host is skipped quietly, as :meth:`_readmit_if_battery_allows` does.
        Per-host exceptions are caught so one host's failure cannot abort the
        sweep for the remaining hosts.

        **Observability.** Every decision emits exactly one single-line record
        naming the host — recovered, still-unreachable, park-safety skip,
        unresolvable-runner (WARNING), and the allocator-missing early return
        while hosts are tracked (WARNING) — so grepping the orchestrator log
        for a host name answers "did the reprobe loop consider this host, and
        what did it decide?".  That question was unanswerable during the reify
        2026-07-25 incident, whose post-mortem had to argue from the *absence*
        of dispatch attempts.  This complements task 3275's snapshot/heartbeat
        observability, which reports per-host STATE but not this sweep's
        decisions.  Deliberately **silent** when the tracker is empty: the
        healthy steady state runs every ``verify_host_reprobe_interval_s``
        (120 s) and must not become log noise.

        For the same reason the **still-unreachable** record — the only one
        that repeats for an unchanging state — is rate-limited to
        ``REPROBE_STILL_DOWN_INFO_SWEEPS`` INFO lines per episode, plus one on
        any streak change, plus one per ``REPROBE_STILL_DOWN_INFO_PERIOD_SECS``
        thereafter; suppressed sweeps drop to DEBUG rather than vanishing (task
        3043 amend).  Every other record is a TRANSITION, at most one per
        episode, and is never throttled.
        """
        allocator = self._host_allocator()
        if allocator is None:
            self._warn_tracked_hosts_cannot_recover()
            return
        for name, entry in list(self._runner_unavailable.items()):
            if name in skip or self._runner_unavailable.get(name) is not entry:
                continue
            try:
                await self._reprobe_host(allocator, name, entry, now)
            except Exception:
                logger.exception(
                    'reprobe_quarantined_hosts: unexpected error probing %r; skipping',
                    name,
                )

    def _warn_tracked_hosts_cannot_recover(self) -> None:
        # Silent when nothing is tracked, at a 120 s cadence: the allocator is
        # unbuilt only until SpeculativeMergeWorker.ensure_host_allocator (its
        # docstring says when the harness calls it) or a first merge verify
        # builds it.  Loud when hosts ARE tracked, since then the missing
        # allocator is the reason none of them can recover.
        if self._runner_unavailable:
            logger.warning(
                'reprobe: no host allocator built, but %d host(s) are tracked '
                'unavailable (%s) — none can be re-probed or re-admitted this sweep',
                len(self._runner_unavailable),
                ', '.join(sorted(self._runner_unavailable)),
            )

    async def _reprobe_host(
        self, allocator: HostAllocator, name: str, entry: _HostUnavailability, now: float,
    ) -> None:
        downtime_s = now - entry.first_unavailable_at
        runner = allocator.remote_runner(name)
        if runner is None:
            logger.warning(
                'reprobe: host %r is tracked unavailable (down %.0fs) but has '
                'no resolvable runner handle — it is stranded out of the verify '
                'pool and cannot be re-probed',
                name,
                downtime_s,
            )
            return
        # Probe first so a host that recovers in the same cycle it would
        # have tripped the time-based threshold goes directly to the
        # recovery path, avoiding a spurious open→immediate-resolve L1.
        evidence = await self.probe_host(name, runner)
        if self._runner_unavailable.get(name) is not entry:
            logger.debug(
                'reprobe: host %r left the tracker while its probe ran (retired, cleared '
                'or re-benched); dropping the probe result',
                name,
            )
            return
        if evidence is not None:
            await self._readmit_if_battery_allows(allocator, name, entry, runner, now, evidence)
        else:
            self._note_host_still_out(name, entry, now)

    async def _readmit_if_battery_allows(
        self, allocator: HostAllocator, name: str, entry: _HostUnavailability, runner: Any,
        now: float, evidence: RecoveryEvidence,
    ) -> None:
        """Readmit a host whose probe passed, unless its battery has not recharged (task 9050).

        The hysteresis every automatic readmission passes: a host back on ssh
        but still low is held as a 'power' bench with its current reading.  A
        host the battery read cannot reach stays out as it was benched, and a
        power bench's reason then says since when it is unreachable.  A bench
        the operator cleared or re-benched during the read is left as it now is.
        """
        try:
            refusal = None if self._power_gate is None else (
                await self._power_gate.readmission_refusal(name, runner)
            )
        except RunnerUnavailable as exc:
            if self._runner_unavailable.get(name) is entry:
                _note_power_read_unreached(entry, exc, now)
                self._note_host_still_out(name, entry, now)
            return
        if self._runner_unavailable.get(name) is not entry:
            return
        if refusal is None:
            held = await self._readmit_benched_host(allocator, name, entry, runner, now, evidence=evidence)
            if held is _ReadmitRefusal.CANCEL_UNRESOLVED:
                self._hold_for_unresolved_cancel(name, entry, now)
            return
        if quarantine_class(entry.kind) == 'power':
            entry.reason, entry.unreached_since = refusal, None
        else:
            self.quarantine_unreachable(name, refusal, now, kind='power')
        self._note_host_still_out(name, self._runner_unavailable[name], now)

    def _hold_for_unresolved_cancel(self, name: str, entry: _HostUnavailability, now: float) -> None:
        """Keep *name* out in class 'admission', whatever benched it, until its cancelled verify has ended."""
        refusal = _ReadmitRefusal.CANCEL_UNRESOLVED.value
        logger.info('reprobe: host %r stays benched: %s', name, refusal)
        if quarantine_class(entry.kind) == 'admission':
            entry.reason = refusal
        else:
            self.quarantine_unreachable(name, refusal, now, kind='admission')
        self._note_host_still_out(name, entry, now)

    async def probe_host(self, name: str, runner: Any) -> RecoveryEvidence | None:
        """The evidence that tracked host *name* has recovered, or None (design D6, task 5290).

        A 'power' bench issues no probe of its own and gives
        ``BATTERY_RECOVERED``: the readmission's battery read is its probe,
        opening ssh first (task 9050).  An 'ru' bench answers
        ``runner.health()`` (``ssh true``), giving ``SSH_HEALTH_PROBE``.  A 'skew' bench answers ``runner.ensure_gate()``
        — publish, build or reuse the gate, handshake — giving ``ENSURE_GATE``,
        so a host only comes back once it can run this dispatcher's gate.  A
        'disk' bench answers ``runner.disk_reading()`` (``orchestrator
        host-disk`` through the gate), giving ``HOST_DISK_PROBE`` once the host
        reads at least its floor free (task 7038).  An 'admission' bench
        answers ensure-gate like a 'skew' one, and its reason then names the
        last failure (task 11735).  A sticky bench is never probed: it
        waits for an operator clear or a restart.
        """
        entry = self._runner_unavailable[name]
        if entry.sticky:
            return None
        bench_class = quarantine_class(entry.kind)
        if bench_class == 'power':
            return RecoveryEvidence.BATTERY_RECOVERED
        if bench_class == 'ru':
            return await self._ssh_health_evidence(runner)
        if bench_class == 'disk':
            return await self._disk_evidence(name, runner)
        gate_failure = await self._gate_failure(name, runner, bench_class)
        if gate_failure is None:
            return RecoveryEvidence.ENSURE_GATE
        if quarantine_class(entry.kind) == 'admission':
            entry.reason = gate_failure
        return None

    async def _gate_failure(self, name: str, runner: Any, bench_class: str) -> str | None:
        """Why ensure-gate does not pass on *name*, or None when it passes."""
        try:
            await runner.ensure_gate(event_store=self._event_store())
        except RunnerUnavailable as exc:
            logger.info('reprobe: ensure-gate for %s-benched host %r failed (%s): %s',
                        bench_class, name, exc.kind, exc)
            return f'ensure-gate does not pass there ({exc.kind}): {exc}'
        return None

    async def _unresolved_cancel_has_ended(self, name: str, runner: Any) -> bool:
        request_id = self._unresolved_cancels.get(name)
        if request_id is None:
            return True
        if not await runner.request_has_ended(request_id):
            return False
        if self._unresolved_cancels.get(name) == request_id:
            del self._unresolved_cancels[name]
        return True

    @staticmethod
    async def _ssh_health_evidence(runner: Any) -> RecoveryEvidence | None:
        return RecoveryEvidence.SSH_HEALTH_PROBE if await runner.health() else None

    async def _disk_evidence(self, name: str, runner: Any) -> RecoveryEvidence | None:
        """``HOST_DISK_PROBE`` once *name* reads at least its floor free, else None.

        A pass on a floor-0 reading is remembered for :meth:`_open_disk_bench`.
        A probe that gets no reading asks ``runner.health()`` (``ssh true``)
        whether the host is reachable at all; when it is not, the bench's
        reason says since when (:func:`_note_probe_unreached`), so its L1 does
        not blame the disk alone.  A later reading puts that reading in the
        reason instead.  The bench stays in the 'disk' class either way: the
        host must still read its floor to come back.
        """
        reading = await runner.disk_reading()
        if reading is not None and not reading.below_floor:
            if reading.floor_bytes == 0:
                self._disk_probes_without_a_floor.add((name, self._deployed_code_sha()))
            return RecoveryEvidence.HOST_DISK_PROBE
        if reading is None and not await runner.health():
            self._note_disk_probe_unreached(name)
        elif reading is not None:
            self._note_disk_probe_reached(name, reading)
        logger.info(
            'reprobe: disk-benched host %r is still below its floor: %s',
            name, 'no reading' if reading is None else reading.describe(),
        )
        return None

    def _disk_entry(self, name: str) -> _HostUnavailability | None:
        """*name*'s tracker entry if it is still a disk bench after the probe's awaits, else None."""
        entry = self._runner_unavailable.get(name)
        return entry if entry is not None and quarantine_class(entry.kind) == 'disk' else None

    def _note_disk_probe_unreached(self, name: str) -> None:
        entry = self._disk_entry(name)
        if entry is not None:
            _note_probe_unreached(
                entry, 'the disk probe got no reading and `ssh true` failed', self._clock.now(),
                last='before that',
            )

    def _note_disk_probe_reached(self, name: str, reading: HostDiskReading) -> None:
        entry = self._disk_entry(name)
        if entry is not None and entry.unreached_since is not None:
            entry.reason = f'{name!r} is below its disk floor: {reading.describe()}'
            entry.unreached_since = None

    async def _readmit_benched_host(
        self, allocator: HostAllocator, name: str, entry: _HostUnavailability | None, runner: Any,
        now: float, *, evidence: RecoveryEvidence,
    ) -> _ReadmitRefusal | None:
        """Re-admit *name* on *evidence* unless a verify whose cancel failed may still run there.

        The one readmission of the sweep and of the operator clear, for every
        bench class.  Such a verify is either this slot's (it is PARKED, and
        freed only on a clean ``probe_clean()``) or one from before the host
        was retired.  *entry* is the bench the caller judged, None for a
        divergence bench: a bench that changed since is left alone.
        Returns why the host was not re-admitted, or None when it was.
        """
        _was_parked = allocator.is_parked(name)
        _probed_epoch = allocator.park_epoch(name)
        downtime_s = now - entry.first_unavailable_at if entry is not None else 0.0
        if _was_parked and not await self._parked_slot_is_clean(name, runner, downtime_s):
            return _ReadmitRefusal.PARKED
        cancel_has_ended = await self._unresolved_cancel_has_ended(name, runner)
        if self._runner_unavailable.get(name) is not entry:
            return _ReadmitRefusal.BENCH_CHANGED
        if not cancel_has_ended:
            return _ReadmitRefusal.CANCEL_UNRESOLVED
        if not self.readmit_host(name, now=now, evidence=evidence, expect_epoch=_probed_epoch):
            return _ReadmitRefusal.SLOT_CHANGED
        logger.info(
            'reprobe: host %r recovered after %.0fs down — re-admitted to '
            'the verify pool (slot un-PARKed: %s)',
            name,
            downtime_s,
            _was_parked,
        )
        return None

    async def _parked_slot_is_clean(self, name: str, runner: Any, downtime_s: float) -> bool:
        if await runner.probe_clean():
            return True
        logger.info(
            'reprobe: host %r is reachable again after %.0fs but its '
            'slot stays PARKED pending a clean probe (a stale verify '
            'may still be running there); retrying next sweep',
            name,
            downtime_s,
        )
        return False

    def _note_host_still_out(self, name: str, entry: _HostUnavailability, now: float) -> None:
        """Log a failed reprobe (rate-limited) and re-assert the alarm while it is due."""
        downtime_s = now - entry.first_unavailable_at
        # Rate-limited (task 3043 amend): this is the one record that repeats
        # forever for a permanently-gone host.  INFO for the first
        # REPROBE_STILL_DOWN_INFO_SWEEPS sweeps of an episode, INFO on any
        # CHANGE (a new streak), then at most one INFO per
        # REPROBE_STILL_DOWN_INFO_PERIOD_SECS.  Suppressed sweeps log at DEBUG.
        _last_at, _last_streak, _sweeps = self._reprobe_last_info.get(
            name, (None, None, 0)
        )
        _at_info = (
            _last_at is None
            or _sweeps < self.REPROBE_STILL_DOWN_INFO_SWEEPS
            or entry.streak != _last_streak
            or (now - _last_at) >= self.REPROBE_STILL_DOWN_INFO_PERIOD_SECS
        )
        logger.log(
            logging.INFO if _at_info else logging.DEBUG,
            'reprobe: host %r still unavailable (%s%s) after %.0fs down '
            '(streak=%d) — staying out of the verify pool',
            name,
            quarantine_class(entry.kind),
            ', sticky' if entry.sticky else '',
            downtime_s,
            entry.streak,
        )
        self._reprobe_last_info[name] = (
            now if _at_info else (_last_at if _last_at is not None else now),
            entry.streak,
            _sweeps + 1,
        )
        if self._alarm_due(entry, now):
            self._alarm_host(name, entry, downtime_s)

    def readmit_host(
        self, name: str, *, now: float, evidence: RecoveryEvidence,
        expect_epoch: int | None = None,
    ) -> bool:
        """Return remote *name* to the verify pool and close its bench: THE readmit.

        Un-quarantines and un-PARKs it (``allocator.readmit``, refused when the
        park episode moved past *expect_epoch*), drops its tracker entry, and
        resolves its pending unreachability, skew and low-disk alarms on the
        named *evidence* (task 5290).  The reprobe sweep calls
        it after a passing :meth:`probe_host`, and keeps the per-(host, sha)
        skew count that makes the next skew bench sticky;
        :meth:`clear` (the operator clear) calls it without a
        probe and then resets that count, as a restart does.  The host's first
        date out of the pool outlives the readmission until :meth:`note_verdict`.  A readmission
        then calls the harness's ``on_host_readmitted`` hook, fault-isolated,
        so the task pool re-offers the host (task 6670).  A verdict-divergence
        bench is readmitted only on ``OPERATOR_CLEAR`` evidence (task 5291),
        and the readmission drops its stored reason and time with it (task 7267).
        Returns whether the host was re-admitted.
        """
        if name in self._divergence_benched and evidence is not RecoveryEvidence.OPERATOR_CLEAR:
            logger.warning(
                'readmit of %r on %s refused: it is benched for verdict divergence, '
                'which only an operator clear lifts', name, evidence,
            )
            return False
        allocator = self._host_allocator()
        if allocator is None or not allocator.readmit(name, expect_epoch=expect_epoch):
            return False
        self._divergence_benched.pop(name, None)
        entry = self._runner_unavailable.get(name)
        since = now if entry is None else entry.first_unavailable_at
        self._unproven_since.setdefault(name, since)
        downtime_s = now - since
        self._record_runner_recovered(name)
        _clear_verify_host_unreachable(
            self._escalation_queue(), self._event_store(), name,
            downtime_s=downtime_s, evidence=evidence,
        )
        _clear_verify_host_skew(
            self._escalation_queue(), self._event_store(), name,
            downtime_s=downtime_s, evidence=evidence,
        )
        clear_verify_host_low_disk(
            self._escalation_queue(), self._event_store(), name,
            downtime_s=downtime_s, evidence=evidence,
        )
        self._notify_host_readmitted(name)
        return True

    def _notify_host_readmitted(self, name: str) -> None:
        """Tell the harness *name* is back; a task-pool fault never undoes the readmission."""
        if self._on_host_readmitted is None:
            return
        try:
            self._on_host_readmitted(name)
        except Exception:
            logger.exception(
                'on_host_readmitted hook raised for re-admitted verify host %r; '
                'the merge-lane readmission stands', name,
            )

    async def clear(self, name: str) -> dict[str, Any]:
        """The operator clear (escalation tool ``clear_verify_host_quarantine``).

        Re-admits remote *name* whatever benched it — an 'ru', 'skew',
        'power' or 'disk' bench, sticky or not, or a verdict-divergence
        quarantine — without probing its health, disk or battery (so a host still
        draining below the floor is benched again by the next sweep's battery
        watch).  Whatever the class, it is refused while a verify whose cancel
        failed may still run there (:meth:`_readmit_benched_host`), so retiring
        and re-enabling a host is no way round that probe.  An 'admission' bench
        also needs ensure-gate to pass.  Like a restart, a clear resets the
        host's skew count, so its next skew bench is a first one again
        (design D6: sticky lasts until a restart or an operator clear), and
        its next bench is dated afresh.

        Returns ``{host, cleared, quarantine_class, was_sticky, bench_reason,
        benched_since}`` plus ``reason`` when nothing was cleared.
        ``bench_reason`` and ``benched_since`` describe the bench the clear
        found (:meth:`_bench_wire`), None when it found none (task 7267).  A
        cleared divergence bench's stored record is dropped by
        :meth:`readmit_host`.
        """
        entry = self._runner_unavailable.get(name)
        quarantined = name in self._runner_quarantine or name in self._divergence_benched
        benched = quarantined or entry is not None
        bench = self._bench_wire(name, self._clock.now())
        result: dict[str, Any] = {
            'host': name,
            'cleared': False,
            'quarantine_class': self._quarantine_class_of(name, benched=benched),
            'was_sticky': bool(entry is not None and entry.sticky),
            'bench_reason': bench['reason'],
            'benched_since': bench['unavailable_since'],
        }
        allocator = self._host_allocator()
        if allocator is None or (runner := allocator.remote_runner(name)) is None:
            return {**result, 'reason': f'{name!r} is not a remote verify host of this worker'}
        if not benched:
            return {**result, 'reason': f'{name!r} is not benched'}
        if result['quarantine_class'] == 'admission' and (
            gate_failure := await self._gate_failure(name, runner, 'admission')
        ) is not None:
            return {**result, 'reason': gate_failure}
        refusal = await self._readmit_benched_host(
            allocator, name, entry, runner, self._clock.now(), evidence=RecoveryEvidence.OPERATOR_CLEAR,
        )
        if refusal is not None:
            return {**result, 'reason': refusal.value}
        self._unproven_since.pop(name, None)
        self._skew_benches.pop((name, self._deployed_code_sha()), None)
        self._disk_probes_without_a_floor.discard((name, self._deployed_code_sha()))
        return {**result, 'cleared': True}

    def clear_bench_alarms_of_an_earlier_process(self) -> None:
        """Resolve the unreachability, skew and low-disk L1s an earlier process left open on this lane's hosts.

        A restart clears every bench (design D6), so at start no bench of
        this process exists yet and any open bench L1 is its predecessor's.
        Covers the hosts named in config (``verify_hosts``); fault-isolated,
        since a queue error must never stop the worker starting.
        """
        for host in self._verify_hosts:
            try:
                _clear_bench_alarms_of_an_earlier_process(
                    self._escalation_queue(), host, code_sha=self._deployed_code_sha(),
                )
                clear_verify_host_low_disk_of_an_earlier_process(
                    self._escalation_queue(), host, code_sha=self._deployed_code_sha(),
                )
            except Exception:
                logger.exception('could not resolve the earlier bench L1s of host %r', host)

    async def _reprobe_untracked_parked_slots(self) -> None:
        """Free PARKED hosts the tracker sweep cannot see; tracked ones stay its job."""
        allocator = self._host_allocator()
        if allocator is None:
            return
        await allocator.reprobe_parked_slots(
            exclude=frozenset(self._runner_unavailable),
        )

    async def _reap_idle_gates(self, now: float) -> None:
        """At most hourly, launch each admitted remote's detached reapers (design D2).

        They reap idle gates and leaked verify worktrees, the latter's ONLY recurring
        bound (task 9949). A benched host (tracked unavailable or quarantined, verdict
        divergence included) is skipped; reap-stamp readings go to the gate reaper watch (8520).
        """
        allocator = self._host_allocator()
        if allocator is None:
            return
        last = self._last_gate_reap_at
        if last is not None and now - last < self.GATE_REAP_INTERVAL_SECS:
            return
        self._last_gate_reap_at = now
        for name in allocator.host_names:
            runner = allocator.remote_runner(name)
            if runner is not None and self._is_admitted(allocator, name, runner):
                await self._reap_host(allocator, name, runner, now)

    async def _reap_host(self, allocator: HostAllocator, name: str, runner: Any, now: float) -> None:
        """Launch *name*'s reapers and judge the reading, unless a retire dropped *runner* during the launch."""
        reading = await runner.launch_remote_reapers()
        if allocator.remote_runner(name) is not runner:
            return
        probe = allocator.health_probe(name)
        self._gate_reaper_watch.observe(
            name, reading, launched_at=now, ssh_target=probe.ssh_target if probe is not None else None,
        )


async def _admission_refusal_if_reached(gate: HostPowerGate, name: str, runner: Any) -> str | None:
    """*gate*'s admission refusal of *name*, or None when its battery read cannot reach it."""
    try:
        return await gate.admission_refusal(name, runner)
    except RunnerUnavailable:
        return None


def _note_power_read_unreached(entry: _HostUnavailability, exc: RunnerUnavailable, now: float) -> None:
    """Make a power bench's reason say the host is unreachable, and since when; other kinds keep theirs."""
    if quarantine_class(entry.kind) == 'power':
        _note_probe_unreached(entry, str(exc), now, last='last reading')


def _note_probe_unreached(entry: _HostUnavailability, cause: str, now: float, *, last: str) -> None:
    """Make a bench's reason say the host is unreachable (for *cause*), and since when.

    Once per spell: the reason keeps its earlier text after *last*, and
    ``unreached_since`` stays at the first failure until a read reaches the
    host again.  The power read's caller and the disk reprobe's (task 7038) use it.
    """
    if entry.unreached_since is not None:
        return
    entry.unreached_since = now
    since = datetime.fromtimestamp(now, UTC).isoformat(timespec='seconds')
    entry.reason = f'unreachable since {since} ({cause}); {last}: {entry.reason}'
