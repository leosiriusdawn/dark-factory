"""What the merge lane knows about each verify host: what its lease is doing, and its bench episode.

A held lease reads as a :class:`LeaseActivity`; a remote host the lane cannot
use is benched as a :class:`HostUnavailability`, held and alarmed per its
:data:`BenchKind`, and readmitted only on :class:`RecoveryEvidence`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from orchestrator.critical_gate import critical_filing_gate
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.remote_gate import GateIdentityPair, RunnerUnavailableKind
from orchestrator.verify import merge_verify_command_budget_secs

if TYPE_CHECKING:
    from orchestrator.verify_runner import HostLease


class LeaseActivity(StrEnum):
    """What an in-flight entry's held host lease is doing (task 5290).

    DISPATCHING and VERIFYING are the live members: work is about to run, or
    runs, on the leased host.  NO_LIVE_DISPATCH is a remote lease with no
    live ssh dispatch while its verify task still runs on THIS host, either
    before the dispatch claims its request (the main-mirror push, which can
    hang on an ssh connect) or after it returned (task 2822's cross-check, a
    task-6155 parked gate, which runs nothing remote since task 8525); the
    runner does not tell the two apart.
    FINISHED is a held lease whose verify, or parked gate re-verify, is done.
    The entry keeps it through its own finalize when its verdict came at the
    front of ``_inflight``: the head, or the next entry behind a popped head
    still finalizing.  A verdict kept on the persistent merge lane holds it
    until landing too, as does a hand-built entry.
    VERIFIED_PENDING_LANDING holds no lease: the verdict is in, the lease was
    released, and the entry awaits its in-order landing (task 8526).
    DRIFT_CHECK is a lease the drift check holds for one of its legs (task
    11001): it holds the host but is not a merge verify, so it is not live.
    """

    DISPATCHING = 'dispatching'
    VERIFYING = 'verifying'
    NO_LIVE_DISPATCH = 'no_live_dispatch'
    FINISHED = 'finished'
    VERIFIED_PENDING_LANDING = 'verified_pending_landing'
    DRIFT_CHECK = 'drift_check'

    @property
    def is_live(self) -> bool:
        return self in (LeaseActivity.DISPATCHING, LeaseActivity.VERIFYING)


def remote_dispatch_live(lease: HostLease) -> bool:
    """THE "an ssh dispatch is live on this remote lease" predicate (task 5290).

    Shared by Abort trigger 3 and :func:`lease_activity`.  A runner without
    ``dispatch_in_flight`` reads live, trigger 3's fail-safe.
    """
    return not lease.is_local and bool(getattr(lease.runner, 'dispatch_in_flight', True))


def lease_activity(lease: HostLease, pending_task: asyncio.Task[object] | None) -> LeaseActivity:
    """What *lease* is doing while finalize waits on *pending_task* (task 5290).

    *pending_task* is ``merge_lane/pipeline_items.py::InflightEntry.pending_task``,
    so a parked gate re-verify reads as running.
    """
    if pending_task is None:
        return LeaseActivity.DISPATCHING
    if pending_task.done():
        return LeaseActivity.FINISHED
    if lease.is_local or remote_dispatch_live(lease):
        return LeaseActivity.VERIFYING
    return LeaseActivity.NO_LIVE_DISPATCH


@dataclass(frozen=True)
class LeaseRow:
    """One frontier entry's host: who holds it and what it is doing (task 5290).

    The typed row behind ``snapshot()``'s ``occupancy.leases`` (:meth:`to_wire`)
    and the heartbeat's ``verifying N/M hosts`` segment.  A row is a held
    lease, or an entry released at its verdict on *host* (:attr:`holds_lease`).
    """

    host: str
    task_id: str
    request_id: str
    activity: LeaseActivity
    host_quarantined: bool

    @property
    def holds_lease(self) -> bool:
        """Whether the host is still leased, rather than released at the verdict."""
        return self.activity is not LeaseActivity.VERIFIED_PENDING_LANDING

    @property
    def counts_verifying(self) -> bool:
        """Whether it counts toward ``verifying_by_host``: live, on a host not quarantined."""
        return self.activity.is_live and not self.host_quarantined

    def to_wire(self) -> dict[str, str | bool]:
        return {
            'host': self.host,
            'task_id': self.task_id,
            'request_id': self.request_id,
            'activity': self.activity.value,
            'host_quarantined': self.host_quarantined,
        }


def _task_ids_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``{host: [task_id, ...]}`` over *rows*, in row order."""
    by_host: dict[str, list[str]] = {}
    for row in rows:
        by_host.setdefault(row.host, []).append(row.task_id)
    return by_host


def verifying_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``occupancy.verifying_by_host``: :func:`_task_ids_by_host` of the rows that count verifying."""
    return _task_ids_by_host(row for row in rows if row.counts_verifying)


def leased_by_host(rows: Iterable[LeaseRow]) -> dict[str, list[str]]:
    """``occupancy.inflight_by_host``: :func:`_task_ids_by_host` of the rows that hold a lease."""
    return _task_ids_by_host(row for row in rows if row.holds_lease)


def _lease_part(row: LeaseRow) -> str:
    """``host=task_id``, annotated ``(activity[,quarantined])`` unless it counts verifying."""
    occupant = f'{row.host}={row.task_id}'
    if row.counts_verifying:
        return occupant
    flags = (row.activity.value, 'quarantined') if row.host_quarantined else (row.activity.value,)
    return f'{occupant}({",".join(flags)})'


def occupancy_suffix(rows: Sequence[LeaseRow], *, hosts_total: int) -> str:
    """The heartbeat's `` | verifying N/M hosts: ...`` segment; '' with no row.

    N counts the hosts of :func:`verifying_by_host`, and every row is named,
    so a held lease with nothing running on its host reads
    ``laptop=5300(finished)``, and an entry released at its verdict
    ``laptop=5300(verified_pending_landing)``.
    """
    if not rows:
        return ''
    parts = ' '.join(_lease_part(row) for row in rows)
    return f' | verifying {len(verifying_by_host(rows))}/{hosts_total} hosts: {parts}'


class VerifyInFlightKind(StrEnum):
    """What a :class:`VerifyInFlight` is doing; the heartbeat's ``kind`` vocabulary.

    ``verify``: a dispatched verify (ordinary or speculative); ``gate_reverify``
    and ``finalizing``: the finalize head's re-verify and landing;
    ``train``: a declared train held by the merger, whose verify runs
    inline there; ``merging`` and ``dispatching``: any other item the lane
    holds mid-merge or mid-dispatch, about to start a verify.
    """

    VERIFY = 'verify'
    GATE_REVERIFY = 'gate_reverify'
    FINALIZING = 'finalizing'
    TRAIN = 'train'
    MERGING = 'merging'
    DISPATCHING = 'dispatching'

    @classmethod
    def for_phase(cls, phase: str) -> VerifyInFlightKind:
        """The kind of a dispatched entry in lifecycle *phase*."""
        if phase in (cls.GATE_REVERIFY, cls.FINALIZING):
            return cls(phase)
        return cls.VERIFY

    @classmethod
    def held(cls, state: str, *, is_train: bool) -> VerifyInFlightKind:
        """The kind of an item held in lifecycle *state* with no in-flight entry."""
        return cls.TRAIN if is_train else cls(state)


@dataclass(frozen=True)
class VerifyInFlight:
    """One merge verify a restart would kill, as the restart drain sees it (task 5371).

    ``started_ts`` is when the verify running NOW began: a dispatch, the latest
    entry into a gate re-verify or finalize, or a train's latest inline verify
    (``orchestrator/src/orchestrator/merge_lane/worker.py::SpeculativeMergeWorker._note_verify_started``).
    ``deadline_ts`` adds the longest command timeout the request's merge
    verify can be granted
    (``orchestrator/src/orchestrator/verify.py::merge_verify_command_budget_secs``),
    so a verify still running past it is one its own timeout would kill.
    """

    task_id: str
    host: str | None
    kind: VerifyInFlightKind
    started_ts: float
    deadline_ts: float

    @classmethod
    def for_request(
        cls, request: MergeRequest, *, host: str | None, kind: VerifyInFlightKind, started_ts: float,
    ) -> VerifyInFlight:
        budget = merge_verify_command_budget_secs(request.config, request.module_configs)
        return cls(
            task_id=request.task_id, host=host, kind=kind,
            started_ts=started_ts, deadline_ts=started_ts + budget,
        )

    def to_wire(self) -> dict[str, Any]:
        return {
            'task_id': self.task_id, 'host': self.host, 'kind': str(self.kind),
            'started_ts': self.started_ts, 'deadline_ts': self.deadline_ts,
        }


# What benched a remote host: a RunnerUnavailable's kind, 'power' for a
# reached host whose battery is draining below the floor (task 9050), or
# 'admission' for a host a config reload has just admitted (task 11735).
# Neither of the last two is ever raised as a RunnerUnavailable.
BenchKind = RunnerUnavailableKind | Literal['power', 'admission']

# How a benched remote host is held and re-probed (design D6): 'ru' hosts are
# unreachable and come back when ``ssh true`` answers; 'skew' hosts were reached
# but could not run the dispatcher's gate, and come back when ensure-gate passes;
# 'power' hosts come back once their battery recharges (task 9050).
# 'disk' hosts were below their disk floor and come back when `host-disk` reads it (task 7038).
# 'admission' hosts were admitted by a config reload and come back once
# ensure-gate passes and they probe clean (task 11735); they alarm on the 'ru' ladder.
QuarantineClass = Literal['ru', 'skew', 'power', 'disk', 'admission']

# When a bench files its L1: at once, on the 3-consecutive / 600 s ladder, never,
# or 'timed': only once the bench has lasted its after_secs (> 0).  A benched host
# takes no dispatch, so a streak says nothing about it (task 7038, the 'disk' class).
EscalationTiming = Literal['immediate', 'ladder', 'never', 'timed']


def quarantine_class(kind: BenchKind) -> QuarantineClass:
    """The quarantine class of a bench *kind* (design D6)."""
    if kind == 'power':
        return 'power'
    if kind == 'admission':
        return 'admission'
    if kind == 'host_disk_pressure':
        return 'disk'
    return 'ru' if kind == 'transport' else 'skew'


def replaces_bench(kind: BenchKind, current: BenchKind) -> bool:
    """Whether a bench of *kind* replaces an open episode's *current* kind: design D6's no-downgrade rule.

    A 'transport' bench replaces only an 'ru'-class entry (it refreshes the
    reason).  A 'host_disk_pressure' bench replaces anything but a 'skew'-class
    entry: a skew host cannot run the gate the disk probe needs.  An 'admission'
    entry yields only to 'power', applied once its ensure-gate has passed: any
    other class would readmit a new host whose gate never did.  Every other
    kind replaces, which is how a power refusal turns a skew entry whose probe
    passed into 'power'.
    """
    if quarantine_class(current) == 'admission':
        return kind in ('power', 'admission')
    if kind == 'transport':
        return quarantine_class(current) == 'ru'
    if kind == 'host_disk_pressure':
        return quarantine_class(current) != 'skew'
    return True


def escalation_policy(kind: BenchKind, *, sticky: bool) -> EscalationTiming:
    """When a bench of *kind* files its L1 (design D6).

    A power bench never does: the host is healthy and recovers on its own.
    A sticky bench, skew or disk, is filed at once: it can no longer clear
    itself, so any wait would buy nothing.  So is a wire-shape skew.  Any
    other disk bench is 'timed': filed once the host has stayed below its
    floor for the low-disk knob, since a benched host's streak no longer moves.
    """
    if kind == 'power':
        return 'never'
    if sticky or kind == 'wire_shape':
        return 'immediate'
    return 'timed' if kind == 'host_disk_pressure' else 'ladder'


class RecoveryEvidence(StrEnum):
    """What re-admitted or retired a benched host: the only facts a verify-host alarm may be resolved on.

    Occupancy is deliberately not a member (task 5290): a lease on a host is
    a proxy, and recovery is a measurement or an explicit operator act.
    ``HOST_RETIRED`` closes a bench by removing the host, not by readmitting it.
    """

    SSH_HEALTH_PROBE = 'ssh_health_probe'
    ENSURE_GATE = 'ensure_gate'
    OPERATOR_CLEAR = 'operator_clear'
    BATTERY_RECOVERED = 'battery_recovered'
    HOST_DISK_PROBE = 'host_disk_probe'
    HOST_RETIRED = 'host_retired'

    def describe(self) -> str:
        """The clause an alarm resolution names this evidence with, led by its value."""
        return f'evidence {self.value} ({_RECOVERY_EVIDENCE_DETAIL[self]})'


_RECOVERY_EVIDENCE_DETAIL: Mapping[RecoveryEvidence, str] = MappingProxyType({
    RecoveryEvidence.SSH_HEALTH_PROBE:
        'the host answered `ssh -o BatchMode=yes -o ConnectTimeout=10 <host> true`',
    RecoveryEvidence.ENSURE_GATE:
        "ensure-gate passed: this dispatcher's gate was published, built or reused, "
        'and handshaken',
    RecoveryEvidence.OPERATOR_CLEAR:
        'an operator called clear_verify_host_quarantine; health was not probed '
        "(an 'admission' bench also passed ensure-gate)",
    RecoveryEvidence.BATTERY_RECOVERED:
        'the host was reached and its battery read at the readmit level, '
        'or charging at the floor or above, or could not be read (fail-open)',
    RecoveryEvidence.HOST_DISK_PROBE:
        'the host reported at least its disk floor free (`orchestrator host-disk` through the gate)',
    RecoveryEvidence.HOST_RETIRED:
        'a config reload disabled or removed the host, so it left the verify pool and its bench no longer applies',
})


@dataclass
class HostUnavailability:
    """Per-host RunnerUnavailable tracker entry (task 1795; kinds, task 6565).

    One downtime episode of one remote host: the worker files a dedup'd
    escalation per :func:`escalation_policy` and clears the entry on readmit.

    Fields
    ------
    streak              : consecutive RunnerUnavailable count for this host.
    first_unavailable_at: time.time() of the first failure in this episode.
    reason              : why the host is out: str(exc) from the RunnerUnavailable
                          that set ``kind``, or a 'power' bench's latest battery
                          reading (or, once its read cannot reach it, since
                          when it is unreachable; a 'disk' bench's reprobe
                          says the same, and then its latest reading).
    kind                : what benched the host; a 'skew'- or 'power'-class kind
                          is never downgraded to 'transport' within the episode.
    identity            : both gate identities, when a handshake mismatched.
    sticky              : no automatic readmit until an operator clear or a
                          restart (the second skew bench of one host and sha,
                          or a disk bench after a floor-0 disk readmission on
                          that sha).
    unreached_since     : when a 'power' bench's battery read, or a 'disk'
                          bench's reprobe, first failed to reach the host,
                          until a read reaches it again.
    """

    streak: int
    first_unavailable_at: float
    reason: str
    kind: BenchKind = 'transport'
    identity: GateIdentityPair | None = None
    sticky: bool = False
    unreached_since: float | None = None

    def alarm_due(self, now: float, *, after_n: int, after_secs: float) -> bool:
        """THE definition of "this bench episode warrants an open alarm" (task 5290).

        The immediate :func:`escalation_policy`, the *after_n* streak ladder,
        or *after_secs* of downtime when that gate is enabled (> 0); a 'timed'
        policy uses that time arm alone; never for a 'never' policy, so this is
        the one home of "a power bench files no L1".  The bench site and every
        still-down reprobe sweep ask it, so a resolve issued while it still
        holds is re-opened by the next sweep.
        """
        policy = escalation_policy(self.kind, sticky=self.sticky)
        if policy == 'never':
            return False
        lasted = after_secs > 0 and now - self.first_unavailable_at >= after_secs
        if policy == 'timed':
            return lasted
        return (
            policy == 'immediate'
            or critical_filing_gate(streak=self.streak, threshold=after_n)
            or lasted
        )

    def to_wire(self, now: float) -> dict[str, Any]:
        """This episode as the heartbeat ``hosts`` block shows it, aged against *now*.

        The keys are exactly :data:`UNTRACKED_HOST_WIRE`'s, so a tracked and an
        untracked host share one schema.
        """
        return {
            'unavailable_since': self.first_unavailable_at,
            'unavailable_secs': max(0.0, now - self.first_unavailable_at),
            'streak': self.streak,
            'reason': self.reason,
            'kind': self.kind,
            'sticky': self.sticky,
            'identity': self.identity.to_wire() if self.identity is not None else None,
        }


# The ``hosts``-block fields of a host with no unavailability episode.
UNTRACKED_HOST_WIRE: Mapping[str, None] = MappingProxyType(dict.fromkeys((
    'unavailable_since', 'unavailable_secs', 'streak', 'reason', 'kind', 'sticky', 'identity',
)))
