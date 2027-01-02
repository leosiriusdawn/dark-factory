"""One remote attempt as the workstation's journal knows it, and what may happen to it next.

``AttemptRecord`` is everything the journal holds about one attempt. An
``AttemptEvent`` is something that happened to it. ``AttemptRecord.after``
leads from one record to the next, or refuses the event with a ``LeaseRefused``
and leaves the record as it is. Nothing here does any IO: ``agent_ledger.py``
makes the records durable, and ``agent_attempt_decision.py`` says what to do
about them.

An attempt has one ``Owner`` at a time. Its workflow owns it from the
reservation and loses it for good when the attempt is fenced or held. Then the
recovery service owns it, until a hold is handed to an operator.

A remote attempt is not the provider session the workflow marks as in flight
(``invocation_sidecar.py::InvocationSidecar.record_start``): that mark says
which session to resume, and this record says who may still change the task.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Final, Generic, Self, TypeVar

from pydantic import AwareDatetime, Field, JsonValue, field_validator, model_validator
from shared.billing_mode import BillingMode

from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptIdentity,
    CommitSha,
    ContractRecord,
    NonBlank,
    RemotePins,
    Sha256Hex,
)
from orchestrator.agent_protocol import (
    ExitEvidence,
    ExitProof,
    ProcessState,
    RequestRef,
    SealedManifest,
    TransportPolicy,
    WorkerIdentity,
)

# --- States, owners and bounds -----------------------------------------------


class AttemptState(StrEnum):
    RESERVED = 'reserved'
    PREPARED = 'prepared'
    STARTING = 'starting'
    """The start intent is durable, so the provider may be running even if no start was confirmed."""
    RUNNING = 'running'
    RECONCILING = 'reconciling'
    """Fenced: recovery asks the worker what became of it."""
    SEALED = 'sealed'
    """The worker's processes are gone and its result is fixed, but only the worker has it."""
    STAGED = 'staged'
    """The result is durable on the workstation."""
    PUBLISHING = 'publishing'
    HELD = 'held'
    SETTLED = 'settled'
    RELEASED = 'released'
    """Ended before any provider was launched, so the task may run elsewhere."""
    ABANDONED = 'abandoned'
    """Ended by an operator who accepted the loss."""


TERMINAL: Final = frozenset({AttemptState.SETTLED, AttemptState.RELEASED, AttemptState.ABANDONED})
BEFORE_START_INTENT: Final = frozenset({AttemptState.RESERVED, AttemptState.PREPARED})


class Owner(StrEnum):
    """Who may act on an attempt now."""

    WORKFLOW = 'workflow'
    RECOVERY = 'recovery'
    OPERATOR = 'operator'


@dataclass(frozen=True, kw_only=True)
class LeasePolicy:
    """How long an attempt may stay in a state, and how often recovery asks."""

    launch_secs: float = 900.0
    """From the reservation to the start intent."""
    transport: TransportPolicy = TransportPolicy()
    """The connection whose heartbeats renew a starting or running attempt, each time for its ``lease_secs``."""
    reconcile_secs: float = 120.0
    max_unanswered_probes: int = 2
    delivery_secs: float = 900.0
    """For each of collecting, storing and publishing a result."""
    hold_secs: float = 3600.0
    """How long recovery keeps trying a held attempt before it goes to an operator."""
    tool_call_secs: float = 240.0
    """How long one forwarded tool call may take. An effect that has no outcome by then never gets one."""

    def __post_init__(self) -> None:
        for name in (
            'launch_secs', 'reconcile_secs', 'max_unanswered_probes', 'delivery_secs', 'hold_secs', 'tool_call_secs',
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f'{name} must be positive, got {getattr(self, name)}')
        if self.tool_call_secs >= self.delivery_secs:
            raise ValueError(
                f'tool_call_secs={self.tool_call_secs} is not below delivery_secs={self.delivery_secs}, '
                'in which a workflow waits for its last tool calls')

    def window(self, state: AttemptState) -> timedelta:
        """How long an attempt that enters *state* may stay in it."""
        match state:
            case AttemptState.RESERVED | AttemptState.PREPARED:
                secs = self.launch_secs
            case AttemptState.STARTING | AttemptState.RUNNING:
                secs = self.transport.lease_secs
            case AttemptState.RECONCILING:
                secs = self.reconcile_secs
            case AttemptState.HELD:
                secs = self.hold_secs
            case _:
                secs = self.delivery_secs
        return timedelta(seconds=secs)


# --- Refusals ----------------------------------------------------------------


class Refusal(StrEnum):
    """Why the journal did not take a lease or an event."""

    UNKNOWN_ATTEMPT = 'unknown_attempt'
    STALE_GENERATION = 'stale_generation'
    DUPLICATE_REQUEST = 'duplicate_request'
    OWNED = 'owned'
    """Another attempt still fences the task."""
    HOST_FULL = 'host_full'
    HOST_BENCHED = 'host_benched'
    NOT_OWNER = 'not_owner'
    WRONG_STATE = 'wrong_state'
    EXPIRED = 'expired'
    MISMATCH = 'mismatch'
    """The event is about another worker, spec, result or call than the record holds."""
    UNSETTLED = 'unsettled'
    """Something that has to be finished first is not."""
    UNPROVEN = 'unproven'
    """Nothing shows that the worker's processes, or its only copy, can be given up."""


class LeaseRefused(Exception):
    """The journal did not take a lease or an event, and is as it was."""

    def __init__(self, code: Refusal, detail: str) -> None:
        super().__init__(f'{code.value}: {detail}')
        self.code = code
        self.detail = detail


# --- What a record is made of ------------------------------------------------


class HostBinding(ContractRecord):
    """How to reach the worker an attempt was given, kept even after the roster drops the host."""

    name: NonBlank
    ssh_alias: NonBlank
    server_identity: NonBlank
    """The pinned SSH host key."""
    machine_id: NonBlank
    principal: NonBlank
    worker_root: NonBlank
    gate_root: NonBlank
    git_target: NonBlank
    """The absolute path, on the host, of this project's repository."""


class ChargeBasis(ContractRecord):
    """What an attempt's cost row names that the worker's result does not."""

    run_id: str
    account_name: str
    model: NonBlank
    """The lineage alias its caller routed to."""
    role: NonBlank
    billing: BillingMode | None


class FenceReason(StrEnum):
    CANCELLED = 'cancelled'
    CHANNEL_LOST = 'channel_lost'
    PROTOCOL_VIOLATION = 'protocol_violation'
    """One side refused a frame of the other."""
    WORKER_MISMATCH = 'worker_mismatch'
    """Another worker answered than the leased one, or for another spec or result than the journal holds."""
    LEASE_EXPIRED = 'lease_expired'
    DRAIN_TIMEOUT = 'drain_timeout'
    REVOKED = 'revoked'
    CONTROLLER_RESTARTED = 'controller_restarted'
    DELIVERY_FAILED = 'delivery_failed'
    """The result could not be checked or stored on the workstation."""
    UNEXPECTED_FAILURE = 'unexpected_failure'
    """None of the others; the detail says what it was."""


class HoldReason(StrEnum):
    WORKER_UNREACHABLE = 'worker_unreachable'
    TERMINATION_UNPROVEN = 'termination_unproven'
    RESULT_UNAVAILABLE = 'result_unavailable'
    EFFECT_UNKNOWN = 'effect_unknown'
    PUBLICATION_STALLED = 'publication_stalled'
    PUBLICATION_CONFLICT = 'publication_conflict'
    """The workstation holds neither image a step expects."""
    PROTOCOL_UNSUPPORTED = 'protocol_unsupported'
    """This controller cannot decode what the worker would answer."""


class EffectOutcome(StrEnum):
    APPLIED = 'applied'
    NOT_APPLIED = 'not_applied'
    UNKNOWN = 'unknown'


class TerminationKind(StrEnum):
    PROCESSES_EXITED = 'processes_exited'
    HOST_REBOOTED = 'host_rebooted'
    HOST_ISOLATED = 'host_isolated'
    """The old worker can never again reach the provider or the workstation."""


class Termination(ContractRecord):
    """An operator's word that the old worker cannot act any more."""

    kind: TerminationKind
    evidence: NonBlank


class StepStanding(StrEnum):
    PENDING = 'pending'
    APPLIED = 'applied'
    CONFLICT = 'conflict'


class PublicationStep(ContractRecord):
    """One change a publication makes: what it changes, and that thing's image before and after.

    An image is a commit or a digest; None means the thing does not exist.
    """

    target: NonBlank
    before: NonBlank | None
    after: NonBlank | None

    def standing(self, observed: str | None) -> StepStanding:
        """Whether a step that may have been interrupted still has to run, given what is there now."""
        if observed == self.after:
            return StepStanding.APPLIED
        return StepStanding.PENDING if observed == self.before else StepStanding.CONFLICT


class RemoteCopy(StrEnum):
    """Whether the worker's copy of an attempt is still needed."""

    UNSTORED = 'unstored'
    """It may be the only copy of the work."""
    RELEASABLE = 'releasable'
    REAPED = 'reaped'


# --- What can happen to an attempt -------------------------------------------


class AttemptEvent(ContractRecord):
    """Something that happened to an attempt; ``AttemptRecord.after`` takes it into the record."""

    def _is_in(self, record: AttemptRecord) -> bool:
        """Whether *record* already holds this very event, which then changes nothing."""
        return False

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        """The fields this event sets, by name; raises ``LeaseRefused`` when it contradicts *record*."""
        return {}


class WorkspaceReady(AttemptEvent):
    """The worker built the workspace, and names what it built it from."""

    worker: WorkerIdentity
    spec_digest: Sha256Hex
    input_digest: Sha256Hex

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        record.require_worker(self.worker)
        _require_equal(record, 'spec_digest', self.spec_digest, record.spec_digest)
        _require_equal(record, 'input_digest', self.input_digest, record.pins.input_digest)
        return {'worker': self.worker}


class StartIntended(AttemptEvent):
    """The start is about to be sent. It must be durable first, because its reply can be lost."""


class StartConfirmed(AttemptEvent):
    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        return {'started_at': at}


class LeaseRenewed(AttemptEvent):
    """A heartbeat of this generation arrived."""


class ProgressObserved(AttemptEvent):
    """What the agent has done, which renews nothing; None is an unavailable reading."""

    process: ProcessState
    transcript_turns: int | None = Field(ge=0)
    transcript_at: AwareDatetime | None

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        return {'progress': Dated[ProgressObserved](at=at, event=self)}


class EffectBegun(AttemptEvent):
    """A tool call that changes shared state is about to be forwarded."""

    call_id: NonBlank
    server: NonBlank
    tool: NonBlank
    arguments_digest: Sha256Hex
    idempotency_key: NonBlank | None = None

    def _is_in(self, record: AttemptRecord) -> bool:
        effect = record.effect(self.call_id)
        return effect is not None and effect.call == self

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if record.effect(self.call_id) is not None:
            raise record.refusal(Refusal.MISMATCH, f'call {self.call_id} was begun with other arguments')
        for effect in record.effects:
            if effect.outcome is EffectOutcome.UNKNOWN:
                raise record.refusal(
                    Refusal.UNSETTLED, f'what call {effect.call.call_id} did is unknown, so no other may begin')
        return {'effects': (*record.effects, Effect(call=self, begun_at=at))}


class EffectReported(AttemptEvent):
    """What a forwarded call did, or that nobody can say."""

    call_id: NonBlank
    outcome: EffectOutcome
    response: JsonValue = Field(default=None, repr=False)

    def _is_in(self, record: AttemptRecord) -> bool:
        effect = record.effect(self.call_id)
        return effect is not None and effect.outcome is self.outcome

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        effect = record.effect(self.call_id)
        if effect is None:
            raise record.refusal(Refusal.MISMATCH, f'call {self.call_id} was never begun')
        if not effect.is_open:
            raise record.refusal(
                Refusal.MISMATCH, f'call {self.call_id} is {effect.outcome}, reported now as {self.outcome}')
        reported = Effect(
            call=effect.call, begun_at=effect.begun_at, outcome=self.outcome, response=self.response, reported_at=at)
        return {'effects': tuple(reported if held is effect else held for held in record.effects)}


class Fenced(AttemptEvent):
    """Its workflow lost the attempt: from here on recovery alone acts on it."""

    reason: FenceReason
    detail: NonBlank

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        return {'fence': Dated[Fenced](at=at, event=self)}


class Probed(AttemptEvent):
    """Recovery asked the worker about the attempt; ``worker`` is None when nobody answered."""

    worker: WorkerIdentity | None
    process: ProcessState | None
    detail: NonBlank

    @model_validator(mode='after')
    def _is_a_whole_answer(self) -> Self:
        if (self.worker is None) != (self.process is None):
            raise ValueError(f'worker={self.worker!r} with process={self.process!r}')
        return self

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if self.worker is None:
            return {'unanswered_probes': record.unanswered_probes + 1}
        record.require_worker(self.worker)
        facts: dict[str, object] = {'unanswered_probes': 0, 'last_answer': Dated[Probed](at=at, event=self)}
        if record.started_at is None and self.process is not ProcessState.NOT_STARTED:
            # Kept beside the last answer, because a worker that crashed can later deny the start.
            facts['started_at'] = at
        return facts


class ResultSealed(AttemptEvent):
    """The worker sealed the attempt: its processes are gone, and this is what it left."""

    request: RequestRef
    manifest_digest: Sha256Hex
    input_digest: Sha256Hex
    base_sha: CommitSha
    head_sha: CommitSha
    exit_proof: ExitProof

    @classmethod
    def of(cls, manifest: SealedManifest) -> Self:
        return cls(
            request=manifest.request, manifest_digest=manifest.content_digest(), input_digest=manifest.input_digest,
            base_sha=manifest.base_sha, head_sha=manifest.head_sha, exit_proof=manifest.exit_proof,
        )

    @property
    def never_launched(self) -> bool:
        return self.exit_proof.evidence is ExitEvidence.NEVER_STARTED

    def _is_in(self, record: AttemptRecord) -> bool:
        return record.sealed is not None and record.sealed.event == self

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        _require_equal(record, 'request', self.request, record.ref)
        _require_equal(record, 'input_digest', self.input_digest, record.pins.input_digest)
        _require_equal(record, 'base_sha', self.base_sha, record.pins.base_sha)
        record.require_same_seal(self.manifest_digest)
        if self.never_launched and record.started_at is not None:
            raise record.refusal(
                Refusal.MISMATCH,
                f'sealed as never started, but known to have started since {record.started_at.isoformat()}')
        return {'sealed': Dated[ResultSealed](at=at, event=self), 'unanswered_probes': 0}


class ResultStored(AttemptEvent):
    """The manifest and every file it names are durable at ``location``, so the worker may be told."""

    manifest_digest: Sha256Hex
    location: NonBlank

    def _is_in(self, record: AttemptRecord) -> bool:
        return record.stored is not None and record.stored.event == self

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if record.sealed is None:
            raise record.refusal(Refusal.UNSETTLED, 'the worker has sealed no result to store')
        _require_equal(record, 'manifest_digest', self.manifest_digest, record.sealed.event.manifest_digest)
        return {'stored': Dated[ResultStored](at=at, event=self)}


class PublicationPlanned(AttemptEvent):
    """Every change the result makes on the workstation, before the first of them is made."""

    steps: tuple[PublicationStep, ...]

    @field_validator('steps')
    @classmethod
    def _names_each_target_once(cls, steps: tuple[PublicationStep, ...]) -> tuple[PublicationStep, ...]:
        targets = [step.target for step in steps]
        if len(set(targets)) != len(targets):
            raise ValueError(f'{targets} names a target twice')
        return steps

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if record.stored is None:
            raise record.refusal(Refusal.UNSETTLED, 'no result is stored to publish')
        if record.never_launched:
            raise record.refusal(Refusal.MISMATCH, 'nothing was launched, so it is released, not published')
        _require_no_open_effects(record)
        return {'publication': self, 'published': ()}


class StepPublished(AttemptEvent):
    target: NonBlank

    def _is_in(self, record: AttemptRecord) -> bool:
        return self.target in record.published

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if all(step.target != self.target for step in record.unpublished_steps):
            raise record.refusal(Refusal.MISMATCH, f'{self.target} is not a planned step')
        return {'published': (*record.published, self.target)}


class Settled(AttemptEvent):
    """Every local consumer has the result."""

    def _is_in(self, record: AttemptRecord) -> bool:
        return record.state is AttemptState.SETTLED

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if left := [step.target for step in record.unpublished_steps]:
            raise record.refusal(Refusal.UNSETTLED, f'{left} are not published')
        _require_no_open_effects(record)
        return {}


class Held(AttemptEvent):
    """Recovery cannot finish the attempt now; the task stays fenced until somebody does."""

    reason: HoldReason
    detail: NonBlank
    next_action: NonBlank

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        # A later hold keeps the first one's start, so holding again buys recovery no time.
        since = at if record.hold is None else record.hold.since
        return {'hold': Hold(cause=self, since=since)}


class HandedToOperator(AttemptEvent):
    """The hold outlived recovery's time and has its one escalation."""

    escalation_id: NonBlank

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        hold = record.require_hold()
        return {'hold': Hold(cause=hold.cause, since=hold.since, escalation_id=self.escalation_id)}


class RetryOrdered(AttemptEvent):
    """An operator gives recovery another window for a held attempt."""

    operator: NonBlank
    reason: NonBlank

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        return {'hold': Hold(cause=record.require_hold().cause, since=at, retry=self), 'unanswered_probes': 0}


class Released(AttemptEvent):
    """The attempt ends without having launched anything."""

    reason: NonBlank

    def _is_in(self, record: AttemptRecord) -> bool:
        return record.state is AttemptState.RELEASED

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if not record.never_launched:
            raise record.refusal(Refusal.UNPROVEN, 'nothing shows that the provider was never launched')
        return {'release': Dated[Released](at=at, event=self)}


class Abandoned(AttemptEvent):
    """An operator ends the attempt and accepts what is lost with it."""

    operator: NonBlank
    reason: NonBlank
    loss: NonBlank
    termination: Termination | None
    """Why the old worker can no longer act; may be None when the journal already shows it."""

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        if self.termination is None and not record.termination_observed:
            raise record.refusal(Refusal.UNPROVEN, 'nothing shows that its worker can no longer act')
        _require_no_open_effects(record)
        return {'abandonment': Dated[Abandoned](at=at, event=self)}


class RemoteCopyReaped(AttemptEvent):
    """The worker no longer holds anything of the attempt."""

    discarded_by: NonBlank | None = None
    """The operator who discarded a copy of an abandoned attempt that was never stored."""

    def _is_in(self, record: AttemptRecord) -> bool:
        return record.remote_copy is RemoteCopy.REAPED

    def _facts(self, record: AttemptRecord, at: datetime) -> dict[str, object]:
        record.require_releasable(self.discarded_by)
        return {'reaped_at': at}


def _may_apply(event: AttemptEvent, by: Owner, owner: Owner) -> bool:
    """Whether *by* may apply *event* to an attempt that *owner* owns."""
    match event:
        case EffectReported():
            return True
        case RemoteCopyReaped():
            return event.discarded_by is None or by is Owner.OPERATOR
        case RetryOrdered() | Abandoned():
            return by is Owner.OPERATOR
        case Fenced():
            return owner is Owner.WORKFLOW and by is not Owner.OPERATOR
        case Released():
            return by is owner or (owner is Owner.WORKFLOW and by is Owner.RECOVERY)
        case _:
            return by is owner and by is not Owner.OPERATOR


_OPEN_TO_A_LATE_WORKFLOW: Final = (Fenced, Released, EffectReported)
"""What a workflow may still do after its deadline: give the attempt up, and say what an effect did."""

_OWNER_AFTER: Final[Mapping[type[AttemptEvent], Owner]] = MappingProxyType({
    Fenced: Owner.RECOVERY, Held: Owner.RECOVERY, RetryOrdered: Owner.RECOVERY, HandedToOperator: Owner.OPERATOR,
})


def _stay(*states: AttemptState) -> dict[AttemptState, AttemptState]:
    return {state: state for state in states}


_S = AttemptState
_ONCE_FENCED: Final = (_S.RECONCILING, _S.SEALED, _S.STAGED, _S.PUBLISHING, _S.HELD)

#: The states in which each event may happen, and the state each leads to.
_MOVES: Final[Mapping[type[AttemptEvent], Mapping[AttemptState, AttemptState]]] = MappingProxyType({
    WorkspaceReady: {_S.RESERVED: _S.PREPARED},
    StartIntended: {_S.PREPARED: _S.STARTING},
    StartConfirmed: {_S.STARTING: _S.RUNNING},
    LeaseRenewed: _stay(_S.STARTING, _S.RUNNING),
    ProgressObserved: _stay(_S.RUNNING),
    EffectBegun: _stay(_S.RUNNING),
    EffectReported: _stay(_S.RUNNING, *_ONCE_FENCED),
    Fenced: {
        _S.STARTING: _S.RECONCILING, _S.RUNNING: _S.RECONCILING, **_stay(_S.SEALED, _S.STAGED, _S.PUBLISHING)},
    Probed: _stay(_S.RECONCILING, _S.HELD),
    ResultSealed: dict.fromkeys((_S.STARTING, _S.RUNNING, _S.RECONCILING, _S.HELD), _S.SEALED),
    ResultStored: dict.fromkeys((_S.SEALED, _S.HELD), _S.STAGED),
    PublicationPlanned: dict.fromkeys((_S.STAGED, _S.HELD), _S.PUBLISHING),
    StepPublished: _stay(_S.PUBLISHING),
    Settled: {_S.PUBLISHING: _S.SETTLED},
    Held: dict.fromkeys((_S.RECONCILING, _S.SEALED, _S.STAGED, _S.PUBLISHING), _S.HELD),
    HandedToOperator: _stay(_S.HELD),
    RetryOrdered: _stay(_S.HELD),
    Released: dict.fromkeys((*BEFORE_START_INTENT, _S.SEALED, _S.STAGED, _S.HELD), _S.RELEASED),
    Abandoned: {_S.HELD: _S.ABANDONED},
    RemoteCopyReaped: _stay(_S.STAGED, _S.PUBLISHING, _S.HELD, *TERMINAL),
})


# --- The record --------------------------------------------------------------

E = TypeVar('E', bound=AttemptEvent)


class Dated(ContractRecord, Generic[E]):
    """An event the record keeps, and when the journal took it."""

    at: AwareDatetime
    event: E


class Effect(ContractRecord):
    """The receipt of one forwarded tool call; ``outcome`` is None while it is in flight."""

    call: EffectBegun
    begun_at: AwareDatetime
    outcome: EffectOutcome | None = None
    response: JsonValue = Field(default=None, repr=False)
    """What the call answered, until the attempt ends."""
    reported_at: AwareDatetime | None = None

    @property
    def is_open(self) -> bool:
        return self.outcome is None or self.outcome is EffectOutcome.UNKNOWN

    @property
    def named(self) -> str:
        """Which call it is the receipt of, for a person."""
        return f'call {self.call.call_id} to {self.call.server}/{self.call.tool}, begun {self.begun_at.isoformat()}'


class Hold(ContractRecord):
    """Why an attempt is, or last was, held."""

    cause: Held
    since: AwareDatetime
    """When recovery's time for it began."""
    escalation_id: NonBlank | None = None
    retry: RetryOrdered | None = None
    """The operator's order that gave recovery this time."""


_RESTS_ON: Final[Mapping[AttemptState, tuple[str, ...]]] = MappingProxyType({
    _S.RESERVED: (),
    _S.PREPARED: ('worker',),
    _S.STARTING: ('worker',),
    _S.RUNNING: ('worker', 'started_at'),
    _S.RECONCILING: ('worker', 'fence'),
    _S.SEALED: ('worker', 'sealed'),
    _S.STAGED: ('worker', 'sealed', 'stored'),
    _S.PUBLISHING: ('worker', 'sealed', 'stored', 'publication'),
    _S.SETTLED: ('worker', 'sealed', 'stored', 'publication'),
    _S.HELD: ('worker', 'hold'),
    _S.RELEASED: ('release',),
    _S.ABANDONED: ('worker', 'hold', 'abandonment'),
})
"""The facts without which a state means nothing."""


class AttemptRecord(ContractRecord):
    """Everything the journal knows about one attempt. A fact is None until an event supplies it."""

    identity: AttemptIdentity
    pins: RemotePins
    host: HostBinding
    spec_digest: Sha256Hex
    session_id: NonBlank | None
    """The provider session it starts or resumes."""
    charge: ChargeBasis | None = None
    """None for an attempt whose caller said nothing about its cost row."""

    state: AttemptState
    owner: Owner
    acquired_at: AwareDatetime
    updated_at: AwareDatetime
    deadline: AwareDatetime | None
    """When its owner's time in this state is up; None once it has ended or an operator owns it."""

    worker: WorkerIdentity | None = None
    started_at: AwareDatetime | None = None
    """When the journal learned, from the start reply or from a probe, that the provider had started."""
    progress: Dated[ProgressObserved] | None = None
    effects: tuple[Effect, ...] = ()
    fence: Dated[Fenced] | None = None
    unanswered_probes: int = Field(default=0, ge=0)
    """Probes in a row that nobody answered."""
    last_answer: Dated[Probed] | None = None
    sealed: Dated[ResultSealed] | None = None
    stored: Dated[ResultStored] | None = None
    publication: PublicationPlanned | None = None
    published: tuple[NonBlank, ...] = ()
    """The targets of the planned steps that are done."""
    hold: Hold | None = None
    release: Dated[Released] | None = None
    abandonment: Dated[Abandoned] | None = None
    reaped_at: AwareDatetime | None = None

    @classmethod
    def reserved(
        cls, spec: AgentAttemptSpec, host: HostBinding, *, at: datetime, policy: LeasePolicy,
        charge: ChargeBasis | None = None,
    ) -> Self:
        """The record of an attempt that was just given a slot on *host*."""
        if spec.pins is None:
            raise ValueError(f'attempt {spec.identity.request_id} is not pinned, so no other machine may run it')
        return cls(
            identity=spec.identity, pins=spec.pins, host=host, spec_digest=spec.content_digest(),
            session_id=spec.launch.resume_session_id or spec.launch.session_id, charge=charge,
            state=AttemptState.RESERVED, owner=Owner.WORKFLOW, acquired_at=at, updated_at=at,
            deadline=at + policy.window(AttemptState.RESERVED),
        )

    @model_validator(mode='after')
    def _is_consistent(self) -> Self:
        if missing := [name for name in _RESTS_ON[self.state] if getattr(self, name) is None]:
            raise ValueError(f'{self.state} without {missing}')
        unbounded = self.state in TERMINAL or self.owner is Owner.OPERATOR
        if (self.deadline is None) != unbounded:
            raise ValueError(f'{self.state} owned by {self.owner} with deadline {self.deadline}')
        return self

    @property
    def ref(self) -> RequestRef:
        return RequestRef(request_id=self.identity.request_id, generation=self.pins.generation)

    @property
    def is_active(self) -> bool:
        """Whether it still fences its task."""
        return self.state not in TERMINAL

    @property
    def holds_slot(self) -> bool:
        """Whether its worker may still have processes of it."""
        return self.is_active and self.sealed is None

    @property
    def is_outstanding(self) -> bool:
        """Whether anybody still has work with it, on either machine."""
        return self.is_active or self.remote_copy is not RemoteCopy.REAPED

    @property
    def never_launched(self) -> bool:
        """Whether it is certain that no provider ran, so that running the task elsewhere repeats nothing."""
        if self.state in BEFORE_START_INTENT or self.state is AttemptState.RELEASED:
            return True
        return self.sealed is not None and self.sealed.event.never_launched

    @property
    def termination_observed(self) -> bool:
        """Whether its worker has shown that no process of it is left, or can still start.

        A changed boot id does not show it: the start may have been accepted in the new boot.
        """
        if self.sealed is not None:
            return True
        return self.last_answer is not None and self.last_answer.event.process is ProcessState.EXITED

    @property
    def remote_copy(self) -> RemoteCopy:
        if self.reaped_at is not None:
            return RemoteCopy.REAPED
        needless = self.stored is not None or self.never_launched
        return RemoteCopy.RELEASABLE if needless else RemoteCopy.UNSTORED

    @property
    def open_effects(self) -> tuple[Effect, ...]:
        """The forwarded calls nobody can yet say the outcome of."""
        return tuple(effect for effect in self.effects if effect.is_open)

    def lost_effects(self, at: datetime, policy: LeasePolicy) -> tuple[Effect, ...]:
        """The open effects whose outcome nobody will report by itself any more."""
        too_old = at - timedelta(seconds=policy.tool_call_secs)
        return tuple(
            effect for effect in self.open_effects
            if effect.outcome is EffectOutcome.UNKNOWN or effect.begun_at <= too_old)

    @property
    def unpublished_steps(self) -> tuple[PublicationStep, ...]:
        steps = () if self.publication is None else self.publication.steps
        return tuple(step for step in steps if step.target not in self.published)

    def effect(self, call_id: str) -> Effect | None:
        return next((effect for effect in self.effects if effect.call.call_id == call_id), None)

    def is_overdue(self, at: datetime) -> bool:
        return self.deadline is not None and at >= self.deadline

    def require_hold(self) -> Hold:
        if self.hold is None:
            raise self.refusal(Refusal.WRONG_STATE, 'it was never held')
        return self.hold

    def require_worker(self, worker: WorkerIdentity) -> None:
        """Refuse an answer from any but the leased machine, login and factory commit."""
        _require_equal(self, 'machine_id', worker.machine_id, self.host.machine_id)
        _require_equal(self, 'principal', worker.principal, self.host.principal)
        _require_equal(self, 'factory_sha', worker.factory_sha, self.pins.factory_sha)

    def require_same_seal(self, manifest_digest: str | None) -> None:
        """Refuse, once the attempt is sealed, any other result than the one it was sealed as."""
        if self.sealed is not None:
            _require_equal(self, 'manifest_digest', manifest_digest, self.sealed.event.manifest_digest)

    def require_releasable(self, discarded_by: str | None) -> None:
        """Refuse while the worker's copy may still be needed; *discarded_by* is the operator who gives up a lost one."""
        if self.state not in _MOVES[RemoteCopyReaped]:
            raise self.refusal(Refusal.WRONG_STATE, "the worker's copy cannot be released now")
        discarded = self.state is AttemptState.ABANDONED and discarded_by is not None
        if self.remote_copy is RemoteCopy.UNSTORED and not discarded:
            raise self.refusal(Refusal.UNPROVEN, 'the worker may hold the only copy of its work')

    def refusal(self, code: Refusal, detail: str) -> LeaseRefused:
        """A refusal that names this attempt and what the journal says about it."""
        return LeaseRefused(code, (
            f'attempt {self.identity.request_id} generation {self.pins.generation} of task {self.identity.task_id} '
            f'({self.state}, owned by {self.owner}): {detail}'
        ))

    def after(self, event: AttemptEvent, *, by: Owner, at: datetime, policy: LeasePolicy) -> AttemptRecord:
        """The record once *event* has happened, or a ``LeaseRefused`` that leaves this one as it is.

        An event this record already holds changes nothing and returns this
        very record, whoever repeats it.
        """
        if event._is_in(self):
            return self
        kind, moves = type(event).__name__, _MOVES[type(event)]
        if self.state not in moves:
            raise self.refusal(Refusal.WRONG_STATE, f'{kind} cannot happen now')
        if not _may_apply(event, by, self.owner):
            raise self.refusal(Refusal.NOT_OWNER, f'{by} may not apply {kind}')
        late = by is Owner.WORKFLOW and self.is_overdue(at) and not isinstance(event, _OPEN_TO_A_LATE_WORKFLOW)
        if late:
            raise self.refusal(Refusal.EXPIRED, f'{kind} came at {at.isoformat()}, its deadline was {self.deadline}')
        return self._moved(event, moves[self.state], at, policy)

    def _moved(self, event: AttemptEvent, state: AttemptState, at: datetime, policy: LeasePolicy) -> AttemptRecord:
        changes: dict[str, object] = {
            **event._facts(self, at), 'state': state, 'owner': _OWNER_AFTER.get(type(event), self.owner),
            'updated_at': at,
        }
        hold = changes.get('hold', self.hold)
        if state in TERMINAL or changes['owner'] is Owner.OPERATOR:
            changes['deadline'] = None
        elif state is AttemptState.HELD and isinstance(hold, Hold):
            changes['deadline'] = hold.since + policy.window(state)
        elif isinstance(event, (LeaseRenewed, Fenced)) or state not in (self.state, AttemptState.PREPARED):
            changes['deadline'] = at + policy.window(state)
        if state in TERMINAL:
            changes['effects'] = tuple(
                Effect(**{**dict(effect), 'response': None}) for effect in self.effects)
        return AttemptRecord(**{**dict(self), **changes})


def _require_equal(record: AttemptRecord, name: str, named: object, held: object) -> None:
    if named != held:
        raise record.refusal(Refusal.MISMATCH, f'{name} is {named}, expected {held}')


def _require_no_open_effects(record: AttemptRecord) -> None:
    if calls := [effect.call.call_id for effect in record.open_effects]:
        raise record.refusal(Refusal.UNSETTLED, f'what calls {calls} did is not settled')
