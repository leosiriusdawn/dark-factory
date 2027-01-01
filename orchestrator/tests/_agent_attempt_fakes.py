"""Builders for remote attempts and the events that move them (plans/remote-agent-workers-prd.md §4)."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.cli_result import AgentResult

from orchestrator.agent_attempt_state import (
    Abandoned,
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    ChargeBasis,
    EffectBegun,
    EffectOutcome,
    EffectReported,
    Fenced,
    FenceReason,
    HandedToOperator,
    Held,
    HoldReason,
    HostBinding,
    LeasePolicy,
    LeaseRenewed,
    Owner,
    Probed,
    ProgressObserved,
    PublicationPlanned,
    PublicationStep,
    Released,
    RemoteCopyReaped,
    ResultSealed,
    ResultStored,
    RetryOrdered,
    Settled,
    StartConfirmed,
    StartIntended,
    StepPublished,
    Termination,
    TerminationKind,
    WorkspaceReady,
)
from orchestrator.agent_execution import AgentAttemptSpec, AttemptIdentity, LaunchInputs, RemotePins
from orchestrator.agent_protocol import (
    Completed,
    ExitEvidence,
    ExitProof,
    NotLaunched,
    ProcessState,
    RequestRef,
    SealedManifest,
    WorkerIdentity,
    protocol_identity,
)
from orchestrator.agent_qualification import policy_of
from orchestrator.agent_trial_receipt import TrialReceipt, WorkstationRuntime
from orchestrator.agent_worker_profiles import profile_named
from orchestrator.agents.codex_login import CodexAuth

PROJECT, TASK, CLAIMANT = 'dark_factory', '15638', 'run-1/15638-abcd1234/pid=7'
FACTORY, BASE, TIP, HEAD, INPUTS = 'a' * 40, 'b' * 40, 'c' * 40, 'e' * 40, 'd' * 64
NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
POLICY = LeasePolicy(launch_secs=600, delivery_secs=900, hold_secs=3600)
WORKER = WorkerIdentity(machine_id='m-1', principal='df-agent', boot_id='boot-1', factory_sha=FACTORY)


CHARGE = ChargeBasis(run_id='run-1', account_name='max-d', model='opus', role='reviewer', billing=BillingMode.POOL)
RUNTIME = WorkstationRuntime(protocol=protocol_identity(), cli_version='2.1.300', approved_files='7' * 64)


def trial_receipt(**overrides: Any) -> TrialReceipt:
    return TrialReceipt(**{
        'project_id': PROJECT, 'host': 'laptop', 'machine_id': 'm-1', 'principal': 'df-agent', 'profile': 'reviewer',
        'profile_policy': policy_of(profile_named('reviewer')), 'runtime': RUNTIME, 'request_id': uuid.uuid4(),
        'session_id': 'the-session', 'account_name': 'max-d',
        'cost_usd': 0.31, 'qualified_at': NOW, **overrides,
    })


@dataclass
class WallClock:
    """A UTC clock that moves only when a test moves it."""

    now: datetime = NOW

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> datetime:
        self.now += timedelta(seconds=seconds)
        return self.now


def binding(name: str = 'laptop', **overrides: Any) -> HostBinding:
    return HostBinding(**{
        'name': name, 'ssh_alias': f'{name}-agent', 'server_identity': 'SHA256:host-key', 'machine_id': 'm-1',
        'principal': 'df-agent', 'worker_root': '/srv/df-agent', 'gate_root': '/srv/df-gate',
        'git_target': '/srv/df-agent-repos/dark_factory.git', **overrides,
    })


def attempt_spec(
    *, task: str = TASK, generation: int = 1, request_id: uuid.UUID | None = None,
    claimant: str = CLAIMANT, project: str = PROJECT, **pins: Any,
) -> AgentAttemptSpec:
    return AgentAttemptSpec(
        identity=AttemptIdentity(
            request_id=request_id or uuid.uuid4(), project_id=project, task_id=task,
            claimant=claimant, role='implementer',
        ),
        launch=LaunchInputs(
            prompt='Implement it.', system_prompt='You implement.', output_schema=None,
            claude_md_in_system_prompt=False, backend=Backend.CLAUDE, model='opus', effort='high',
            codex_auth=CodexAuth.ANY, max_turns=30, max_budget_usd=2.0, timeout_seconds=600.0,
            startup_grace_secs=120.0, server_error_startup_grace_secs=None, working_idle_secs=900.0,
            absolute_cap_secs=3600.0, session_id='the-session', allowed_tools=('Read',), disallowed_tools=None,
            strict_mcp_config=True, required_mcp_servers=frozenset({'plan-tools'}), spawn_env={},
        ),
        sandboxed=True, billing=BillingMode.POOL,
        pins=RemotePins(**{
            'protocol': protocol_identity(), 'profile': 'implementer', 'generation': generation,
            'factory_sha': FACTORY, 'base_sha': BASE, 'tip_sha': TIP, 'input_digest': INPUTS, **pins,
        }),
    )


def reserved(spec: AgentAttemptSpec | None = None, *, at: datetime = NOW) -> AttemptRecord:
    return AttemptRecord.reserved(spec or attempt_spec(), binding(), at=at, policy=POLICY)


def workspace_ready(record: AttemptRecord, **overrides: Any) -> WorkspaceReady:
    return WorkspaceReady(**{
        'worker': WORKER, 'spec_digest': record.spec_digest, 'input_digest': INPUTS, **overrides,
    })


def manifest(ref: RequestRef, *, never_started: bool = False, **overrides: Any) -> SealedManifest:
    evidence = ExitEvidence.NEVER_STARTED if never_started else ExitEvidence.CGROUP_EMPTY
    outcome = NotLaunched(reason='no sandbox') if never_started else Completed(result=AgentResult(success=True, output='done'))
    return SealedManifest(**{
        'request': ref, 'input_digest': INPUTS, 'base_sha': BASE, 'head_sha': HEAD, 'outcome': outcome,
        'outputs': (), 'covered': (), 'omissions': (),
        'exit_proof': ExitProof(evidence=evidence, observed_at=NOW, boot_id='boot-1'), **overrides,
    })


def result_sealed(ref: RequestRef, **overrides: Any) -> ResultSealed:
    return ResultSealed.of(manifest(ref, **overrides))


def result_stored(ref: RequestRef, **overrides: Any) -> ResultStored:
    return ResultStored(
        manifest_digest=manifest(ref, **overrides).content_digest(), location=f'agent-results/{ref.request_id}')


def sealed_as(manifest: SealedManifest, spec: AgentAttemptSpec) -> AttemptRecord:
    """The record of *spec*'s attempt once it ran and was sealed as *manifest*."""
    record = reserved(spec)
    for event in (
        workspace_ready(record, input_digest=record.pins.input_digest), StartIntended(), StartConfirmed(),
        ResultSealed.of(manifest),
    ):
        record = record.after(event, by=Owner.WORKFLOW, at=NOW, policy=POLICY)
    return record


def stored_in(directory: Path, record: AttemptRecord) -> AttemptRecord:
    """The *record* of a sealed attempt once its result is durable in *directory*."""
    assert record.sealed is not None
    event = ResultStored(manifest_digest=record.sealed.event.manifest_digest, location=str(directory))
    return record.after(event, by=Owner.WORKFLOW, at=NOW, policy=POLICY)


RUNNING_PROGRESS = ProgressObserved(process=ProcessState.RUNNING, transcript_turns=4, transcript_at=NOW)
EFFECT = EffectBegun(
    call_id='call-1', server='fused-memory', tool='add_memory', arguments_digest='f' * 64, idempotency_key='op-1')
APPLIED = EffectReported(call_id='call-1', outcome=EffectOutcome.APPLIED, response={'id': 'm-7'})
LOST = Fenced(reason=FenceReason.CHANNEL_LOST, detail='ssh exited 255')
UNANSWERED = Probed(worker=None, process=None, detail='connection timed out')
STILL_RUNNING = Probed(worker=WORKER, process=ProcessState.RUNNING, detail='cancel requested')
UNREACHABLE = Held(
    reason=HoldReason.WORKER_UNREACHABLE, detail='two probes timed out', next_action='probe again when the host is up')
CONFLICT = Held(
    reason=HoldReason.PUBLICATION_CONFLICT, detail='the branch moved', next_action='choose which tip to keep')
GIT_STEP = PublicationStep(target='refs/heads/task/15638', before=TIP, after=HEAD)
PLAN_STEP = PublicationStep(target='.task/plan.json', before='1' * 64, after='2' * 64)
PLAN = PublicationPlanned(steps=(GIT_STEP, PLAN_STEP))
ESCALATED = HandedToOperator(escalation_id='esc-15638-1')
RETRY = RetryOrdered(operator='leo', reason='the laptop is back')
GIVE_UP = Abandoned(
    operator='leo', reason='the disk died', loss='every edit since the dispatched tip',
    termination=Termination(kind=TerminationKind.HOST_ISOLATED, evidence='powered off and wiped'),
)


@dataclass(frozen=True)
class Move:
    """One event of a journey: who applies it, how long after the last one, and where it leads."""

    event: AttemptEvent
    leads_to: AttemptState
    by: Owner = Owner.WORKFLOW
    after_secs: float = 5.0


_RECOVERY, _OPERATOR = Owner.RECOVERY, Owner.OPERATOR


def _launch(record: AttemptRecord) -> tuple[Move, ...]:
    return (
        Move(workspace_ready(record), AttemptState.PREPARED),
        Move(StartIntended(), AttemptState.STARTING),
        Move(StartConfirmed(), AttemptState.RUNNING),
    )


def _delivery(ref: RequestRef, by: Owner) -> tuple[Move, ...]:
    return (
        Move(result_sealed(ref), AttemptState.SEALED, by),
        Move(result_stored(ref), AttemptState.STAGED, by),
        *_publication(by),
    )


def _publication(by: Owner) -> tuple[Move, ...]:
    return (
        Move(PLAN, AttemptState.PUBLISHING, by),
        Move(StepPublished(target=GIT_STEP.target), AttemptState.PUBLISHING, by),
        Move(StepPublished(target=PLAN_STEP.target), AttemptState.PUBLISHING, by),
        Move(Settled(), AttemptState.SETTLED, by),
        Move(RemoteCopyReaped(), AttemptState.SETTLED, by),
    )


def journeys(record: AttemptRecord) -> dict[str, tuple[Move, ...]]:
    """Ways one attempt can go from its reservation to its end; together they visit every state."""
    ref, launch = record.ref, _launch(record)
    lost = (*launch, Move(LOST, AttemptState.RECONCILING))
    held = (
        *lost,
        Move(UNANSWERED, AttemptState.RECONCILING, _RECOVERY),
        Move(UNANSWERED, AttemptState.RECONCILING, _RECOVERY),
        Move(UNREACHABLE, AttemptState.HELD, _RECOVERY),
    )
    return {
        'clean': (
            *launch,
            Move(LeaseRenewed(), AttemptState.RUNNING),
            Move(RUNNING_PROGRESS, AttemptState.RUNNING),
            Move(EFFECT, AttemptState.RUNNING),
            Move(APPLIED, AttemptState.RUNNING),
            *_delivery(ref, Owner.WORKFLOW),
        ),
        'refused before the start': (Move(Released(reason='wrong machine'), AttemptState.RELEASED),),
        'never launched by the worker': (
            *launch[:2],
            Move(result_sealed(ref, never_started=True), AttemptState.SEALED),
            Move(Released(reason='no sandbox'), AttemptState.RELEASED),
        ),
        'lost with an effect in flight, then recovered': (
            *launch,
            Move(EFFECT, AttemptState.RUNNING),
            Move(LOST, AttemptState.RECONCILING, _RECOVERY),
            Move(STILL_RUNNING, AttemptState.RECONCILING, _RECOVERY),
            Move(result_sealed(ref), AttemptState.SEALED, _RECOVERY),
            Move(result_stored(ref), AttemptState.STAGED, _RECOVERY),
            Move(APPLIED, AttemptState.STAGED, _RECOVERY),
            *_publication(_RECOVERY),
        ),
        'held, then collected': (*held, *_delivery(ref, _RECOVERY)),
        'held, escalated, retried, then collected': (
            *held,
            Move(ESCALATED, AttemptState.HELD, _RECOVERY),
            Move(RETRY, AttemptState.HELD, _OPERATOR),
            *_delivery(ref, _RECOVERY),
        ),
        'held, escalated, then abandoned': (
            *held,
            Move(ESCALATED, AttemptState.HELD, _RECOVERY),
            Move(GIVE_UP, AttemptState.ABANDONED, _OPERATOR),
        ),
        'publication conflict, then planned again': (
            *launch,
            *_delivery(ref, Owner.WORKFLOW)[:4],
            Move(CONFLICT, AttemptState.HELD),
            *_publication(_RECOVERY),
        ),
    }


def walk(record: AttemptRecord, moves: tuple[Move, ...], *, clock: WallClock) -> Iterator[AttemptRecord]:
    """*record* after each of *moves* in turn."""
    for move in moves:
        record = record.after(move.event, by=move.by, at=clock.advance(move.after_secs), policy=POLICY)
        yield record


def record_in(state: AttemptState, *, journey: str | None = None, clock: WallClock | None = None) -> AttemptRecord:
    """An attempt that has just reached *state*, on *journey* or on the first one that visits it."""
    clock, start = clock or WallClock(), reserved()
    if state is AttemptState.RESERVED:
        return start
    routes = journeys(start)
    for name in [journey] if journey else routes:
        for record in walk(start, routes[name], clock=WallClock(clock.now)):
            if record.state is state:
                clock.now = record.updated_at
                return record
    raise AssertionError(f'no journey {journey or ""} visits {state}')
