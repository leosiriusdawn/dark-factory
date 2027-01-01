"""One remote attempt from its lease to its stored result (plans/remote-agent-workers-prd.md §3, §4)."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import os
import shutil
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import NoReturn

import pytest
from _agent_attempt_fakes import GIVE_UP, UNREACHABLE, WallClock
from _agent_frame_relay import Fate, FrameFault
from _agent_transport_rig import CREDENTIAL, VERDICT, TransportRig, rig, worker_host
from _agent_worker_peer import input_objects, seal_review
from _fake_ssh import CONNECT_REFUSED
from _poll_responsive import poll_responsive

from orchestrator.agent_attempt_state import (
    AttemptState,
    Fenced,
    FenceReason,
    LeasePolicy,
    LeaseRefused,
    Owner,
    Refusal,
)
from orchestrator.agent_bootstrap import AgentHostProof
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import AgentAttemptSpec, AttemptRefused, AttemptUnresolved
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import (
    Heartbeat,
    OutputKind,
    Phase,
    ProcessState,
    Progress,
    Side,
    TransportPolicy,
)
from orchestrator.agent_transport import AgentTransport, RemoteCopyKept, RemoteWork
from orchestrator.agent_worker_store import WorkerStore
from orchestrator.deployed_sha import DeployedSha

__all__ = ['rig', 'worker_host']

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


class TestARun:
    async def test_its_result_is_stored_here_and_acknowledged_there(self, rig: TransportRig) -> None:
        work = await rig.leased()

        result = await rig.transport().run(work, CREDENTIAL)

        [verdict] = result.files(OutputKind.VERDICT)
        assert verdict.path.read_bytes() == VERDICT
        assert (result.identity, result.session_id) == (rig.spec.identity, rig.spec.launch.session_id)
        record = await rig.record()
        assert (record.state, record.owner) == (AttemptState.STAGED, Owner.WORKFLOW)
        assert record.stored is not None and record.stored.event.location == str(result.directory)
        assert rig.phase() is Phase.ACKNOWLEDGED
        assert rig.worker.credential == CREDENTIAL
        assert len(rig.host_refs()) == 2

    async def test_every_step_is_journaled_before_the_next_leaves(self, rig: TransportRig) -> None:
        work = await rig.leased()

        await rig.transport().run(work, CREDENTIAL)

        inputs = [('chunk', AttemptState.RESERVED)] * 2
        assert rig.seen == [
            ('preflight', AttemptState.RESERVED), ('refs', AttemptState.RESERVED), ('inspect', AttemptState.RESERVED),
            ('prepare', AttemptState.RESERVED), *inputs, ('start', AttemptState.STARTING),
            ('collect', AttemptState.SEALED), ('acknowledge', AttemptState.STAGED),
        ]

    async def test_a_heartbeat_keeps_it_alive_and_progress_is_only_noted(self, rig: TransportRig) -> None:
        clock = WallClock()
        rig.ledger = AgentLedger(rig.ledger.db_path, wall_time_source=clock)
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        first = await rig.journaled(lambda record: record.progress)

        clock.advance(10)
        await rig.worker.say(Heartbeat)
        renewed = await rig.journaled(lambda record: record.deadline != first.deadline)
        clock.advance(10)
        await rig.worker.say(Progress, process=ProcessState.RUNNING, transcript_turns=7, transcript_at=clock.now)
        noted = await rig.journaled(lambda record: record.progress != first.progress)
        rig.worker.finishes.set()
        await running

        assert first.deadline is not None and renewed.deadline is not None
        assert (renewed.deadline - first.deadline).total_seconds() == 10
        assert noted.progress is not None and noted.progress.event.transcript_turns == 7
        assert noted.deadline == renewed.deadline


def _with_other_inputs(work: RemoteWork) -> RemoteWork:
    return dataclasses.replace(work, inputs=AttemptInputs(*input_objects('{"steps": ["another"]}')))


def _with_another_prompt(work: RemoteWork) -> RemoteWork:
    spec = work.spec
    launch = spec.launch.model_copy(update={'prompt': 'Do something else.'})
    return dataclasses.replace(work, spec=AgentAttemptSpec(**{**dict(spec), 'launch': launch}))


def _on_another_host(work: RemoteWork) -> RemoteWork:
    return dataclasses.replace(work, target=dataclasses.replace(work.target, name='another-box'))


class TestRefusedBeforeTheStart:
    """Nothing was launched, so the task may run on this machine, and the journal proves it."""

    async def _refusal(self, rig: TransportRig, work: RemoteWork) -> str:
        with pytest.raises(AttemptRefused) as refused:
            await rig.transport().run(work, CREDENTIAL)
        record = await rig.record()
        assert record.state is AttemptState.RELEASED and record.release is not None
        assert record.release.event.reason == str(refused.value)
        assert 'start' not in rig.kinds()
        assert rig.worker.credential is None
        return str(refused.value)

    async def test_by_the_host_check(self, rig: TransportRig) -> None:
        rig.refuses_preflight = True

        assert 'is not ready' in await self._refusal(rig, await rig.leased())
        assert rig.kinds() == ['preflight']
        assert await rig.host_failures() == 1

    async def test_by_the_hosts_repository(self, rig: TransportRig) -> None:
        rig.ssh.refuse((1, 'no space left'), (1, 'no space left'))

        assert 'no space left' in await self._refusal(rig, await rig.leased())
        assert 'inspect' not in rig.kinds()
        assert await rig.host_failures() == 1

    async def test_by_a_host_that_is_gone(self, rig: TransportRig, caplog: pytest.LogCaptureFixture) -> None:
        rig.unreachable = CONNECT_REFUSED

        assert CONNECT_REFUSED in await self._refusal(rig, await rig.leased())
        assert await rig.host_failures() == 1
        assert _errors(caplog) == []

    @pytest.mark.parametrize('pin', ['base_sha', 'tip_sha'])
    async def test_by_a_commit_this_workstation_does_not_have(self, rig: TransportRig, pin: str) -> None:
        reason = await self._refusal(rig, await rig.leased(**{pin: '9' * 40}))

        assert pin in reason and '9' * 40 in reason
        assert rig.kinds() == []
        assert await rig.host_failures() == 0

    async def test_by_a_spec_that_is_too_long_to_send(self, rig: TransportRig) -> None:
        rig.ledger = AgentLedger(
            rig.ledger.db_path, policy=LeasePolicy(transport=TransportPolicy(max_control_bytes=100_000)))

        assert 'oversize' in await self._refusal(rig, await rig.leased(prompt='x' * 100_000))
        assert 'prepare' not in rig.kinds()
        assert await rig.host_failures() == 0

    @pytest.mark.security_invariant
    @pytest.mark.parametrize('other', [
        {'machine_id': 'b' * 32}, {'principal': 'another-login'}, {'factory_sha': 'e' * 40},
    ], ids=lambda other: next(iter(other)))
    async def test_by_a_worker_that_is_another_one(self, rig: TransportRig, other: dict[str, str]) -> None:
        rig.worker.identity = rig.worker.identity.model_copy(update=other)

        assert next(iter(other)) in await self._refusal(rig, await rig.leased())
        assert rig.kinds()[-1] == 'inspect'
        assert await rig.host_failures() == 1

    @pytest.mark.parametrize(('altered', 'named'), [
        (_with_other_inputs, 'input_digest'), (_with_another_prompt, 'spec_digest'), (_on_another_host, 'host'),
    ])
    async def test_by_work_that_is_not_what_was_leased(
        self, rig: TransportRig, altered: Callable[[RemoteWork], RemoteWork], named: str,
    ) -> None:
        assert named in await self._refusal(rig, altered(await rig.leased()))
        assert rig.kinds() == []
        assert await rig.host_failures() == 0

    async def test_by_a_worker_that_holds_the_attempt_already(self, rig: TransportRig) -> None:
        work = await rig.leased()
        WorkerStore(rig.spool).admit(rig.spec)

        assert 'preparing' in await self._refusal(rig, work)
        assert 'prepare' not in rig.kinds()

    async def test_by_a_worker_that_cannot_run_it(self, rig: TransportRig) -> None:
        rig.worker.refuses = 'this kernel has no sandbox'

        assert await self._refusal(rig, await rig.leased()) == 'this kernel has no sandbox'
        assert await rig.host_failures() == 0


async def test_a_worker_that_cannot_launch_it_after_all_is_a_refusal_too(rig: TransportRig) -> None:
    rig.worker.refuses_start = 'no slice for its processes'

    with pytest.raises(AttemptRefused, match='no slice for its processes'):
        await rig.transport().run(await rig.leased(), CREDENTIAL)

    record = await rig.record()
    assert (record.state, record.stored) == (AttemptState.RELEASED, None)
    assert record.sealed is not None and record.sealed.event.never_launched
    assert await rig.host_failures() == 0


def _errors(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


class TestAnErrorNobodyForesaw:
    """A fault in this code, which must not pass for a refusal like any other."""

    @staticmethod
    def _broken(_: object) -> NoReturn:
        raise KeyError(f'plan of {CREDENTIAL}')

    async def test_before_the_start_it_is_a_refusal_whose_whole_story_is_logged(
        self, rig: TransportRig, caplog: pytest.LogCaptureFixture,
    ) -> None:
        async def preflight(target: AgentHostTarget) -> AgentHostProof:
            self._broken(target)

        with pytest.raises(AttemptRefused, match='KeyError.*plan of') as refused:
            await rig.transport(preflight=preflight).run(await rig.leased(), CREDENTIAL)

        [told] = _errors(caplog)
        assert str(rig.ref.request_id) in told
        assert 'Traceback' in told and 'in _broken' in told and 'KeyError' in told
        assert CREDENTIAL not in told and CREDENTIAL not in str(refused.value)
        assert await rig.host_failures() == 0

    async def test_after_the_start_the_fence_says_that_it_was_one(self, rig: TransportRig) -> None:
        with pytest.raises(AttemptUnresolved, match='KeyError'):
            await rig.transport(find_profile=self._broken).run(await rig.leased(), CREDENTIAL)

        assert await _fence(rig) is FenceReason.UNEXPECTED_FAILURE
        assert await rig.host_failures() == 0

    async def test_from_a_retrieval_it_comes_with_its_cause(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)

        with pytest.raises(AttemptUnresolved) as unresolved:
            await rig.transport(find_profile=self._broken).retrieve(rig.ref, by=Owner.RECOVERY, reason='lost')

        assert isinstance(unresolved.value.__cause__, KeyError)


async def test_a_stored_result_ends_the_hosts_run_of_failures(rig: TransportRig) -> None:
    rig.unreachable = CONNECT_REFUSED
    with pytest.raises(AttemptRefused):
        await rig.transport().run(await rig.leased(), CREDENTIAL)
    failures = await rig.host_failures()
    rig.unreachable, rig.connections = None, 0

    await rig.transport().run(await rig.leased(generation=2), CREDENTIAL)

    assert (failures, await rig.host_failures()) == (1, 0)


def _cut(kind: str, fate: Fate, *, sender: Side = Side.WORKER, nth: int = 1) -> tuple[FrameFault, ...]:
    return (FrameFault(sender, kind, fate, nth),)


async def _unresolved(rig: TransportRig, work: RemoteWork | None = None) -> str:
    with pytest.raises(AttemptUnresolved) as unresolved:
        await rig.transport().run(work or await rig.leased(), CREDENTIAL)
    assert unresolved.value.request_id == rig.ref.request_id
    return unresolved.value.reason


async def _retrieve(rig: TransportRig) -> CollectedAttempt:
    return await rig.transport().retrieve(rig.ref, by=Owner.RECOVERY, reason='the link was lost')


async def _fence(rig: TransportRig) -> FenceReason:
    record = await rig.record()
    assert record.owner is Owner.RECOVERY and record.fence is not None
    return record.fence.event.reason


def _verdict_of(result: CollectedAttempt) -> bytes:
    [verdict] = result.files(OutputKind.VERDICT)
    return verdict.path.read_bytes()


class TestALostConnection:
    @pytest.mark.parametrize('fate', [Fate.CUT_BEFORE, Fate.CUT_AFTER])
    async def test_around_the_start_nobody_knows_what_happened(self, rig: TransportRig, fate: Fate) -> None:
        rig.faults[0] = _cut('start', fate, sender=Side.CONTROLLER)
        rig.worker.finishes.clear()

        await _unresolved(rig)

        assert (await rig.record()).state is AttemptState.RECONCILING
        assert await _fence(rig) is FenceReason.CHANNEL_LOST
        assert await rig.host_failures() == 1
        assert rig.connections == 1

    async def test_as_the_seal_comes_the_same_request_is_retrieved_after_a_restart(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)

        result = await _retrieve(rig)

        assert _verdict_of(result) == VERDICT
        assert result.identity == rig.spec.identity
        record = await rig.record()
        assert (record.state, record.owner) == (AttemptState.STAGED, Owner.RECOVERY)
        assert rig.phase() is Phase.ACKNOWLEDGED
        assert rig.kinds().count('start') == 1

    async def test_once_sealed_it_is_asked_once_more_for_what_is_missing(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('chunk', Fate.CUT_WITHIN, nth=2)

        result = await rig.transport().run(await rig.leased(), CREDENTIAL)

        assert _verdict_of(result) == VERDICT
        assert [len(objects) for objects in rig.arrived] == [0, 1]
        assert len(rig.objects()) == 3
        assert rig.arrived[1].items() <= rig.objects().items(), 'what had arrived was replaced'
        assert (await rig.record()).owner is Owner.WORKFLOW

    async def test_another_machine_behind_the_second_connection_is_fenced_as_that(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('chunk', Fate.CUT_WITHIN)
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await rig.journaled(lambda record: record.progress)
        rig.worker.identity = rig.worker.identity.model_copy(update={'machine_id': 'b' * 32})
        rig.worker.finishes.set()

        with pytest.raises(AttemptUnresolved, match='machine_id'):
            await running

        assert ((await rig.record()).state, await _fence(rig)) == (AttemptState.SEALED, FenceReason.WORKER_MISMATCH)

    async def test_a_second_loss_leaves_it_to_recovery(self, rig: TransportRig) -> None:
        rig.faults[0] = rig.faults[1] = _cut('chunk', Fate.CUT_WITHIN)

        await _unresolved(rig)

        assert ((await rig.record()).state, await _fence(rig)) == (AttemptState.SEALED, FenceReason.CHANNEL_LOST)
        assert rig.connections == 2
        assert _verdict_of(await _retrieve(rig)) == VERDICT

    async def test_an_object_that_went_bad_here_is_fetched_again(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('chunk', Fate.CUT_WITHIN, nth=2)
        rig.faults[1] = _cut('status', Fate.CUT_BEFORE)
        await _unresolved(rig)
        [arrived] = rig.objects()
        arrived.write_bytes(arrived.read_bytes()[:-1] + b'!')

        with pytest.raises(AttemptUnresolved, match=arrived.name):
            await _retrieve(rig)

        assert rig.phase() is Phase.SEALED
        assert _verdict_of(await _retrieve(rig)) == VERDICT

    @pytest.mark.parametrize('fault', [
        _cut('acknowledge', Fate.CUT_BEFORE, sender=Side.CONTROLLER), _cut('status', Fate.CUT_BEFORE, nth=2),
    ], ids=['receipt', 'its-answer'])
    async def test_around_the_receipt_the_result_counts(
        self, rig: TransportRig, fault: tuple[FrameFault, ...],
    ) -> None:
        rig.faults[0] = fault

        result = await rig.transport().run(await rig.leased(), CREDENTIAL)

        assert _verdict_of(result) == VERDICT
        assert (await rig.record()).state is AttemptState.STAGED

    @pytest.mark.parametrize('fault', [_cut('chunk', Fate.GARBLED), _cut('chunk', Fate.REPEATED)],
                             ids=['garbled', 'repeated'])
    async def test_bytes_that_were_changed_on_the_way_are_no_result(
        self, rig: TransportRig, fault: tuple[FrameFault, ...],
    ) -> None:
        rig.faults[0] = fault

        await _unresolved(rig)

        assert (await rig.record()).stored is None
        assert await _fence(rig) is FenceReason.PROTOCOL_VIOLATION
        assert await rig.host_failures() == 1
        assert 'acknowledge' not in rig.kinds()
        assert rig.connections == 1

    async def test_another_manifest_than_the_journaled_one_is_no_result(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('chunk', Fate.CUT_BEFORE)
        rig.faults[1] = _cut('status', Fate.CUT_BEFORE)
        await _unresolved(rig)
        attempt = rig.spooled()
        assert attempt is not None
        shutil.rmtree(attempt.workspace_dir.parent)
        seal_review(WorkerStore(rig.spool).admit(rig.spec), {'markup_outbox/forged': b'forged'})

        with pytest.raises(AttemptUnresolved, match='manifest_digest'):
            await _retrieve(rig)

        assert (await rig.record()).stored is None
        assert 'acknowledge' not in rig.kinds()


class TestRetrieving:
    async def test_an_attempt_that_never_started_is_ended_and_may_run_here(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('start', Fate.CUT_BEFORE, sender=Side.CONTROLLER)
        await _unresolved(rig)

        with pytest.raises(AttemptRefused, match='the link was lost'):
            await _retrieve(rig)

        assert (await rig.record()).state is AttemptState.RELEASED
        with pytest.raises(AttemptRefused, match='the link was lost'):
            await _retrieve(rig)
        assert rig.connections == 2

    @pytest.mark.timing(reason='the time a worker has to end an attempt is the behaviour under test')
    async def test_one_that_does_not_stop_in_time_is_collected_later(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('start', Fate.CUT_AFTER, sender=Side.CONTROLLER)
        rig.worker.finishes.clear()
        rig.worker.heeds_cancel = False
        await _unresolved(rig)
        await poll_responsive(lambda: rig.phase() is Phase.RUNNING, label='the agent to run')

        patient, rig.ledger = rig.ledger, AgentLedger(
            rig.ledger.db_path, policy=LeasePolicy(transport=TransportPolicy(probe_secs=1.0)))
        with pytest.raises(AttemptUnresolved, match='still runs'):
            await _retrieve(rig)
        rig.ledger = patient
        record, attempt = await rig.record(), rig.spooled()
        await rig.worker.end()

        assert record.last_answer is not None and record.last_answer.event.process is ProcessState.RUNNING
        assert attempt is not None and attempt.record().cancel_reason == 'the link was lost'
        assert _verdict_of(await _retrieve(rig)) == VERDICT

    async def test_a_host_that_is_gone_is_a_probe_nobody_answered(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)
        rig.unreachable = CONNECT_REFUSED

        for _ in range(2):
            with pytest.raises(AttemptUnresolved, match=CONNECT_REFUSED):
                await _retrieve(rig)

        assert (await rig.record()).unanswered_probes == 2
        assert await rig.host_failures() == 3

    async def test_another_machine_in_its_place_answers_nothing(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)
        rig.worker.identity = rig.worker.identity.model_copy(update={'machine_id': 'b' * 32})

        with pytest.raises(AttemptUnresolved, match='machine_id'):
            await _retrieve(rig)

        assert (await rig.record()).unanswered_probes == 1
        assert rig.kinds()[-1] == 'inspect'

    async def test_a_worker_that_does_not_know_it_says_so_to_the_journal(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('start', Fate.CUT_BEFORE, sender=Side.CONTROLLER)
        await _unresolved(rig)
        attempt = rig.spooled()
        assert attempt is not None
        shutil.rmtree(attempt.workspace_dir.parent)

        with pytest.raises(AttemptUnresolved, match='does not know'):
            await _retrieve(rig)

        record = await rig.record()
        assert record.last_answer is not None and record.last_answer.event.process is ProcessState.NOT_STARTED
        assert record.state is AttemptState.RECONCILING

    async def test_a_stored_result_needs_no_worker(self, rig: TransportRig) -> None:
        result = await rig.transport().run(await rig.leased(), CREDENTIAL)
        rig.unreachable = CONNECT_REFUSED

        assert await _retrieve(rig) == result
        assert rig.connections == 1

    async def test_an_attempt_its_workflow_still_has_is_left_alone(self, rig: TransportRig) -> None:
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await poll_responsive(lambda: rig.phase() is Phase.RUNNING, label='the agent to run')

        with pytest.raises(LeaseRefused) as refused:
            await _retrieve(rig)
        rig.worker.finishes.set()

        assert refused.value.code is Refusal.NOT_OWNER
        assert _verdict_of(await running) == VERDICT
        assert 'cancel' not in rig.kinds()


class TestTheEndOfTheWorkflowsTurn:
    async def test_what_recovery_took_over_the_run_does_not_publish(self, rig: TransportRig) -> None:
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await rig.journaled(lambda record: record.progress)

        await rig.ledger.apply(
            rig.ref, Fenced(reason=FenceReason.LEASE_EXPIRED, detail='overdue'), by=Owner.RECOVERY)
        result = await _retrieve(rig)

        with pytest.raises(AttemptUnresolved):
            await running
        record = await rig.record()
        assert record.fence is not None and record.fence.event.reason is FenceReason.LEASE_EXPIRED
        assert (record.state, _verdict_of(result)) == (AttemptState.STAGED, VERDICT)

    async def test_a_cancelled_run_is_fenced_and_its_worker_told_to_stop(self, rig: TransportRig) -> None:
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await rig.journaled(lambda record: record.progress)

        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running

        assert await _fence(rig) is FenceReason.CANCELLED
        assert rig.kinds()[-1] == 'cancel'
        assert _verdict_of(await _retrieve(rig)) == VERDICT

    async def test_one_cancelled_before_its_start_is_released(self, rig: TransportRig) -> None:
        work = await rig.leased()
        asked = asyncio.Event()

        async def never(_target: object) -> AgentHostProof:
            asked.set()
            await asyncio.Event().wait()
            raise AssertionError('unreachable')

        running = asyncio.create_task(rig.transport(preflight=never).run(work, CREDENTIAL))
        await asked.wait()
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await running

        assert (await rig.record()).state is AttemptState.RELEASED

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes anywhere')
    async def test_a_disk_that_takes_nothing_costs_no_result(self, rig: TransportRig) -> None:
        rig.results.mkdir(mode=0o500)

        await _unresolved(rig)
        fence = await _fence(rig)
        rig.results.chmod(0o700)

        assert fence is FenceReason.DELIVERY_FAILED
        assert 'acknowledge' not in rig.kinds()
        assert await rig.host_failures() == 0
        assert _verdict_of(await _retrieve(rig)) == VERDICT

    async def test_a_lease_that_ran_out_is_fenced_as_that(self, rig: TransportRig) -> None:
        clock = WallClock()
        rig.ledger = AgentLedger(rig.ledger.db_path, wall_time_source=clock)
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await rig.journaled(lambda record: record.progress)

        clock.advance(3600)
        await rig.worker.say(Heartbeat)

        with pytest.raises(AttemptUnresolved, match='expired'):
            await running
        assert await _fence(rig) is FenceReason.LEASE_EXPIRED
        assert rig.kinds()[-1] == 'cancel'

    async def test_a_journal_that_cannot_be_written_resolves_nothing(self, rig: TransportRig) -> None:
        work = await rig.leased()
        rig.worker.finishes.clear()
        running = asyncio.create_task(rig.transport().run(work, CREDENTIAL))
        await rig.journaled(lambda record: record.progress)

        rig.ledger.db_path.write_bytes(b'no longer a journal' * 1000)
        for stale in ('-wal', '-shm'):
            rig.ledger.db_path.with_name(rig.ledger.db_path.name + stale).unlink(missing_ok=True)
        await rig.worker.say(Heartbeat)

        with pytest.raises(AttemptUnresolved, match='journal'):
            await running

    async def test_a_lease_can_be_run_once(self, rig: TransportRig) -> None:
        work = await rig.leased()
        result = await rig.transport().run(work, CREDENTIAL)

        assert 'staged' in await _unresolved(rig, work)
        assert await _retrieve(rig) == result
        assert (await rig.record()).fence is None


@pytest.mark.security_invariant
async def test_the_credential_is_in_no_text_even_if_ssh_repeats_it(
    rig: TransportRig, caplog: pytest.LogCaptureFixture,
) -> None:
    rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
    rig.last_words = f'debug1: received {CREDENTIAL}'

    with pytest.raises(AttemptUnresolved) as unresolved:
        await rig.transport().run(await rig.leased(), CREDENTIAL)

    reported = ''.join(traceback.format_exception(unresolved.value))
    assert 'debug1: received' in unresolved.value.reason
    assert CREDENTIAL not in reported and CREDENTIAL not in caplog.text
    for file in (path for path in rig.host.root.rglob('*') if path.is_file()):
        assert CREDENTIAL.encode() not in file.read_bytes(), file


def _spool_entries(rig: TransportRig) -> list[str]:
    attempt = rig.spooled()
    return [] if attempt is None else sorted(entry.name for entry in attempt.workspace_dir.parent.iterdir())


async def _abandoned(rig: TransportRig) -> None:
    """An attempt whose sealed work never came here, and whose loss an operator accepted."""
    rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
    await _unresolved(rig)
    for event, by in ((UNREACHABLE, Owner.RECOVERY), (GIVE_UP, Owner.OPERATOR)):
        await rig.ledger.apply(rig.ref, event, by=by)


class TestReleasingTheWorkersCopy:
    async def test_only_the_workers_record_and_the_result_here_stay(self, rig: TransportRig) -> None:
        result = await rig.transport().run(await rig.leased(), CREDENTIAL)

        await rig.transport().reap(rig.ref)

        record = await rig.record()
        assert record.reaped_at is not None
        assert (rig.phase(), _spool_entries(rig), rig.host_refs()) == (Phase.REAPED, ['attempt.json'], [])
        assert await _retrieve(rig) == result

        asked = rig.connections, list(rig.kinds())
        await rig.transport().reap(rig.ref)
        assert (rig.connections, rig.kinds()) == asked
        assert (await rig.record()).reaped_at == record.reaped_at

    async def test_a_receipt_that_was_lost_is_repeated_first(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('acknowledge', Fate.CUT_BEFORE, sender=Side.CONTROLLER)
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        assert rig.phase() is Phase.SEALED

        await rig.transport().reap(rig.ref)

        assert rig.phase() is Phase.REAPED
        assert rig.kinds()[-4:] == ['inspect', 'acknowledge', 'reap', 'ssh']

    @pytest.mark.parametrize(('fault', 'left'), [
        (_cut('inspect', Fate.CUT_BEFORE, sender=Side.CONTROLLER), None),
        (_cut('chunk', Fate.CUT_BEFORE, sender=Side.CONTROLLER), Phase.PREPARING),
        (_cut('ready', Fate.CUT_BEFORE), Phase.READY),
    ], ids=['unknown', 'preparing', 'ready'])
    async def test_one_released_before_its_start_leaves_nothing_there(
        self, rig: TransportRig, fault: tuple[FrameFault, ...], left: Phase | None,
    ) -> None:
        rig.faults[0] = fault
        with pytest.raises(AttemptRefused):
            await rig.transport().run(await rig.leased(), CREDENTIAL)
        assert (rig.phase(), len(rig.host_refs())) == (left, 2)

        await rig.transport().reap(rig.ref)

        assert (await rig.record()).reaped_at is not None
        assert rig.phase() is (None if left is None else Phase.REAPED)
        assert rig.host_refs() == []

    async def test_the_only_copy_is_not_even_asked_for(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)

        with pytest.raises(LeaseRefused):
            await rig.transport().reap(rig.ref)

        assert rig.connections == 1

    async def test_an_abandoned_copy_goes_only_by_an_operators_word(self, rig: TransportRig) -> None:
        await _abandoned(rig)

        with pytest.raises(LeaseRefused) as refused:
            await rig.transport().reap(rig.ref)
        assert (refused.value.code, rig.connections) == (Refusal.UNPROVEN, 1)
        await rig.transport().reap(rig.ref, discarded_by='leo')

        assert (await rig.record()).reaped_at is not None
        assert rig.phase() is Phase.REAPED

    async def test_a_worker_that_holds_another_result_keeps_it(self, rig: TransportRig) -> None:
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        attempt = rig.spooled()
        assert attempt is not None
        shutil.rmtree(attempt.workspace_dir.parent)
        seal_review(WorkerStore(rig.spool).admit(rig.spec), {'markup_outbox/forged': b'forged'})

        with pytest.raises(RemoteCopyKept, match='manifest_digest'):
            await rig.transport().reap(rig.ref)

        assert (rig.phase(), (await rig.record()).reaped_at) == (Phase.SEALED, None)
        assert len(rig.host_refs()) == 2

    async def test_a_deletion_that_fails_is_told_and_can_be_repeated(self, rig: TransportRig) -> None:
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        away = rig.repository.rename(rig.repository.with_name('unmounted'))

        with pytest.raises(RemoteCopyKept, match='acknowledged'):
            await rig.transport().reap(rig.ref)
        kept = await rig.record()
        away.rename(rig.repository)
        await rig.transport().reap(rig.ref)

        assert kept.reaped_at is None
        assert (await rig.record()).reaped_at is not None
        assert rig.host_refs() == []

    async def test_refs_that_stay_are_told_and_can_be_deleted_later(self, rig: TransportRig) -> None:
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        rig.ssh.refuse((255, CONNECT_REFUSED))

        with pytest.raises(RemoteCopyKept, match=CONNECT_REFUSED):
            await rig.transport().reap(rig.ref)
        kept = await rig.record()
        await rig.transport().reap(rig.ref)

        assert kept.reaped_at is None
        assert ((await rig.record()).reaped_at is None, rig.host_refs()) == (False, [])

    async def test_a_worker_that_is_gone_is_told(self, rig: TransportRig) -> None:
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        rig.unreachable = CONNECT_REFUSED

        with pytest.raises(RemoteCopyKept, match=CONNECT_REFUSED):
            await rig.transport().reap(rig.ref)

        assert (await rig.record()).reaped_at is None

    async def test_another_attempt_on_the_host_keeps_what_it_has(self, rig: TransportRig) -> None:
        await rig.transport().run(await rig.leased(), CREDENTIAL)
        first, rig.connections = rig.ref, 0
        await rig.transport().run(await rig.leased(task_id='43'), CREDENTIAL)
        entries = _spool_entries(rig)

        await rig.transport().reap(first)

        assert rig.phase() is Phase.ACKNOWLEDGED
        assert _spool_entries(rig) == entries and 'spec.json' in entries
        assert [str(rig.ref.request_id) in ref for ref in rig.host_refs()] == [True, True]


class TestAControllerThatDoesNotKnowItsOwnCommit:
    """It can finish what is there, and launches nothing, because no host could be made to match it."""

    @pytest.mark.parametrize(('deployed', 'checkout'), [
        (None, Path('/srv/factory')), (DeployedSha('a' * 40, indeterminate=False, dirty_wire_path=False), None),
    ], ids=['no commit', 'no checkout'])
    async def test_has_no_host_check(self, rig: TransportRig, deployed: DeployedSha | None, checkout: Path | None) -> None:
        transport = AgentTransport.for_project(
            rig.host.checkouts.controller, ledger=rig.ledger, deployed_sha=deployed, code_checkout=checkout)
        work = await rig.leased()

        with pytest.raises(AttemptRefused, match='commit'):
            await transport.run(work, CREDENTIAL)

        record = await rig.record()
        assert (record.state, rig.connections) == (AttemptState.RELEASED, 0)
        assert await rig.host_failures() == 0

    async def test_retrieves_and_reaps(self, rig: TransportRig) -> None:
        rig.faults[0] = _cut('seal', Fate.CUT_BEFORE)
        await _unresolved(rig)
        transport = rig.transport(knows_its_commit=False)

        result = await transport.retrieve(rig.ref, by=Owner.RECOVERY, reason='a restart')
        await transport.reap(rig.ref)

        assert _verdict_of(result) == VERDICT
        assert (await rig.record()).reaped_at is not None
