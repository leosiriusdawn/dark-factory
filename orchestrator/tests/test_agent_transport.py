"""One remote attempt from its lease to its stored result (plans/remote-agent-workers-prd.md §3, §4)."""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Callable
from typing import Any

import pytest
from _agent_attempt_fakes import WallClock
from _agent_transport_rig import CREDENTIAL, VERDICT, TransportRig, rig, worker_host
from _agent_worker_peer import input_objects
from _fake_ssh import CONNECT_REFUSED

from orchestrator.agent_attempt_state import AttemptState, Owner
from orchestrator.agent_execution import AgentAttemptSpec, AttemptRefused
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import Heartbeat, OutputKind, Phase, ProcessState, Progress
from orchestrator.agent_transport import RemoteWork
from orchestrator.agent_worker_store import WorkerStore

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
        first = await self._journaled(rig, lambda record: record.progress)

        clock.advance(10)
        await rig.worker.say(Heartbeat)
        renewed = await self._journaled(rig, lambda record: record.deadline != first.deadline)
        clock.advance(10)
        await rig.worker.say(Progress, process=ProcessState.RUNNING, transcript_turns=7, transcript_at=clock.now)
        noted = await self._journaled(rig, lambda record: record.progress != first.progress)
        rig.worker.finishes.set()
        await running

        assert first.deadline is not None and renewed.deadline is not None
        assert (renewed.deadline - first.deadline).total_seconds() == 10
        assert noted.progress is not None and noted.progress.event.transcript_turns == 7
        assert noted.deadline == renewed.deadline

    @staticmethod
    async def _journaled(rig: TransportRig, holds: Callable[[Any], object]) -> Any:
        """The attempt's record once *holds* is true of it."""
        while not holds(record := await rig.record()):
            await asyncio.sleep(0.01)
        return record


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

    async def test_by_a_host_that_is_gone(self, rig: TransportRig) -> None:
        rig.unreachable = CONNECT_REFUSED

        assert CONNECT_REFUSED in await self._refusal(rig, await rig.leased())
        assert await rig.host_failures() == 1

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


async def test_a_stored_result_ends_the_hosts_run_of_failures(rig: TransportRig) -> None:
    rig.unreachable = CONNECT_REFUSED
    with pytest.raises(AttemptRefused):
        await rig.transport().run(await rig.leased(), CREDENTIAL)
    failures = await rig.host_failures()
    rig.unreachable, rig.connections = None, 0

    await rig.transport().run(await rig.leased(generation=2), CREDENTIAL)

    assert (failures, await rig.host_failures()) == (1, 0)
