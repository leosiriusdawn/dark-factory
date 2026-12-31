"""What a worker says about an attempt it does not run, or cannot answer for (plans/remote-agent-workers-prd.md §3, §4)."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import socket
import subprocess
import sys
import threading
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _agent_worker_peer import (
    NO_INPUTS,
    PLAN_TEXT,
    Controller,
    WorkerHost,
    connected_streams,
    input_objects,
    worker_host,
)
from _fake_review_cli import executable
from df_pytest_child_env import workspace_child_env
from shared.backends import Backend
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_protocol import (
    Acknowledge,
    Cancel,
    Chunk,
    ExitEvidence,
    Fault,
    FaultCode,
    Heartbeat,
    Interrupted,
    NotLaunched,
    Phase,
    Prepare,
    ProcessState,
    Ready,
    Reap,
    RequestRef,
    Seal,
    Side,
    Start,
    Status,
    TransportPolicy,
    WorkerIdentity,
)
from orchestrator.agent_supervision import HostProcesses
from orchestrator.agent_worker import AgentWorker, worker_identity
from orchestrator.agent_worker_profiles import WorkerProfile, profile_for
from orchestrator.agent_worker_store import WorkerStore

host = worker_host

_IDENTITY = WorkerIdentity(machine_id='m-1', principal='df-agent', boot_id='boot-1', factory_sha='a' * 40)
_MANIFEST, _OBJECTS = input_objects()
_PLAN_DIGEST = _MANIFEST.entries[0].sha256
#: Above the kernel's highest pid (PID_MAX_LIMIT), so no process or group has it.
_NOBODYS_PID = 2**22 + 1


class _Worker:
    """A worker's machine that takes one connection after another."""

    def __init__(self, host: WorkerHost) -> None:
        self.host = host
        self.root = host.root / 'spool'
        self.find_profile: Callable[[AgentAttemptSpec], WorkerProfile] = profile_for
        self.processes = HostProcesses()
        self.served: bool | None = None
        """What the worker of the last connection to end answered for its part."""

    def held(self, spec: AgentAttemptSpec) -> Phase | None:
        attempt = WorkerStore(self.root).find(RequestRef.of(spec))
        return None if attempt is None else attempt.record().phase

    @contextlib.asynccontextmanager
    async def connection(
        self, spec: AgentAttemptSpec, policy: TransportPolicy | None = None,
    ) -> AsyncIterator[Controller]:
        async with connected_streams(policy) as (ours, theirs):
            worker = AgentWorker(
                theirs, WorkerStore(self.root), repository=self.host.checkouts.worker, identity=_IDENTITY,
                find_profile=self.find_profile, processes=self.processes)
            serving = asyncio.create_task(worker.serve())
            try:
                yield Controller(ours, spec)
            finally:
                await ours.close()
                self.served = await serving


@pytest.fixture
def worker(host: WorkerHost) -> _Worker:
    return _Worker(host)


@pytest.mark.medium
@pytest.mark.asyncio
class TestAnAttemptBecomesReady:
    async def test_a_request_nobody_sent_is_new(self, worker: _Worker) -> None:
        async with worker.connection(worker.host.checkouts.spec()) as controller:
            status = await controller.ask()

        assert (status.phase, status.process) == (Phase.NEW, ProcessState.NOT_STARTED)
        assert status.worker == _IDENTITY
        assert status.spec_digest is None

    async def test_the_inputs_arrive_and_the_checkout_is_made(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            ready = await controller.until(Ready)
            status = await controller.ask()

        assert ready.worker == _IDENTITY
        assert (ready.spec_digest, ready.input_digest) == (spec.content_digest(), _MANIFEST.content_digest())
        assert (status.phase, status.process) == (Phase.READY, ProcessState.NOT_STARTED)
        assert worker.held(spec) is Phase.READY
        [_, lane] = worker.host.worktrees()
        assert (Path(lane) / '.task' / 'plan.json').read_text() == PLAN_TEXT

    async def test_an_attempt_that_starts_from_no_file_is_ready_too(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.prepare()
            ready = await controller.until(Ready)

        assert ready.input_digest == NO_INPUTS.content_digest()
        assert worker.held(spec) is Phase.READY

    async def test_a_corrupted_input_is_refused_and_can_be_sent_again(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            await controller.prepare(_MANIFEST, {_PLAN_DIGEST: PLAN_TEXT.replace('steps', 'STEPS').encode()})
            fault = await controller.until(Fault)
        assert fault.code is FaultCode.MISMATCHED_IDENTITY
        assert worker.host.worktrees() == [str(worker.host.checkouts.worker)]

        async with worker.connection(spec) as controller:
            assert (await controller.ask()).phase is Phase.PREPARING
            await controller.send_inputs(_MANIFEST, _OBJECTS)
            await controller.until(Ready)

        assert worker.held(spec) is Phase.READY

    async def test_what_a_worker_that_died_here_left_is_replaced(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            await controller.ask()
        attempt = WorkerStore(worker.root).find(RequestRef.of(spec))
        assert attempt is not None
        half_made = attempt.workspace_dir / spec.identity.task_id
        half_made.mkdir()
        (half_made / 'left-over').write_text('')

        async with worker.connection(spec) as controller:
            await controller.ask()
            await controller.send_inputs(_MANIFEST, _OBJECTS)
            await controller.until(Ready)

        assert not (half_made / 'left-over').exists() and (half_made / 'lib.py').exists()

    async def test_the_slower_of_two_connections_leaves_a_started_attempt_alone(self, worker: _Worker) -> None:
        """Both send the inputs. While one looks up the profile, the other is served, and its worker dies at work."""
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            await controller.ask()
        attempt = WorkerStore(worker.root).find(RequestRef.of(spec))
        assert attempt is not None
        left_by_the_agent = attempt.workspace_dir / spec.identity.task_id / 'left-by-the-agent'
        looking, overtaken = threading.Event(), threading.Event()

        def look_up_slowly(spec: AgentAttemptSpec) -> WorkerProfile:
            looking.set()
            overtaken.wait()
            return profile_for(spec)

        worker.find_profile = look_up_slowly
        async with worker.connection(spec) as slower:
            await slower.ask()
            await slower.send_inputs(NO_INPUTS, {})
            await asyncio.to_thread(looking.wait)
            worker.find_profile = profile_for
            try:
                async with worker.connection(spec) as faster:
                    await faster.ask()
                    await faster.send_inputs(NO_INPUTS, {})
                    await faster.until(Ready)
                attempt.advance(Phase.STARTING)
                attempt.advance(Phase.RUNNING)
                left_by_the_agent.write_text('')
            finally:
                overtaken.set()
            status = await slower.until(Status)

        assert status.phase is Phase.SEALED
        assert isinstance(attempt.manifest().outcome, Interrupted)
        assert left_by_the_agent.exists()


def _no_sandbox(worker: _Worker, patch: pytest.MonkeyPatch) -> None:
    fake_sandbox_probes(patch, landlock_ok=False, bwrap_ok=False)


def _profile_takes_nothing(worker: _Worker, patch: pytest.MonkeyPatch) -> None:
    worker.find_profile = lambda spec: dataclasses.replace(profile_for(spec), inputs=frozenset())


@pytest.mark.medium
@pytest.mark.asyncio
class TestAnAttemptThisWorkerCannotRun:
    @pytest.mark.parametrize(('overrides', 'arrange', 'named'), [
        ({'backend': Backend.CODEX}, None, 'backend'),
        ({'allowed_tools': ('Read',)}, None, 'allowed_tools'),
        ({'task_id': '..'}, None, 'task id'),
        ({'inputs': _MANIFEST}, _profile_takes_nothing, 'plan.json'),
        ({'tip_sha': 'c' * 40}, None, 'c' * 40),
        ({}, _no_sandbox, 'andbox'),
    ], ids=['backend', 'policy', 'task-id', 'input-kind', 'tip', 'sandbox'])
    async def test_it_is_sealed_as_never_launched_for_everyone_who_asks(
        self, worker: _Worker, monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any],
        arrange: Callable[[_Worker, pytest.MonkeyPatch], None] | None, named: str,
    ) -> None:
        spec = worker.host.checkouts.spec(**overrides)
        manifest, objects = (_MANIFEST, _OBJECTS) if 'inputs' in overrides else (NO_INPUTS, {})
        if arrange is not None:
            arrange(worker, monkeypatch)

        async with worker.connection(spec) as controller:
            await controller.prepare(manifest, objects)
            seal = await controller.until(Seal)
        async with worker.connection(spec) as controller:
            status = await controller.ask()

        assert isinstance(seal.manifest.outcome, NotLaunched)
        assert named in seal.manifest.outcome.reason
        assert seal.manifest.exit_proof.evidence is ExitEvidence.NEVER_STARTED
        assert seal.manifest.exit_proof.boot_id == _IDENTITY.boot_id
        assert (seal.manifest.head_sha, seal.manifest.outputs) == (spec.pins and spec.pins.tip_sha, ())
        assert (status.phase, status.manifest_digest) == (Phase.SEALED, seal.manifest.content_digest())


@pytest.mark.medium
@pytest.mark.asyncio
class TestWhatIsRefusedOutright:
    async def test_a_spec_for_other_factory_code_is_not_even_stored(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(factory_sha='e' * 40)
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            fault = await controller.until(Fault)

        assert fault.code is FaultCode.MISMATCHED_IDENTITY
        assert 'factory_sha' in fault.detail
        assert worker.held(spec) is None

    async def test_an_attempt_is_prepared_once(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.prepare()
            await controller.until(Ready)
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            fault = await controller.until(Fault)

        assert fault.code is FaultCode.BAD_ORDER
        assert worker.held(spec) is Phase.READY

    async def test_an_object_before_its_manifest_is_refused(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            await controller.send(Chunk, object_sha256=_PLAN_DIGEST, offset=0, payload=PLAN_TEXT.encode())
            fault = await controller.until(Fault)

        assert fault.code is FaultCode.MISMATCHED_IDENTITY
        assert worker.held(spec) is Phase.PREPARING


@pytest.mark.medium
@pytest.mark.asyncio
class TestACancelBeforeTheStart:
    @pytest.mark.parametrize('ready', [True, False])
    async def test_it_settles_the_attempt_and_a_start_changes_nothing(self, worker: _Worker, ready: bool) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            if ready:
                await controller.prepare(_MANIFEST, _OBJECTS)
                await controller.until(Ready)
            else:
                await controller.send(Prepare, spec=spec)
            await controller.send(Cancel, reason='the operator revoked the grant')
            seal = await controller.until(Seal)
            await controller.send(Start, spec_digest=spec.content_digest(), credential='a-credential')
            status = await controller.until(Status)

        assert seal.manifest.outcome == NotLaunched(reason='the operator revoked the grant')
        assert status.phase is Phase.SEALED

    @pytest.mark.defect('review:15639:f47ca79578d8')
    @pytest.mark.parametrize('held', [Phase.PREPARING, Phase.READY])
    async def test_one_that_is_all_a_new_connection_says_is_answered_with_the_seal(
        self, worker: _Worker, held: Phase,
    ) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            if held is Phase.READY:
                await controller.prepare(_MANIFEST, _OBJECTS)
                await controller.until(Ready)
            else:
                await controller.send(Prepare, spec=spec)
                await controller.ask()
        assert worker.held(spec) is held

        async with worker.connection(spec) as controller:
            await controller.send(Cancel, reason='the link was lost')
            seal = await controller.until(Seal)
            heard = controller.kinds()
            collected = await controller.collect()

        assert seal.manifest.outcome == NotLaunched(reason='the link was lost')
        assert heard == ['status', 'seal']
        assert collected == (seal.manifest, {})

    async def test_one_that_comes_while_the_checkout_is_made_counts(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec(inputs=_MANIFEST)
        async with worker.connection(spec) as controller:
            await controller.send(Prepare, spec=spec)
            await controller.ask()
            attempt = WorkerStore(worker.root).find(RequestRef.of(spec))
            assert attempt is not None
            with attempt.supervision():
                async with worker.connection(spec) as canceller:
                    await canceller.send(Cancel, reason='changed my mind')
                    assert (await canceller.until(Status)).phase is Phase.PREPARING
            await controller.send_inputs(_MANIFEST, _OBJECTS)
            seal = await controller.until(Seal)

        assert seal.manifest.outcome == NotLaunched(reason='changed my mind')

    async def test_there_is_nothing_to_cancel_in_an_unknown_attempt(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.send(Cancel, reason='too early')
            status = await controller.until(Status)

        assert status.phase is Phase.NEW
        assert worker.held(spec) is None


@pytest.mark.medium
@pytest.mark.asyncio
class TestTheConnectionItself:
    async def test_bytes_that_are_no_frame_end_it_with_nothing_stored(self, worker: _Worker) -> None:
        ours, theirs = socket.socketpair()
        ours.sendall(b'Welcome to host m-1!\n')
        stream = FrameStream(*await asyncio.open_connection(sock=theirs), side=Side.WORKER, policy=TransportPolicy())

        served = await AgentWorker(
            stream, WorkerStore(worker.root), repository=worker.host.checkouts.worker, identity=_IDENTITY).serve()

        assert served is False
        assert ours.recv(1) == b''
        ours.close()
        assert not (worker.root / 'attempts').exists()

    async def test_a_worker_whose_own_part_fails_hangs_up(
        self, worker: _Worker, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """An attempt under way elsewhere, and a spool that stops answering while this connection watches it."""
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.prepare()
            await controller.until(Ready)
        attempt = WorkerStore(worker.root).find(RequestRef.of(spec))
        assert attempt is not None
        attempt.advance(Phase.STARTING)
        attempt.advance(Phase.RUNNING)

        with attempt.supervision():
            async with worker.connection(spec) as controller:
                assert (await controller.ask()).phase is Phase.RUNNING
                (attempt.workspace_dir.parent / 'attempt.json').write_text('damaged')
                with pytest.raises(AssertionError, match='hung up'):
                    await controller.until(Seal)

        assert 'attempt.json' in caplog.text

    @pytest.mark.parametrize('seen', [frozenset(), frozenset({os.getpgrp(), _NOBODYS_PID})], ids=['blind', 'survivor'])
    async def test_an_abandoned_attempt_is_not_sealed_without_proof_that_it_is_over(
        self, worker: _Worker, seen: frozenset[int],
    ) -> None:
        """A scan that does not even see the worker itself has not shown that nothing is left."""
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec) as controller:
            await controller.prepare()
            await controller.until(Ready)
        attempt = WorkerStore(worker.root).find(RequestRef.of(spec))
        assert attempt is not None
        attempt.advance(Phase.STARTING)

        worker.processes = HostProcesses(groups_using=lambda _: set(seen))
        async with worker.connection(spec) as controller:
            unsettled = await controller.ask()
        worker.processes = HostProcesses()
        async with worker.connection(spec) as controller:
            settled = await controller.ask()

        assert (unsettled.phase, settled.phase) == (Phase.STARTING, Phase.SEALED)
        assert isinstance(attempt.manifest().outcome, Interrupted)

    @pytest.mark.spawns_agent_cli
    async def test_an_attempt_that_may_still_run_is_not_sealed(
        self, worker: _Worker, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Its CLI has exited, but one process it left does not end, whatever is done to it."""
        monkeypatch.setenv('CLAUDE_BINARY', str(executable(tmp_path / 'bin' / 'claude', '#!/bin/sh\nexit 1\n')))
        spec = worker.host.checkouts.spec()
        worker.processes = HostProcesses(adopt=lambda: None, end_adopted=lambda: (_NOBODYS_PID,))
        async with worker.connection(spec) as controller:
            await controller.prepare()
            await controller.until(Ready)
            await controller.start('a-credential')
            with pytest.raises(AssertionError, match='hung up'):
                await controller.until(Seal)
        unresolved = worker.served, worker.held(spec)
        worker.processes = HostProcesses()
        async with worker.connection(spec) as controller:
            settled = await controller.ask()

        assert unresolved == (False, Phase.RUNNING)
        assert settled.phase is Phase.SEALED

    @pytest.mark.timing(reason='the heartbeat interval and the lease are the behaviour under test')
    async def test_it_shows_that_it_lives_and_gives_up_a_peer_that_does_not(self, worker: _Worker) -> None:
        spec = worker.host.checkouts.spec()
        async with worker.connection(spec, TransportPolicy(heartbeat_secs=0.05, lease_secs=0.5)) as controller:
            await controller.ask()
            await controller.until(Heartbeat)
            await controller.until(Heartbeat)
            with pytest.raises(AssertionError, match='hung up'):
                await controller.until(Ready)


@pytest.mark.medium
@pytest.mark.asyncio
async def test_a_reap_that_fails_leaves_the_attempt_to_be_reaped_again(
    worker: _Worker, caplog: pytest.LogCaptureFixture,
) -> None:
    spec = worker.host.checkouts.spec()
    repository = worker.host.checkouts.worker
    async with worker.connection(spec) as controller:
        await controller.prepare()
        await controller.until(Ready)
        await controller.send(Cancel, reason='not needed')
        digest = (await controller.until(Seal)).manifest.content_digest()
        await controller.send(Acknowledge, manifest_digest=digest, stored_at=datetime.now(UTC))
        await controller.until(Status)

        away = repository.rename(repository.with_name('unmounted'))
        await controller.send(Reap, manifest_digest=digest)
        failed = await controller.until(Status)
    away.rename(repository)
    async with worker.connection(spec) as controller:
        await controller.ask()
        await controller.send(Reap, manifest_digest=digest)
        reaped = await controller.until(Status)

    assert (failed.phase, reaped.phase) == (Phase.ACKNOWLEDGED, Phase.REAPED)
    assert 'could not be reaped' in caplog.text
    assert (worker.host.worktrees(), worker.host.task_branches()) == ([str(repository)], [])


@pytest.mark.medium
def test_a_worker_says_who_it_is() -> None:
    identity = worker_identity()

    assert identity.machine_id == Path('/etc/machine-id').read_text().strip()
    assert identity.boot_id == Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    assert len(identity.factory_sha) == 40


@pytest.mark.medium
def test_a_worker_runs_without_the_orchestrators_own_machinery() -> None:
    """PRD §1: the worker must have no dependency on the workflow composition root."""
    probe = (
        'import sys, orchestrator.agent_worker; '
        "print([m for m in ('orchestrator.workflow', 'orchestrator.harness') if m in sys.modules])"
    )
    done = subprocess.run([sys.executable, '-c', probe], env=workspace_child_env(), capture_output=True, text=True, check=False)

    assert (done.returncode, done.stdout.strip()) == (0, '[]'), done.stderr
