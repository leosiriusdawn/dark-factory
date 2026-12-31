"""A real worker process running a review in a real sandbox (plans/remote-agent-workers-prd.md proof B2-B5).

Only two things are stand-ins: the claude CLI (``_fake_review_cli.py``) and the
transport, which is a pair of pipes instead of an ssh connection. The worker,
its spool, its checkout, the landlock sandbox, the watchdog and the
verdict-tools server are the production ones.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import _fake_review_cli
import pytest
from _agent_worker_peer import Checkouts, Controller, input_objects
from _fake_review_cli import FakeReview
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _poll_responsive import poll_responsive
from _scene_git import git
from df_pytest_child_env import workspace_child_env
from shared.cgroup_placement import CgroupCapture
from shared.proc_group import pid_running

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import open_pipes
from orchestrator.agent_protocol import (
    Acknowledge,
    Cancel,
    Completed,
    ExitEvidence,
    Fault,
    FaultCode,
    Frame,
    FrameDecoder,
    Heartbeat,
    Inspect,
    Interrupted,
    NotLaunched,
    OutputKind,
    Phase,
    Progress,
    Ready,
    Reap,
    RequestRef,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    Status,
    TransportPolicy,
    encode_frame,
)
from orchestrator.agent_worker import worker_identity
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore

pytestmark = [
    pytest.mark.medium,
    pytest.mark.asyncio,
    pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON),
]

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'
_ROLE = 'reviewer_comprehensive'
_MANIFEST, _OBJECTS = input_objects()
_FAKE_STATE = Path('.task/fake-cli')
_RELEASE = Path('.task/release')
#: No test but those about the lease may depend on how fast this host is.
_LONG_LEASE_SECS = 3600.0
_WAIT_SECS = 300.0


class _Connection(Controller):
    """The controller's end of one worker process."""

    def __init__(self, *args: Any, process: subprocess.Popen[bytes], stderr: Path) -> None:
        super().__init__(*args)
        self.process = process
        self._stderr = stderr

    @property
    def stderr(self) -> str:
        return self._stderr.read_text()

    async def exit_status(self) -> int:
        return await asyncio.to_thread(self.process.wait, _WAIT_SECS)


class _Machine:
    """A worker's machine, reached by one worker process after another."""

    def __init__(self, root: Path) -> None:
        self.root = root / 'worker'
        self.checkouts = Checkouts.seed(root)
        self.home = root / 'home'
        self.home.mkdir()
        self._claude = root / 'bin' / 'claude'
        self._logs = root
        self._factory_sha = worker_identity().factory_sha
        self._processes: list[subprocess.Popen[bytes]] = []
        self.install_cli()

    def install_cli(self, **behaviour: Any) -> None:
        _fake_review_cli.install(self._claude, FakeReview(state=_FAKE_STATE, **behaviour))

    def spec(self, **overrides: Any) -> AgentAttemptSpec:
        return self.checkouts.spec(**{'factory_sha': self._factory_sha, 'inputs': _MANIFEST, **overrides})

    def attempt(self, spec: AgentAttemptSpec) -> StoredAttempt:
        attempt = WorkerStore(self.root).find(RequestRef.of(spec))
        assert attempt is not None
        return attempt

    def lane(self, spec: AgentAttemptSpec) -> Path:
        return self.attempt(spec).workspace_dir / spec.identity.task_id

    def cli_runs(self, spec: AgentAttemptSpec) -> list[dict[str, Any]]:
        return _fake_review_cli.cli_runs(self.lane(spec) / _FAKE_STATE)

    def release(self, spec: AgentAttemptSpec) -> None:
        (self.lane(spec) / _RELEASE).touch()

    async def running_cli(self, spec: AgentAttemptSpec) -> dict[str, Any]:
        """The one run of the CLI, once it has set itself up."""
        [run] = await poll_responsive(lambda: self.cli_runs(spec), label='the CLI to log its run')
        return run

    @contextlib.asynccontextmanager
    async def connection(
        self, spec: AgentAttemptSpec, *, heartbeat_secs: float = 0.2, lease_secs: float = _LONG_LEASE_SECS,
        relative_to: Path | None = None,
    ) -> AsyncIterator[_Connection]:
        """A new worker process, started in *relative_to* and told its paths from there, if that is given."""
        to_worker, from_worker = os.pipe(), os.pipe()
        log = self._logs / f'worker-{len(self._processes)}.stderr'
        with log.open('wb') as stderr:
            process = subprocess.Popen(
                [*self._command(relative_to), '--heartbeat-secs', str(heartbeat_secs), '--lease-secs', str(lease_secs)],
                stdin=to_worker[0], stdout=from_worker[1], stderr=stderr, env=self._environment(), cwd=relative_to,
            )
        self._processes.append(process)
        os.close(to_worker[0])
        os.close(from_worker[1])
        stream = await open_pipes(
            from_worker[0], to_worker[1], side=Side.CONTROLLER, policy=TransportPolicy(lease_secs=_LONG_LEASE_SECS))
        try:
            async with asyncio.timeout(_WAIT_SECS):
                yield _Connection(stream, spec, process=process, stderr=log)
        finally:
            await stream.close()

    def _command(self, relative_to: Path | None = None) -> list[str]:
        root, repository = (
            str(path) if relative_to is None else os.path.relpath(path, relative_to)
            for path in (self.root, self.checkouts.worker))
        return [sys.executable, '-m', 'orchestrator.agent_worker', '--root', root, '--repository', repository]

    def _environment(self) -> dict[str, str]:
        return workspace_child_env({**os.environ, 'HOME': str(self.home), 'CLAUDE_BINARY': str(self._claude)})

    async def answers_to(self, *sent: bytes) -> tuple[int, list[Frame]]:
        """The exit status and the frames of a worker that is sent exactly these bytes and then nothing more.

        A ``FrameStream`` would refuse to send what a broken controller sends here.
        """
        done = await asyncio.to_thread(
            subprocess.run, self._command(), input=b''.join(sent), capture_output=True, env=self._environment(),
            timeout=_WAIT_SECS, check=False)
        frames = [received.frame for received in FrameDecoder(TransportPolicy()).feed(done.stdout)]
        return done.returncode, [frame for frame in frames if not isinstance(frame, Heartbeat)]

    @contextlib.asynccontextmanager
    async def started(self, spec: AgentAttemptSpec, **timing: Any) -> AsyncIterator[_Connection]:
        """A connection whose attempt has started and whose CLI has set itself up."""
        async with self.connection(spec, **timing) as controller:
            async with _alive(controller):
                await controller.prepare(_MANIFEST, _OBJECTS)
                await controller.until(Ready)
                await controller.start(_CREDENTIAL)
                await controller.until(Started)
                await self.running_cli(spec)
            yield controller

    def stop_everything(self) -> None:
        for process in self._processes:
            if process.poll() is None:
                process.kill()
                process.wait()
        for log in self.root.rglob('runs.jsonl'):
            for run in _fake_review_cli.cli_runs(log.parent):
                for pid in filter(None, (run['pid'], run['descendant'])):
                    if pid_running(pid):
                        os.kill(pid, signal.SIGKILL)


@pytest.mark.timing(reason="a worker's lease runs out in real time, so its controller renews it in real time")
@contextlib.asynccontextmanager
async def _alive(controller: Controller) -> AsyncIterator[None]:
    """Keep the worker's lease on *controller* renewed for as long as this lasts."""
    async def beat() -> None:
        while True:
            await controller.send(Heartbeat)
            await asyncio.sleep(0.2)

    beating = asyncio.create_task(beat())
    try:
        yield
    finally:
        beating.cancel()
        await asyncio.gather(beating, return_exceptions=True)


@pytest.fixture
def machine(tmp_path: Path) -> Iterator[_Machine]:
    machine = _Machine(tmp_path)
    yield machine
    machine.stop_everything()


def _files_of(root: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in root.rglob('*') if path.is_file() and not path.is_symlink()
    }


class TestAReviewFromStartToCollection:
    async def test_the_controller_gets_the_verdict_the_transcript_and_the_proof(self, machine: _Machine) -> None:
        machine.install_cli(waits_for=_RELEASE, leaks_markup=True)
        spec = machine.spec()
        before = _files_of(machine.checkouts.controller)

        async with machine.started(spec) as controller:
            while (progress := await controller.until(Progress)).transcript_turns is None:
                pass
            machine.release(spec)
            sealed = await controller.until(Seal)
            manifest, files = await controller.collect()
        assert await controller.exit_status() == 0, controller.stderr

        kinds = [kind for kind in controller.kinds() if kind not in ('progress', 'chunk')]
        assert kinds == ['ready', 'started', 'seal', 'seal']
        assert progress.transcript_turns == 1 and progress.transcript_at is not None
        assert manifest == sealed.manifest
        outcome = manifest.outcome
        assert isinstance(outcome, Completed)
        assert (outcome.result.success, outcome.result.cost_usd) == (True, 0.25)
        assert outcome.result.session_id == spec.launch.session_id
        resources = outcome.result.cgroup_resources
        assert resources is not None
        assert resources.cgroup_capture is not CgroupCapture.UNAVAILABLE or resources.cgroup_capture_reason
        assert manifest.head_sha == machine.checkouts.tip
        assert manifest.exit_proof.evidence is ExitEvidence.DESCENDANTS_GONE
        assert manifest.exit_proof.boot_id == worker_identity().boot_id
        assert (set(manifest.covered), manifest.omissions) == (set(OutputKind), ())
        envelope = json.loads(files[f'verdict/{_ROLE}.json'])
        assert (envelope['role'], envelope['verdict']['verdict']) == (_ROLE, 'PASS')
        assert envelope['verdict']['summary'] == _fake_review_cli.SUMMARY
        assert b'"assistant"' in files[f'transcript/{spec.launch.session_id}.jsonl']
        [leaked] = [json.loads(data) for path, data in files.items() if path.startswith('markup_outbox/')]
        assert leaked['subject_task_id'] == '42'
        assert _files_of(machine.checkouts.controller) == before

    async def test_the_credential_reaches_the_cli_and_nothing_that_is_kept(self, machine: _Machine) -> None:
        machine.install_cli(
            waits_for=_RELEASE, prints_credential=True,
            expected_credential_sha256=hashlib.sha256(_CREDENTIAL.encode()).hexdigest())
        spec = machine.spec()

        async with machine.started(spec) as controller:
            command_line = Path(f'/proc/{controller.process.pid}/cmdline').read_bytes()
            [run] = machine.cli_runs(spec)
            machine.release(spec)
            sealed = await controller.until(Seal)
        assert await controller.exit_status() == 0, controller.stderr

        assert run['credential_matches'] is True
        assert _CREDENTIAL not in json.dumps(run)
        assert _CREDENTIAL.encode() not in command_line
        assert _CREDENTIAL not in controller.stderr
        assert isinstance(sealed.manifest.outcome, Completed)
        assert 'redacted:CLAUDE_CODE_OAUTH_TOKEN' in sealed.manifest.outcome.result.output
        assert _CREDENTIAL not in sealed.manifest.model_dump_json()
        for root in (machine.root, machine.checkouts.worker, machine.home):
            assert not [name for name, data in _files_of(root).items() if _CREDENTIAL.encode() in data]

    async def test_a_launch_that_fails_before_the_cli_is_never_launched(self, machine: _Machine) -> None:
        spec = machine.spec(prompt='  ')

        async with machine.connection(spec) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            await controller.until(Ready)
            await controller.start(_CREDENTIAL)
            sealed = await controller.until(Seal)
        assert await controller.exit_status() == 0, controller.stderr

        assert isinstance(sealed.manifest.outcome, NotLaunched)
        assert 'prompt' in sealed.manifest.outcome.reason
        assert sealed.manifest.exit_proof.evidence is ExitEvidence.NEVER_STARTED
        assert machine.cli_runs(spec) == []
        assert machine.attempt(spec).record().phase is Phase.SEALED
        assert git(machine.checkouts.worker, 'rev-parse', 'HEAD') == machine.checkouts.tip


async def test_a_worker_told_its_paths_from_where_it_was_started_makes_the_checkout_in_its_spool(
    machine: _Machine,
) -> None:
    """An ssh command starts in its login's home directory, and git resolves a path against its repository."""
    spec = machine.spec()

    async with machine.connection(spec, relative_to=machine.root.parent) as controller:
        await controller.prepare(_MANIFEST, _OBJECTS)
        status = await controller.ask()

    assert (controller.kinds(), status.phase) == (['ready', 'status'], Phase.READY)
    assert (machine.lane(spec) / 'lib.py').exists()
    assert git(machine.checkouts.worker, 'status', '--porcelain') == ''


_STUBBORN = {'hangs': True, 'ignores_sigterm': True, 'leaves_descendant': True}


@pytest.fixture
def bystander() -> Iterator[subprocess.Popen[bytes]]:
    """A process of this host that no worker started."""
    with subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(3600)']) as process:
        yield process
        process.kill()


async def _is_stopped(
    machine: _Machine, spec: AgentAttemptSpec, bystander: subprocess.Popen[bytes], *, reason: str,
) -> None:
    """*spec*'s stubborn CLI and what it left are gone, and nothing else is; its transcript was kept."""
    async with machine.connection(spec) as later:
        manifest, files = await _collected(later)
    [run] = machine.cli_runs(spec)
    assert not pid_running(run['pid']) and not pid_running(run['descendant'])
    assert bystander.poll() is None
    assert isinstance(manifest.outcome, Interrupted)
    assert reason in manifest.outcome.reason
    assert manifest.exit_proof.evidence is ExitEvidence.DESCENDANTS_GONE
    assert f'transcript/{spec.launch.session_id}.jsonl' in files
    assert {omission.kind for omission in manifest.omissions} == {OutputKind.VERDICT}


async def _collected(controller: Controller) -> tuple[SealedManifest, dict[str, bytes]]:
    """What a new connection finds, once it has asked where the attempt stands."""
    assert (await controller.ask()).phase is Phase.SEALED
    return await controller.collect()


class TestARunningAttemptIsStopped:
    async def test_by_a_cancel_on_its_own_connection(self, machine: _Machine, bystander: Any) -> None:
        machine.install_cli(**_STUBBORN)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            await controller.send(Cancel, reason='the operator revoked the grant')
            sealed = await controller.until(Seal)
        assert await controller.exit_status() == 0, controller.stderr

        assert sealed.manifest.outcome == Interrupted(reason='the operator revoked the grant')
        await _is_stopped(machine, spec, bystander, reason='the operator revoked the grant')

    async def test_by_a_cancel_on_another_connection(self, machine: _Machine, bystander: Any) -> None:
        machine.install_cli(**_STUBBORN)
        spec = machine.spec()

        async with machine.started(spec) as controller, machine.connection(spec) as other:
            status = await other.ask()
            await other.send(Cancel, reason='a drain')
            sealed, seen = await controller.until(Seal), await other.until(Seal)

        assert status.phase is Phase.RUNNING
        assert other.process.pid != controller.process.pid
        assert sealed.manifest == seen.manifest
        await _is_stopped(machine, spec, bystander, reason='a drain')

    @pytest.mark.timing(reason='the lease running out is the behaviour under test')
    @pytest.mark.parametrize('hung_up', [False, True], ids=['silent', 'closed'])
    async def test_by_a_controller_that_is_gone_for_a_whole_lease(
        self, machine: _Machine, bystander: Any, hung_up: bool,
    ) -> None:
        machine.install_cli(**_STUBBORN)
        spec = machine.spec()

        async with machine.started(spec, lease_secs=3.0) as controller:
            if hung_up:
                await controller.stream.close()
            assert await controller.exit_status() == 0, controller.stderr

        await _is_stopped(machine, spec, bystander, reason='lease')

    async def test_by_a_sigterm_to_its_worker(self, machine: _Machine, bystander: Any) -> None:
        machine.install_cli(**_STUBBORN)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            controller.process.send_signal(signal.SIGHUP)
            controller.process.send_signal(signal.SIGTERM)
            await controller.until(Seal)
            assert await controller.exit_status() == 0, controller.stderr

        await _is_stopped(machine, spec, bystander, reason='SIGTERM')


class TestAnAttemptThatEndsByItself:
    async def test_what_its_cli_left_running_is_ended_and_its_verdict_counts(self, machine: _Machine) -> None:
        machine.install_cli(leaves_descendant=True)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            sealed = await controller.until(Seal)

        [run] = machine.cli_runs(spec)
        assert isinstance(sealed.manifest.outcome, Completed)
        assert OutputKind.VERDICT in sealed.manifest.covered
        assert not pid_running(run['descendant'])

    @pytest.mark.timing(reason="the watchdog's startup grace is the behaviour under test")
    async def test_one_that_makes_no_progress_is_ended_by_the_watchdog(self, machine: _Machine) -> None:
        machine.install_cli(hangs=True, writes_no_turn=True)
        spec = machine.spec(startup_grace_secs=5.0, server_error_startup_grace_secs=None)

        async with machine.started(spec) as controller:
            while (progress := await controller.until(Progress)).transcript_turns is None:
                pass
            await controller.until(Heartbeat)
            sealed = await controller.until(Seal)

        assert progress.transcript_turns == 0
        outcome = sealed.manifest.outcome
        assert isinstance(outcome, Completed)
        assert (outcome.result.timed_out, outcome.result.transcript_turns) == (True, 0)


def _frame(kind: type[Frame], spec: AgentAttemptSpec, sequence: int, **fields: Any) -> bytes:
    frame = kind(request=RequestRef.of(spec), sequence=sequence, **fields)
    return encode_frame(frame, TransportPolicy())


class TestALostConnectionLosesNothing:
    async def test_a_review_that_ends_after_the_controller_left_is_collected_later(self, machine: _Machine) -> None:
        """The observable outcome of the task: one launch, and its result is there whoever comes back for it."""
        machine.install_cli(waits_for=_RELEASE)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            await controller.stream.close()
            machine.release(spec)
            assert await controller.exit_status() == 0, controller.stderr
        async with machine.connection(spec) as second:
            status = await second.ask()
            manifest, files = await second.collect()
        async with machine.connection(spec) as third:
            again = await _collected(third)

        assert (status.phase, status.manifest_digest) == (Phase.SEALED, manifest.content_digest())
        assert isinstance(manifest.outcome, Completed) and manifest.outcome.result.success
        assert json.loads(files[f'verdict/{_ROLE}.json'])['verdict']['summary'] == _fake_review_cli.SUMMARY
        assert f'transcript/{spec.launch.session_id}.jsonl' in files
        assert again == (manifest, files)
        assert len(machine.cli_runs(spec)) == 1

    async def test_a_start_that_comes_again_starts_nothing(self, machine: _Machine) -> None:
        machine.install_cli(waits_for=_RELEASE)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            await controller.start(_CREDENTIAL)
            running = await controller.until(Status)
            async with machine.connection(spec) as other:
                await other.ask()
                await other.start(_CREDENTIAL)
                elsewhere = await other.until(Status)
            machine.release(spec)
            await controller.until(Seal)
            await controller.start(_CREDENTIAL)
            sealed = await controller.until(Status)
        status, answers = await machine.answers_to(
            _frame(Inspect, spec, 1), _frame(Start, spec, 2, spec_digest='f' * 64, credential=_CREDENTIAL))

        assert (running.phase, elsewhere.phase, sealed.phase) == (Phase.RUNNING, Phase.RUNNING, Phase.SEALED)
        assert [frame.kind for frame in answers] == ['status', 'fault']
        assert isinstance(answers[1], Fault) and answers[1].code is FaultCode.MISMATCHED_IDENTITY
        assert status == 1
        assert len(machine.cli_runs(spec)) == 1

    @pytest.mark.parametrize(('damage', 'code'), [
        (lambda start: start.replace(b'"start"', b'"stare"'), FaultCode.INVALID_FIELD),
        (lambda start: start[:-9], FaultCode.TRUNCATED),
    ], ids=['corrupted', 'cut-short'])
    async def test_a_start_that_did_not_arrive_whole_can_be_sent_again(
        self, machine: _Machine, damage: Callable[[bytes], bytes], code: FaultCode,
    ) -> None:
        spec = machine.spec()
        async with machine.connection(spec) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            await controller.until(Ready)

        start = _frame(Start, spec, 2, spec_digest=spec.content_digest(), credential=_CREDENTIAL)
        _, answers = await machine.answers_to(_frame(Inspect, spec, 1), damage(start))
        assert isinstance(answers[-1], Fault) and answers[-1].code is code
        assert machine.attempt(spec).record().phase is Phase.READY
        assert machine.cli_runs(spec) == []

        async with machine.connection(spec) as controller:
            assert (await controller.ask()).phase is Phase.READY
            await controller.start(_CREDENTIAL)
            sealed = await controller.until(Seal)

        assert isinstance(sealed.manifest.outcome, Completed)
        assert len(machine.cli_runs(spec)) == 1

    async def test_what_a_killed_worker_left_running_is_ended_before_anything_is_said(
        self, machine: _Machine, bystander: Any,
    ) -> None:
        machine.install_cli(**_STUBBORN)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            controller.process.kill()
            await controller.exit_status()
        [run] = machine.cli_runs(spec)
        assert pid_running(run['pid']) and pid_running(run['descendant'])
        async with machine.connection(spec) as later:
            manifest, files = await _collected(later)

        assert not pid_running(run['pid']) and not pid_running(run['descendant'])
        assert bystander.poll() is None
        assert isinstance(manifest.outcome, Interrupted)
        assert manifest.exit_proof.evidence is ExitEvidence.PROCESS_GROUP_EMPTY
        assert f'transcript/{spec.launch.session_id}.jsonl' in files
        assert len(machine.cli_runs(spec)) == 1

    async def test_a_start_that_loses_to_another_connection_starts_nothing(self, machine: _Machine) -> None:
        spec = machine.spec()

        async with machine.connection(spec) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            await controller.until(Ready)
            with machine.attempt(spec).supervision():
                await controller.start(_CREDENTIAL)
                lost = await controller.until(Status)
                assert machine.cli_runs(spec) == []
            await controller.start(_CREDENTIAL)
            await controller.until(Seal)

        assert lost.phase is Phase.READY
        assert len(machine.cli_runs(spec)) == 1

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes a read-only directory')
    async def test_a_worker_that_cannot_seal_hangs_up_and_the_next_one_settles_it(self, machine: _Machine) -> None:
        machine.install_cli(waits_for=_RELEASE)
        spec = machine.spec()

        async with machine.started(spec) as controller:
            directory = machine.attempt(spec).workspace_dir.parent
            directory.chmod(0o500)
            machine.release(spec)
            with pytest.raises(AssertionError, match='hung up'):
                await controller.until(Seal)
            assert await controller.exit_status() == 1
        directory.chmod(0o700)
        async with machine.connection(spec) as later:
            manifest, _ = await _collected(later)

        assert isinstance(manifest.outcome, Interrupted)
        assert len(machine.cli_runs(spec)) == 1

    async def test_a_cancel_of_an_older_generation_leaves_the_newer_one_running(self, machine: _Machine) -> None:
        machine.install_cli(waits_for=_RELEASE)
        older = machine.spec()
        newer = machine.spec(request_id=older.identity.request_id, generation=2)
        async with machine.connection(older) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            await controller.until(Ready)

        async with machine.started(newer) as controller:
            async with machine.connection(older) as fenced:
                await fenced.ask()
                await fenced.send(Cancel, reason='fenced out')
                cancelled = await fenced.until(Seal)
            assert (await controller.ask()).phase is Phase.RUNNING
            machine.release(newer)
            sealed = await controller.until(Seal)

        assert cancelled.manifest.outcome == NotLaunched(reason='fenced out')
        assert isinstance(sealed.manifest.outcome, Completed)


class TestAReceiptReleasesTheAttempt:
    async def test_nothing_is_removed_before_it_and_only_this_attempt_after_it(self, machine: _Machine) -> None:
        spec, neighbour = machine.spec(), machine.spec()
        async with machine.connection(neighbour) as controller:
            await controller.prepare(_MANIFEST, _OBJECTS)
            await controller.until(Ready)
        async with machine.started(spec) as controller:
            digest = (await controller.until(Seal)).manifest.content_digest()
        attempt = machine.attempt(spec)
        directory, beside = attempt.workspace_dir.parent, machine.attempt(neighbour).workspace_dir.parent
        kept, untouched = _listing(directory), _listing(beside)

        for code, *sent in (
            (FaultCode.BAD_ORDER, _frame(Reap, spec, 2, manifest_digest=digest)),
            (FaultCode.MISMATCHED_IDENTITY,
             _frame(Acknowledge, spec, 2, manifest_digest='f' * 64, stored_at=datetime.now(UTC))),
            (FaultCode.MISMATCHED_IDENTITY,
             _frame(Acknowledge, spec, 2, manifest_digest=digest, stored_at=datetime.now(UTC)),
             _frame(Reap, spec, 3, manifest_digest='f' * 64)),
        ):
            _, answers = await machine.answers_to(_frame(Inspect, spec, 1), *sent)
            assert isinstance(answers[-1], Fault) and answers[-1].code is code
            assert _listing(directory) == kept

        async with machine.connection(spec) as controller:
            acknowledged = await controller.ask()
            await controller.collect()
            await controller.send(Reap, manifest_digest=digest)
            reaped = await controller.until(Status)
        async with machine.connection(spec) as controller:
            await controller.ask()
            await controller.send(Reap, manifest_digest=digest)
            again = await controller.until(Status)

        assert acknowledged.phase is Phase.ACKNOWLEDGED
        assert (reaped.phase, reaped.manifest_digest) == (Phase.REAPED, digest)
        assert (again.phase, again.manifest_digest) == (Phase.REAPED, digest)
        assert _listing(directory) == ['attempt.json']
        assert _listing(beside) == untouched
        worktrees = git(machine.checkouts.worker, 'worktree', 'list', '--porcelain')
        assert str(machine.lane(neighbour)) in worktrees and str(machine.lane(spec)) not in worktrees
        branches = git(machine.checkouts.worker, 'for-each-ref', '--format=%(refname)', 'refs/heads/task')
        assert str(neighbour.identity.request_id) in branches and str(spec.identity.request_id) not in branches


def _listing(directory: Path) -> list[str]:
    return sorted(str(path.relative_to(directory)) for path in directory.rglob('*'))
