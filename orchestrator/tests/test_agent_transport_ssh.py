"""A remote review over ssh, from its lease to its reap (plans/remote-agent-workers-prd.md proof B2-B6).

``AgentHostScene`` is the host. Only ssh and the claude CLI are stand-ins: the
readiness check, the gate, the worker process, its landlock sandbox, the
verdict-tools server and the project's bare repository there are real.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import _fake_review_cli
import pytest
from _agent_frame_relay import Fate, FrameFault
from _agent_host_scene import AgentHostScene, build_agent_host_scene
from _agent_worker_peer import input_objects, review_spec
from _fake_review_cli import FakeReview
from _git_fixtures import RepoSeed, seed_repo
from _landlock_required import LANDLOCK_SKIP_REASON, skip_without_landlock
from _poll_responsive import poll_responsive
from _scene_git import commit, git
from shared.proc_group import pid_running
from shared.project_layout import agent_attempts_db, agent_transcripts_dir
from shared.transcript import transcript_exists
from shared.transcript_archive import durable_archive_path

from orchestrator.agent_attempt_state import AttemptState, LeasePolicy, Owner
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import AttemptRefused, AttemptUnresolved
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import (
    Completed,
    Interrupted,
    OutputKind,
    RequestRef,
    Side,
    TransportPolicy,
)
from orchestrator.agent_transcripts import restore_transcripts
from orchestrator.agent_transport import AgentTransport, RemoteWork
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore

pytestmark = [
    pytest.mark.medium,
    pytest.mark.asyncio,
    pytest.mark.skipif(skip_without_landlock(), reason=LANDLOCK_SKIP_REASON),
]

_CREDENTIAL = 'sk-ant-oat01-the-selected-credential'
_PROMPT = 'Review the diff of the secret project.'
_FAKE_STATE = Path('.task/fake-cli')
#: No wait here is what is under test, so none may depend on how fast this host is.
_PATIENT = LeasePolicy(transport=TransportPolicy(heartbeat_secs=1.0, lease_secs=600.0, probe_secs=300.0))


@dataclass
class _Workstation:
    """A project, one review of its newest commit, and the host it goes to."""

    scene: AgentHostScene
    project: Path
    work: RemoteWork

    @property
    def ref(self) -> RequestRef:
        return RequestRef.of(self.work.spec)

    @property
    def ledger(self) -> AgentLedger:
        return AgentLedger(agent_attempts_db(self.project), policy=_PATIENT)

    def transport(self) -> AgentTransport:
        """A new one, as after a restart of the orchestrator."""
        return AgentTransport.for_project(
            self.project, ledger=self.ledger, deployed_sha=self.scene.deployed, code_checkout=self.scene.factory)

    async def run(self) -> CollectedAttempt:
        await self.ledger.acquire(self.work.spec, host_binding(self.work.target), slots=1)
        return await self.transport().run(self.work, _CREDENTIAL)

    async def retrieve(self) -> CollectedAttempt:
        return await self.transport().retrieve(self.ref, by=Owner.RECOVERY, reason='the link was lost')

    async def state(self) -> AttemptState:
        return (await self.ledger.attempt(self.ref)).state

    def install_cli(self, **behaviour: Any) -> None:
        _fake_review_cli.install(self.scene.sysbin / 'claude', FakeReview(state=_FAKE_STATE, **behaviour))

    def spooled(self) -> StoredAttempt | None:
        return WorkerStore(self.scene.host / 'work').find(self.ref)

    def cli_runs(self) -> list[dict[str, Any]]:
        attempt = self.spooled()
        if attempt is None:
            return []
        return _fake_review_cli.cli_runs(
            attempt.workspace_dir / self.work.spec.identity.task_id / _FAKE_STATE)

    def host_refs(self) -> list[str]:
        return git(
            self.project, '--git-dir', str(self.scene.project), 'for-each-ref', '--format=%(refname)').split()

    def stop_everything(self) -> None:
        pids = [*self.scene.workers.workers(), *self.scene.workers.relays()]
        for log in self.scene.host.rglob('runs.jsonl'):
            pids += [pid for run in _fake_review_cli.cli_runs(log.parent) for pid in (run['pid'], run['descendant'])
                     if pid is not None]
        for pid in filter(pid_running, pids):
            os.kill(pid, signal.SIGKILL)


@pytest.fixture
def workstation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Workstation]:
    project = seed_repo(tmp_path / 'project', RepoSeed(files=(('lib.py', 'x = 1\n'),), message='base'))
    base = git(project, 'rev-parse', 'HEAD')
    git(project, 'checkout', '-q', '-b', 'task/42')
    tip = commit(project, 'the change under review', {'lib.py': 'x = 2\n'})
    (tmp_path / 'scene').mkdir()
    scene = build_agent_host_scene(tmp_path / 'scene', monkeypatch)
    for name, value in scene.environ.items():
        monkeypatch.setenv(name, value)
    inputs = AttemptInputs(*input_objects())
    spec = review_spec(
        base_sha=base, tip_sha=tip, factory_sha=scene.deployed.sha, inputs=inputs.manifest, prompt=_PROMPT)
    built = _Workstation(scene, project, RemoteWork(spec=spec, inputs=inputs, target=scene.target()))
    built.install_cli()
    yield built
    built.stop_everything()


def _files_holding(text: str, root: Path) -> list[Path]:
    return [path for path in root.rglob('*') if path.is_file() and text.encode() in path.read_bytes()]


async def test_a_review_whose_connection_is_lost_is_retrieved_and_then_released(
    workstation: _Workstation, tmp_path: Path,
) -> None:
    """The outcome of task 15640, on the ways between one lease and one reap."""
    workstation.install_cli(leaks_markup=True)
    workstation.scene.workers.plan([FrameFault(Side.WORKER, 'seal', Fate.CUT_BEFORE)])

    with pytest.raises(AttemptUnresolved) as unresolved:
        await workstation.run()
    assert unresolved.value.request_id == workstation.ref.request_id
    assert await workstation.state() is AttemptState.RECONCILING
    result = await workstation.retrieve()

    assert result.identity == workstation.work.spec.identity
    assert isinstance(result.manifest.outcome, Completed) and result.manifest.outcome.result.success
    [verdict] = result.files(OutputKind.VERDICT)
    assert json.loads(verdict.path.read_bytes())['verdict']['summary'] == _fake_review_cli.SUMMARY
    assert len(result.files(OutputKind.MARKUP_OUTBOX)) == 1
    assert await workstation.state() is AttemptState.STAGED

    session, config_dir = str(result.session_id), tmp_path / 'config'
    archive = agent_transcripts_dir(workstation.project)
    restored = restore_transcripts(
        result, config_dir=config_dir, cwd=workstation.project, archive_root=archive)
    assert restored.missing is None and transcript_exists(config_dir, session)
    assert durable_archive_path(archive, '42', session) is not None

    [run] = workstation.cli_runs()
    assert run['prompt'] == _PROMPT
    await workstation.transport().reap(workstation.ref)
    left = workstation.spooled()
    assert left is not None
    assert [entry.name for entry in left.workspace_dir.parent.iterdir()] == ['attempt.json']
    assert workstation.host_refs() == []
    assert await workstation.retrieve() == result

    assert _files_holding(_CREDENTIAL, tmp_path) == []
    assert _CREDENTIAL not in str(unresolved.value)


async def test_a_start_that_never_arrived_is_a_refusal_once_it_was_asked_about(workstation: _Workstation) -> None:
    workstation.scene.workers.plan([FrameFault(Side.CONTROLLER, 'start', Fate.CUT_BEFORE)])
    with pytest.raises(AttemptUnresolved):
        await workstation.run()

    with pytest.raises(AttemptRefused, match='the link was lost'):
        await workstation.retrieve()

    assert await workstation.state() is AttemptState.RELEASED
    assert workstation.cli_runs() == []


async def test_a_review_that_outlived_its_connection_is_ended_and_what_it_left_collected(
    workstation: _Workstation,
) -> None:
    workstation.install_cli(hangs=True, ignores_sigterm=True, leaves_descendant=True)
    running = asyncio.create_task(workstation.run())
    [run] = await poll_responsive(workstation.cli_runs, label='the CLI to log its run')

    [ssh] = workstation.scene.workers.relays()
    os.kill(ssh, signal.SIGKILL)
    with pytest.raises(AttemptUnresolved):
        await running
    still_there = pid_running(run['pid']), pid_running(run['descendant'])
    result = await workstation.retrieve()

    assert still_there == (True, True)
    assert not (pid_running(run['pid']) or pid_running(run['descendant']))
    assert isinstance(result.manifest.outcome, Interrupted)
    assert len(result.files(OutputKind.TRANSCRIPT)) == 1
    assert result.omission(OutputKind.VERDICT) is not None


@pytest.mark.security_invariant
async def test_a_host_that_cannot_confine_an_agent_is_sent_nothing_of_the_project(
    workstation: _Workstation,
) -> None:
    workstation.scene.drift(confines=False)

    with pytest.raises(AttemptRefused, match='sandbox'):
        await workstation.run()

    assert await workstation.state() is AttemptState.RELEASED
    assert workstation.scene.workers.workers() == []
    assert git(workstation.project, '--git-dir', str(workstation.scene.project), 'count-objects').startswith('0 ')
    for secret in (_CREDENTIAL, _PROMPT):
        assert _files_holding(secret, workstation.scene.root) == []
