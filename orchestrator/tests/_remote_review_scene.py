"""The real ``TaskWorkflow`` of a task, and a real worker on the host of ``_agent_host_scene.py`` that may run its review.

Only ssh and the claude CLI are stand-ins, on both machines. The project, its
task lane, the stores, the queue and the dispatch are the production ones.
"""

from __future__ import annotations

import os
import signal
import sqlite3
from collections.abc import AsyncIterator, Callable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import patch

import _fake_review_cli
import pytest
import pytest_asyncio
from _agent_attempt_fakes import trial_receipt
from _agent_host_scene import HOST_NAME, PROJECT_ID, AgentHostScene, build_agent_host_scene
from _fake_review_cli import FakeReview
from _scene_git import commit, git
from _workflow_helpers import (
    _config,
    _init_transcript_repo,
    _make_git_ops,
    _make_transcript_workflow,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.config_models import AccountConfig, UsageCapConfig
from shared.cost_store import CostStore
from shared.proc_group import pid_running
from shared.project_layout import agent_attempts_db, escalation_queue_dir, runs_db
from shared.run_events import EventType
from shared.transcript_archive import durable_archive_path, resolve_archive_root
from shared.usage_gate import UsageGate

from orchestrator.agent_attempt_state import AttemptRecord, LeasePolicy
from orchestrator.agent_charges import AttemptCharges
from orchestrator.agent_dispatch import AgentDispatch
from orchestrator.agent_hosts import load_agent_hosts
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_pool import AgentPool
from orchestrator.agent_protocol import TransportPolicy
from orchestrator.agent_qualification import workstation_runtime
from orchestrator.agent_review import ReviewPublisher, workspace_of_task
from orchestrator.agent_transport import AgentTransport
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.lane_task_dir import archive_root_for
from orchestrator.mcp.verdict_tools import MARKUP_SINK_SPEC
from orchestrator.scheduler import TaskAssignment
from orchestrator.workflow import TaskWorkflow

__all__ = ['CREDENTIALS', 'PATIENT', 'RemoteReviews', 'remote_reviews', 'seed_project', 'usage_gate']

CREDENTIALS = {'max-a': 'sk-ant-oat01-the-first-account', 'max-b': 'sk-ant-oat01-the-second-account'}
FAKE_STATE = Path('.task/fake-cli')
#: No wait here is what is under test, so none may depend on how fast this host is.
PATIENT = LeasePolicy(transport=TransportPolicy(heartbeat_secs=1.0, lease_secs=600.0, probe_secs=300.0))


def seed_project(root: Path) -> Path:
    """The main checkout of the project the host's grant is for."""
    project = root / PROJECT_ID
    project.mkdir()
    _init_transcript_repo(project)
    return project


def usage_gate(monkeypatch: pytest.MonkeyPatch, store: CostStore) -> UsageGate:
    """A real gate over two accounts; it would ask whether a cap is over long after any test."""
    for name, credential in CREDENTIALS.items():
        monkeypatch.setenv(f'TOKEN_OF_{name[-1].upper()}', credential)
    monkeypatch.setattr('shared.cli_invoke._CAP_HIT_COOLDOWN_SECS', 0.0)
    accounts = [AccountConfig(name=name, oauth_token_env=f'TOKEN_OF_{name[-1].upper()}') for name in CREDENTIALS]
    return UsageGate(UsageCapConfig(accounts=accounts, wait_for_reset=False), cost_store=store)


@dataclass
class RemoteReviews:
    host: AgentHostScene
    config: OrchestratorConfig
    workflow: TaskWorkflow
    lane: Path
    store: CostStore
    events: EventStore

    @property
    def project(self) -> Path:
        return self.config.project_root

    @property
    def artifacts(self) -> TaskArtifacts:
        assert self.workflow.artifacts is not None
        return self.workflow.artifacts

    @property
    def ledger(self) -> AgentLedger:
        return AgentLedger(agent_attempts_db(self.project), policy=PATIENT)

    async def qualify(self) -> None:
        """Journal a trial that holds on this workstation as it is."""
        target = self.host.target()
        await self.ledger.record_trial(trial_receipt(
            project_id=PROJECT_ID, host=HOST_NAME, machine_id=target.host.machine_id,
            principal=target.host.principal, runtime=workstation_runtime(self.host.approved, self.host.environ)))

    def dispatch(self) -> AgentDispatch:
        """What the harness gives its workflows."""
        ledger = self.ledger

        def emit(event_type: EventType, *, task_id: str, role: str, data: dict[str, object]) -> None:
            self.events.emit(event_type, task_id=task_id, role=role, data=data)

        return AgentDispatch(
            ledger=ledger, factory_sha=self.host.deployed.sha, emit=emit, project_root=self.project,
            hosts=AgentPool(ledger, project_id=PROJECT_ID, hosts=load_agent_hosts(self.host.environ)),
            transport=AgentTransport.for_project(
                self.project, ledger=ledger, deployed_sha=self.host.deployed, code_checkout=self.host.factory),
            publisher=ReviewPublisher(
                ledger, AttemptCharges(lambda: self.store),
                lambda task_id: workspace_of_task(
                    self.lane.parent, task_id,
                    archive_root=archive_root_for(self.config.transcript_archive, self.project))))

    async def harness(self, monkeypatch: pytest.MonkeyPatch) -> Harness:
        """A new Harness over the same files, which drives this workflow and has read the roster."""
        monkeypatch.setattr('orchestrator.harness.resolve_code_checkout', lambda: self.host.factory)
        with (
            patch('orchestrator.harness.McpLifecycle'), patch('orchestrator.harness.Scheduler'),
            patch('orchestrator.harness.BriefingAssembler'),
        ):
            h = Harness(self.config, deployed_sha=self.host.deployed)
        h.cost_store, h.event_store = self.store, self.events
        await h.agent_pool.reload(self.host.environ)
        h._slot_workflow_registry()['42'] = self.workflow
        self.workflow._agent_dispatch = h.agent_dispatch
        return h

    async def review(self) -> dict[str, Any]:
        return await self.workflow._run_reviewer(REVIEWER_COMPREHENSIVE, 'the diff')

    def install_cli(self, *, here: bool = False, **behaviour: Any) -> None:
        """What claude does from now on, on the host or on this workstation."""
        cli = Path(self.host.environ['CLAUDE_BINARY']) if here else self.host.sysbin / 'claude'
        _fake_review_cli.install(cli, FakeReview(**{'state': FAKE_STATE, **behaviour}))

    def runs_there(self) -> list[dict[str, Any]]:
        """What claude was started with on the host, as far as its copies are still there."""
        return [
            run for log in (self.host.host / 'work').rglob('runs.jsonl')
            for run in _fake_review_cli.cli_runs(log.parent)]

    @staticmethod
    def runs_in(state: Path) -> list[dict[str, Any]]:
        return _fake_review_cli.cli_runs(state)

    def runs_here(self) -> list[dict[str, Any]]:
        return _fake_review_cli.cli_runs(self.lane / FAKE_STATE)

    async def attempts(self) -> list[AttemptRecord]:
        return list((await self.ledger.snapshot()).attempts)

    def rows(self) -> list[dict[str, Any]]:
        """The cost rows, as another program reads them."""
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute('SELECT * FROM invocations ORDER BY id')]

    def told(self, kind: EventType) -> list[dict[str, Any]]:
        rows = self.events.fetch_events_after([kind], 0, 100)
        return [row['data'] for row in rows]

    def leaked(self) -> list[Escalation]:
        queue = EscalationQueue(escalation_queue_dir(self.project))
        return queue.get_by_task(MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending')

    def archived(self, session_id: str) -> Path | None:
        root = resolve_archive_root(self.project, self.config.transcript_archive.root)
        return durable_archive_path(root, '42', session_id)

    def host_refs(self) -> list[str]:
        return git(
            self.project, '--git-dir', str(self.host.project), 'for-each-ref', '--format=%(refname)').split()

    def stop_everything(self) -> None:
        pids = [*self.host.workers.workers(), *self.host.workers.relays()]
        pids += [run['pid'] for run in self.runs_there()]
        for pid in filter(pid_running, pids):
            os.kill(pid, signal.SIGKILL)


@pytest_asyncio.fixture
async def remote_reviews(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code_default_config: None,
) -> AsyncIterator[Callable[..., Any]]:
    """Builds the scene, its host already tried unless not *qualified*; other keywords are fields of the config."""
    built: list[RemoteReviews] = []

    async def build(*, qualified: bool = True, **config_fields: Any) -> RemoteReviews:
        (tmp_path / 'scene').mkdir()
        host = build_agent_host_scene(tmp_path / 'scene', monkeypatch)
        for name, value in host.environ.items():
            monkeypatch.setenv(name, value)
        config = _config(seed_project(tmp_path), **{'sandbox': SandboxConfig(enabled=True), **config_fields})
        store = CostStore(runs_db(config.project_root))
        await store.open()
        events = EventStore(runs_db(config.project_root), 'run-1')
        assignment = TaskAssignment(
            task_id='42', modules=['lib'],
            task={'id': '42', 'title': 'X', 'description': 'Y', 'status': 'pending',
                  'metadata': {'files': ['lib.py']}, 'dependencies': []})
        workflow, lane = await _make_transcript_workflow(
            config, _make_git_ops(config.project_root), assignment, event_store=events)
        base = git(lane, 'rev-parse', 'HEAD')
        commit(lane, 'the change under review', {'lib.py': 'def greet(name): return f"hi {name}"\n'})
        workflow.worktree = lane
        workflow.artifacts = TaskArtifacts.for_task(lane, '42')
        workflow.artifacts.init('42', 'X', 'Y', base_commit=base)
        workflow.cost_store = store
        workflow.usage_gate = usage_gate(monkeypatch, store)
        scene = RemoteReviews(host, config, workflow, lane, store, events)
        built.append(scene)
        scene.install_cli()
        scene.install_cli(here=True)
        if qualified:
            await scene.qualify()
        workflow._agent_dispatch = scene.dispatch()
        return scene

    yield build
    for scene in built:
        scene.stop_everything()
        assert scene.workflow.usage_gate is not None
        await scene.workflow.usage_gate.shutdown()
        await scene.store.close()
