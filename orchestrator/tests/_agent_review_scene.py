"""A task's checkout, stores and production publisher on the workstation of ``_agent_recovery_rig.py``.

The checkout is a real linked worktree of the project the rig dispatches from,
with real ``TaskArtifacts``, escalation queue and cost store beside it.
"""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest_asyncio
from _agent_recovery_rig import RecoveryScene
from _agent_transport_rig import CREDENTIAL
from _agent_worker_peer import review_spec
from _scene_git import git
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.billing_mode import BillingMode
from shared.cli_result import AgentResult
from shared.config_dir import CONFIG_DIR_PREFIX
from shared.cost_store import CostStore
from shared.project_layout import escalation_queue_dir
from shared.transcript_archive import durable_archive_path

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_charges import AttemptCharges
from orchestrator.agent_collection import CollectedAttempt, ResultStore
from orchestrator.agent_execution import AttemptExecutor, AttemptLauncher
from orchestrator.agent_portability import AttemptSite
from orchestrator.agent_review import ReviewPublisher, workspace_of_task
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE, AgentRole
from orchestrator.artifacts import TaskArtifacts
from orchestrator.mcp.verdict_tools import MARKUP_SINK_SPEC
from orchestrator.mcp_lifecycle import ESCALATION_IDENTITY_ENV

__all__ = ['REVIEWED_TASK', 'ReviewScene', 'reviews']

REVIEWED_TASK = '42'


@dataclass
class ReviewScene:
    scene: RecoveryScene
    store: CostStore
    checkout: Path = field(init=False)

    def __post_init__(self) -> None:
        self.checkout = self.worktree_base / REVIEWED_TASK
        git(self.project, 'worktree', 'add', '-q', '-b', f'task/{REVIEWED_TASK}', str(self.checkout))
        self.artifacts.init(REVIEWED_TASK, 'A change', 'It is reviewed.')
        self.config_dir.mkdir(parents=True)

    @property
    def project(self) -> Path:
        """The main checkout."""
        return self.scene.rig.host.checkouts.controller

    @property
    def worktree_base(self) -> Path:
        return self.scene.rig.host.root / 'worktrees'

    @property
    def archive_root(self) -> Path:
        return self.scene.rig.host.root / 'transcripts'

    @property
    def artifacts(self) -> TaskArtifacts:
        return TaskArtifacts.for_task(self.checkout, REVIEWED_TASK)

    @property
    def config_dir(self) -> Path:
        return self.checkout / '.task' / f'{CONFIG_DIR_PREFIX}{REVIEWED_TASK}'

    def publisher(self, **overrides: Any) -> ReviewPublisher:
        """A new one over the same files, as after a restart."""
        return ReviewPublisher(**{
            'ledger': self.scene.ledger, 'charges': AttemptCharges(lambda: self.store),
            'workspace_of': lambda task_id: workspace_of_task(
                self.worktree_base, task_id, archive_root=self.archive_root),
            **overrides})

    def site(self, **overrides: Any) -> AttemptSite:
        """What the workflow of the reviewed task knows of its checkout."""
        async def base() -> str:
            return self.scene.rig.host.checkouts.base
        return AttemptSite(**{
            'artifacts': self.artifacts, 'base': base, 'pooled': False,
            'archive_root': lambda: self.archive_root, 'run_id': 'run-1', 'charge_role': None,
            'account_name_of': lambda token: 'max-d' if token == CREDENTIAL else '', **overrides})

    async def launch(
        self, executor: AttemptExecutor, *, role: str = 'reviewer_comprehensive',
        role_policy: AgentRole = REVIEWER_COMPREHENSIVE, billing: BillingMode | None = BillingMode.POOL,
        env: dict[str, str] | None = None, **arguments: Any,
    ) -> AgentResult:
        """Launch the reviewer, or one with *role_policy*, on *executor* as ``TaskWorkflow._invoke_session`` does, with *env* on top."""
        launcher = AttemptLauncher(
            executor=executor, project_id='dark_factory', task_id=REVIEWED_TASK, claimant='run-1/42/pid=1',
            role=role, billing=billing)
        return await launcher(**{
            **review_spec(task_id=REVIEWED_TASK, role_policy=role_policy).launch.arguments(),
            'cwd': self.checkout, 'config_dir': self.config_dir, 'mcp_config': {'mcpServers': {}},
            'sandbox_modules': [], 'sandbox_extras': None, 'canon_root': '', 'prices': None,
            'pytest_record_dir': None, 'oauth_token': CREDENTIAL,
            'env_overrides': {ESCALATION_IDENTITY_ENV: 'claude-task-42-reviewer', **(env or {})}, **arguments})

    async def stored(self, **spec: Any) -> tuple[AttemptRecord, CollectedAttempt]:
        """A review whose result has just arrived here."""
        record = await self.scene.stored(**spec)
        return record, ResultStore(self.scene.rig.results).load(record)

    async def charge_as_the_workflow(self, record: AttemptRecord) -> None:
        """The row of a workflow that got the attempt's result."""
        await self.store.save_invocation(
            run_id='the-workflows', task_id=REVIEWED_TASK, project_id=record.identity.project_id,
            account_name='max-d', model='opus', role=record.identity.role, cost_usd=0.4, input_tokens=None,
            output_tokens=None, cache_read_tokens=None, cache_create_tokens=None, duration_ms=1, capped=False,
            started_at='2026-12-30T12:00:00+00:00', completed_at='2026-12-30T12:01:00+00:00',
            attempt_request_id=str(record.ref.request_id))

    def remove_the_checkout(self) -> None:
        git(self.project, 'worktree', 'remove', '--force', str(self.checkout))

    def leaked(self) -> list[Escalation]:
        """The leaked-markup records in the project's queue."""
        queue = EscalationQueue(escalation_queue_dir(self.project))
        return queue.get_by_task(MARKUP_SINK_SPEC.residue_anchor_task_id, status='pending')

    def archived(self, record: AttemptRecord) -> Path | None:
        return durable_archive_path(self.archive_root, REVIEWED_TASK, str(record.session_id))

    def rows(self) -> list[dict[str, Any]]:
        """The cost rows, as another program reads them."""
        with closing(sqlite3.connect(self.store.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute('SELECT * FROM invocations ORDER BY id')]


@pytest_asyncio.fixture
async def reviews(scene: RecoveryScene) -> AsyncIterator[ReviewScene]:
    async with CostStore(scene.rig.host.root / 'runs.db') as store:
        yield ReviewScene(scene, store)
