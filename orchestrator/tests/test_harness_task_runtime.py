"""Tests for Harness.task_runtime_snapshot() — the thin delegator to
orchestrator.task_runtime.build_task_runtime_snapshot (task 2634, PRD
plans/dashboard-task-runtime-endpoint-prd.md task alpha).

Exercises the delegator via the "unbound method + stub self" trick: rather
than constructing a full ~7000-line Harness, wrap a real (non-pooled)
GitOps in a types.SimpleNamespace duck-typing the attributes the
delegator reads (git_ops, event_store, an idle scheduler and no slot workflow
for the queued_work facet, task 12593, and an attempt journal nobody wrote for
the agent_placement facet, task 15642) and invoke
Harness.task_runtime_snapshot(stub_self) directly.
"""

from __future__ import annotations

import types
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _task_runtime_fixtures import make_task_artifacts

from orchestrator.agent_ledger import AgentLedger
from orchestrator.artifacts import ImplementerIteration
from orchestrator.attempt_register import AttemptRegister
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.harness import Harness
from orchestrator.task_runtime import build_task_runtime_snapshot

pytestmark = pytest.mark.medium


class TestHarnessDelegator:
    def test_task_runtime_snapshot_matches_free_function(self, tmp_path: Path):
        repo = seed_repo(tmp_path / 'repo')

        git_ops = GitOps(GitConfig(), repo)
        assert not git_ops.pool_in_use()
        worktree_base = git_ops.worktree_base

        ta = make_task_artifacts(worktree_base, '77', '77')
        ta.write_plan({'steps': [{'id': 's1', 'status': 'done'}]})
        ta.append_iteration_entry(ImplementerIteration(iteration=1, summary='iter-1'))
        ta.write_review('reviewer-a', {'verdict': 'PASS', 'issues': []})

        # Stub self: a bare SimpleNamespace duck-typing only the attributes
        # the delegator reads — no full Harness construction. The scheduler
        # holds nothing, so no entry has a queued_work facet.
        lock_table = types.SimpleNamespace(
            snapshot_holder_roles=dict, snapshot_held_by_task=dict,
        )
        scheduler = types.SimpleNamespace(
            lock_table=lock_table,
            attempts=AttemptRegister(),
            built_on_of=lambda _task_id: (),
        )
        stub_self = types.SimpleNamespace(
            agent_ledger=AgentLedger(tmp_path / 'agent_attempts.db'),
            git_ops=git_ops, event_store=None, scheduler=scheduler,
            slot_workflow_phase=lambda _task_id: None,
        )

        result = Harness.task_runtime_snapshot(stub_self)  # type: ignore[reportArgumentType]
        expected = build_task_runtime_snapshot(git_ops=git_ops, event_store=None)

        assert result == expected
        assert len(result) == 1
        entry = result[0]
        assert entry.task_id == 77
        assert entry.loops == 1
        assert entry.attempts == 1
        assert entry.lane is None
        assert entry.phase == 'DONE'
        assert entry.queued_work is None
