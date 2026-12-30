"""An infra-transient merge-verify red gets one full-gate retry, and nothing narrows it.

Boundary row 14 of the S7 PRD's boundary-test sketch: a real lane over a
seeded repo sends a verify to a remote host that answers attempt 0 with an
infra-transient red and every later attempt green. The retry re-runs the
full gate, it is charged to the ``max_enospc`` budget, its
``merge_verify`` rows carry no retry-scope keys, and no client can ask for
a failed-only retry through the ``merge_request`` tool.

The retry's ``verify_env`` matching attempt 0's is a characterisation, not
a guard: the deleted narrowing only ever rewrote a local verify's env, so
this remote scene could not have observed it.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeRemoteRunner,
    branch_merge_request,
    lane_scene_config,
    make_lane,
    merge_through_lane,
)
from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp import Client
from shared.run_events import EventType

from orchestrator.config import GitConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.merge_lane.worker import SpeculativeMergeWorker
from orchestrator.narrow_gate_config import NarrowMergeGateConfig
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_TASK = 'T1'


class _InfraRedOnceHost(FakeRemoteRunner):
    """A remote host answering its first verify infra-transient red and every later one green."""

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.specs: list[Any] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.specs.append(spec)
        if len(self.specs) == 1:
            self.calls.append(merge_sha)
            return VerifyResult(
                passed=False, test_output='', lint_output='', type_output='',
                summary='verify env flaked', category=FailureCategory.ENV_TRANSIENT,
            )
        return await super().run_merge_verify(merge_sha, spec)


async def _merge_on_flaky_host(tmp_path: Path) -> tuple[MergeOutcome, _InfraRedOnceHost, list[dict[str, Any]]]:
    root = seed_repo(tmp_path / 'repo', RepoSeed(files=(('README.md', '# seed\n'),), message='init'))
    config = lane_scene_config(
        root, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
        narrow_merge_gate=NarrowMergeGateConfig(enabled=False),
    )
    git_ops = GitOps(_GIT, root)
    events = EventStore(db_path=tmp_path / 'events.db', run_id='lane')
    host = _InfraRedOnceHost('flaky-host')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=events, remote_runners=[host])
    request = await branch_merge_request(git_ops, config, _TASK, filename=f'{_TASK}.txt')
    outcome = await merge_through_lane(lane, queue, request)
    rows = [row for row in events.fetch_events_by_type(EventType.merge_verify) if row['task_id'] == _TASK]
    return outcome, host, rows


async def test_an_infra_transient_red_gets_one_full_retry_with_attempt_0s_env(tmp_path: Path) -> None:
    """The env equality characterises the remote seam; the discriminating checks are the row keys."""
    outcome, host, rows = await _merge_on_flaky_host(tmp_path)

    assert outcome.status == 'done', outcome
    assert len(host.specs) == 2
    assert host.specs[1].verify_env == host.specs[0].verify_env
    assert [row['data']['attempt'] for row in rows] == [0, 1]
    for row in rows:
        assert 'retry_scope' not in row['data']
        assert 'retry_subset_sizes' not in row['data']


async def test_the_retry_is_dispatched_as_a_retry_verify_and_attempt_0_is_not(tmp_path: Path) -> None:
    """A unit that fails and then passes on a retry verify is never recorded (task 15449, A8.8 row 10)."""
    _, host, _ = await _merge_on_flaky_host(tmp_path)

    assert [spec.retry for spec in host.specs] == [False, True]


async def test_the_retry_is_charged_to_the_max_enospc_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(SpeculativeMergeWorker, 'MAX_POST_MERGE_VERIFY_ENOSPC_RETRIES', 0)

    outcome, host, rows = await _merge_on_flaky_host(tmp_path)

    assert outcome.status == 'blocked', outcome
    assert 'classified infra-transient' in outcome.reason
    assert len(host.specs) == 1
    assert [row['data']['attempt'] for row in rows] == [0]


async def test_the_merge_request_tool_schema_has_no_retry_failed_only(tmp_path: Path) -> None:
    server = create_server(EscalationQueue(tmp_path / 'esc'), startup_sweep=False)
    async with Client(server) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}

    assert 'retry_failed_only' not in tools['merge_request'].inputSchema['properties']
