"""The merge screen's three dispatch sites, driven through the lane's public surfaces.

plans/merge-pre-verify-screen-prd.md decisions 1 and 7: the merger screens
each merged item before it reaches verify, a declared train screens its
merged tip, and a deep chain is cut before the first link whose prefix fails,
which bounces no link. A bounce is an ordinary blocked outcome with no verify and no
host lease; ``screen=None`` and a manifest of null are byte-identical to no
screen at all; the remerge path never screens.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _merge_lane_fakes import (
    FakeVerifier,
    branch_merge_request,
    hangs_until,
    lane_scene_config,
    lane_scene_pins,
    make_lane,
    merge_through_lane,
    pinned_batch_size,
    running_lane,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, git_env_with_ceiling
from _screen_fixtures import ScriptedRunner, lane_git_config
from _verify_artifact_fixtures import registry_config
from shared.branch_names import QueuedBranch

from orchestrator.config import (
    GitConfig,
    MergeDeepConfig,
    MergeScreenConfig,
    ModuleConfig,
    OrchestratorConfig,
)
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import enqueue_merge_request
from orchestrator.merge_lane.chain_screen import KEEP_CHAIN, ChainScreenDecision, TruncateChain
from orchestrator.merge_lane.outcome_facts import MergeBlockCategory
from orchestrator.merge_lane.pipeline_items import MergedOk
from orchestrator.merge_lane.screen import (
    MERGE_SCREEN_FAILURE_CATEGORY,
    MERGE_SCREEN_REASON_PREFIX,
    Bounce,
    MergeScreen,
    Proceed,
    ScreenDecision,
    ScreenSite,
)
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.worker import (
    PRODUCTION_CLOCK,
    TRAIN_VERIFY_FAILED_REASON_PREFIX,
    GroupMergeRequest,
    classify_and_merge,
)
from orchestrator.merge_verify_facts import CHAIN_FAULT_REASONS
from orchestrator.verify import NodeIdResult

pytestmark = [pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT), pytest.mark.medium]

FINDING = 'inline_suppressions: scripts/x.py:3 unowned suppression'


@dataclass(frozen=True)
class ScreenCall:
    task_id: str
    merged_sha: str
    base_sha: str | None
    site: ScreenSite


@dataclass(frozen=True)
class ChainScreenCall:
    task_id: str
    base_sha: str
    links: tuple[tuple[str, str], ...]


@dataclass
class ScriptedScreen:
    """A ScreenPort that records each call and bounces, proceeds or raises as told.

    It answers every built chain with *chain_decision*.
    """

    bounce: bool = False
    raises: BaseException | None = None
    chain_decision: ChainScreenDecision = KEEP_CHAIN
    calls: list[ScreenCall] = field(default_factory=list)
    chain_calls: list[ChainScreenCall] = field(default_factory=list)

    async def screen_chain(
        self, *, task_id: str, base_sha: str, links: tuple[tuple[str, str], ...],
        config: OrchestratorConfig,
    ) -> ChainScreenDecision:
        self.chain_calls.append(ChainScreenCall(task_id, base_sha, links))
        return self.chain_decision

    async def screen_item(
        self, *, task_id: str, merged_sha: str, base_sha: str | None,
        config: OrchestratorConfig, site: ScreenSite,
    ) -> ScreenDecision:
        self.calls.append(ScreenCall(task_id, merged_sha, base_sha, site))
        if self.raises is not None:
            raise self.raises
        if not self.bounce:
            return Proceed()
        return Bounce(
            MergeOutcome(
                'blocked',
                reason=f'{MERGE_SCREEN_REASON_PREFIX} the item\'s own defect in inline_suppressions:\n{FINDING}',
                failure_category=MERGE_SCREEN_FAILURE_CATEGORY,
                failure_cause_hint='inline_suppressions',
                block_category=MergeBlockCategory.MERGE_SCREEN,
            ),
            ('inline_suppressions',),
        )


@pytest.fixture
def git_config() -> GitConfig:
    return lane_git_config()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_ops(git_config: GitConfig, repo: Path) -> GitOps:
    return GitOps(git_config, repo)


@pytest.fixture
def config(repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(repo, git_config)


@pytest.fixture
def event_store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'events.db', 'run-screen')


def _rows(store: EventStore) -> list[tuple[str, str | None, dict[str, Any]]]:
    conn = sqlite3.connect(str(store.db_path))
    try:
        rows = conn.execute('SELECT event_type, task_id, data FROM events ORDER BY id').fetchall()
    finally:
        conn.close()
    return [(event_type, task_id, json.loads(data) if data else {}) for event_type, task_id, data in rows]


def _events(store: EventStore, event_type: str, task_id: str | None = None) -> list[dict[str, Any]]:
    return [
        data for kind, row_task, data in _rows(store)
        if kind == event_type and (task_id is None or row_task == task_id)
    ]


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=repo, env=git_env_with_ceiling(repo),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


def _merge_worktrees(repo: Path) -> list[str]:
    listing = _git(repo, 'worktree', 'list', '--porcelain')
    return [line for line in listing.splitlines() if line.startswith('worktree ') and '/_merge-' in line]


# ---------------------------------------------------------------------------
# (a) (b) the merger site


@pytest.mark.asyncio
async def test_an_own_defect_bounces_before_verify(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore, repo: Path,
) -> None:
    req = await branch_merge_request(git_ops, config, 'a1', filename='a1.md')
    branch_tip = _git(repo, 'rev-parse', 'task/a1')
    main_before = await git_ops.get_main_sha()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen(bounce=True)
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'blocked', outcome
    assert outcome.failure_category == 'merge_screen'
    assert outcome.block_category is MergeBlockCategory.MERGE_SCREEN
    assert FINDING in outcome.reason
    assert [data['outcome'] for data in _events(event_store, 'merge_attempt', 'a1')] == ['screen_failed']
    assert _events(event_store, 'merge_verify', 'a1') == []
    assert 'a1' not in verifier.verified
    assert _merge_worktrees(repo) == []
    assert lane.snapshot()['entries'] == []
    assert await git_ops.get_main_sha() == main_before
    [call] = screen.calls
    assert (call.task_id, call.site) == ('a1', ScreenSite.MERGER)
    assert _git(repo, 'rev-parse', f'{call.merged_sha}^2') == branch_tip
    assert call.base_sha == _git(repo, 'rev-parse', f'{call.merged_sha}^1') == main_before


@pytest.mark.asyncio
async def test_proceed_verifies_and_lands(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore,
) -> None:
    req = await branch_merge_request(git_ops, config, 'b1', filename='b1.md')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen()
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'done', outcome
    assert 'b1' in verifier.verified
    assert await git_ops.get_main_sha() == outcome.merge_sha
    assert [call.task_id for call in screen.calls] == ['b1']
    assert [data['outcome'] for data in _events(event_store, 'merge_attempt', 'b1')] == ['done']


@pytest.mark.asyncio
async def test_a_raising_screen_fails_open_at_the_merger(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore, repo: Path,
) -> None:
    req = await branch_merge_request(git_ops, config, 'r1', filename='r1.md')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen(raises=RuntimeError('screen exploded'))
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'done', outcome
    assert 'r1' in verifier.verified
    assert [data['outcome'] for data in _events(event_store, 'merge_attempt', 'r1')] == ['done']
    assert _merge_worktrees(repo) == []
    assert lane.snapshot()['entries'] == []
    assert [call.site for call in screen.calls] == [ScreenSite.MERGER]


# ---------------------------------------------------------------------------
# (c) the kill switch is byte-identical

_VOLATILE_KEY_SUFFIXES = ('_ms', '_secs', '_s')
_MINTED_ID_KEYS = frozenset({'observation_id'})


def _scrubbed(value: Any, request_ids: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {
            key: _scrubbed(item, request_ids)
            for key, item in value.items()
            if not key.endswith(_VOLATILE_KEY_SUFFIXES) and key not in _MINTED_ID_KEYS
        }
    if isinstance(value, list):
        return [_scrubbed(item, request_ids) for item in value]
    if isinstance(value, str) and value.startswith('mr-'):
        return request_ids.setdefault(value, f'mr-{len(request_ids)}')
    return value


def _comparable_events(store: EventStore) -> list[tuple[str, str | None, Any]]:
    request_ids: dict[str, str] = {}
    return [
        (kind, task_id, _scrubbed(data, request_ids))
        for kind, task_id, data in _rows(store)
        if kind != 'merge_heartbeat'
    ]


async def _two_request_scene(root: Path, git_config: GitConfig, screen_for: Any) -> tuple[list[Any], list[Any]]:
    repo = seed_repo(root / 'repo')
    git_ops = GitOps(git_config, repo)
    config = lane_scene_config(repo, git_config, merge_screen=MergeScreenConfig(manifest=None))
    store = EventStore(root / 'events.db', 'run-scene')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=store, screen=screen_for(git_ops, store))
    requests = [
        await branch_merge_request(git_ops, config, task_id, filename=f'{task_id}.md')
        for task_id in ('k1', 'k2')
    ]
    outcomes = []
    async with running_lane(lane) as run:
        for req in requests:
            await queue.put(req)
            outcome = await run.outcome(req)
            outcomes.append((outcome.status, outcome.reason, outcome.merge_sha))
    return outcomes, _comparable_events(store)


@pytest.mark.asyncio
async def test_kill_switch_is_byte_identical_to_no_screen(
    tmp_path: Path, git_config: GitConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('GIT_AUTHOR_DATE', '2026-01-01T00:00:00Z')
    monkeypatch.setenv('GIT_COMMITTER_DATE', '2026-01-01T00:00:00Z')

    without = await _two_request_scene(tmp_path / 'none', git_config, lambda git_ops, store: None)
    killed = await _two_request_scene(
        tmp_path / 'killed', git_config,
        lambda git_ops, store: MergeScreen(git_ops, store, None),
    )

    assert [status for status, _, _ in without[0]] == ['done', 'done']
    assert killed == without
    assert all(kind != 'merge_screen' for kind, _, _ in killed[1])


# ---------------------------------------------------------------------------
# (d) the remerge path never screens


@pytest.mark.asyncio
async def test_classify_and_merge_itself_never_screens(
    git_ops: GitOps, config: OrchestratorConfig,
) -> None:
    req = await branch_merge_request(git_ops, config, 'd1', filename='d1.md')
    screen = ScriptedScreen(bounce=True)
    worker = make_lane(git_ops, asyncio.Queue(), screen=screen)

    result = await classify_and_merge(
        worker, req, await git_ops.get_main_sha(), speculative=False, started_monotonic=None,
    )

    assert isinstance(result, MergedOk)
    assert screen.calls == []
    assert result.merge_wt is not None
    await git_ops.cleanup_merge_worktree(result.merge_wt)


# ---------------------------------------------------------------------------
# (e) a declared train's merged tip


async def _stacked_member(git_ops: GitOps, name: str, base_ref: str) -> Path:
    worktree = git_ops.worktree_base / name
    worktree.parent.mkdir(parents=True, exist_ok=True)
    _git(git_ops.project_root, 'worktree', 'add', '-q', '-b', f'task/{name}', str(worktree), base_ref)
    (worktree / f'{name}.txt').write_text(f'{name}\n')
    await git_ops.commit(worktree, f'Add {name}')
    return worktree


async def _train(git_ops: GitOps, config: OrchestratorConfig, train_id: str) -> GroupMergeRequest:
    members = [f'{train_id}-a', f'{train_id}-b', f'{train_id}-c']
    base = await git_ops.get_main_sha()
    tip = None
    for name in members:
        tip = await _stacked_member(git_ops, name, base)
        base = f'task/{name}'
    assert tip is not None
    return GroupMergeRequest(
        task_id=members[-1],
        branch=QueuedBranch.parse(members[-1], config.git.branch_prefix),
        worktree=tip,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        train_id=train_id,
        member_task_ids=members,
        tip_branch=QueuedBranch.parse(members[-1], config.git.branch_prefix),
        tip_task_id=members[-1],
        status_check=AsyncMock(return_value=dict.fromkeys(members, 'merge-deferred')),
        mark_member_done=AsyncMock(),
    )


@pytest.mark.asyncio
async def test_a_train_finding_derails_without_verify(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore, repo: Path,
) -> None:
    req = await _train(git_ops, config, 'T1')
    main_before = await git_ops.get_main_sha()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen(bounce=True)
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'blocked', outcome
    assert not outcome.reason.startswith(TRAIN_VERIFY_FAILED_REASON_PREFIX)
    assert outcome.failure_category == 'merge_screen'
    assert verifier.verified == []
    assert _events(event_store, 'merge_verify') == []
    assert req.mark_member_done.call_count == 0
    attempts = _events(event_store, 'merge_attempt', req.task_id)
    assert [(data['outcome'], data.get('train_id')) for data in attempts] == [('screen_failed', 'T1')]
    assert len(_events(event_store, 'train_derailed', req.task_id)) == 1
    assert _merge_worktrees(repo) == []
    assert await git_ops.get_main_sha() == main_before
    [call] = screen.calls
    assert call.site == ScreenSite.TRAIN
    assert call.base_sha == _git(repo, 'rev-parse', f'{call.merged_sha}^1')


@pytest.mark.asyncio
async def test_a_proceeding_train_verifies_and_lands(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore,
) -> None:
    req = await _train(git_ops, config, 'T2')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen()
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'done', outcome
    assert verifier.verified == [req.task_id]
    assert [call.site for call in screen.calls] == [ScreenSite.TRAIN]
    assert req.mark_member_done.call_count == 3
    assert [data['outcome'] for data in _events(event_store, 'merge_attempt', req.task_id)] == ['done']


@pytest.mark.asyncio
async def test_a_raising_screen_fails_open_at_the_train_tip(
    git_ops: GitOps, config: OrchestratorConfig, event_store: EventStore, repo: Path,
) -> None:
    req = await _train(git_ops, config, 'T3')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier()
    screen = ScriptedScreen(raises=RuntimeError('screen exploded'))
    lane = make_lane(git_ops, queue, verifier=verifier, event_store=event_store, screen=screen)

    outcome = await merge_through_lane(lane, queue, req)

    assert outcome.status == 'done', outcome
    assert verifier.verified == [req.task_id]
    assert req.mark_member_done.call_count == 3
    assert _merge_worktrees(repo) == []
    assert [call.site for call in screen.calls] == [ScreenSite.TRAIN]


# ---------------------------------------------------------------------------
# (f) a deep chain's tip

_MANIFEST = 'ci/screen.yaml'
_CLEAN_ID = 'pkg/tests/test_screen_probe.py::test_no_defect'
_SCREENED_SEED = RepoSeed(
    files=(
        ('pkg/tests/test_screen_probe.py', 'def test_no_defect():\n    pass\n'),
        (_MANIFEST, f'checks:\n  - id: clean\n    module: pkg\n    node_ids: [{_CLEAN_ID}]\n'),
    ),
    message='base: clean',
)


def _defect_fails(tree: Path, node_id: str) -> NodeIdResult:
    if (tree / 'DEFECT').exists():
        return NodeIdResult('fail', 'AssertionError: DEFECT')
    return NodeIdResult('pass')


def _chaining_config(repo: Path, git_config: GitConfig, manifest: str | None) -> OrchestratorConfig:
    pkg = ModuleConfig(prefix='pkg', test_command='pytest', lint_command=None, type_check_command=None)
    return registry_config([pkg], **{
        **lane_scene_pins(),
        'project_root': repo,
        'git': git_config,
        'escalate_preexisting_main_break': False,
        'merge_deep': MergeDeepConfig(chain_cap=6),
        'merge_screen': MergeScreenConfig(manifest=manifest),
        'verify_host_policy': 'prefer_local',
    })


async def _burst_behind_a_held_head(
    git_ops: GitOps, config: OrchestratorConfig, store: EventStore, screen: Any,
    follower_files: dict[str, str],
) -> dict[str, MergeOutcome]:
    """Every outcome of 'bh', whose verify is held, then the followers arriving in one burst.

    No file is a docs file: a docs-only request is taken ahead of the others,
    which would break the burst's order.
    """
    head = await branch_merge_request(git_ops, config, 'bh', filename='bh.py')
    followers = [
        await branch_merge_request(git_ops, config, task_id, filename=filename)
        for task_id, filename in follower_files.items()
    ]
    release, entered = asyncio.Event(), asyncio.Event()
    queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
    lane = make_lane(
        git_ops, queue, verifier=FakeVerifier(sequence=[hangs_until(release, entered=entered)]),
        event_store=store, screen=screen, clock=PRODUCTION_CLOCK,
        merge_evidence=pinned_batch_size(6),
    )
    async with running_lane(lane) as run:
        try:
            await enqueue_merge_request(queue, head, store)
            await run.reaches(entered, label='bh verify entry', unresolved=(head,))
            for request in followers:
                await enqueue_merge_request(queue, request, store)
            await run.until(
                lambda: any(_events(store, 'merge_dequeued', task_id) for task_id in follower_files),
                label='a follower dequeued', unresolved=(head, *followers),
            )
        finally:
            release.set()
        return {
            request.task_id: await run.outcome(request, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT)
            for request in (head, *followers)
        }


@pytest.mark.asyncio
async def test_a_defective_chain_link_is_cut_off_and_bounced_by_its_own_screen(
    tmp_path: Path, git_config: GitConfig, event_store: EventStore,
) -> None:
    repo = seed_repo(tmp_path / 'screened', _SCREENED_SEED)
    git_ops = GitOps(git_config, repo)
    screen = MergeScreen(git_ops, event_store, None, run_ids=ScriptedRunner(_defect_fails))
    files = {f'b{i}': f'b{i}.py' for i in range(1, 7)} | {'b4': 'DEFECT'}

    outcomes = await _burst_behind_a_held_head(
        git_ops, _chaining_config(repo, git_config, _MANIFEST), event_store, screen, files,
    )

    bounced = outcomes.pop('b4')
    assert (bounced.status, bounced.failure_category) == ('blocked', 'merge_screen')
    assert {task_id: outcome.status for task_id, outcome in outcomes.items()} == dict.fromkeys(
        ('bh', 'b1', 'b2', 'b3', 'b5', 'b6'), 'done',
    )
    [deep] = _events(event_store, 'merge_verify', 'b1')
    assert deep['chain_task_ids'] == ['b1', 'b2', 'b3']
    assert (deep['chain_truncated_reason'], deep['chain_truncated_at']) == ('screen_failed', 'b4')
    assert deep['chain_truncated_reason'] not in CHAIN_FAULT_REASONS
    assert all('b4' not in row['chain_task_ids'] for row in _events(event_store, 'merge_verify'))
    assert [row['outcome'] for row in _events(event_store, 'merge_attempt', 'b4')] == ['screen_failed']
    [cut] = [row for row in _events(event_store, 'merge_screen', 'b1') if row['site'] == 'chain']
    assert (cut['status'], cut['kept_links'], cut['truncated_at']) == ('truncate', 2, 'b4')
    assert [
        (row['site'], row['status']) for row in _events(event_store, 'merge_screen', 'b4')
    ] == [('merger', 'bounce')]


@pytest.mark.asyncio
async def test_a_chain_cut_to_nothing_verifies_the_dispatched_item_alone(
    git_ops: GitOps, git_config: GitConfig, repo: Path, event_store: EventStore,
) -> None:
    screen = ScriptedScreen(chain_decision=TruncateChain(keep=0, check_ids=('clean',)))

    outcomes = await _burst_behind_a_held_head(
        git_ops, _chaining_config(repo, git_config, _MANIFEST), event_store, screen,
        {'b1': 'b1.py', 'b2': 'b2.py'},
    )

    assert {task_id: outcome.status for task_id, outcome in outcomes.items()} == dict.fromkeys(
        ('bh', 'b1', 'b2'), 'done',
    )
    [alone] = _events(event_store, 'merge_verify', 'b1')
    assert (alone['chain_items'], alone['chain_task_ids']) == (1, ['b1'])
    assert (alone['chain_truncated_reason'], alone['chain_truncated_at']) == (None, None)
    [call] = screen.chain_calls
    [b1_screen] = [screened for screened in screen.calls if screened.task_id == 'b1']
    assert (call.task_id, call.base_sha) == ('b1', b1_screen.merged_sha)
    [(link, link_sha)] = call.links
    assert link == 'b2'
    assert _git(repo, 'rev-parse', f'{link_sha}^1') == call.base_sha
    assert _git(repo, 'rev-parse', f'{link_sha}^2') == _git(repo, 'rev-parse', 'task/b2')
