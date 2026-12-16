"""Tests for scripts/legibility/landing_route.py: a legibility run picks, once,
how it lands its writes for its project, through `open_write_landing`.

Real temp git repos; the merge_queue route crosses the real MCP transport to
`FakeEscalationMcp` with a `FakeMergeQueue` behind it that lands for real."""
from __future__ import annotations

import os
from pathlib import Path

import pytest
from config_reload_script_fakes import FakeEscalationMcp, git, init_repo
from legibility import landing_gate, landing_route, queue_landing, unlanded
from legibility.config import LandingRoute, LegibilityConfig
from merge_queue_fakes import FakeMergeQueue, assert_target_checkout_clean, main_tip
from retained_deploy_fakes import retained_deploy

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

PROJECT_ID = 'demo_project'
CODEBOOK = 'docs/legibility/confusion-codebook.yaml'
SEED = b'entries: []\n'
NIGHT = b'entries:\n- id: c1\n'
LABEL = 'trickle-2026-12-15'


@pytest.fixture
def repo(tmp_path):
    checkout = init_repo(tmp_path)
    (checkout / CODEBOOK).parent.mkdir(parents=True)
    (checkout / CODEBOOK).write_bytes(SEED)
    git(checkout, 'add', CODEBOOK)
    git(checkout, 'commit', '-q', '-m', 'seed the codebook')
    return checkout


def _cfg(repo, route, port=1):
    return LegibilityConfig(
        project_id=PROJECT_ID, project_root=str(repo), escalation_port=port,
        cwd_prefixes=[str(repo)], landing=route,
    )


def _worktree_count(repo):
    return sum(line.startswith('worktree ')
               for line in git(repo, 'worktree', 'list', '--porcelain').splitlines())


# ---------------------------------------------------------------------------
# (a) The direct route
# ---------------------------------------------------------------------------

def test_the_direct_route_commits_in_the_main_checkout_through_the_committer(repo):
    calls = []

    def committer(root, paths, message):
        calls.append((root, list(paths), message))
        return unlanded.CommitResult(ok=True, sha='abc', stderr='', attempts=1)

    cfg = _cfg(repo, LandingRoute.DIRECT)
    with landing_route.open_write_landing(cfg, label=LABEL, committer=committer) as landing:
        assert isinstance(landing, landing_route.WriteLanding)
        assert Path(landing.root) == Path(cfg.project_root)
        result = landing.commit([CODEBOOK], 'legibility: night')

    assert result.ok and result.sha == 'abc'
    assert calls == [(cfg.project_root, [CODEBOOK], 'legibility: night')]


def test_the_direct_route_rolls_back_in_the_main_checkout(repo):
    cfg = _cfg(repo, LandingRoute.DIRECT)
    (repo / CODEBOOK).write_bytes(NIGHT)

    with landing_route.open_write_landing(cfg, label=LABEL) as landing:
        assert isinstance(landing, landing_route.WriteLanding)
        rollback = landing.roll_back([CODEBOOK])

    assert rollback.restored
    assert rollback.quarantine_dir is not None
    assert rollback.quarantine_dir.parent == unlanded.quarantine_root(PROJECT_ID)
    assert rollback.quarantine_dir.name.startswith(f'{LABEL}-')
    assert (rollback.quarantine_dir / CODEBOOK).read_bytes() == NIGHT
    assert (repo / CODEBOOK).read_bytes() == SEED
    assert git(repo, 'status', '--porcelain') == ''


# ---------------------------------------------------------------------------
# (b) The queue route while an earlier landing is in flight
# ---------------------------------------------------------------------------

def test_the_queue_route_skips_while_an_earlier_landing_may_still_land(repo, private_tempdir):
    branch, _ = retained_deploy(repo, {CODEBOOK: NIGHT},
                                label=queue_landing.landing_label(PROJECT_ID))
    worktrees_before = _worktree_count(repo)
    queue = FakeMergeQueue(repo, states={branch.removeprefix('task/'): ['queued']})

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(repo, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.LandingSkipped)
            assert landing.cause is landing_route.SkipCause.IN_FLIGHT
            assert branch in landing.reason
            assert _worktree_count(repo) == worktrees_before


# ---------------------------------------------------------------------------
# (c) The queue route
# ---------------------------------------------------------------------------

def test_the_queue_route_writes_in_a_generation_tree_and_lands_through_the_queue(
        repo, private_tempdir):
    queue = FakeMergeQueue(repo, states=['verifying', 'done'])

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(repo, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.WriteLanding)
            root = Path(landing.root)
            assert root.resolve() != repo.resolve()
            assert not root.resolve().is_relative_to(repo.resolve())
            (root / CODEBOOK).write_bytes(NIGHT)
            assert git(repo, 'status', '--porcelain') == ''
            result = landing.commit([CODEBOOK], 'legibility: night')
            assert git(repo, 'status', '--porcelain') == ''

    assert result.ok
    assert result.sha == main_tip(repo)
    assert git(repo, 'show', f'main:{CODEBOOK}').encode() == NIGHT
    assert not root.exists()
    assert_target_checkout_clean(repo)


def test_the_queue_route_quarantines_a_refused_write_from_the_generation_tree(
        repo, private_tempdir):
    base = main_tip(repo)
    queue = FakeMergeQueue(repo, states=[{'state': 'blocked', 'reason': 'verify failed'}])

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(repo, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.WriteLanding)
            (Path(landing.root) / CODEBOOK).write_bytes(NIGHT)
            result = landing.commit([CODEBOOK], 'legibility: night')
            rollback = landing.roll_back([CODEBOOK])

    assert not result.ok
    assert 'verify failed' in result.stderr
    assert rollback.restored
    assert rollback.quarantine_dir is not None
    assert rollback.quarantine_dir.parent == unlanded.quarantine_root(PROJECT_ID)
    assert (rollback.quarantine_dir / CODEBOOK).read_bytes() == NIGHT
    assert main_tip(repo) == base
    assert (repo / CODEBOOK).read_bytes() == SEED
    assert_target_checkout_clean(repo)


def _block_the_quarantine():
    """Make only the quarantine unwritable: a regular file where its directory
    goes."""
    blocker = unlanded.quarantine_root(PROJECT_ID)
    blocker.parent.mkdir(parents=True, exist_ok=True)
    blocker.write_text('not a directory\n')


def test_an_incomplete_queue_route_roll_back_keeps_the_written_outputs(repo, private_tempdir):
    base = main_tip(repo)
    _block_the_quarantine()
    queue = FakeMergeQueue(repo, states=[{'state': 'blocked', 'reason': 'verify failed'}])

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(repo, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.WriteLanding)
            (Path(landing.root) / CODEBOOK).write_bytes(NIGHT)
            result = landing.commit([CODEBOOK], 'legibility: night')
            rollback = landing.roll_back([CODEBOOK])

    assert not result.ok
    assert rollback.restored is False
    assert rollback.quarantine_dir is None
    assert rollback.left_in is not None
    assert Path(rollback.left_in) == Path(landing.root)
    assert (Path(landing.root) / CODEBOOK).read_bytes() == NIGHT
    assert str(landing.root) in rollback.describe()
    assert main_tip(repo) == base
    assert git(repo, 'status', '--porcelain') == ''


# ---------------------------------------------------------------------------
# (d) The queue route without a generation tree
# ---------------------------------------------------------------------------

def test_the_queue_route_skips_when_no_generation_tree_can_be_prepared(tmp_path, private_tempdir):
    bare = init_repo(tmp_path)
    queue = FakeMergeQueue(bare, states={})

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(bare, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.LandingSkipped)
            assert landing.cause is landing_route.SkipCause.NO_GENERATION_TREE
            assert 'generation worktree' in landing.reason

    assert os.listdir(private_tempdir) == []


# ---------------------------------------------------------------------------
# (e) The landing gate each route gives the census
# ---------------------------------------------------------------------------

def test_the_direct_route_gate_runs_the_configured_landing_gate_in_the_checkout(repo):
    cfg = _cfg(repo, LandingRoute.DIRECT)

    with landing_route.open_write_landing(cfg, label=LABEL) as landing:
        assert isinstance(landing, landing_route.WriteLanding)
        verdict = landing.gate()

    assert verdict.status is landing_gate.GateStatus.UNGATED


def test_the_queue_route_gate_leaves_the_landing_to_the_merge_gate(repo, private_tempdir):
    queue = FakeMergeQueue(repo, states={})

    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        cfg = _cfg(repo, LandingRoute.MERGE_QUEUE, port=server.port)
        with landing_route.open_write_landing(cfg, label=LABEL) as landing:
            assert isinstance(landing, landing_route.WriteLanding)
            verdict = landing.gate()

    assert verdict.status is landing_gate.GateStatus.MERGE_QUEUE
