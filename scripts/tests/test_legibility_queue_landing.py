"""Tests for scripts/legibility/queue_landing.py: a legibility write lands on
its target's main through that target's merge queue, from a detached
generation worktree, so the main checkout is never written.

Driven in-process against a real temp git repo with main checked out, over the
real MCP transport to `FakeEscalationMcp`, with a `FakeMergeQueue` behind it
that lands for real."""
from __future__ import annotations

import os
import subprocess

import pytest
from config_reload_script_fakes import FakeEscalationMcp, git, init_repo
from legibility import queue_landing, unlanded
from legibility.unlanded import CommitResult
from merge_queue_fakes import (
    FakeMergeQueue,
    assert_no_landing_left_behind,
    assert_target_checkout_clean,
    main_tip,
)
from retained_deploy_fakes import CANCEL_REFUSED_WHILE_LANDING, retained_deploy

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

PROJECT_ID = 'demo_project'
CODEBOOK = 'docs/legibility/confusion-codebook.yaml'
SEED = b'entries: []\n'
NIGHT = b'entries:\n- id: c1\n'
MESSAGE = 'legibility: trickle 2026-12-15'


@pytest.fixture
def repo(tmp_path):
    """A target checkout with main checked out, tracking CODEBOOK as SEED."""
    checkout = init_repo(tmp_path)
    (checkout / CODEBOOK).parent.mkdir(parents=True)
    (checkout / CODEBOOK).write_bytes(SEED)
    git(checkout, 'add', CODEBOOK)
    git(checkout, 'commit', '-q', '-m', 'seed the codebook')
    return checkout


def _worktrees(repo):
    return [line.removeprefix('worktree ')
            for line in git(repo, 'worktree', 'list', '--porcelain').splitlines()
            if line.startswith('worktree ')]


def _land(repo, tree, queue, paths=(CODEBOOK,), **kwargs):
    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        return queue_landing.land(
            repo, tree, list(paths), MESSAGE, project_id=PROJECT_ID, port=server.port, **kwargs,
        )


# ---------------------------------------------------------------------------
# (a) The generation tree
# ---------------------------------------------------------------------------

def test_a_generation_tree_is_a_detached_worktree_of_mains_tip_outside_the_checkout(
        repo, private_tempdir):
    base = main_tip(repo)

    with queue_landing.open_generation_tree(repo) as tree:
        assert isinstance(tree, queue_landing.GenerationTree)
        assert tree.base_sha == base
        assert not tree.root.resolve().is_relative_to(repo.resolve())
        assert str(tree.root) in _worktrees(repo) or str(tree.root.resolve()) in _worktrees(repo)
        assert git(tree.root, 'rev-parse', 'HEAD').strip() == base
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        assert git(repo, 'status', '--porcelain') == ''
        root = tree.root

    assert not root.exists()
    assert len(_worktrees(repo)) == 1
    assert os.listdir(private_tempdir) == [], 'the generation scratch dir was left behind'


def test_a_generation_tree_is_detached(repo, private_tempdir):
    with queue_landing.open_generation_tree(repo) as tree:
        detached = subprocess.run(
            ['git', '-C', str(tree.root), 'symbolic-ref', '-q', 'HEAD'], capture_output=True,
        ).returncode != 0
    assert detached, 'the generation tree has a branch checked out'


def test_a_generation_tree_is_removed_when_the_body_raises(repo, private_tempdir):
    with pytest.raises(RuntimeError), queue_landing.open_generation_tree(repo) as tree:
        root = tree.root
        raise RuntimeError('the run failed')

    assert not root.exists()
    assert len(_worktrees(repo)) == 1
    assert os.listdir(private_tempdir) == []


def test_an_ambient_git_dir_does_not_redirect_the_generation_tree(
        repo, tmp_path, monkeypatch, private_tempdir):
    decoy_parent = tmp_path / 'decoy'
    decoy_parent.mkdir()
    decoy = init_repo(decoy_parent)
    (decoy / 'other.txt').write_text('decoy\n')
    git(decoy, 'add', 'other.txt')
    git(decoy, 'commit', '-q', '-m', 'decoy')
    decoy_worktrees = _worktrees(decoy)
    base = main_tip(repo)

    with monkeypatch.context() as ambient:
        ambient.setenv('GIT_DIR', str(decoy / '.git'))
        with queue_landing.open_generation_tree(repo) as tree:
            base_sha = tree.base_sha

    assert base_sha == base
    assert _worktrees(decoy) == decoy_worktrees


def test_a_repo_without_main_cannot_open_a_generation_tree(tmp_path, private_tempdir):
    bare = init_repo(tmp_path)

    with pytest.raises(queue_landing.GenerationTreeUnavailable) as raised, \
            queue_landing.open_generation_tree(bare):
        pytest.fail('a generation tree opened without a main branch')

    assert raised.value.reason
    assert os.listdir(private_tempdir) == []


def _block_the_quarantine():
    """Make only the quarantine unwritable: a regular file where its directory
    goes, so its mkdir raises while the rest of the state root stays
    writable."""
    blocker = unlanded.quarantine_root(PROJECT_ID)
    blocker.parent.mkdir(parents=True, exist_ok=True)
    blocker.write_text('not a directory\n')


def test_a_retained_generation_tree_outlives_its_context(repo, private_tempdir):
    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        assert not tree.retained
        tree.retain()
        assert tree.retained

    assert (tree.root / CODEBOOK).read_bytes() == NIGHT
    assert str(tree.root) in _worktrees(repo) or str(tree.root.resolve()) in _worktrees(repo)


def test_a_retained_generation_tree_outlives_a_body_that_raises(repo, private_tempdir):
    with pytest.raises(RuntimeError), queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        tree.retain()
        raise RuntimeError('the run failed')

    assert (tree.root / CODEBOOK).read_bytes() == NIGHT
    assert str(tree.root) in _worktrees(repo) or str(tree.root.resolve()) in _worktrees(repo)


def test_a_roll_back_that_cannot_quarantine_keeps_the_generation_tree(repo, private_tempdir):
    _block_the_quarantine()

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        rollback = queue_landing.roll_back(
            tree, [CODEBOOK], project_id=PROJECT_ID, label='trickle-2026-12-15',
        )

    assert rollback.restored is False
    assert rollback.quarantine_dir is None
    assert rollback.left_in == tree.root
    assert str(tree.root) in rollback.describe()
    assert (tree.root / CODEBOOK).read_bytes() == NIGHT
    assert git(repo, 'status', '--porcelain') == ''


def test_a_roll_back_that_completes_removes_the_generation_tree(repo, private_tempdir):
    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        rollback = queue_landing.roll_back(
            tree, [CODEBOOK], project_id=PROJECT_ID, label='trickle-2026-12-15',
        )
        assert not tree.retained

    assert rollback.restored is True
    assert rollback.left_in is None
    assert rollback.quarantine_dir is not None
    assert (rollback.quarantine_dir / CODEBOOK).read_bytes() == NIGHT
    assert not tree.root.exists()
    assert len(_worktrees(repo)) == 1


# ---------------------------------------------------------------------------
# (b) A landing through the queue
# ---------------------------------------------------------------------------

def test_a_changed_codebook_lands_on_main_as_one_commit_through_the_queue(repo, private_tempdir):
    base = main_tip(repo)
    queue = FakeMergeQueue(repo, states=['verifying', 'done'])

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        result = _land(repo, tree, queue)
        assert git(repo, 'status', '--porcelain') == ''

    assert result == CommitResult(ok=True, sha=main_tip(repo), stderr='', attempts=1)
    assert result.sha == queue.merge_sha
    assert git(repo, 'show', f'main:{CODEBOOK}').encode() == NIGHT
    assert (repo / CODEBOOK).read_bytes() == NIGHT
    (submitted,) = queue.calls_to('merge_request')
    assert git(repo, 'diff', '--name-only', base, 'main').split() == [CODEBOOK]
    assert submitted['branch']
    assert_target_checkout_clean(repo)


def test_an_absolute_path_inside_the_tree_is_accepted(repo, private_tempdir):
    queue = FakeMergeQueue(repo)

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        result = _land(repo, tree, queue, paths=[str(tree.root / CODEBOOK)])

    assert result.ok
    assert git(repo, 'show', f'main:{CODEBOOK}').encode() == NIGHT


def test_a_new_file_in_the_tree_lands(repo, private_tempdir):
    queue = FakeMergeQueue(repo)
    record = 'plans/legibility-census-2026-12-15.json'

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / record).parent.mkdir(parents=True)
        (tree.root / record).write_bytes(b'{}\n')
        result = _land(repo, tree, queue, paths=[record])

    assert result.ok
    assert git(repo, 'show', f'main:{record}') == '{}\n'


# ---------------------------------------------------------------------------
# (c) A refused landing
# ---------------------------------------------------------------------------

def test_a_queue_refusal_returns_a_failed_result_carrying_its_reason(repo, private_tempdir):
    base = main_tip(repo)
    queue = FakeMergeQueue(
        repo, states=['verifying', {'state': 'blocked', 'reason': 'verify failed: 2 tests'}],
    )

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        result = _land(repo, tree, queue)

    assert result.ok is False
    assert result.sha is None
    assert result.attempts == 1
    assert result.may_still_land is False
    assert 'not_landed' in result.stderr
    assert 'verify failed: 2 tests' in result.stderr
    assert main_tip(repo) == base
    assert_target_checkout_clean(repo)


def test_a_refusal_whose_request_may_still_land_says_so(repo, private_tempdir):
    """The deadline passes with the request live and the queue refuses its
    cancel: the deploy is kept, and the request may still land from it."""
    base = main_tip(repo)
    queue = FakeMergeQueue(repo, states=['verifying'], cancel_reply=CANCEL_REFUSED_WHILE_LANDING)

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        result = _land(repo, tree, queue, timeout_secs=0.001)

    assert result.ok is False
    assert result.may_still_land is True
    assert 'timed_out' in result.stderr
    assert queue.calls_to('merge_cancel')
    assert main_tip(repo) == base


def test_a_landing_on_main_whose_checkout_copy_is_not_synced_is_landed(
        repo, private_tempdir, capsys):
    """git confirmed the deploy on main; only the main checkout's copy differs,
    and this route never reads the main checkout."""
    queue = FakeMergeQueue(repo, landing='ref_only')

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        result = _land(repo, tree, queue)

    assert result == CommitResult(ok=True, sha=main_tip(repo), stderr='', attempts=1)
    assert git(repo, 'show', f'main:{CODEBOOK}').encode() == NIGHT
    assert 'landed on main' in capsys.readouterr().err


# ---------------------------------------------------------------------------
# (d) Unchanged paths
# ---------------------------------------------------------------------------

def test_an_unchanged_path_is_dropped_from_the_landing(repo, private_tempdir):
    queue = FakeMergeQueue(repo)
    other = 'docs/legibility/census-state.json'

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / other).write_bytes(b'{"last": "2026-12-15"}\n')
        result = _land(repo, tree, queue, paths=[CODEBOOK, other])

    assert result.ok and result.sha is not None
    landed = git(repo, 'show', '--name-only', '--format=', result.sha + '^2').split()
    assert landed == [other]


def test_nothing_changed_makes_no_queue_call(repo, private_tempdir):
    base = main_tip(repo)
    queue = FakeMergeQueue(repo)

    with queue_landing.open_generation_tree(repo) as tree:
        result = _land(repo, tree, queue)

    assert result.ok is False
    assert result.sha is None
    assert 'nothing to land' in result.stderr
    assert queue.calls == []
    assert main_tip(repo) == base


# ---------------------------------------------------------------------------
# (e) An earlier landing still in flight
# ---------------------------------------------------------------------------

def test_a_retained_deploy_of_the_project_is_in_flight_while_it_may_still_land(
        repo, private_tempdir):
    branch, _ = retained_deploy(repo, {CODEBOOK: NIGHT},
                                label=queue_landing.landing_label(PROJECT_ID))
    bare = branch.removeprefix('task/')

    live = FakeMergeQueue(repo, states={bare: ['queued']})
    with FakeEscalationMcp(tool_handlers=live.handlers()) as server:
        assert queue_landing.in_flight(repo, PROJECT_ID, port=server.port) == (branch,)

    settled = FakeMergeQueue(repo, states={bare: [{'state': 'blocked', 'reason': 'stale'}]})
    with FakeEscalationMcp(tool_handlers=settled.handlers()) as server:
        assert queue_landing.in_flight(repo, PROJECT_ID, port=server.port) == ()
        assert queue_landing.in_flight(repo, PROJECT_ID, port=server.port) == ()
    assert_no_landing_left_behind(repo)


def test_another_projects_deploy_is_not_in_flight_for_this_one(repo, private_tempdir):
    retained_deploy(repo, {CODEBOOK: NIGHT}, label=queue_landing.landing_label('other'))

    queue = FakeMergeQueue(repo, states={})
    with FakeEscalationMcp(tool_handlers=queue.handlers()) as server:
        assert queue_landing.in_flight(repo, PROJECT_ID, port=server.port) == ()
    assert queue.calls == []


# ---------------------------------------------------------------------------
# (f) One label per project
# ---------------------------------------------------------------------------

def test_one_landing_label_per_project():
    assert queue_landing.landing_label(PROJECT_ID) == f'legibility-{PROJECT_ID}'
    assert queue_landing.landing_label('a') != queue_landing.landing_label('b')


def test_a_landing_is_made_on_a_deploy_branch_of_the_projects_label(repo, private_tempdir):
    queue = FakeMergeQueue(repo)

    with queue_landing.open_generation_tree(repo) as tree:
        (tree.root / CODEBOOK).write_bytes(NIGHT)
        assert _land(repo, tree, queue).ok

    (submitted,) = queue.calls_to('merge_request')
    assert submitted['branch'].startswith(f'deploy-legibility-{PROJECT_ID}-'), submitted
    assert queue.branch is not None
    assert queue.branch.startswith(f'task/deploy-legibility-{PROJECT_ID}-')
