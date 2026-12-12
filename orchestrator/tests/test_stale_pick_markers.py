"""Tests for ``orchestrator.stale_pick_markers.clear_stale_pick_markers`` (task 6852).

A sandboxed git cannot delete CHERRY_PICK_HEAD / REVERT_HEAD after a pick it
completed, so the marker outlives the operation.  These tests plant that
residue the way the sandbox leaves it, with an unsandboxed
``git update-ref --no-deref <MARKER> <sha>`` after a concluded commit, and read
every outcome back through git itself.  Each "kept" case is a real, genuinely
unfinished git operation whose marker must survive.
"""

from __future__ import annotations

import logging
import subprocess
from pathlib import Path

import pytest
from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling

from orchestrator.stale_pick_markers import clear_stale_pick_markers

pytestmark = pytest.mark.medium

_OWN_NAME = 'Stale Marker Test'
_PICKED_NAME = 'Picked Author'
_PICKED_AUTHOR = f'{_PICKED_NAME} <picked@test.invalid>'
_PICKED_DATE = '2001-01-01T00:00:00'


@pytest.fixture(autouse=True)
def _contain_production_git(tmp_path, monkeypatch):
    """Keep the git spawned by the code under test from walking above tmp_path."""
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path.resolve().parent))


def _run(repo: Path, *args: str) -> subprocess.CompletedProcess:
    assert_isolated_git_repo(repo)
    return subprocess.run(
        ['git', *args], cwd=str(repo), capture_output=True, text=True,
        env=git_env_with_ceiling(repo),
    )


def _ok(repo: Path, *args: str) -> str:
    proc = _run(repo, *args)
    assert proc.returncode == 0, f'git {args!r} failed: {proc.stderr}'
    return proc.stdout.strip()


def _resolves(repo: Path, marker: str) -> bool:
    return _run(repo, 'rev-parse', '-q', '--verify', marker).returncode == 0


def _git_dir(repo: Path) -> Path:
    return Path(_ok(repo, 'rev-parse', '--absolute-git-dir'))


def _commit_file(repo: Path, name: str, content: str, message: str, *extra: str) -> str:
    (repo / name).write_text(content)
    _ok(repo, 'add', name)
    _ok(repo, 'commit', '-q', '-m', message, *extra)
    return _ok(repo, 'rev-parse', 'HEAD')


@pytest.fixture
def repos(tmp_path) -> tuple[Path, Path]:
    """``(main, worktree)``: a main repo and its linked ``task/x`` worktree."""
    main = tmp_path / 'main'
    main.mkdir()
    init = subprocess.run(
        ['git', 'init', '-q', '-b', 'main', '.'], cwd=str(main),
        capture_output=True, text=True, env=git_env_with_ceiling(main),
    )
    assert init.returncode == 0, init.stderr
    _ok(main, 'config', 'user.name', _OWN_NAME)
    _ok(main, 'config', 'user.email', 'stale-marker@test.invalid')
    _ok(main, 'config', 'commit.gpgsign', 'false')
    _commit_file(main, 'f.txt', 'base\n', 'seed')
    worktree = tmp_path / 'wt'
    _ok(main, 'worktree', 'add', '-q', '-b', 'task/x', str(worktree), 'main')
    return main, worktree


def _plant_stale(worktree: Path, marker: str) -> str:
    """Leave *marker* behind a concluded commit, as the sandbox does."""
    picked = _commit_file(
        worktree, 'picked.txt', 'picked\n', 'picked',
        f'--author={_PICKED_AUTHOR}', f'--date={_PICKED_DATE}',
    )
    _ok(worktree, 'update-ref', '--no-deref', marker, picked)
    assert _resolves(worktree, marker)
    return picked


def _conflicting_pick_source(main: Path, worktree: Path) -> str:
    """A commit on main whose pick onto the worktree conflicts on f.txt."""
    _commit_file(worktree, 'f.txt', 'ours\n', 'ours')
    return _commit_file(main, 'f.txt', 'theirs\n', 'theirs')


def test_premise_a_planted_marker_hands_its_author_to_the_next_commit(repos):
    _, worktree = repos
    _plant_stale(worktree, 'CHERRY_PICK_HEAD')
    _commit_file(worktree, 'next.txt', 'next\n', 'next')
    assert _ok(worktree, 'log', '-1', '--format=%an') == _PICKED_NAME


def test_stale_cherry_pick_head_is_cleared(repos, caplog):
    _, worktree = repos
    _plant_stale(worktree, 'CHERRY_PICK_HEAD')
    assert 'cherry-pick' in _ok(worktree, 'status')

    with caplog.at_level(logging.INFO, logger='orchestrator.stale_pick_markers'):
        assert clear_stale_pick_markers(worktree) == ('CHERRY_PICK_HEAD',)

    assert not _resolves(worktree, 'CHERRY_PICK_HEAD')
    assert 'cherry-pick' not in _ok(worktree, 'status')
    _commit_file(worktree, 'next.txt', 'next\n', 'next')
    assert _ok(worktree, 'log', '-1', '--format=%an') == _OWN_NAME
    cleared = [r for r in caplog.records if getattr(r, 'event', None) == 'stale_pick_markers_cleared']
    assert len(cleared) == 1
    assert cleared[0].markers == ['CHERRY_PICK_HEAD']
    assert cleared[0].worktree == str(worktree)


def test_stale_revert_head_is_cleared(repos):
    _, worktree = repos
    _plant_stale(worktree, 'REVERT_HEAD')
    assert clear_stale_pick_markers(worktree) == ('REVERT_HEAD',)
    assert not _resolves(worktree, 'REVERT_HEAD')


def test_conflicted_single_pick_keeps_its_marker(repos):
    main, worktree = repos
    theirs = _conflicting_pick_source(main, worktree)
    assert _run(worktree, 'cherry-pick', theirs).returncode != 0
    assert not (_git_dir(worktree) / 'sequencer').exists()

    assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')
    assert _run(worktree, 'cherry-pick', '--abort').returncode == 0


def test_resolved_but_uncommitted_pick_keeps_its_marker(repos):
    main, worktree = repos
    theirs = _conflicting_pick_source(main, worktree)
    assert _run(worktree, 'cherry-pick', theirs).returncode != 0
    (worktree / 'f.txt').write_text('resolved\n')
    _ok(worktree, 'add', 'f.txt')

    assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')


def test_stopped_rebase_keeps_a_planted_marker(repos):
    main, worktree = repos
    _conflicting_pick_source(main, worktree)
    assert _run(worktree, 'rebase', 'main').returncode != 0
    assert (_git_dir(worktree) / 'rebase-merge').is_dir()
    _ok(worktree, 'checkout', 'HEAD', '--', 'f.txt')
    _ok(worktree, 'update-ref', '--no-deref', 'CHERRY_PICK_HEAD', 'HEAD')

    assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')
    assert _run(worktree, 'rebase', '--abort').returncode == 0


def test_sequencer_in_progress_keeps_a_planted_marker(repos):
    main, worktree = repos
    first = _conflicting_pick_source(main, worktree)
    second = _commit_file(main, 'g.txt', 'g\n', 'second')
    assert _run(worktree, 'cherry-pick', first, second).returncode != 0
    (worktree / 'f.txt').write_text('resolved\n')
    _ok(worktree, 'add', 'f.txt')
    _ok(worktree, 'commit', '-q', '--no-edit')
    assert (_git_dir(worktree) / 'sequencer').is_dir()
    _ok(worktree, 'update-ref', '--no-deref', 'CHERRY_PICK_HEAD', first)

    assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')


def test_worktree_without_a_marker_clears_nothing(repos):
    _, worktree = repos
    assert clear_stale_pick_markers(worktree) == ()


def test_non_git_and_missing_paths_clear_nothing(tmp_path):
    plain = tmp_path / 'plain'
    plain.mkdir()
    assert clear_stale_pick_markers(plain) == ()
    assert clear_stale_pick_markers(tmp_path / 'missing') == ()


def test_subdirectory_never_repairs_its_enclosing_worktree(repos):
    _, worktree = repos
    _plant_stale(worktree, 'CHERRY_PICK_HEAD')
    nested = worktree / 'nested'
    nested.mkdir()

    assert clear_stale_pick_markers(nested) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')


def test_both_markers_are_cleared_in_declared_order(repos):
    _, worktree = repos
    picked = _plant_stale(worktree, 'REVERT_HEAD')
    _ok(worktree, 'update-ref', '--no-deref', 'CHERRY_PICK_HEAD', picked)

    assert clear_stale_pick_markers(worktree) == ('CHERRY_PICK_HEAD', 'REVERT_HEAD')

    assert not _resolves(worktree, 'CHERRY_PICK_HEAD')
    assert not _resolves(worktree, 'REVERT_HEAD')


def _refusals(caplog) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if getattr(r, 'event', None) == 'stale_pick_markers_clear_refused'
    ]


def test_refused_delete_keeps_the_marker_and_warns(repos, caplog):
    main, worktree = repos
    _plant_stale(worktree, 'CHERRY_PICK_HEAD')
    _ok(main, 'config', 'core.packedRefsTimeout', '0')
    (main / '.git' / 'packed-refs.lock').touch()

    with caplog.at_level(logging.WARNING, logger='orchestrator.stale_pick_markers'):
        assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')
    refusals = _refusals(caplog)
    assert len(refusals) == 1
    assert 'CHERRY_PICK_HEAD' in refusals[0].getMessage()
    assert 'packed-refs.lock' in refusals[0].getMessage()
    assert getattr(refusals[0], 'worktree', None) == str(worktree)


def test_unreadable_index_keeps_the_marker_and_warns(repos, caplog):
    _, worktree = repos
    _plant_stale(worktree, 'CHERRY_PICK_HEAD')
    (_git_dir(worktree) / 'index').write_bytes(b'not an index')

    with caplog.at_level(logging.WARNING, logger='orchestrator.stale_pick_markers'):
        assert clear_stale_pick_markers(worktree) == ()

    assert _resolves(worktree, 'CHERRY_PICK_HEAD')
    refusals = _refusals(caplog)
    assert len(refusals) == 1
    assert getattr(refusals[0], 'returncode', None) not in (None, 0, 1)
