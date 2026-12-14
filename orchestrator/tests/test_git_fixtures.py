"""Contract tests for ``_git_fixtures``: a copied template repo is indistinguishable
from a freshly built one, to porcelain AND plumbing, and costs one git spawn.
"""
from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import threading
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pytest
from _git_fixtures import (
    README_SEED,
    SEED_REPO_MAX_GIT_SPAWNS,
    GitScene,
    RepoSeed,
    RepoTemplates,
    SceneCopy,
    build_repo,
    copy_repo,
    copy_scene,
    scene_copy_git_spawns,
    seed_repo,
)
from _orch_helpers import git_env_with_ceiling
from _workflow_helpers import _init_git_repo, _init_repo, _init_transcript_repo

pytestmark = pytest.mark.medium


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['git', *args], cwd=repo, env=git_env_with_ceiling(repo),
        check=False, capture_output=True, text=True,
    )


def _out(repo: Path, *args: str) -> str:
    result = _git(repo, *args)
    assert result.returncode == 0, f'git {args} failed: {result.stderr}'
    return result.stdout.strip()


def _worktree_files(repo: Path) -> dict[str, str]:
    return {
        path.relative_to(repo).as_posix(): path.read_bytes().decode('utf-8')
        for path in repo.rglob('*')
        if path.is_file() and '.git' not in path.relative_to(repo).parts
    }


def _tracked_paths(repo: Path) -> set[str]:
    return set(_out(repo, 'ls-tree', '-r', '--name-only', 'HEAD').splitlines())


def _repo_facts(repo: Path) -> dict[str, object]:
    return {
        'head': _out(repo, 'symbolic-ref', 'HEAD'),
        'local_config': sorted(_out(repo, 'config', '--local', '--list').splitlines()),
        'commit_count': _out(repo, 'rev-list', '--count', 'HEAD'),
        'last_commit': _out(repo, 'log', '-1', '--format=%s%n%an%n%ae%n%cn%n%ce'),
        'tree': _out(repo, 'rev-parse', 'HEAD^{tree}'),
        'remotes': _out(repo, 'remote'),
        'files': _worktree_files(repo),
    }


def _install_git_spawn_counter(monkeypatch: pytest.MonkeyPatch, where: Path) -> Path:
    """Put a counting ``git`` shim first on PATH; return the log it appends to."""
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir = where / 'bin'
    bin_dir.mkdir(parents=True)
    log = where / 'git-spawns.log'
    log.touch()
    shim = bin_dir / 'git'
    shim.write_text(
        '#!/bin/sh\n'
        f'printf "x\\n" >> {shlex.quote(str(log))}\n'
        f'exec {shlex.quote(real_git)} "$@"\n'
    )
    shim.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    return log


def _spawns(log: Path) -> int:
    return len(log.read_text().splitlines())


@pytest.fixture
def templates(tmp_path: Path) -> RepoTemplates:
    return RepoTemplates(tmp_path / 'templates')


def test_a_copy_matches_a_fresh_build(templates: RepoTemplates, tmp_path: Path) -> None:
    copied = templates.seed(tmp_path / 'a', README_SEED)
    built = build_repo(tmp_path / 'b', README_SEED)

    assert copied == tmp_path / 'a'
    assert _repo_facts(copied) == _repo_facts(built)
    facts = _repo_facts(copied)
    assert facts['head'] == 'refs/heads/main'
    assert facts['commit_count'] == '1'
    assert facts['last_commit'] == 'Initial commit\nTest\ntest@test.com\nTest\ntest@test.com'
    assert facts['remotes'] == ''
    assert facts['files'] == {'README.md': '# Test\n'}


def test_a_copy_is_stat_clean_to_plumbing(templates: RepoTemplates, tmp_path: Path) -> None:
    repo = templates.seed(tmp_path / 'repo', README_SEED)

    assert _git(repo, 'diff-files', '--quiet').returncode == 0
    assert _git(repo, 'diff-index', '--quiet', 'HEAD').returncode == 0
    assert _out(repo, 'status', '--porcelain') == ''


def test_a_copy_carries_no_template_path(templates: RepoTemplates, tmp_path: Path) -> None:
    repo = templates.seed(tmp_path / 'repo', README_SEED)
    needles = {str(templates.root).encode(), str(templates.root.resolve()).encode()}

    leaks = [
        path.relative_to(repo).as_posix()
        for path in (repo / '.git').rglob('*')
        if path.is_file() and any(needle in path.read_bytes() for needle in needles)
    ]
    assert leaks == []


def test_mutating_a_copy_does_not_leak_into_the_next(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    first = templates.seed(tmp_path / 'first', README_SEED)
    initial_sha = _out(first, 'rev-parse', 'HEAD')
    (first / 'new.txt').write_text('new\n')
    _out(first, 'add', 'new.txt')
    _out(first, 'commit', '-m', 'mutation')
    _out(first, 'branch', 'side')
    _out(first, 'worktree', 'add', '../wt', '-b', 'wtb')
    hook = first / '.git' / 'hooks' / 'pre-commit'
    hook.write_text('#!/bin/sh\nexit 1\n')
    hook.chmod(0o755)
    _out(first, 'config', 'foo.bar', 'x')

    second = templates.seed(tmp_path / 'second', README_SEED)

    assert _out(second, 'rev-parse', 'HEAD') == initial_sha
    assert _out(second, 'branch', '--format=%(refname:short)').splitlines() == ['main']
    worktrees = _out(second, 'worktree', 'list', '--porcelain').splitlines()
    assert len([line for line in worktrees if line.startswith('worktree ')]) == 1
    assert not (second / '.git' / 'hooks' / 'pre-commit').exists()
    assert _git(second, 'config', 'foo.bar').returncode != 0


def test_distinct_seeds_get_distinct_contents(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    other_seed = RepoSeed(files=(('src/a.py', 'A = 1\n'),), message='other')

    other = templates.seed(tmp_path / 'other', other_seed)
    readme = templates.seed(tmp_path / 'readme', README_SEED)

    assert _tracked_paths(other) == {'src/a.py'}
    assert _worktree_files(other) == {'src/a.py': 'A = 1\n'}
    assert _out(other, 'log', '-1', '--format=%s') == 'other'
    assert _tracked_paths(readme) == {'README.md'}
    assert _worktree_files(readme) == {'README.md': '# Test\n'}
    assert _out(readme, 'log', '-1', '--format=%s') == 'Initial commit'


def _write_workspace_tree(src: Path) -> dict[str, str]:
    contents = {
        'Cargo.toml': '[workspace]\nmembers = ["crate_a", "crate_b"]\n',
        'crate_a/src/lib.rs': '// crate a — the first member\npub fn a() {}\n',
        'crate_b/Cargo.toml': '[package]\nname = "crate_b"\n',
    }
    for relpath, text in contents.items():
        target = src / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding='utf-8')
    return contents


def test_a_tree_seed_commits_every_file_under_the_directory(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    src = tmp_path / 'src'
    contents = {**_write_workspace_tree(src), 'dos.txt': 'one\r\ntwo\r\n'}
    (src / 'dos.txt').write_bytes(b'one\r\ntwo\r\n')
    seed = RepoSeed.from_tree(src, 'initial workspace')

    repo = templates.seed(tmp_path / 'repo', seed)

    assert _worktree_files(repo) == contents
    assert _tracked_paths(repo) == set(contents)
    assert _out(repo, 'log', '-1', '--format=%s') == 'initial workspace'


def test_tree_seeds_of_one_directory_are_equal(tmp_path: Path) -> None:
    src = tmp_path / 'src'
    _write_workspace_tree(src)

    first = RepoSeed.from_tree(src, 'initial workspace')
    second = RepoSeed.from_tree(src, 'initial workspace')

    assert first == second
    assert hash(first) == hash(second)


def test_a_tree_seed_keeps_line_endings(tmp_path: Path) -> None:
    src = tmp_path / 'src'
    _write_workspace_tree(src)
    (src / 'dos.txt').write_bytes(b'one\r\ntwo\r\n')

    assert dict(RepoSeed.from_tree(src, 'm').files)['dos.txt'] == 'one\r\ntwo\r\n'


def test_an_empty_tree_is_rejected(tmp_path: Path) -> None:
    src = tmp_path / 'empty'
    src.mkdir()

    with pytest.raises(ValueError, match='at least one file'):
        RepoSeed.from_tree(src, 'm')


@pytest.mark.parametrize('make_root', [
    pytest.param(lambda root: None, id='missing'),
    pytest.param(lambda root: root.write_text('not a tree\n', encoding='utf-8'), id='a-file'),
])
def test_a_missing_tree_is_rejected_by_path(
    make_root: Callable[[Path], object], tmp_path: Path,
) -> None:
    root = tmp_path / 'atomic_train'
    make_root(root)

    with pytest.raises(ValueError, match=re.escape(str(root))):
        RepoSeed.from_tree(root, 'm')


def test_a_tree_symlink_is_rejected_by_path(tmp_path: Path) -> None:
    src = tmp_path / 'src'
    _write_workspace_tree(src)
    link = src / 'link.toml'
    link.symlink_to(src / 'Cargo.toml')

    with pytest.raises(ValueError, match=re.escape(str(link))):
        RepoSeed.from_tree(src, 'm')


def test_a_tree_executable_is_rejected_by_path(tmp_path: Path) -> None:
    src = tmp_path / 'src'
    _write_workspace_tree(src)
    script = src / 'bin' / 'run.sh'
    script.parent.mkdir()
    script.write_text('#!/bin/sh\n', encoding='utf-8')
    script.chmod(0o755)

    with pytest.raises(ValueError, match=re.escape(str(script))):
        RepoSeed.from_tree(src, 'm')


def test_a_tree_binary_file_is_rejected_by_path(tmp_path: Path) -> None:
    src = tmp_path / 'src'
    _write_workspace_tree(src)
    blob = src / 'blob.bin'
    blob.write_bytes(b'\xff\xfe\x00')

    with pytest.raises(ValueError, match=re.escape(str(blob))):
        RepoSeed.from_tree(src, 'm')


def test_a_non_empty_destination_commits_its_existing_files(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    dest = tmp_path / 'populated'
    dest.mkdir()
    (dest / 'extra.txt').write_text('already here\n')

    repo = templates.seed(dest, README_SEED)

    assert _tracked_paths(repo) == {'README.md', 'extra.txt'}
    assert _out(repo, 'rev-list', '--count', 'HEAD') == '1'
    assert _out(repo, 'log', '-1', '--format=%s') == 'Initial commit'


def test_a_copy_costs_exactly_one_git_spawn(
    templates: RepoTemplates, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    templates.seed(tmp_path / 'warm', README_SEED)
    log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')

    templates.seed(tmp_path / 'measured', README_SEED)

    assert _spawns(log) == 1


def test_a_non_empty_destination_costs_a_full_build(
    templates: RepoTemplates, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    populated = tmp_path / 'populated'
    populated.mkdir()
    (populated / 'extra.txt').write_text('already here\n')
    log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')

    build_repo(tmp_path / 'reference', README_SEED)
    full_build_cost = _spawns(log)
    templates.seed(populated, README_SEED)
    in_place_cost = _spawns(log) - full_build_cost

    assert full_build_cost > 1
    assert in_place_cost == full_build_cost


def test_seed_repo_max_git_spawns_is_the_costliest_seed_path(
    templates: RepoTemplates, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    populated = tmp_path / 'populated'
    populated.mkdir()
    (populated / 'extra.txt').write_text('already here\n')
    log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')

    costs: dict[str, int] = {}
    for seed_path, dest in (
        ('cold copy', tmp_path / 'cold'),
        ('warm copy', tmp_path / 'warm'),
        ('in place', populated),
    ):
        before = _spawns(log)
        templates.seed(dest, README_SEED)
        costs[seed_path] = _spawns(log) - before

    assert max(costs.values()) == SEED_REPO_MAX_GIT_SPAWNS, costs
    assert costs['cold copy'] == SEED_REPO_MAX_GIT_SPAWNS, costs


def test_copy_repo_carries_untracked_files_and_is_stat_clean_to_plumbing(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    source = templates.seed(tmp_path / 'source', README_SEED)
    notes = source / 'scratch' / 'notes.txt'
    notes.parent.mkdir()
    notes.write_text('untracked\n')

    copy = copy_repo(source, tmp_path / 'copy')

    assert copy == tmp_path / 'copy'
    assert _out(copy, 'rev-parse', 'HEAD') == _out(source, 'rev-parse', 'HEAD')
    copied_notes = copy / 'scratch' / 'notes.txt'
    assert copied_notes.read_text() == 'untracked\n'
    assert _git(copy, 'diff-files', '--quiet').returncode == 0
    assert _git(copy, 'diff-index', '--quiet', 'HEAD').returncode == 0
    copied_notes.write_text('changed in the copy\n')
    assert notes.read_text() == 'untracked\n'


def test_copy_repo_costs_exactly_one_git_spawn(
    templates: RepoTemplates, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = templates.seed(tmp_path / 'source', README_SEED)
    log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')

    copy_repo(source, tmp_path / 'copy')

    assert _spawns(log) == 1


def test_copy_repo_refuses_a_non_empty_destination(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    source = templates.seed(tmp_path / 'source', README_SEED)
    dest = tmp_path / 'occupied'
    dest.mkdir()
    (dest / 'resident.txt').write_text('already here\n')

    with pytest.raises(ValueError, match=re.escape(str(dest))):
        copy_repo(source, dest)

    assert sorted(path.name for path in dest.iterdir()) == ['resident.txt']


def test_seed_repo_uses_the_session_templates(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')

    assert repo == tmp_path / 'repo'
    assert (repo / 'README.md').read_text() == '# Test\n'
    assert _out(repo, 'symbolic-ref', 'HEAD') == 'refs/heads/main'
    assert _out(repo, 'log', '-1', '--format=%s') == 'Initial commit'
    assert _out(repo, 'config', 'user.email') == 'test@test.com'


def test_session_templates_live_under_this_runs_basetemp(
    pristine_repo_templates: RepoTemplates, tmp_path_factory: pytest.TempPathFactory,
) -> None:
    basetemp = tmp_path_factory.getbasetemp().resolve()
    assert pristine_repo_templates.root.resolve().is_relative_to(basetemp)


Seeder = Callable[[Path], None]


@pytest.mark.parametrize(('seeder', 'files', 'subject'), [
    pytest.param(_init_git_repo, {'README.md': '# Test\n'}, 'init', id='_init_git_repo'),
    pytest.param(
        _init_repo,
        {
            'lib.py': 'def greet(name: str) -> str:\n    return f"Hello, {name}"\n',
            'test_lib.py': (
                'from lib import greet\n\ndef test_greet():\n'
                '    assert greet("world") == "Hello, world"\n'
            ),
        },
        'Initial commit',
        id='_init_repo',
    ),
    pytest.param(
        _init_transcript_repo,
        {'lib.py': 'def greet(name): return name\n'},
        'Initial commit',
        id='_init_transcript_repo',
    ),
])
class TestSharedWorkflowSeeders:
    def test_seeds_the_legacy_contract(
        self, seeder: Seeder, files: dict[str, str], subject: str, tmp_path: Path,
    ) -> None:
        repo = tmp_path / 'repo'
        repo.mkdir()

        seeder(repo)

        assert _tracked_paths(repo) == set(files)
        assert _worktree_files(repo) == files
        assert _out(repo, 'log', '-1', '--format=%s') == subject
        assert _out(repo, 'rev-list', '--count', 'HEAD') == '1'
        assert _out(repo, 'symbolic-ref', 'HEAD') == 'refs/heads/main'
        assert _out(repo, 'config', 'user.email') == 'test@test.com'
        assert _out(repo, 'config', 'user.name') == 'Test'
        assert _git(repo, 'diff-files', '--quiet').returncode == 0

    def test_a_warm_call_costs_exactly_one_git_spawn(
        self, seeder: Seeder, files: dict[str, str], subject: str,
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        (tmp_path / 'warm').mkdir()
        seeder(tmp_path / 'warm')
        log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')
        (tmp_path / 'measured').mkdir()

        seeder(tmp_path / 'measured')

        assert _spawns(log) == 1



@dataclass(frozen=True)
class TwoWorktreeFacts:
    main_tip: str
    a_tip: str
    b_tip: str
    worktrees: tuple[str, ...]


@dataclass(frozen=True)
class TipFacts:
    tip: str


def _init_identity(root: Path) -> None:
    _out(root, 'init', '-b', 'main')
    _out(root, 'config', 'user.email', 'test@test.com')
    _out(root, 'config', 'user.name', 'Test')


def _commit_file(checkout: Path, relpath: str, text: str, message: str) -> str:
    target = checkout / relpath
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding='utf-8')
    _out(checkout, 'add', relpath)
    _out(checkout, 'commit', '-m', message)
    return _out(checkout, 'rev-parse', 'HEAD')


async def _build_two_worktrees(root: Path) -> TwoWorktreeFacts:
    _init_identity(root)
    _commit_file(root, '.gitignore', '.worktrees/\n', 'ignore worktrees')
    main_tip = _commit_file(root, 'base.txt', 'base\n', 'base')
    tips: dict[str, str] = {}
    for name in ('A', 'B'):
        worktree = root / '.worktrees' / name
        _out(root, 'worktree', 'add', '-b', f'task/{name}', str(worktree))
        tips[name] = _commit_file(worktree, f'{name}.txt', f'{name}\n', f'{name} work')
    _out(root, 'update-ref', 'refs/dark-factory/marker', tips['A'])
    return TwoWorktreeFacts(
        main_tip=main_tip, a_tip=tips['A'], b_tip=tips['B'],
        worktrees=('.worktrees/A', '.worktrees/B'),
    )


TWO_WORKTREES = GitScene(
    name='contract-two-worktrees', build=_build_two_worktrees, facts=TwoWorktreeFacts,
)


async def _build_one_commit(root: Path) -> TipFacts:
    _init_identity(root)
    return TipFacts(tip=_commit_file(root, 'README.md', '# Test\n', 'initial'))


def _checkouts(copy: SceneCopy[TwoWorktreeFacts]) -> list[Path]:
    return [copy.root, *(copy.root / rel for rel in copy.facts.worktrees)]


def test_a_scene_copy_reproduces_the_scene(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    copy = templates.scene(tmp_path / 'copy', TWO_WORKTREES)
    root = copy.root

    assert root == tmp_path / 'copy'
    assert type(copy.facts) is TwoWorktreeFacts
    assert copy.facts.worktrees == ('.worktrees/A', '.worktrees/B')
    assert _out(root, 'symbolic-ref', 'HEAD') == 'refs/heads/main'
    assert _out(root, 'rev-parse', 'main') == copy.facts.main_tip
    assert _out(root, 'rev-parse', 'task/A') == copy.facts.a_tip
    assert _out(root, 'rev-parse', 'task/B') == copy.facts.b_tip
    assert _out(root, 'rev-parse', 'refs/dark-factory/marker') == copy.facts.a_tip
    assert copy.facts.a_tip != copy.facts.b_tip
    porcelain = _out(root, 'worktree', 'list', '--porcelain').splitlines()
    listed = [
        (line.removeprefix('worktree '), branch.removeprefix('branch '))
        for line, branch in zip(porcelain, porcelain[2:], strict=False)
        if line.startswith('worktree ')
    ]
    assert listed == [
        (str(root.resolve()), 'refs/heads/main'),
        (str((root / '.worktrees' / 'A').resolve()), 'refs/heads/task/A'),
        (str((root / '.worktrees' / 'B').resolve()), 'refs/heads/task/B'),
    ]
    assert _out(root / '.worktrees' / 'A', 'rev-parse', 'HEAD') == copy.facts.a_tip


def test_a_scene_copy_is_stat_clean_to_plumbing_in_every_checkout(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    copy = templates.scene(tmp_path / 'copy', TWO_WORKTREES)

    for checkout in _checkouts(copy):
        assert _git(checkout, 'diff-files', '--quiet').returncode == 0, checkout
        assert _git(checkout, 'diff-index', '--quiet', 'HEAD').returncode == 0, checkout


def test_a_scene_copy_carries_no_build_or_template_path(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    copy = templates.scene(tmp_path / 'copy', TWO_WORKTREES)
    needles = {
        spelling
        for root in (templates.build_root, templates.scene_root)
        for spelling in (str(root), str(root.resolve()))
    }

    leaks = [
        path.relative_to(copy.root).as_posix()
        for path in copy.root.rglob('*')
        if (
            path.is_symlink()
            and any(needle in os.readlink(path) for needle in needles)
        ) or (
            not path.is_symlink() and path.is_file()
            and any(needle.encode() in path.read_bytes() for needle in needles)
        )
    ]
    assert leaks == []


def test_mutating_a_scene_copy_does_not_leak_into_the_next(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    first = templates.scene(tmp_path / 'first', TWO_WORKTREES)
    _commit_file(first.root / '.worktrees' / 'A', 'more.txt', 'more\n', 'more A')
    _out(first.root, 'branch', 'side')
    _out(first.root, 'worktree', 'remove', '--force', str(first.root / '.worktrees' / 'B'))
    (first.root / 'base.txt').write_text('edited\n')

    second = templates.scene(tmp_path / 'second', TWO_WORKTREES)

    assert second.facts == first.facts
    assert _out(second.root, 'rev-parse', 'task/A') == second.facts.a_tip
    assert _out(second.root, 'branch', '--format=%(refname:short)').splitlines() == [
        'main', 'task/A', 'task/B',
    ]
    assert (second.root / '.worktrees' / 'B' / 'B.txt').read_text() == 'B\n'
    assert len([
        line for line in _out(second.root, 'worktree', 'list', '--porcelain').splitlines()
        if line.startswith('worktree ')
    ]) == 3
    assert (second.root / 'base.txt').read_text() == 'base\n'
    for checkout in _checkouts(second):
        assert _git(checkout, 'diff-files', '--quiet').returncode == 0, checkout


def _counting_scene(counter: Path) -> GitScene[TipFacts]:
    async def build(root: Path) -> TipFacts:
        with counter.open('a', encoding='utf-8') as log:
            log.write('built\n')
        return await _build_one_commit(root)

    return GitScene(name=f'counted-{uuid.uuid4().hex}', build=build, facts=TipFacts)


def _workers(tmp_path: Path, shared: Path, count: int) -> list[RepoTemplates]:
    return [
        RepoTemplates(tmp_path / f'gw{n}', scene_root=shared, build_root=tmp_path / f'gw{n}-builds')
        for n in range(count)
    ]


def test_a_worker_copies_a_scene_another_worker_published(tmp_path: Path) -> None:
    counter = tmp_path / 'builds.log'
    scene = _counting_scene(counter)
    first, second = _workers(tmp_path, tmp_path / 'run-scenes', 2)

    copies = [first.scene(tmp_path / 'copy0', scene), second.scene(tmp_path / 'copy1', scene)]

    assert counter.read_text().splitlines() == ['built']
    assert copies[0].facts == copies[1].facts
    assert _out(copies[0].root, 'rev-parse', 'HEAD') == _out(copies[1].root, 'rev-parse', 'HEAD')
    assert _out(copies[0].root, 'rev-parse', 'HEAD') == copies[0].facts.tip


def test_a_worker_never_waits_on_a_build_in_flight(tmp_path: Path) -> None:
    shared = tmp_path / 'run-scenes'
    publisher_building = threading.Event()
    release_publisher = threading.Event()
    builders: list[str] = []

    async def build(root: Path) -> TipFacts:
        builders.append(threading.current_thread().name)
        if len(builders) == 1:
            publisher_building.set()
            release_publisher.wait()
        return await _build_one_commit(root)

    scene = GitScene(name=f'in-flight-{uuid.uuid4().hex}', build=build, facts=TipFacts)
    publisher, waiter, latecomer = _workers(tmp_path, shared, 3)

    with ThreadPoolExecutor(max_workers=2) as pool:
        published = pool.submit(publisher.scene, tmp_path / 'published', scene)
        try:
            publisher_building.wait()
            private = pool.submit(waiter.scene, tmp_path / 'private', scene).result()
            assert not (shared / scene.name).exists()
        finally:
            release_publisher.set()
        copies = [published.result(), private]
    copies.append(latecomer.scene(tmp_path / 'late', scene))

    assert len(builders) == 2
    assert private.root == tmp_path / 'private'
    for copy in copies:
        assert type(copy.facts) is TipFacts
        assert _out(copy.root, 'rev-parse', 'HEAD') == copy.facts.tip
        assert _git(copy.root, 'diff-index', '--quiet', 'HEAD').returncode == 0
    assert copies[2].facts == copies[0].facts


def test_a_failed_build_publishes_nothing(tmp_path: Path) -> None:
    attempts: list[Path] = []

    async def build(root: Path) -> TipFacts:
        attempts.append(root)
        if len(attempts) == 1:
            raise RuntimeError('builder broke')
        return await _build_one_commit(root)

    scene = GitScene(name=f'flaky-{uuid.uuid4().hex}', build=build, facts=TipFacts)
    shared = tmp_path / 'run-scenes'

    with pytest.raises(RuntimeError, match=re.escape(scene.name)):
        RepoTemplates(tmp_path / 'gw0', scene_root=shared).scene(tmp_path / 'first', scene)
    copy = RepoTemplates(tmp_path / 'gw1', scene_root=shared).scene(tmp_path / 'second', scene)

    assert len(attempts) == 2
    assert _out(copy.root, 'rev-parse', 'HEAD') == copy.facts.tip


async def _build_tracked_leak(root: Path) -> TipFacts:
    _init_identity(root)
    return TipFacts(tip=_commit_file(root, 'leak.txt', f'{root}\n', 'leak the build root'))


async def _build_binary_leak(root: Path) -> TipFacts:
    facts = await _build_one_commit(root)
    (root / 'blob.bin').write_bytes(b'\xff\xfe' + str(root).encode())
    return facts


async def _build_symlink_leak(root: Path) -> TipFacts:
    facts = await _build_one_commit(root)
    (root / 'link').symlink_to(root / 'README.md')
    return facts


async def _build_borrowed_objects(root: Path) -> TipFacts:
    facts = await _build_one_commit(root)
    _out(root, 'clone', '--quiet', '--shared', str(root), str(root / 'borrower'))
    return facts


async def _build_dirty_worktree(root: Path) -> TipFacts:
    facts = await _build_one_commit(root)
    worktree = root / '.worktrees' / 'A'
    _out(root, 'worktree', 'add', '-b', 'task/A', str(worktree))
    (worktree / 'README.md').write_text('dirty\n')
    return facts


async def _build_facts_leak(root: Path) -> TipFacts:
    await _build_one_commit(root)
    return TipFacts(tip=str(root))


@pytest.mark.parametrize(('scene', 'named'), [
    pytest.param(
        GitScene(name='refuse-tracked-leak', build=_build_tracked_leak, facts=TipFacts),
        'leak.txt', id='tracked-file',
    ),
    pytest.param(
        GitScene(name='refuse-binary-leak', build=_build_binary_leak, facts=TipFacts),
        'blob.bin', id='non-utf8-file',
    ),
    pytest.param(
        GitScene(name='refuse-symlink-leak', build=_build_symlink_leak, facts=TipFacts),
        'link', id='absolute-symlink',
    ),
    pytest.param(
        GitScene(name='refuse-dirty-worktree', build=_build_dirty_worktree, facts=TipFacts),
        '.worktrees/A', id='tracked-modification',
    ),
    pytest.param(
        GitScene(name='refuse-borrowed-objects', build=_build_borrowed_objects, facts=TipFacts),
        'borrower/.git/objects/info/alternates', id='object-alternates',
    ),
    pytest.param(
        GitScene(name='refuse-facts-leak', build=_build_facts_leak, facts=TipFacts),
        'tip', id='facts-value',
    ),
])
def test_publish_refuses_what_a_copy_cannot_relocate(
    scene: GitScene[TipFacts], named: str, templates: RepoTemplates, tmp_path: Path,
) -> None:
    for attempt in ('first', 'second'):
        with pytest.raises(ValueError, match=re.escape(named)):
            templates.scene(tmp_path / attempt, scene)


def test_a_second_spec_under_one_name_is_refused() -> None:
    with pytest.raises(ValueError, match=re.escape(TWO_WORKTREES.name)):
        GitScene(name=TWO_WORKTREES.name, build=_build_one_commit, facts=TipFacts)


def test_an_equal_spec_under_one_name_is_the_same_scene() -> None:
    again = GitScene(name=TWO_WORKTREES.name, build=_build_two_worktrees, facts=TwoWorktreeFacts)

    assert again == TWO_WORKTREES


@pytest.mark.parametrize('name', ['', '.', '..', 'a/b', '/abs', 'a b', '.hidden'])
def test_a_scene_name_must_be_one_safe_path_component(name: str) -> None:
    with pytest.raises(ValueError, match='scene name'):
        GitScene(name=name, build=_build_one_commit, facts=TipFacts)


def test_a_warm_scene_copy_costs_the_pinned_git_spawns(
    templates: RepoTemplates, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    templates.scene(tmp_path / 'warm', TWO_WORKTREES)
    log = _install_git_spawn_counter(monkeypatch, tmp_path / 'shim')

    copy = templates.scene(tmp_path / 'measured', TWO_WORKTREES)

    assert _spawns(log) == scene_copy_git_spawns(len(copy.facts.worktrees))
    assert scene_copy_git_spawns(2) == 3


def test_copy_scene_refuses_a_non_empty_destination(tmp_path: Path) -> None:
    dest = tmp_path / 'occupied'
    dest.mkdir()
    (dest / 'resident.txt').write_text('already here\n')

    with pytest.raises(ValueError, match=re.escape(str(dest))):
        copy_scene(dest, TWO_WORKTREES)

    assert sorted(path.name for path in dest.iterdir()) == ['resident.txt']


def test_copy_scene_works_from_a_sync_test(tmp_path: Path) -> None:
    copy = copy_scene(tmp_path / 'copy', TWO_WORKTREES)

    assert _out(copy.root, 'rev-parse', 'task/B') == copy.facts.b_tip


@pytest.mark.asyncio
async def test_copy_scene_and_a_cold_build_work_inside_a_running_loop(
    templates: RepoTemplates, tmp_path: Path,
) -> None:
    shared = copy_scene(tmp_path / 'shared', TWO_WORKTREES)
    built = templates.scene(tmp_path / 'built', TWO_WORKTREES)

    assert _out(shared.root, 'rev-parse', 'task/B') == shared.facts.b_tip
    assert _out(built.root, 'rev-parse', 'task/B') == built.facts.b_tip


def test_session_scene_templates_live_under_this_runs_basetemp(
    pristine_repo_templates: RepoTemplates,
    tmp_path_factory: pytest.TempPathFactory,
    request: pytest.FixtureRequest,
) -> None:
    basetemp = tmp_path_factory.getbasetemp().resolve()
    under_xdist = hasattr(request.config, 'workerinput')
    run_root = basetemp.parent if under_xdist else basetemp

    scene_root = pristine_repo_templates.scene_root.resolve()
    assert scene_root.is_relative_to(run_root)
    assert scene_root.is_relative_to(basetemp) is not under_xdist
    assert pristine_repo_templates.build_root.resolve().is_relative_to(basetemp)
