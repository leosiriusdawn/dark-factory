"""Real-git scenes for a branch stacked on a predecessor's branch (task 10473).

Shared by test_git_ops_stacked_worktree.py and test_workflow_stacked_worktree.py,
because a test file never imports another test file.  Builders only: a git
command that fails raises, and nothing here asserts a test's expectation.

The PRD row 42 scene (:func:`build_restack_scene`), oldest first:
  main M0: base.txt
  task/P: p1 adds p.txt                                    -> P's old tip
  task/D: from P's old tip, own commit d1 adds d.txt;
          the stack-base ledger names P's old tip          -> D's tip
  main M1: m1.txt
  task/P: rebuilt on M1 as p1', which writes p.txt anew    -> P's new tip
  main M2: m2.txt, a file P's new tip does not carry

With ``conflicting=True``, d1 also rewrites p.txt's one line, which P's new
tip rewrites differently, so replaying d1 onto P's new tip conflicts.
:data:`RESTACK_SCENE` and :data:`CONFLICTING_RESTACK_SCENE` are the two
variants as run-shared scene templates; :func:`copy_restack_scene` copies one.

The merged-main scene (:func:`build_merged_main_scene`, task 14699), oldest first:
  main M0: base.txt
  task/S: s1 adds s.txt                                    -> S's tip
  base: build_base(main, [S's tip]), its edge recorded
  task/N: created on the base (create_worktree(stack_on=...)), so the ledger
          names the base; own commit n1 adds g.txt 'n'
  main: S lands (merge --no-ff), then a commit adds g.txt 'x'
  task/N: merges main over the add/add conflict on g.txt, resolved to its two lines x then n
          (main at that moment is the scene's ``merged_main``); then n2 adds h.txt
With ``merge_main_before_landing=True``, main takes the g.txt commit and N
merges it BEFORE S lands.

The rebased-edge scene (:func:`build_rebased_edge_scene`, task 14988), oldest first:
  main M0: base.txt
  task/S: s1 adds s.txt                                    -> S's tip
  task/R: r1 adds r1.txt, r2 adds r2.txt                   -> R's recorded tip
  base: build_base(main, [S's tip, R's tip]), its edges recorded
  task/N: created on the base, so the ledger names the base; n1 adds g.txt 'n'
  main: S lands (merge --no-ff); main advances (m1.txt); R lands REBASED, as
        advance_main's rebased landing does: task/R is reset onto main, r1 and
        r2 are cherry-picked, and main merges task/R --no-ff (``r_landing``),
        so R's recorded tip is never on main; then a commit adds g.txt 'x'
  task/N: merges main over the g.txt conflict, resolved to x then n
          (``merged_main``); then n2 adds h.txt
With ``leave_one_commit_off=True``, only r1 is cherry-picked, so r2
(``r_left_off``) has no patch-equivalent on main.

The replay scenes (task 14698) each give a branch whose own commits are
replayed onto main after an upstream, as a :class:`ReplayScene`.  Every one
starts from main M0 plus f.py, and main last rewrites f.py:
  conflicting:      task/A: a1 rewrites f.py
  reverted line:    task/B: b1 rewrites f.py's line X, b2 puts it back (the
                    task 12427 shape: the whole tip merges clean onto main)
  borrowed:         task/P: p1 rewrites f.py; task/D from p1: d1 adds d.txt,
                    the stack-base ledger names p1, the upstream is p1
  picked:           task/C: c1 rewrites f.py's line X; main moves, picks c1,
                    then rewrites line X itself
  merge only:       task/E: merges main (which added m1.txt), rewriting f.py
                    in the merge commit itself
  clean:            task/K: ``own_commits`` commits, each adding its own file
  built base:       task/P: p1 adds p.txt; base: build_base(main, [P's tip]),
                    its edge recorded; task/D created on the base: d1 writes
                    ``own`` (by default it edits p.txt); main last writes
                    ``main_writes`` (by default f.py); the upstream is the base
                    (task 15310)
The merged-main scene is one too (:func:`build_merged_main_replay`).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
from _git import run as _run
from _git_fault_shim import fail_git
from _git_fixtures import GitScene, copy_scene
from _seed_script_stubs import seed_default_warm_base
from shared.git_async import GitRunner, run_git

from orchestrator.artifacts import TaskArtifacts
from orchestrator.branch_stack import BaseEdge, EdgeKind, StackBaseLedger, StackTarget
from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.stack_base_builder import BaseTip, BuiltBase, build_base

P_FILE = 'p.txt'
D_FILE = 'd.txt'
MAIN_ONLY_FILE = 'm2.txt'


class SceneGitError(RuntimeError):
    """A git command a scene builder ran failed."""


async def git(cwd: Path, *args: str) -> str:
    rc, out, err = await _run(['git', *args], cwd=cwd)
    if rc != 0:
        raise SceneGitError(f'git {" ".join(args)} in {cwd} failed: {err.strip()}')
    return out


async def rev_parse(cwd: Path, ref: str) -> str:
    return (await git(cwd, 'rev-parse', '--verify', ref)).strip()


async def commit_files(cwd: Path, writes: dict[str, str], msg: str) -> str:
    """Write and commit exactly *writes*; a bare ``git add -A`` in the main
    checkout would stage the nested ``.worktrees/*`` checkouts as gitlinks."""
    for name, content in writes.items():
        (cwd / name).write_text(content)
    await git(cwd, 'add', '--', *writes)
    await git(cwd, 'commit', '-m', msg)
    return await rev_parse(cwd, 'HEAD')


async def _set_identity(cwd: Path) -> None:
    await git(cwd, 'config', 'user.email', 'test@test.com')
    await git(cwd, 'config', 'user.name', 'Test')


def _git_config(*, warm_lane_pool: bool) -> GitConfig:
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
        warm_lane_pool=warm_lane_pool,
    )


async def _init_main(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    await git(root, 'init', '-b', 'main')
    await _set_identity(root)
    await commit_files(root, {'base.txt': 'base\n'}, 'M0: initial')


async def make_repo(root: Path, *, runner: GitRunner = run_git) -> GitOps:
    """A repo at *root* whose main carries base.txt, and a cold GitOps on it."""
    await _init_main(root)
    return GitOps(_git_config(warm_lane_pool=False), root, runner=runner)


async def make_warm_repo(root: Path, *, runner: GitRunner = run_git) -> GitOps:
    """As :func:`make_repo`, with a one-lane warm pool: the seed-warm-lane.sh
    stub and a .gitignore that keeps the seeded target/ out of every commit."""
    await _init_main(root)
    seed = root / 'scripts' / 'seed-warm-lane.sh'
    seed.parent.mkdir(parents=True)
    seed.write_text(
        '#!/usr/bin/env bash\nmkdir -p "$2/target"\necho seeded > "$2/target/seeded.bin"\n'
    )
    seed.chmod(0o755)
    (root / '.gitignore').write_text('target/\n')
    await git(root, 'add', '--', 'scripts/seed-warm-lane.sh', '.gitignore')
    await git(root, 'commit', '-m', 'add warm-lane seed stub')
    seed_default_warm_base(root)
    return GitOps(_git_config(warm_lane_pool=True), root, warm_lane_pool_size=1, runner=runner)


def ledger_of(git_ops: GitOps) -> StackBaseLedger:
    return StackBaseLedger(git_ops.project_root, _run)


def pool_lane(git_ops: GitOps) -> Path:
    pool = git_ops.warm_lane_pool
    if pool is None:
        raise ValueError('this GitOps has no warm-lane pool')
    return pool.lane_paths()[0]


async def add_worktree(git_ops: GitOps, name: str, start_ref: str) -> Path:
    """A worktree at ``worktree_base/<name>`` on a new branch task/<name>."""
    wt = git_ops.worktree_base / name
    wt.parent.mkdir(parents=True, exist_ok=True)
    await git(git_ops.project_root, 'worktree', 'add', '-b', f'task/{name}', str(wt), start_ref)
    await _set_identity(wt)
    return wt


async def release_into_lane(git_ops: GitOps, name: str) -> Path:
    """Move task *name*'s worktree into the pool lane and release it there: the
    disk-backstop shape, a detached lane whose HEAD is the branch tip and whose
    metadata.json names the task."""
    lane = pool_lane(git_ops)
    await git(git_ops.project_root, 'worktree', 'move', str(git_ops.worktree_base / name), str(lane))
    TaskArtifacts.for_task(lane, name).init(name, name, '')
    await git_ops.release_warm_lane(lane, name)
    return lane


def fail_git_calls_starting(monkeypatch: pytest.MonkeyPatch, where: Path, prefix: str) -> Path:
    """Put a ``git`` first on PATH that exits 128 for every call whose
    arguments start with *prefix*.  Returns the file the shim appends to on
    each matched call, so a test can tell the shim was reached."""
    fail_git(monkeypatch, where / 'bin', f'{prefix}*')
    return where / 'bin' / 'matched'


class FailingGitRunner:
    """The real git runner, in process: every call is appended to
    :attr:`calls`, and while :attr:`failing` is non-empty a call whose
    arguments start with it answers rc 128 without running."""

    def __init__(self, *failing: str) -> None:
        self.failing: tuple[str, ...] = failing
        self.calls: list[list[str]] = []

    async def __call__(self, cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        self.calls.append(list(cmd))
        if self.failing and tuple(cmd[1:1 + len(self.failing)]) == self.failing:
            return 128, '', 'fatal: injected failure'
        return await _run(cmd, cwd=cwd)

    def count(self, subcommand: str) -> int:
        """How many calls ran git *subcommand*."""
        return sum(1 for cmd in self.calls if cmd[1] == subcommand)


@dataclass(frozen=True)
class RestackScene:
    git_ops: GitOps
    p_old: str
    p_new: str
    main_tip: str
    d_tip: str

    @property
    def root(self) -> Path:
        return self.git_ops.project_root

    @property
    def d_worktree(self) -> Path:
        return self.git_ops.worktree_base / 'D'

    @property
    def p_worktree(self) -> Path:
        return self.git_ops.worktree_base / 'P'

    @property
    def ledger(self) -> StackBaseLedger:
        return ledger_of(self.git_ops)


async def build_restack_scene(git_ops: GitOps, *, conflicting: bool = False) -> RestackScene:
    """Build the PRD row 42 scene (module docstring) on *git_ops*'s repo."""
    root = git_ops.project_root
    p_wt = await add_worktree(git_ops, 'P', 'main')
    p_old = await commit_files(p_wt, {P_FILE: 'p\n'}, 'p1: write p.txt')

    d_wt = await add_worktree(git_ops, 'D', p_old)
    d_writes = {D_FILE: 'd\n'}
    if conflicting:
        d_writes[P_FILE] = 'd edits p\n'
    d_tip = await commit_files(d_wt, d_writes, 'd1: own work')
    await ledger_of(git_ops).record('task/D', p_old)

    m1 = await commit_files(root, {'m1.txt': 'm1\n'}, 'M1: main advances')
    await git(p_wt, 'reset', '--hard', m1)
    p_new = await commit_files(p_wt, {P_FILE: 'p rebuilt\n'}, "p1': write p.txt anew")
    main_tip = await commit_files(root, {MAIN_ONLY_FILE: 'm2\n'}, 'M2: main advances again')
    return RestackScene(git_ops=git_ops, p_old=p_old, p_new=p_new, main_tip=main_tip, d_tip=d_tip)


@dataclass(frozen=True)
class RestackFacts:
    p_old: str
    p_new: str
    main_tip: str
    d_tip: str


async def _restack_facts(root: Path, *, conflicting: bool) -> RestackFacts:
    scene = await build_restack_scene(await make_repo(root), conflicting=conflicting)
    return RestackFacts(
        p_old=scene.p_old, p_new=scene.p_new, main_tip=scene.main_tip, d_tip=scene.d_tip,
    )


async def _build_clean_restack(root: Path) -> RestackFacts:
    return await _restack_facts(root, conflicting=False)


async def _build_conflicting_restack(root: Path) -> RestackFacts:
    return await _restack_facts(root, conflicting=True)


RESTACK_SCENE = GitScene(
    name='stacked-repo-restack', build=_build_clean_restack, facts=RestackFacts,
)
CONFLICTING_RESTACK_SCENE = GitScene(
    name='stacked-repo-restack-conflicting', build=_build_conflicting_restack,
    facts=RestackFacts,
)


def copy_restack_scene(
    dest: Path, scene: GitScene[RestackFacts], *, runner: GitRunner = run_git,
) -> RestackScene:
    """A private copy of a restack scene at *dest*, with a cold GitOps on it."""
    copy = copy_scene(dest, scene)
    return RestackScene(
        git_ops=GitOps(_git_config(warm_lane_pool=False), copy.root, runner=runner),
        p_old=copy.facts.p_old, p_new=copy.facts.p_new,
        main_tip=copy.facts.main_tip, d_tip=copy.facts.d_tip,
    )


S_FILE = 's.txt'
G_FILE = 'g.txt'
H_FILE = 'h.txt'
G_RESOLVED = 'x\nn\n'


@dataclass(frozen=True)
class MergedMainScene:
    """N stacked on a base built on S, which later merged main (module docstring)."""

    git_ops: GitOps
    base: str
    s_tip: str
    merged_main: str
    n_tip: str

    @property
    def root(self) -> Path:
        return self.git_ops.project_root

    @property
    def n_worktree(self) -> Path:
        return self.git_ops.worktree_base / 'N'

    @property
    def ledger(self) -> StackBaseLedger:
        return ledger_of(self.git_ops)


async def create_stacked_worktree(git_ops: GitOps, name: str, base: str) -> Path:
    """task/<name>'s worktree, created on *base* as an early start creates it
    (so the stack-base ledger names *base*), with a commit identity."""
    await git_ops.create_worktree(name, stack_on=StackTarget(f'task/{name}+queued-work', base))
    wt = git_ops.worktree_base / name
    await _set_identity(wt)
    return wt


async def build_base_on_main(git_ops: GitOps, *edges: BaseEdge) -> str:
    """The base build_base makes on main from *edges*, merged in the order given."""
    built = await build_base(
        _run, git_ops.project_root, main='main',
        tips=[BaseTip(edge, float(order)) for order, edge in enumerate(edges)],
    )
    if not isinstance(built, BuiltBase):
        raise SceneGitError(f'the base on {", ".join(e.task for e in edges)} did not build: {built}')
    return built.commit


async def merge_main_resolving(worktree: Path, resolutions: dict[str, str]) -> str:
    """Merge main into *worktree*'s branch, which must conflict, write each of
    *resolutions* over its path, stage and commit; returns the main merged."""
    merged_main = await rev_parse(worktree, 'main')
    rc, _, _ = await _run(['git', 'merge', '--no-edit', 'main'], cwd=worktree)
    if rc == 0:
        raise SceneGitError(f'merging main into {worktree} was expected to conflict')
    for name, content in resolutions.items():
        (worktree / name).write_text(content)
    await git(worktree, 'add', '--', *resolutions)
    await git(worktree, 'commit', '--no-edit')
    return merged_main


async def build_merged_main_scene(
    git_ops: GitOps, *, merge_main_before_landing: bool = False,
) -> MergedMainScene:
    """Build the merged-main scene (module docstring) on *git_ops*'s repo."""
    root = git_ops.project_root
    s_wt = await add_worktree(git_ops, 'S', 'main')
    s_tip = await commit_files(s_wt, {S_FILE: 's\n'}, 's1: write s.txt')
    base = await build_base_on_main(git_ops, BaseEdge('S', s_tip, EdgeKind.LOCK))
    n_wt = await create_stacked_worktree(git_ops, 'N', base)
    await commit_files(n_wt, {G_FILE: 'n\n'}, 'n1: write g.txt')

    async def land_s() -> None:
        await git(root, 'merge', '--no-ff', '-m', 'land task/S', 'task/S')

    if not merge_main_before_landing:
        await land_s()
    await commit_files(root, {G_FILE: 'x\n'}, 'main writes g.txt')
    merged_main = await merge_main_resolving(n_wt, {G_FILE: G_RESOLVED})
    if merge_main_before_landing:
        await land_s()
    n_tip = await commit_files(n_wt, {H_FILE: 'h\n'}, 'n2: write h.txt')
    return MergedMainScene(
        git_ops=git_ops, base=base, s_tip=s_tip, merged_main=merged_main, n_tip=n_tip,
    )


R_FIRST_FILE = 'r1.txt'
R_SECOND_FILE = 'r2.txt'


@dataclass(frozen=True)
class RebasedEdgeScene:
    """N stacked on a base built on S and R; S landed by merge, R landed
    rebased, and N then merged main (module docstring).  ``r_tip`` is R's
    RECORDED pre-rebase tip; ``r_left_off`` is r2's original sha when the
    landing left it off main, else None."""

    git_ops: GitOps
    base: str
    s_tip: str
    r_tip: str
    r_landing: str
    r_left_off: str | None
    merged_main: str
    n_tip: str

    @property
    def root(self) -> Path:
        return self.git_ops.project_root

    @property
    def n_worktree(self) -> Path:
        return self.git_ops.worktree_base / 'N'

    @property
    def ledger(self) -> StackBaseLedger:
        return ledger_of(self.git_ops)


async def build_rebased_edge_scene(
    git_ops: GitOps, *, leave_one_commit_off: bool = False,
) -> RebasedEdgeScene:
    """Build the rebased-edge scene (module docstring) on *git_ops*'s repo."""
    root = git_ops.project_root
    s_wt = await add_worktree(git_ops, 'S', 'main')
    s_tip = await commit_files(s_wt, {S_FILE: 's\n'}, 's1: write s.txt')
    r_wt = await add_worktree(git_ops, 'R', 'main')
    r1 = await commit_files(r_wt, {R_FIRST_FILE: 'r1\n'}, 'r1: write r1.txt')
    r_tip = await commit_files(r_wt, {R_SECOND_FILE: 'r2\n'}, 'r2: write r2.txt')
    base = await build_base_on_main(
        git_ops, BaseEdge('S', s_tip, EdgeKind.LOCK), BaseEdge('R', r_tip, EdgeKind.LOCK),
    )
    n_wt = await create_stacked_worktree(git_ops, 'N', base)
    await commit_files(n_wt, {G_FILE: 'n\n'}, 'n1: write g.txt')

    await git(root, 'merge', '--no-ff', '-m', 'Merge task/S into main', 'task/S')
    await commit_files(root, {'m1.txt': 'm1\n'}, 'main advances')
    await git(r_wt, 'reset', '--hard', 'main')
    picked = [r1] if leave_one_commit_off else [r1, r_tip]
    await git(r_wt, 'cherry-pick', *picked)
    await git(root, 'merge', '--no-ff', '-m', 'Merge task/R into main', 'task/R')
    r_landing = await rev_parse(root, 'HEAD')

    await commit_files(root, {G_FILE: 'x\n'}, 'main writes g.txt')
    merged_main = await merge_main_resolving(n_wt, {G_FILE: G_RESOLVED})
    n_tip = await commit_files(n_wt, {H_FILE: 'h\n'}, 'n2: write h.txt')
    return RebasedEdgeScene(
        git_ops=git_ops, base=base, s_tip=s_tip, r_tip=r_tip, r_landing=r_landing,
        r_left_off=r_tip if leave_one_commit_off else None,
        merged_main=merged_main, n_tip=n_tip,
    )


F_FILE = 'f.py'
_LINES = 'one\n{}\nthree\n'


@dataclass(frozen=True)
class ReplayScene:
    """task/<name>'s commits after ``upstream``, to be replayed onto ``main``
    (module docstring).  ``own_commits`` are the commits the builder made on
    the branch, oldest first, merges included."""

    git_ops: GitOps
    name: str
    main: str
    upstream: str
    tip: str
    own_commits: tuple[str, ...]

    @property
    def root(self) -> Path:
        return self.git_ops.project_root

    @property
    def branch(self) -> str:
        return f'task/{self.name}'

    @property
    def worktree(self) -> Path:
        return self.git_ops.worktree_base / self.name

    @property
    def ledger(self) -> StackBaseLedger:
        return ledger_of(self.git_ops)


async def _main_rewrites(root: Path, content: str) -> str:
    return await commit_files(root, {F_FILE: content}, 'main rewrites f.py')


async def build_conflicting_replay(git_ops: GitOps, *, name: str = 'A') -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: 'a\n'}, 'main writes f.py')
    wt = await add_worktree(git_ops, name, 'main')
    own = await commit_files(wt, {F_FILE: 'own\n'}, f'{name.lower()}1: rewrite f.py')
    main = await _main_rewrites(root, 'main\n')
    return ReplayScene(git_ops, name, main=main, upstream=main, tip=own, own_commits=(own,))


async def build_reverted_line_replay(git_ops: GitOps) -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: _LINES.format('X')}, 'main writes f.py')
    wt = await add_worktree(git_ops, 'B', 'main')
    first = await commit_files(wt, {F_FILE: _LINES.format('own')}, 'b1: rewrite line X')
    tip = await commit_files(wt, {F_FILE: _LINES.format('X')}, 'b2: put line X back')
    main = await _main_rewrites(root, _LINES.format('main'))
    return ReplayScene(git_ops, 'B', main=main, upstream=main, tip=tip, own_commits=(first, tip))


async def build_borrowed_conflict_replay(git_ops: GitOps) -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: 'a\n'}, 'main writes f.py')
    p_wt = await add_worktree(git_ops, 'P', 'main')
    borrowed = await commit_files(p_wt, {F_FILE: 'p\n'}, 'p1: rewrite f.py')
    d_wt = await add_worktree(git_ops, 'D', borrowed)
    tip = await commit_files(d_wt, {D_FILE: 'd\n'}, 'd1: own work')
    await ledger_of(git_ops).record('task/D', borrowed)
    main = await _main_rewrites(root, 'main\n')
    return ReplayScene(git_ops, 'D', main=main, upstream=borrowed, tip=tip, own_commits=(tip,))


async def build_picked_replay(git_ops: GitOps) -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: _LINES.format('X')}, 'main writes f.py')
    wt = await add_worktree(git_ops, 'C', 'main')
    own = await commit_files(wt, {F_FILE: _LINES.format('own')}, 'c1: rewrite line X')
    await commit_files(root, {'moved.txt': 'moved\n'}, 'main moves, so the pick is a new sha')
    await git(root, 'cherry-pick', own)
    main = await _main_rewrites(root, _LINES.format('main'))
    return ReplayScene(git_ops, 'C', main=main, upstream=main, tip=own, own_commits=(own,))


async def build_merge_only_replay(git_ops: GitOps) -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: 'a\n'}, 'main writes f.py')
    wt = await add_worktree(git_ops, 'E', 'main')
    await commit_files(root, {'m1.txt': 'm1\n'}, 'main advances')
    await git(wt, 'merge', '--no-ff', '--no-commit', 'main')
    (wt / F_FILE).write_text('merged\n')
    await git(wt, 'add', '--', F_FILE)
    await git(wt, 'commit', '--no-edit')
    merge = await rev_parse(wt, 'HEAD')
    main = await _main_rewrites(root, 'main\n')
    return ReplayScene(git_ops, 'E', main=main, upstream=main, tip=merge, own_commits=(merge,))


async def build_clean_replay(git_ops: GitOps, *, own_commits: int = 2) -> ReplayScene:
    root = git_ops.project_root
    await commit_files(root, {F_FILE: 'a\n'}, 'main writes f.py')
    wt = await add_worktree(git_ops, 'K', 'main')
    own = [
        await commit_files(wt, {f'own{n}.txt': f'{n}\n'}, f'k{n}: own work')
        for n in range(own_commits)
    ]
    main = await _main_rewrites(root, 'main\n')
    return ReplayScene(git_ops, 'K', main=main, upstream=main, tip=own[-1], own_commits=tuple(own))


async def build_merged_main_replay(git_ops: GitOps) -> ReplayScene:
    """The merged-main scene as a replay scene: the upstream is its recorded
    base, and its own commits are n1, its merge of main, and n2."""
    scene = await build_merged_main_scene(git_ops)
    own = tuple([await rev_parse(scene.root, f'{scene.n_tip}~{n}') for n in (2, 1, 0)])
    return ReplayScene(
        git_ops, 'N', main=await rev_parse(scene.root, 'main'), upstream=scene.base,
        tip=scene.n_tip, own_commits=own,
    )


async def build_built_base_replay(
    git_ops: GitOps, *, kind: EdgeKind = EdgeKind.DEPENDENCY,
    own: dict[str, str] | None = None, main_writes: dict[str, str] | None = None,
) -> ReplayScene:
    """The built-base scene (module docstring): D's own work sits on a base
    whose one edge, of *kind*, is P's tip."""
    root = git_ops.project_root
    await commit_files(root, {F_FILE: 'a\n'}, 'main writes f.py')
    p_wt = await add_worktree(git_ops, 'P', 'main')
    p_tip = await commit_files(p_wt, {P_FILE: 'p\n'}, 'p1: write p.txt')
    base = await build_base_on_main(git_ops, BaseEdge('P', p_tip, kind))
    d_wt = await create_stacked_worktree(git_ops, 'D', base)
    tip = await commit_files(d_wt, own or {P_FILE: 'd\n'}, 'd1: own work')
    main = await commit_files(root, main_writes or {F_FILE: 'main\n'}, 'main writes last')
    return ReplayScene(git_ops, 'D', main=main, upstream=base, tip=tip, own_commits=(tip,))
