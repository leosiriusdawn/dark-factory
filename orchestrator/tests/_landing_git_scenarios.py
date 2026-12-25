"""Real-git landing scenarios: one builder per landing-detection boundary row.

Every builder takes a :class:`LandingRepo` the caller made over a throwaway
repository and returns a :class:`Scenario` naming the refs and task metadata
the shape produced.  The rows they construct are the ones the non-decaying
landing producer, ``orchestrator/src/orchestrator/merge_lane/landing_evidence.py
::branch_work_landed``, is defined against, so a consumer one layer up (the
dispatch gate, Tier-3.5) can rebuild exactly the producer's shapes:

* **B1** non-decay — a landed branch followed by unrelated commits that TOUCH
  THE SAME PATHS (:func:`advance_main_touching_same_paths`).
* **B2** sync-merge tip — a branch whose tip is a conflict-resolution merge
  whose ``parents[1]`` is main (:func:`build_sync_merge_branch`).
* **B3** rebase landing — the branch's work on main with REWRITTEN shas, no
  merge commit and no citation (:func:`build_rebased_landing`).
* **B4** no-op landing — a merge commit on main whose net branch diff is empty
  (:func:`build_no_op_landing`).
* **B5** genuinely unlanded — a branch whose commits are absent from main
  (:func:`build_unlanded_branch`).
* **B6** degenerate branch — a tip equal to the recorded ``branch_base_sha``
  (:func:`build_degenerate_branch`).

Two builders are not boundary rows.  :func:`build_squashed_landing` is a
residual the producer accepts: a multi-commit branch squash-merged onto main.
:func:`build_reseeded_ancestor_tip` is a false positive it must refuse: a
reseeded tip that one later, unrelated main commit matches by subject alone.
:func:`build_early_start_branch` builds a branch on an early-start base with
the production base builder and a real stack-base record: the base brings
other tasks' commits in, and they are not this task's work (task 14387).

Each builder also has a run-shared scene template (``*_SCENE``): a fresh
repository with the ``chore: initial commit`` README commit, then the builder
with its default arguments.  :func:`landing_scene` copies one and hands back
its :class:`Scenario`.

Both isolation guards from ``_orch_helpers`` are applied to every repository
(esc-3072-3): ``assert_isolated_git_repo`` runs BEFORE any subprocess, so a
rejected root writes nothing anywhere, and ``git_env_with_ceiling`` caps git's
upward repo discovery at the fixture root.  Without both, a pytest basetemp
living inside a live task worktree would send ``git commit`` into the
enclosing dark-factory checkout.
"""

from __future__ import annotations

import subprocess
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

from _git_fixtures import GitScene, RepoSeed, copy_scene
from _orch_helpers import assert_isolated_git_repo, git_env_with_ceiling

from orchestrator.branch_stack import BaseEdge, EdgeKind, StackBaseLedger
from orchestrator.stack_base_builder import BaseTip, BuiltBase, build_base

TASK_ID = '4647'
BRANCH = f'task/{TASK_ID}'

#: The two paths every scenario's task work touches.  Shared by construction so
#: B1 can rewrite exactly the lines the task added.
WORK_PATH = 'pkg/feature.py'
OTHER_PATH = 'pkg/helper.py'

#: The commit identity every repository :meth:`LandingRepo.init` creates holds.
REPO_IDENTITY = (('user.email', 'test@test.com'), ('user.name', 'Test'))

#: The one commit every landing repository starts from, before any builder runs.
INITIAL_COMMIT_SEED = RepoSeed(files=(('README.md', '# Test\n'),), message='chore: initial commit')


def numbered_lines(prefix: str, count: int, *, start: int = 0) -> str:
    """Return *count* unique, non-blank lines.

    Uniqueness is load-bearing rather than cosmetic (the same reasoning as
    ``test_git_ops.py``'s ``_numbered`` helper): patch-ids and line-survival
    are both computed over line CONTENT, so duplicated or short common lines
    can be "present" by pure coincidence and a fixture built from them would
    measure coincidence instead of containment.
    """
    return ''.join(f'{prefix}_{i:04d} = {i * 7919}\n' for i in range(start, start + count))


class LandingRepo:
    """A synthetic git repository with the isolation guards always applied.

    Every command after :meth:`init` goes through :meth:`_spawn`, so there is
    exactly one place where ``cwd`` and the ceiling environment are
    established and no scenario builder can accidentally shell out unguarded.
    """

    def __init__(self, root: Path) -> None:
        # FIRST, before any subprocess: a rejected root must write nothing.
        assert_isolated_git_repo(root)
        self.root = root
        self.env = git_env_with_ceiling(root)

    @classmethod
    def init(cls, root: Path) -> LandingRepo:
        """``git init`` *root* and return the guarded wrapper for it.

        The pre-flight cannot run before ``git init`` — it refuses any
        directory that is not ALREADY a repo root, which is precisely what
        this call creates.  The ceiling environment is therefore applied to
        the bootstrap invocation on its own, and ``git init`` only ever
        writes into its own ``cwd``, so no upward escape is possible even in
        the one call the pre-flight cannot cover.

        The new repository carries its own ``user.name``/``user.email``, so a
        commit never depends on the user's git configuration
        (``docs/test-environment.md``).
        """
        proc = subprocess.run(
            ['git', 'init', '-b', 'main'], cwd=str(root), capture_output=True,
            env=git_env_with_ceiling(root), text=True, check=False,
        )
        assert proc.returncode == 0, f'git init failed: {proc.stderr.strip()}'
        repo = cls(root)
        for key, value in REPO_IDENTITY:
            repo.git('config', key, value)
        return repo

    def _spawn(self, argv: list[str]) -> subprocess.CompletedProcess[str]:
        """Run *argv* at this repository's root under its ceiling environment."""
        return subprocess.run(
            argv, cwd=str(self.root), capture_output=True,
            env=self.env, text=True, check=False,
        )

    def git(self, *args: str, check: bool = True) -> str:
        proc = self._spawn(['git', *args])
        if check:
            assert proc.returncode == 0, (
                f'git {" ".join(args)} failed (rc={proc.returncode}): '
                f'{proc.stderr.strip()}'
            )
        return proc.stdout.strip()

    def git_rc(self, *args: str) -> tuple[int, str]:
        proc = self._spawn(['git', *args])
        return proc.returncode, proc.stdout.strip()

    async def run(self, cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        """The ``GitRunner`` handed to production code that takes one.

        *cmd* runs at this repository's root, under its ceiling environment.
        A *cwd* naming any other directory is refused: running there instead
        would measure a checkout the scenario never built.
        """
        assert cwd is None or Path(cwd).resolve() == self.root.resolve(), (
            f'{cmd} asked to run in {cwd}, not the scenario root {self.root}'
        )
        proc = self._spawn(cmd)
        return proc.returncode, proc.stdout, proc.stderr

    def write(self, rel: str, content: str) -> None:
        target = self.root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

    def commit(self, message: str, files: dict[str, str] | None = None) -> str:
        """Write *files*, stage everything and commit; return the new sha."""
        for rel, content in (files or {}).items():
            self.write(rel, content)
        self.git('add', '-A')
        self.git('commit', '-m', message)
        return self.sha('HEAD')

    def commit_empty(self, message: str) -> str:
        self.git('commit', '--allow-empty', '-m', message)
        return self.sha('HEAD')

    def sha(self, ref: str) -> str:
        return self.git('rev-parse', ref)

    def parents(self, ref: str) -> list[str]:
        return self.git('rev-list', '--parents', '-n', '1', ref).split()[1:]

    def subjects(self, ref: str) -> list[str]:
        out = self.git('log', '--format=%s', ref)
        return out.splitlines() if out else []


@dataclass
class Scenario:
    """What a scenario builder hands the test: refs plus the task metadata."""

    repo: LandingRepo
    branch: str = BRANCH
    branch_tip_sha: str = ''
    branch_base_sha: str = ''
    main_sha: str = ''
    #: The commit on main that carries this task's work, when one exists.
    landed_sha: str | None = None
    #: The paths the task's work touched, for B1's same-path churn.
    work_paths: tuple[str, ...] = (WORK_PATH, OTHER_PATH)
    metadata: dict[str, object] = field(default_factory=dict)
    #: The base the stack-base ledger records under the branch, when it has one.
    stack_base: str | None = None

    def refresh(self) -> None:
        self.branch_tip_sha = self.repo.sha(self.branch)
        self.main_sha = self.repo.sha('main')


# --------------------------------------------------------------------------
# Scenario builders — one per boundary row.
# --------------------------------------------------------------------------


def seed_branch(repo: LandingRepo, *, branch: str = BRANCH) -> tuple[str, str]:
    """Create *branch* off main with two content-bearing commits.

    Returns ``(branch_base_sha, branch_tip_sha)``.
    """
    base = repo.sha('main')
    repo.git('checkout', '-b', branch)
    repo.commit(
        f'feat({TASK_ID}): add the feature module',
        {WORK_PATH: numbered_lines('feature', 40)},
    )
    repo.commit(
        f'test({TASK_ID}): cover the feature module',
        {OTHER_PATH: numbered_lines('helper', 30)},
    )
    tip = repo.sha('HEAD')
    repo.git('checkout', 'main')
    return base, tip


def _replay_onto_main(repo: LandingRepo, commits: list[str], *, subject: str | None = None) -> str:
    """Cherry-pick *commits* onto main and return main's new tip.

    ONE REPLAYED COMMIT PER SOURCE COMMIT, deliberately: ``git cherry``
    compares PER-COMMIT patch-ids, so squashing several commits into one
    replay produces a patch-id that matches NONE of its sources, and the
    fixture would build an "unlanded" shape while claiming to build a rebase
    landing.

    With *subject*, replay ``i`` (from 0) is re-worded to
    ``subject.format(i=i)``, which strips any citation.  Re-wording does not
    perturb a patch-id (it is computed over the diff alone), which is what
    lets a replay be patch-id-contained and citation-free at once.
    """
    repo.git('checkout', '-b', '_replay', 'main')
    for i, sha in enumerate(commits):
        repo.git('cherry-pick', sha)
        if subject is not None:
            repo.git('commit', '--amend', '-m', subject.format(i=i))
    repo.git('checkout', 'main')
    repo.git('merge', '--ff-only', '_replay')
    repo.git('branch', '-D', '_replay')
    return repo.sha('main')


def merge_main_into_branch(sc: Scenario, *, at: str = 'main') -> None:
    """Merge main, as it stood *at*, into the branch with ``--no-ff``: the tip is a merge off main.

    Merging main's current tip makes every main commit the branch's too, so
    ``git cherry`` has nothing left on main to match the branch's commits to.
    """
    repo = sc.repo
    repo.git('checkout', sc.branch)
    repo.git('merge', '--no-ff', at, '-m', f'Merge main into {sc.branch}')
    repo.git('checkout', 'main')
    sc.refresh()


def build_merged_landing(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """(a) A task branch merged to main by a no-ff merge carrying a citation."""
    base, tip = seed_branch(repo, branch=branch)
    repo.git('merge', '--no-ff', branch, '-m', f'Merge {branch} into main')
    merge_sha = repo.sha('main')
    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=merge_sha,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_rebased_landing(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """(b) B3 — the same work REBASED onto main: rewritten shas, no merge, no citation.

    Main is advanced first so the replay genuinely rewrites the shas, and the
    replayed commits are re-worded to strip every task citation, so a
    citation-based detector has nothing to find and only patch-id equivalence
    can attribute the landing.
    """
    base, tip = seed_branch(repo, branch=branch)
    repo.commit('chore: unrelated main advance', {'CHANGELOG.md': numbered_lines('log', 5)})

    commits = repo.git('rev-list', '--reverse', f'{base}..{tip}').splitlines()
    landed = _replay_onto_main(repo, commits, subject='chore: unattributed replay {i}')
    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=landed,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_sync_merge_branch(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """(c) B2 — a branch tip that is a conflict-resolution merge with parents[1] == main.

    The branch and main both edit ``WORK_PATH``, so merging main INTO the
    branch conflicts and must be resolved; the resulting tip is a real merge
    commit whose second parent is main's tip.  The branch's own work is then
    landed on main by a no-ff merge.
    """
    base, _tip = seed_branch(repo, branch=branch)
    main_edit = repo.commit(
        'chore: main edits the same file',
        {WORK_PATH: numbered_lines('feature', 40) + numbered_lines('mainside', 6)},
    )
    repo.git('checkout', branch)
    rc, _ = repo.git_rc('merge', '--no-ff', 'main', '-m', f'Merge main into {branch}')
    assert rc != 0, 'the sync merge was expected to conflict'
    repo.write(WORK_PATH, numbered_lines('feature', 40) + numbered_lines('mainside', 6))
    repo.git('add', '-A')
    repo.git('commit', '--no-edit')
    tip = repo.sha('HEAD')
    assert repo.parents(tip)[1] == main_edit, 'parents[1] must be main'
    repo.git('checkout', 'main')
    repo.git('merge', '--no-ff', branch, '-m', f'Merge {branch} into main')

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base,
        landed_sha=repo.sha('main'), metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_no_op_landing(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """(d) B4 — a merge commit on main whose NET branch diff is empty (task-1175 shape).

    The branch adds the feature and then removes it again, so every commit is
    real work but ``merge-base(main, tip)..tip`` is empty: the merge marker on
    main is genuine while the task delivered nothing.
    """
    base = repo.sha('main')
    repo.git('checkout', '-b', branch)
    repo.commit(
        f'feat({TASK_ID}): add the feature module',
        {WORK_PATH: numbered_lines('feature', 40)},
    )
    repo.git('rm', '-q', WORK_PATH)
    repo.git('commit', '-m', f'fix({TASK_ID}): back the feature out again')
    tip = repo.sha('HEAD')
    repo.git('checkout', 'main')
    repo.git('merge', '--no-ff', branch, '-m', f'Merge {branch} into main')

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base,
        landed_sha=repo.sha('main'), metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_degenerate_branch(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """(e) B6 — a branch whose tip equals its recorded ``branch_base_sha``.

    Zero commits were ever pushed beyond the creation point (#1226).  Main is
    then advanced so the branch is parked at an OLD main commit, which is the
    shape that reads as a confident landing to any containment-only check.
    """
    base = repo.sha('main')
    repo.git('branch', branch, base)
    repo.commit('chore: main advances past the parked branch', {WORK_PATH: numbered_lines('foreign', 20)})

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=None,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == base
    return sc


def build_unlanded_branch(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """B5 — a branch with real commits that are genuinely absent from main."""
    base, tip = seed_branch(repo, branch=branch)
    repo.commit('chore: main moves on without the branch', {'CHANGELOG.md': numbered_lines('log', 5)})

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=None,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_squashed_landing(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """The two-commit branch SQUASH-merged onto main as one citing commit.

    The tip is not an ancestor of main, and the single squash commit's
    patch-id matches neither branch commit, so per-commit patch-id
    containment reads this landing as absent.  It is the residual the
    dispatch gate's repoint accepted (task 4648), built so a test pins it.
    """
    base, tip = seed_branch(repo, branch=branch)
    repo.git('merge', '--squash', branch)
    squash = repo.commit(f'feat({TASK_ID}): squash-land the feature module')

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=squash,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == tip
    return sc


def build_reseeded_ancestor_tip(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """A branch reseeded onto a FOREIGN main commit, whose subject main later repeats once.

    The tip is an ancestor of main and differs from the recorded
    ``branch_base_sha``, so the degeneracy guard passes, and the branch owns
    no commit, so containment is vacuous.  Nothing cites the task and no main
    commit carries the tip's diff, but exactly one later main commit repeats
    the tip's subject: a subject-matching attribution tier would stamp that
    unrelated commit as this task's landing (esc-4648-5).
    """
    base = repo.sha('main')
    foreign = repo.commit('chore: tidy the census', {'census.md': numbered_lines('census', 5)})
    repo.git('branch', branch, foreign)
    repo.commit('chore: tidy the census', {'census-next.md': numbered_lines('next', 5)})

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=None,
        metadata={'branch_base_sha': base},
    )
    sc.refresh()
    assert sc.branch_tip_sha == foreign
    return sc


def build_main_merged_only_branch(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """A branch whose only commit beyond main is a ``--no-ff`` merge OF main.

    Main advances past the creation point first, by an earlier round's commit
    citing the task and then by an unrelated one, and the branch then pulls
    main in.  ``git cherry`` skips merge commits, so it prints nothing at all:
    the branch has no non-merge commit whose containment could be proven.
    """
    base = repo.sha('main')
    repo.git('branch', branch, base)
    repo.commit(f'impl({TASK_ID}): earlier round', {'pkg/earlier.py': numbered_lines('earlier', 12)})
    repo.commit('chore: unrelated work by another task', {'CHANGELOG.md': numbered_lines('log', 5)})

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=base, landed_sha=None,
        metadata={'branch_base_sha': base},
    )
    merge_main_into_branch(sc)
    assert repo.git('cherry', 'main', sc.branch_tip_sha) == ''
    assert repo.git_rc('merge-base', '--is-ancestor', sc.branch_tip_sha, 'main')[0] != 0
    return sc


def build_landing_then_main_merged_back(repo: LandingRepo, *, branch: str = BRANCH) -> Scenario:
    """A ``--no-ff`` landing, then main merged back INTO the branch, no new commits.

    The tip is that merge-back, which is off main, and ``git cherry`` skips it,
    so the output is empty although the branch's earlier commits did land.
    """
    sc = build_merged_landing(repo, branch=branch)
    repo.commit('chore: main moves on after the landing', {'CHANGELOG.md': numbered_lines('log', 5)})
    merge_main_into_branch(sc)
    assert repo.git('cherry', 'main', sc.branch_tip_sha) == ''
    assert repo.git_rc('merge-base', '--is-ancestor', sc.branch_tip_sha, 'main')[0] != 0
    return sc


#: The queued tasks whose tips an early-start base merges, in merge order.
EARLY_START_QUEUED_TASKS = ('9846', '14098')


async def build_early_start_branch(
    repo: LandingRepo, *, landed_tasks: tuple[str, ...] = EARLY_START_QUEUED_TASKS,
    branch: str = BRANCH,
) -> Scenario:
    """A branch created on an early-start base, holding no commit of its own (the 13343 shape).

    Each queued task's branch carries two commits that cite that task.  The
    real ``build_base`` merges their tips onto main, the branch is created at
    the base, and the stack-base ledger records the base under the branch.
    Each task in *landed_tasks* then lands BY REBASE, so its commits reach
    main under new shas and the base's merges never do.  The metadata's
    ``branch_base_sha`` is main before all of this, as an earlier
    incarnation's workflow stamped it.
    """
    stale = repo.sha('main')
    commits: dict[str, list[str]] = {}
    for task in EARLY_START_QUEUED_TASKS:
        repo.git('checkout', '-b', f'task/{task}', 'main')
        commits[task] = [
            repo.commit(f'feat({task}): add the queued module', {f'pkg/queued_{task}.py': numbered_lines(f'q{task}', 20)}),
            repo.commit(f'test({task}): cover the queued module', {f'tests/test_queued_{task}.py': numbered_lines(f't{task}', 15)}),
        ]
        repo.git('checkout', 'main')

    built = await build_base(
        repo.run, repo.root, main='main',
        tips=[
            BaseTip(BaseEdge(task, commits[task][-1], EdgeKind.LOCK), first_enqueued_at=float(i))
            for i, task in enumerate(EARLY_START_QUEUED_TASKS)
        ],
    )
    assert isinstance(built, BuiltBase), built
    repo.git('branch', branch, built.commit)
    await StackBaseLedger(repo.root, repo.run).record(branch, built.commit)

    for task in landed_tasks:
        repo.commit(f'chore: unrelated main advance before task {task} lands', {f'notes/{task}.md': numbered_lines(f'n{task}', 5)})
        _replay_onto_main(repo, commits[task])

    sc = Scenario(
        repo=repo, branch=branch, branch_base_sha=stale, landed_sha=None,
        metadata={'branch_base_sha': stale}, stack_base=built.commit,
    )
    sc.refresh()
    assert sc.branch_tip_sha == built.commit != stale
    assert repo.git_rc('merge-base', '--is-ancestor', sc.branch_tip_sha, 'main')[0] != 0
    if set(landed_tasks) == set(EARLY_START_QUEUED_TASKS):
        cherry = repo.git('cherry', 'main', sc.branch_tip_sha).splitlines()
        assert cherry and all(line.startswith('-') for line in cherry), cherry
    return sc


def add_own_commit(sc: Scenario) -> str:
    """Commit the task's own work on the branch and return that commit."""
    repo = sc.repo
    repo.git('checkout', sc.branch)
    own = repo.commit(f'feat({TASK_ID}): add the feature module', {WORK_PATH: numbered_lines('feature', 40)})
    repo.git('checkout', 'main')
    sc.refresh()
    return own


def land_by_rebase(sc: Scenario, commit: str) -> str:
    """Land *commit* on main BY REBASE and return the replay, which is also ``sc.landed_sha``.

    Main advances first, so the replay gets a new sha, and the replay is
    re-worded uncited, so only its patch-id can attribute it.
    """
    repo = sc.repo
    repo.git('checkout', 'main')
    repo.commit('chore: unrelated main advance before the task lands', {'CHANGELOG.md': numbered_lines('log', 5)})
    sc.landed_sha = _replay_onto_main(repo, [commit], subject='chore: unattributed replay')
    sc.refresh()
    return sc.landed_sha


def add_own_commit_landed_by_rebase(sc: Scenario) -> str:
    """Commit the task's own work on the branch, then land it on main BY REBASE (:func:`land_by_rebase`)."""
    return land_by_rebase(sc, add_own_commit(sc))


def rebase_branch_off_its_stack_base(sc: Scenario) -> None:
    """Rebase the branch's commits above its stack base onto main; the record still names the old base.

    The record is then stale: the base is no longer under the branch tip, and
    nothing of the branch's own work is reachable from it.
    """
    assert sc.stack_base is not None, 'this scenario has no recorded stack base'
    repo = sc.repo
    repo.git('rebase', '--onto', 'main', sc.stack_base, sc.branch)
    repo.git('checkout', 'main')
    sc.refresh()


def advance_main_touching_same_paths(
    sc: Scenario, count: int, *, rewrite: bool = False, start: int = 0,
) -> list[str]:
    """(f) B1 — *count* unrelated commits on main that TOUCH THE SAME PATHS.

    With ``rewrite=True`` the final commit REPLACES most of the lines the task
    added, which is the shape that trips the 0.98 aggregate / 0.90 per-file
    line-survival thresholds a decaying effect-present predicate applies.  The
    task's work is not removed — it is churned — so a non-decaying producer
    must still report it landed.

    *start* offsets the churn counter so a caller advancing main ONE commit at
    a time (to re-run the producer after each) still writes distinct content
    every time.  Without it a repeated ``count=1`` call rewrites byte-identical
    content and ``git commit`` fails with "nothing to commit" — the fixture
    would silently stop advancing main and the non-decay pin would measure
    nothing.
    """
    repo = sc.repo
    repo.git('checkout', 'main')
    shas: list[str] = []
    for n in range(count):
        i = start + n
        last = rewrite and n == count - 1
        body = (
            numbered_lines('rewritten', 40, start=1000) if last
            else numbered_lines('feature', 40) + numbered_lines('churn', 4, start=100 * (i + 1))
        )
        shas.append(repo.commit(
            f'chore: unrelated main churn {i}',
            {WORK_PATH: body, OTHER_PATH: numbered_lines('helper', 30) + numbered_lines('extra', 2, start=i)},
        ))
    sc.refresh()
    return shas


def revert_landing(sc: Scenario) -> str:
    """Apply a POST-HOC REVERT of the landing on main.

    Measured against real git (both the merged and the rebased landing shape):
    a ``git revert`` does **not** make the task's patch-ids absent from main.
    ``git cherry`` answers "is an equivalent patch anywhere in upstream's
    history", and a revert ADDS an inverse commit rather than removing the
    original — so containment still holds afterwards.  See
    :func:`rewind_landing` for the construction that genuinely removes it.

    This builder therefore exists to PIN that accepted residual, not to flip a
    verdict.  It is the tradeoff D1 already prices in (2 genuine post-hoc
    reverts across both repos in 5.4 months) and is the direct cost of the
    non-decay property B1 demands: a predicate that could see this revert is
    exactly a predicate that decays under ordinary same-path churn.
    """
    repo = sc.repo
    repo.git('checkout', 'main')
    assert sc.landed_sha is not None, 'nothing to revert — this scenario never landed'
    if len(repo.parents(sc.landed_sha)) >= 2:
        repo.git('revert', '--no-edit', '-m', '1', sc.landed_sha)
    else:
        repo.git('revert', '--no-edit', sc.landed_sha)
    sc.refresh()
    return repo.sha('main')


def rewind_landing(sc: Scenario) -> str:
    """B1's paired NEGATIVE — genuinely REMOVE the task's work from main.

    Rewinds main to the commit preceding the landing and advances it with
    unrelated work, so the task's commits are no longer in main's history at
    all and their patch-ids are genuinely absent.  This is the only removal
    shape patch-id containment can observe (see :func:`revert_landing`), and
    it is what keeps B1's non-decay pin from being vacuous: the invariant is
    "must not decay unless the work is genuinely removed", not "always True".
    """
    repo = sc.repo
    repo.git('checkout', 'main')
    assert sc.landed_sha is not None, 'nothing to rewind — this scenario never landed'
    repo.git('reset', '--hard', f'{sc.landed_sha}^1')
    repo.commit('chore: main moves on without the reverted work',
                {'CHANGELOG.md': numbered_lines('log', 5)})
    sc.landed_sha = None
    sc.refresh()
    return repo.sha('main')


@dataclass(frozen=True)
class LandingFacts:
    """A built :class:`Scenario`'s refs and metadata, as a scene template records them."""

    branch: str
    branch_tip_sha: str
    branch_base_sha: str
    main_sha: str
    landed_sha: str | None
    work_paths: tuple[str, ...]
    metadata: dict[str, object]
    stack_base: str | None


def _awaited_landing_scene(
    name: str, build: Callable[[LandingRepo], Awaitable[Scenario]],
) -> GitScene[LandingFacts]:
    async def build_scene(root: Path) -> LandingFacts:
        repo = LandingRepo.init(root)
        repo.commit(INITIAL_COMMIT_SEED.message, dict(INITIAL_COMMIT_SEED.files))
        sc = await build(repo)
        return LandingFacts(
            branch=sc.branch, branch_tip_sha=sc.branch_tip_sha,
            branch_base_sha=sc.branch_base_sha, main_sha=sc.main_sha,
            landed_sha=sc.landed_sha, work_paths=sc.work_paths, metadata=dict(sc.metadata),
            stack_base=sc.stack_base,
        )

    return GitScene(name=f'landing-{name}', build=build_scene, facts=LandingFacts)


def _landing_scene(name: str, build: Callable[[LandingRepo], Scenario]) -> GitScene[LandingFacts]:
    async def build_now(repo: LandingRepo) -> Scenario:
        return build(repo)

    return _awaited_landing_scene(name, build_now)


MERGED_LANDING_SCENE = _landing_scene('merged', build_merged_landing)
REBASED_LANDING_SCENE = _landing_scene('rebased', build_rebased_landing)
SYNC_MERGE_BRANCH_SCENE = _landing_scene('sync-merge', build_sync_merge_branch)
NO_OP_LANDING_SCENE = _landing_scene('no-op', build_no_op_landing)
DEGENERATE_BRANCH_SCENE = _landing_scene('degenerate', build_degenerate_branch)
UNLANDED_BRANCH_SCENE = _landing_scene('unlanded', build_unlanded_branch)
SQUASHED_LANDING_SCENE = _landing_scene('squashed', build_squashed_landing)
RESEEDED_ANCESTOR_TIP_SCENE = _landing_scene('reseeded-ancestor-tip', build_reseeded_ancestor_tip)
MAIN_MERGED_ONLY_BRANCH_SCENE = _landing_scene(
    'main-merged-only', build_main_merged_only_branch,
)
LANDING_THEN_MAIN_MERGED_BACK_SCENE = _landing_scene(
    'landing-then-main-merged-back', build_landing_then_main_merged_back,
)
EARLY_START_BRANCH_SCENE = _awaited_landing_scene('early-start-branch', build_early_start_branch)


def landing_scene(dest: Path, scene: GitScene[LandingFacts]) -> Scenario:
    """A private copy of *scene* at an absent or empty *dest*, as the :class:`Scenario` its builder returned."""
    copy = copy_scene(dest, scene)
    facts = copy.facts
    return Scenario(
        repo=LandingRepo(copy.root), branch=facts.branch,
        branch_tip_sha=facts.branch_tip_sha, branch_base_sha=facts.branch_base_sha,
        main_sha=facts.main_sha, landed_sha=facts.landed_sha,
        work_paths=facts.work_paths, metadata=dict(facts.metadata),
        stack_base=facts.stack_base,
    )
