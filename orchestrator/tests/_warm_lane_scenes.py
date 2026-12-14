"""Run-shared git scenes for warm-lane tests, and the pieces their builders share.

:data:`WARM_SCRIPTS_SCENE` is the state ``acquire_warm_lane``, ``prewarm_pool``
and pool-routed ``create_worktree`` start from: ``README_SEED``, the default
warm base (``seed_default_warm_base``), and stub ``seed-warm-lane.sh`` /
``setup-worktree-debug-port.sh`` scripts committed with ``git add -A``.  A test
file's own lane scenes build on :func:`write_warm_lane_scripts` and
:func:`commit_all`; a lane one task holds (:func:`hold_lane`) is resumed in a
test through :func:`holding`.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

from _git_fixtures import README_SEED, GitScene, build_repo, copy_scene
from _seed_script_stubs import seed_default_warm_base

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps, WorktreeInfo, _run

SEED_STUB = '#!/usr/bin/env bash\nmkdir -p "$2/target"\necho "seeded" > "$2/target/seeded.bin"\n'
DEBUG_PORT = 39411

# The lane is <repo>/.worktrees/<lane>, so "$2/../.." is the repo: the log
# path stays relative, and a scene that commits this stub stays relocatable.
SEED_CALLS_LOG = 'seed_calls.txt'
LOGGING_SEED_STUB = (
    '#!/usr/bin/env bash\n'
    f'echo "called:$3" >> "$2/../../{SEED_CALLS_LOG}"\n'
    'mkdir -p "$2/target"\n'
    'echo "seeded" > "$2/target/seeded.bin"\n'
)


async def git_checked(cwd: Path, *args: str) -> str:
    """``git *args`` in *cwd*, raising with its stderr on a nonzero exit."""
    rc, out, err = await _run(['git', *args], cwd=cwd)
    if rc != 0:
        raise RuntimeError(f'git {" ".join(args)} failed in {cwd}: {err.strip()}')
    return out


async def commit_all(root: Path, message: str) -> str:
    """Commit everything under *root* (``git add -A``) and return the new HEAD."""
    await git_checked(root, 'add', '-A')
    await git_checked(root, 'commit', '-m', message)
    return (await git_checked(root, 'rev-parse', 'HEAD')).strip()


def write_warm_lane_scripts(root: Path, seed_stub: str = SEED_STUB) -> None:
    """Write executable ``scripts/seed-warm-lane.sh`` and the debug-port stub, uncommitted."""
    scripts = root / 'scripts'
    scripts.mkdir(parents=True, exist_ok=True)
    for name, body in (
        ('seed-warm-lane.sh', seed_stub),
        ('setup-worktree-debug-port.sh', f'#!/usr/bin/env bash\necho {DEBUG_PORT}\n'),
    ):
        (scripts / name).write_text(body)
        (scripts / name).chmod(0o755)


def build_warm_base(root: Path) -> None:
    """``README_SEED`` committed, plus the default warm base and ``.pool-root`` sentinel."""
    build_repo(root, README_SEED)
    seed_default_warm_base(root)


@dataclass(frozen=True)
class WarmScriptsFacts:
    head: str


async def build_warm_scripts(root: Path) -> WarmScriptsFacts:
    build_warm_base(root)
    write_warm_lane_scripts(root)
    return WarmScriptsFacts(head=await commit_all(root, 'add warm-lane scripts'))


WARM_SCRIPTS_SCENE = GitScene(
    name='warm-lane-scripts', build=build_warm_scripts, facts=WarmScriptsFacts,
)


def warm_pool_config() -> GitConfig:
    """The warm-lane-pool GitConfig the lane scenes acquire under (no merge-spec pool)."""
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
        warm_lane_pool=True,
    )


@dataclass(frozen=True)
class HeldLaneFacts:
    """A one-lane pool's lane (relative), acquired at *start*; *main_tip* is main's tip."""

    start: str
    main_tip: str
    lane: str


class HeldLane(NamedTuple):
    repo: Path
    start: str
    main_tip: str
    lane: Path


async def hold_lane(
    root: Path, task_id: str, start: str, main_tip: str, *, release: bool = False,
) -> HeldLaneFacts:
    """Acquire _lane-0 of a one-lane pool for *task_id* at *start*; pool-release it if *release*."""
    git_ops = GitOps(warm_pool_config(), root, warm_lane_pool_size=1)
    info = await git_ops.acquire_warm_lane(task_id, start)
    assert isinstance(info, WorktreeInfo), f'prerequisite: create-once acquire must succeed, got {info!r}'
    if release:
        assert git_ops.warm_lane_pool is not None
        await git_ops.warm_lane_pool.release(info.path)
    return HeldLaneFacts(start=start, main_tip=main_tip, lane=str(info.path.relative_to(root)))


def copy_held_lane(dest: Path, scene: GitScene[HeldLaneFacts]) -> HeldLane:
    copied = copy_scene(dest, scene)
    facts = copied.facts
    return HeldLane(copied.root, facts.start, facts.main_tip, copied.root / facts.lane)


def holding(config: GitConfig, held: HeldLane, task_id: str) -> GitOps:
    """A fresh one-lane GitOps whose pool holds *held*'s lane for *task_id*.

    ``restore_assignment`` is the crash-recovery restore: it leaves the pool
    as the scene's own acquire did (lane ASSIGNED, *task_id* mapped) and
    carries the durable record's title and branch forward untouched.
    """
    git_ops = GitOps(config, held.repo, warm_lane_pool_size=1)
    assert git_ops.warm_lane_pool is not None
    git_ops.warm_lane_pool.restore_assignment(task_id, held.lane)
    return git_ops
