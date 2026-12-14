"""Run-shared git scenes for warm-lane tests, and the pieces their builders share.

:data:`WARM_SCRIPTS_SCENE` is the state ``acquire_warm_lane``, ``prewarm_pool``
and pool-routed ``create_worktree`` start from: ``README_SEED``, the default
warm base (``seed_default_warm_base``), and stub ``seed-warm-lane.sh`` /
``setup-worktree-debug-port.sh`` scripts committed with ``git add -A``.  A test
file's own lane scenes build on :func:`write_warm_lane_scripts` and
:func:`commit_all`.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from _git_fixtures import README_SEED, GitScene, build_repo
from _seed_script_stubs import seed_default_warm_base

from orchestrator.git_ops import _run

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


async def _build_warm_scripts(root: Path) -> WarmScriptsFacts:
    build_warm_base(root)
    write_warm_lane_scripts(root)
    return WarmScriptsFacts(head=await commit_all(root, 'add warm-lane scripts'))


WARM_SCRIPTS_SCENE = GitScene(
    name='warm-lane-scripts', build=_build_warm_scripts, facts=WarmScriptsFacts,
)
