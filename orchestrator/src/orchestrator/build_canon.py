"""How legs and agent sessions are started under the project's canonical build path (plans/canonical-build-path-shared-cache-prd.md C8)."""

from __future__ import annotations

import fcntl
import logging
import os
import secrets
import shlex
from collections.abc import Mapping, Sequence
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from shared.python_env import without_python_env_selection

from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.tree_removal import remove_tree

__all__ = [
    'BWRAP',
    'CLAIMS_DIR',
    'PRIMITIVE',
    'STAMP_FILE',
    'UNPREFIXED',
    'LegLauncher',
    'agent_path',
    'resolve_leg_launcher_reaping_stamped',
    'session_bind_prefix',
    'with_canon_path',
]

logger = logging.getLogger(__name__)

PRIMITIVE = PurePosixPath('scripts/canon_run.py')
STAMP_FILE = '.reify-build-root'
BWRAP = '/usr/bin/bwrap'
# Beside the worktree: where stamped build dirs wait for removal.
CLAIMS_DIR = '.canon-reap'


@dataclass(frozen=True)
class LegLauncher:
    """The tokens a build leg is started through; empty means today's launch."""

    prefix: tuple[str, ...] = ()

    @classmethod
    def through(cls, primitive: Path) -> LegLauncher:
        """Through *primitive*, run by its own shebang: the project chooses its interpreter, not this process."""
        return cls((str(primitive), 'exec', '--'))

    def shell_command(self, cmd: str, nice: Sequence[str]) -> str:
        """The verify leg's shell string: nice outermost, then the primitive, then bash."""
        if not nice and not self.prefix:
            return cmd
        return f'{shlex.join([*nice, *self.prefix, "/bin/bash", "-c"])} {shlex.quote(cmd)}'

    def argv(self, command: Sequence[str], nice: Sequence[str]) -> list[str]:
        """An offline-lane argv: nice outermost, then the primitive, then *command*, as in ``shell_command``."""
        return [*nice, *self.prefix, *command]


UNPREFIXED = LegLauncher()


async def resolve_leg_launcher_reaping_stamped(
    canon: BuildCanonConfig, worktree: Path, build_dirs: Sequence[str],
) -> LegLauncher:
    """The launcher for legs in *worktree*; an unprefixed answer first removes CANON-stamped build dirs.

    Removing them also removes any claim beside *worktree* whose earlier
    removal was cancelled, failed or died with its process.
    """
    primitive = worktree / PRIMITIVE
    if canon.root and primitive.is_file():
        return LegLauncher.through(primitive)
    await _reap_stamped(worktree, build_dirs)
    return UNPREFIXED


async def _reap_stamped(worktree: Path, build_dirs: Sequence[str]) -> None:
    claims_dir = worktree.parent / CLAIMS_DIR
    with ExitStack() as held:
        claims = [
            *_claim_stamped(worktree, build_dirs, claims_dir, held),
            *_claim_abandoned(claims_dir, held),
        ]
        for claimed in claims:
            await remove_tree(claimed, ignore_errors=True)
    with suppress(OSError):
        claims_dir.rmdir()


def _claim_stamped(
    worktree: Path, build_dirs: Sequence[str], claims_dir: Path, held: ExitStack,
) -> list[Path]:
    """Move each stamped dir into *claims_dir* under a held lock, without awaiting, so concurrent resolvers reap it once.

    The claim lands beside the worktree, not inside it, so a removal that is
    cancelled, fails or is cut short by a crash leaves nothing a commit can stage.
    """
    claims: list[Path] = []
    for name in build_dirs:
        path = worktree / name
        if not (path / STAMP_FILE).is_file():
            continue
        if path.is_symlink():
            _unlink_stamped_link(path)
            continue
        claimed = _claim(path, claims_dir / f'{worktree.name}-{path.name}-{secrets.token_hex(4)}', held)
        if claimed is not None:
            claims.append(claimed)
    return claims


def _unlink_stamped_link(link: Path) -> None:
    """Drop a link to a stamped build (reify's ``target -> .gen.N``); the generation it names is the project's to collect."""
    try:
        os.unlink(link)
    except FileNotFoundError:
        return
    except OSError as exc:
        _warn_left_in_place(link, str(exc))
        return
    logger.warning(
        'build_canon: removing %s, a link to a build at the canonical path; the leg runs unprefixed',
        link,
    )


def _claim(path: Path, claimed: Path, held: ExitStack) -> Path | None:
    if not _hold(path, held):
        _warn_left_in_place(path, 'another removal holds it, or it cannot be opened')
        return None
    try:
        claimed.parent.mkdir(exist_ok=True)
        os.rename(path, claimed)
    except OSError as exc:
        _warn_left_in_place(path, str(exc))
        return None
    logger.warning(
        'build_canon: removing %s, built at the canonical path; the leg runs unprefixed',
        path,
    )
    return claimed


def _warn_left_in_place(path: Path, why: str) -> None:
    if os.path.lexists(path):
        logger.warning(
            'build_canon: could not claim stamped %s (%s); the leg runs unprefixed in it',
            path, why,
        )


def _claim_abandoned(claims_dir: Path, held: ExitStack) -> list[Path]:
    """Every claim in *claims_dir* no live removal holds: one cancelled, failed or orphaned by a crash."""
    if not claims_dir.is_dir():
        return []
    abandoned = [claim for claim in sorted(claims_dir.iterdir()) if _hold(claim, held)]
    for claim in abandoned:
        logger.warning('build_canon: removing %s, left by an unfinished earlier removal', claim)
    return abandoned


def _hold(path: Path, held: ExitStack) -> bool:
    """Take *path*'s exclusive lock until *held* closes; False when another removal holds it or it is gone.

    The lock is on the inode, so it follows a rename, and the kernel drops it
    when its holder exits, so a crashed removal's claim is free again.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return False
    held.callback(os.close, fd)
    return True


def session_bind_prefix(root: str, lane: Path) -> list[str]:
    """The bwrap tokens that show *lane* at *root* to a sandboxed agent session; [] when root is unset.

    The lane is resolved because landlock grants the resolved worktree, so the
    bind and the write-set name the same inode. No other flag is passed: bwrap
    must stay the process-group leader the session is signalled through (PRD C8).
    """
    if not root:
        return []
    return [BWRAP, '--dev-bind', '/', '/', '--bind', str(lane.resolve()), root]


def agent_path(shim_dir: str, home: Path, rest: str) -> str | None:
    """An agent PATH with the shim first and $HOME/.cargo/bin after it; None when shim_dir is unset."""
    if not shim_dir:
        return None
    return os.pathsep.join([shim_dir, str(home / '.cargo' / 'bin'), *([rest] if rest else [])])


def with_canon_path(canon: BuildCanonConfig, env: Mapping[str, str]) -> dict[str, str]:
    """*env* with the canon agent PATH (agent_path) when shim_dir is set; a copy of *env* otherwise.

    The rest of PATH is env's own, else this process's without its Python env selection.
    """
    rest = env.get('PATH') or without_python_env_selection(os.environ).get('PATH', '')
    path = agent_path(canon.shim_dir, Path.home(), rest)
    return dict(env) if path is None else {**env, 'PATH': path}
