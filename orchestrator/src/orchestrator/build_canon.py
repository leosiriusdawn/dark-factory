"""How legs and agent sessions are started under the project's canonical build path (plans/canonical-build-path-shared-cache-prd.md C8)."""

from __future__ import annotations

import logging
import os
import secrets
import shlex
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from orchestrator.build_canon_config import BuildCanonConfig
from orchestrator.tree_removal import remove_tree

__all__ = [
    'BWRAP',
    'PRIMITIVE',
    'STAMP_FILE',
    'UNPREFIXED',
    'LegLauncher',
    'agent_path',
    'leg_launcher',
    'session_bind_prefix',
]

logger = logging.getLogger(__name__)

PRIMITIVE = PurePosixPath('scripts/canon_run.py')
STAMP_FILE = '.reify-build-root'
BWRAP = '/usr/bin/bwrap'


@dataclass(frozen=True)
class LegLauncher:
    """The tokens a build leg is started through; empty means today's launch."""

    prefix: tuple[str, ...] = ()

    @classmethod
    def through(cls, primitive: Path) -> LegLauncher:
        return cls((sys.executable, '-I', str(primitive), 'exec', '--'))

    def shell_command(self, cmd: str, nice: Sequence[str]) -> str:
        """The verify leg's shell string: nice outermost, then the primitive, then bash."""
        if not nice and not self.prefix:
            return cmd
        return f'{shlex.join([*nice, *self.prefix, "/bin/bash", "-c"])} {shlex.quote(cmd)}'

    def argv(self, command: Sequence[str], background: Sequence[str]) -> list[str]:
        """An offline-lane argv; only a prefixed launch adds the background tier around the primitive."""
        if not self.prefix:
            return list(command)
        return [*background, *self.prefix, *command]


UNPREFIXED = LegLauncher()


async def leg_launcher(
    canon: BuildCanonConfig, worktree: Path, build_dirs: Sequence[str],
) -> LegLauncher:
    """The launcher for legs in *worktree*; an unprefixed answer first reaps CANON-stamped build dirs."""
    primitive = worktree / PRIMITIVE
    if canon.root and primitive.is_file():
        return LegLauncher.through(primitive)
    await _reap_stamped(worktree, build_dirs)
    return UNPREFIXED


async def _reap_stamped(worktree: Path, build_dirs: Sequence[str]) -> None:
    for original, claimed in _claim_stamped(worktree, build_dirs):
        logger.warning(
            'build_canon: removing %s, built at the canonical path; the leg runs unprefixed',
            original,
        )
        await remove_tree(claimed, ignore_errors=True)


def _claim_stamped(worktree: Path, build_dirs: Sequence[str]) -> list[tuple[Path, Path]]:
    """Rename each stamped dir out of the worktree without awaiting, so concurrent resolvers reap it once.

    The claim lands beside the worktree, not inside it, so a removal that is
    cancelled, fails or is cut short by a crash leaves nothing a commit can stage.
    """
    claims: list[tuple[Path, Path]] = []
    for name in build_dirs:
        path = worktree / name
        if not (path / STAMP_FILE).is_file():
            continue
        claimed = worktree.parent / f'.canon-reap-{worktree.name}-{path.name}-{secrets.token_hex(4)}'
        try:
            os.rename(path, claimed)
        except FileNotFoundError:
            continue
        except OSError as exc:
            logger.warning(
                'build_canon: could not claim stamped %s (%s); the leg runs unprefixed in it',
                path, exc,
            )
            continue
        claims.append((path, claimed))
    return claims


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
