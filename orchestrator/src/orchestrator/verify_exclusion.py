"""Which left-out test files a module's own pytest command leaves out, and how they fit one argument.

See plans/rotating-merge-test-schedule-prd.md section 6.4 and decision D6.
"""

from __future__ import annotations

import posixpath
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from orchestrator.verify_cmd import ToolKind, VerifyCmd, render, with_ignored

#: Linux MAX_ARG_STRLEN less its NUL: the longest single argument exec accepts,
#: the same limit as verify_runner.py::_MAX_REMOTE_COMMAND_BYTES.
MAX_COMMAND_BYTES = 131_071

#: Room for what the gate appends after planning: --junitxml, --timeout, -n
#: and the cpu-governed ``/bin/bash -c`` wrapper.
COMMAND_HEADROOM_BYTES = 4096

_PAIR_FLAG_BYTES = len(' --ignore ')


class LeftOut(Protocol):
    """The files a schedule leaves out of a merge verify."""

    @property
    def left_out_seconds(self) -> Mapping[str, float]:
        """Repo-relative path -> seconds, the order in which a too-long list is trimmed."""
        ...


@dataclass(frozen=True)
class LeftOutFiles:
    """A concrete :class:`LeftOut`."""

    left_out_seconds: Mapping[str, float]


@dataclass(frozen=True)
class ModuleExclusion:
    """A module's command with its left-out files ignored, and how many were dropped to fit."""

    cmd: VerifyCmd
    excluded: tuple[str, ...]
    trimmed: int


def exclude(cmd: VerifyCmd, roots: Sequence[str], left_out: LeftOut) -> ModuleExclusion:
    """Leave out of *cmd* the files of *left_out* at or under one of *roots*, trimmed to fit.

    Excludes nothing unless *cmd* is a structured pytest command, so an
    unstructured one runs every file.
    """
    if cmd.tool is not ToolKind.PYTEST or cmd.raw is not None:
        return ModuleExclusion(cmd, (), 0)
    seconds = left_out.left_out_seconds
    belonging = [path for path in sorted(seconds) if _under_any(path, roots)]
    kept = _fitting(cmd, belonging, seconds)
    result = with_ignored(cmd, kept)
    while kept and _rendered_bytes(result) > _budget():
        kept = sorted(sorted(kept, key=lambda path: (seconds[path], path))[1:])
        result = with_ignored(cmd, kept)
    return ModuleExclusion(result, tuple(kept), len(belonging) - len(kept))


def _under_any(path: str, roots: Sequence[str]) -> bool:
    """True when *path* is one of *roots* or inside one of them."""
    return any(path == root.rstrip('/') or path.startswith(root.rstrip('/') + '/') for root in roots)


def _fitting(cmd: VerifyCmd, paths: Sequence[str], seconds: Mapping[str, float]) -> list[str]:
    """*paths* less the cheapest (seconds, path) ones needed to fit the budget, sorted."""
    base = cmd.cwd_rel or '.'
    cost = {path: _PAIR_FLAG_BYTES + len(shlex.quote(posixpath.relpath(path, base)).encode()) for path in paths}
    total = _rendered_bytes(cmd) + sum(cost.values())
    cheapest_first = sorted(paths, key=lambda path: (seconds[path], path))
    dropped = 0
    while total > _budget() and dropped < len(cheapest_first):
        total -= cost[cheapest_first[dropped]]
        dropped += 1
    return sorted(cheapest_first[dropped:])


def _rendered_bytes(cmd: VerifyCmd) -> int:
    return len(render(cmd).encode())


def _budget() -> int:
    return MAX_COMMAND_BYTES - COMMAND_HEADROOM_BYTES
