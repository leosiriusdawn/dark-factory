"""Which pytest-xdist mode pytest runs one structured pytest command in, or None.

Resolved from the three sources pytest itself merges, in pytest's order: the
governing config's ``addopts`` (replaced wholesale by an ``-o addopts=``
override), then ``PYTEST_ADDOPTS`` from the spawn env, then argv. argparse
keeps the last worker count, and ``-p no:xdist`` in any source unregisters
the plugin. Wherever one of those sources cannot be read with certainty the
answer is None, never a guessed "serial": this feeds a measurement.
"""

from __future__ import annotations

import posixpath
import shlex
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from orchestrator.pytest_markers import addopts_tokens, ini_options
from orchestrator.verify_cmd import (
    ToolKind,
    VerifyCmd,
    applied_worker_count,
    disables_xdist_plugin,
)
from orchestrator.verify_plan import pytest_config_path_for_command

WorktreeReader = Callable[[str], str | None]

_PYTEST_ADDOPTS = 'PYTEST_ADDOPTS'
_OVERRIDE_INI_FLAGS = frozenset({'-o', '--override-ini'})
_OVERRIDE_INI_ATTACHED = '--override-ini='
_NO_XDIST_SPELLINGS = frozenset({'no:xdist', '-pno:xdist'})


class XdistMode(StrEnum):
    DISTRIBUTED = 'distributed'
    SERIAL = 'serial'


@dataclass(frozen=True)
class XdistResolution:
    """The mode, and the worker count argparse applies (None when no source names one)."""

    mode: XdistMode
    n_applied: str | None


def resolve_xdist_mode(
    cmd: VerifyCmd,
    worktree_reader: WorktreeReader,
    env: Mapping[str, str],
) -> XdistResolution | None:
    """The xdist mode pytest runs *cmd* in, spawned with *env* from *worktree_reader*'s root.

    *worktree_reader* reads paths relative to the directory the command is
    invoked from. None for anything but one structured pytest invocation, for a
    governing config other than a ``pyproject.toml`` (or none inside the
    reader's root), for an ``addopts`` that will not parse, and for a
    ``PYTEST_ADDOPTS`` that will not tokenise.
    """
    if cmd.tool is not ToolKind.PYTEST or cmd.raw is not None:
        return None
    try:
        env_tokens = tuple(shlex.split({**env, **cmd.env}.get(_PYTEST_ADDOPTS, '')))
    except ValueError:
        return None
    ini_tokens = _ini_tokens(cmd, worktree_reader, env_tokens)
    if ini_tokens is None:
        return None
    merged = (*ini_tokens, *env_tokens, *cmd.base_flags)
    if disables_xdist_plugin(cmd) or not _NO_XDIST_SPELLINGS.isdisjoint(merged):
        return XdistResolution(XdistMode.SERIAL, None)
    n_applied = applied_worker_count(merged)
    if n_applied is None or n_applied == '0':
        return XdistResolution(XdistMode.SERIAL, n_applied)
    return XdistResolution(XdistMode.DISTRIBUTED, n_applied)


def _ini_tokens(
    cmd: VerifyCmd,
    worktree_reader: WorktreeReader,
    env_tokens: Sequence[str],
) -> tuple[str, ...] | None:
    """The ``addopts`` tokens pytest takes from the ini side, or None when unreadable.

    pytest reads ``-o`` overrides from ``PYTEST_ADDOPTS`` and argv together,
    the last one for a key winning, before it asks for ``addopts``.
    """
    override = _addopts_override((*env_tokens, *cmd.base_flags))
    if override is not None:
        try:
            return tuple(shlex.split(override))
        except ValueError:
            return None
    path = pytest_config_path_for_command(cmd, worktree_reader)
    if path is None or posixpath.basename(path) != 'pyproject.toml':
        return None
    text = worktree_reader(path)
    options = ini_options(text)
    if options is not None and 'addopts' not in options:
        return ()
    tokens = addopts_tokens(text)
    return None if tokens is None else tuple(tokens)


def _addopts_override(tokens: Sequence[str]) -> str | None:
    """The value of the last ``-o addopts=<value>`` in *tokens*, else None."""
    found: str | None = None
    for value in _override_ini_values(tokens):
        key, sep, rest = value.partition('=')
        if sep and key == 'addopts':
            found = rest
    return found


def _override_ini_values(tokens: Sequence[str]) -> Iterator[str]:
    """Each ``-o V``, ``-oV``, ``--override-ini V`` and ``--override-ini=V`` value, in order."""
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token in _OVERRIDE_INI_FLAGS:
            if index + 1 < len(tokens):
                yield tokens[index + 1]
            index += 2
            continue
        if token.startswith(_OVERRIDE_INI_ATTACHED):
            yield token.removeprefix(_OVERRIDE_INI_ATTACHED)
        elif token.startswith('-o') and not token.startswith('--') and len(token) > 2:
            yield token[2:]
        index += 1
