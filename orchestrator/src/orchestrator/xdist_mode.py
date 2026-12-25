"""Which pytest-xdist mode pytest runs one structured pytest command in, or None.

Resolved from the three sources pytest itself merges, in pytest's order: the
governing config's ``addopts`` (replaced wholesale by an ``-o addopts=``
override), then ``PYTEST_ADDOPTS`` from the spawn env, then argv. argparse
keeps the last worker count, and ``-p no:xdist`` in any source unregisters
the plugin. Wherever one of those sources cannot be read with certainty, and
wherever pytest would refuse the merged options as a usage error, the answer
is None, never a guessed "serial": this feeds a measurement.
"""

from __future__ import annotations

import shlex
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from orchestrator.pytest_markers import addopts_tokens, ini_options
from orchestrator.verify_cmd import (
    ToolKind,
    VerifyCmd,
    applied_worker_count,
    disables_xdist_plugin,
    xdist_option_values,
)
from orchestrator.verify_plan import _governing_pyproject
from orchestrator.verify_worker_pin import WorktreeReader

_PYTEST_ADDOPTS = 'PYTEST_ADDOPTS'
_OVERRIDE_INI_FLAGS = frozenset({'-o', '--override-ini'})
_OVERRIDE_INI_ATTACHED = '--override-ini='
_NO_XDIST_SPELLINGS = frozenset({'no:xdist', '-pno:xdist'})

# With no worker count, these decide distribution by an xdist-version rule:
# xdist 3.8 distributes over ``--tx`` nodes when ``--dist``/``-d`` names a mode
# and runs serial otherwise, while older releases refused ``--dist`` without
# ``--tx`` as a usage error.
_COUNTLESS_DISTRIBUTION_OPTIONS = frozenset({'--tx', '--dist', '-d'})


class XdistMode(StrEnum):
    DISTRIBUTED = 'distributed'
    SERIAL = 'serial'


@dataclass(frozen=True)
class XdistResolution:
    """The mode, and the worker count argparse applies.

    ``n_applied`` is None when no source names a count. A command that disables
    the plugin names none: pytest refuses one that also names a count, so that
    command resolves to None rather than to a resolution.
    """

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
    reader's root), for an ``addopts`` that will not parse, for a
    ``PYTEST_ADDOPTS`` that will not tokenise, for options pytest refuses (an
    xdist option beside ``-p no:xdist``, an xdist option missing its value),
    and for ``--tx``/``--dist``/``-d`` with no worker count.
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
    options = xdist_option_values(merged)
    if disables_xdist_plugin(cmd) or not _NO_XDIST_SPELLINGS.isdisjoint(merged):
        return None if options else XdistResolution(XdistMode.SERIAL, None)
    if any(value == '' for _option, value in options):
        return None
    n_applied = applied_worker_count(merged)
    if n_applied is None:
        if any(option in _COUNTLESS_DISTRIBUTION_OPTIONS for option, _value in options):
            return None
        return XdistResolution(XdistMode.SERIAL, None)
    if n_applied == '0':
        return XdistResolution(XdistMode.SERIAL, n_applied)
    return XdistResolution(XdistMode.DISTRIBUTED, n_applied)


def _ini_tokens(
    cmd: VerifyCmd,
    worktree_reader: WorktreeReader,
    env_tokens: Sequence[str],
) -> tuple[str, ...] | None:
    """The ``addopts`` tokens pytest takes from the ini side, or None when unreadable.

    pytest reads ``-o`` overrides from ``PYTEST_ADDOPTS`` and argv together,
    the last one for a key winning, before it asks for ``addopts``. Which
    config is readable is ``verify_plan.py::_governing_pyproject``'s answer,
    the one serial recovery and the merge-role pin act on.
    """
    override = _addopts_override((*env_tokens, *cmd.base_flags))
    if override is not None:
        try:
            return tuple(shlex.split(override))
        except ValueError:
            return None
    path = _governing_pyproject(cmd, worktree_reader)
    if path is None:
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
