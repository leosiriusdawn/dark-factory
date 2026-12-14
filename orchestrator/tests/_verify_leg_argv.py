"""The pytest argv inside a test-leg command captured from ``run_verification``.

An active admission gate wraps the test leg as
``<nice argv> /bin/bash -c <shlex.quote(cmd)>``, and EVERY role's nice tier
itself contains a literal ``-n`` (``nice -n 5`` for merge, ``nice -n 15
ionice -c2 -n7`` for task, ``nice -n 19`` for background — see
``shared.verify_admission._NICE_TIERS``). So a ``-n`` assertion against the
WHOLE captured string is worthless in both directions: it passes vacuously off
the wrapper's own ``nice -n 15`` even if no worker count reached pytest, and
fails spuriously off ``nice -n 5`` for a leg that carries none.

``shlex.split(...)[-1]`` recovers one layer: the quoted inner command is the
final token of the wrapped form. ``inner_command`` LOOPS rather than
unwrapping once, because verify.py can nest two layers — ``_govern_cpu_str``
wraps as ``<governed exec> -- /bin/bash -c '<cmd>'`` and the nice tier then
wraps THAT again. (``_resolve_governed_exec_path`` returns None for a tmp
worktree today, so only one layer is produced; the loop keeps that an
implementation detail rather than a load-bearing assumption.)

The result is argv TOKENS, never a string to search: verify.py also injects
``--junitxml <path>``, a tmp/worktree path outside the caller's control, so a
worktree named e.g. ``df-nightly`` would make a substring check for ``'-n'``
match the PATH.
"""

from __future__ import annotations

import shlex

#: High enough for every nesting verify.py can produce (nice tier around
#: cpu-governance around the command), low enough that a pathological input
#: fails the positive control rather than spinning.
MAX_UNWRAP_DEPTH = 8


def inner_command(cmd: str) -> str:
    """The command string inside verify's ``<wrapper> /bin/bash -c '<cmd>'`` layers."""
    inner = cmd
    for _ in range(MAX_UNWRAP_DEPTH):
        if '/bin/bash -c ' not in inner:
            break
        unwrapped = shlex.split(inner)[-1]
        if unwrapped == inner:
            break
        inner = unwrapped
    return inner


def inner_pytest_argv(cmd: str) -> list[str]:
    """pytest's own argv inside verify's ``<wrapper> /bin/bash -c '<cmd>'`` layers.

    Asserts the result names ``pytest`` and ``tests/``: without that positive
    control, a negative ``-n`` assertion passes vacuously against a wrapper.
    """
    tokens = shlex.split(inner_command(cmd))
    assert 'pytest' in tokens and 'tests/' in tokens, (
        f'unwrap did not recover the pytest argv: got {tokens!r} from {cmd!r}. '
        'Without this positive control a "no -n" assertion passes vacuously '
        'against a wrapper string.'
    )
    return tokens
