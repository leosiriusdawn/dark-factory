"""Fake answers to `systemctl --user show fused-memory.service -p Environment`.

The suites that drive scripts/lib/known_project_roots.sh, directly or through
a wrapper that sources it, build their fake unit's answer here, so the line's
shape has one copy. The real line is pinned in
tests/scripts/test_find_escalation_port.py: one `Environment=` prefix, then
space-separated KEY=value tokens, and a token whose value holds whitespace is
double-quoted whole.
"""
from __future__ import annotations

from typing import Literal

RootsPosition = Literal['first', 'middle', 'last']

_BARE_TOKENS = (
    'CONFIG_PATH=/opt/fake/fused-memory/config/config.yaml',
    'PROJECT_ROOT=/opt/fake/dark-factory',
    'MEM0_TELEMETRY=false',
)
_QUOTED_TOKENS = ('"FUSED_MEMORY_PREDONE_HOOK_X=/opt/x --task {id}"',)


def unit_environment_line(
    roots_token: str | None = None, *, position: RootsPosition = 'middle',
) -> str:
    """One Environment line, newline-terminated as systemctl prints it.

    *roots_token* is the roots assignment exactly as systemd prints it, quotes
    included. *position* puts it straight after `Environment=` ('first'),
    after the bare tokens and before the quoted one ('middle'), or at the end
    ('last'). None leaves the variable out of an otherwise full line.
    """
    tokens = [*_BARE_TOKENS, *_QUOTED_TOKENS]
    if roots_token is not None:
        index = {'first': 0, 'middle': len(_BARE_TOKENS), 'last': len(tokens)}[position]
        tokens.insert(index, roots_token)
    return 'Environment=' + ' '.join(tokens) + '\n'
