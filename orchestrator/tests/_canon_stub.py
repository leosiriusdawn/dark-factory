"""A recording stand-in for a project's ``scripts/canon_run.py`` build primitive.

The stub is an executable started by its own shebang, as the real primitive
is. It appends its argv to ``<worktree>/canon_calls.jsonl`` and its own
niceness to ``<worktree>/canon_niceness.jsonl``, both found through its own path
because ``-I`` ignores PYTHON* variables, then execs the command after ``--``,
as the real primitive does.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

CALLS_FILE = 'canon_calls.jsonl'
NICENESS_FILE = 'canon_niceness.jsonl'

_STUB = '''\
#!{interpreter} -I
import json, os, sys
from pathlib import Path

worktree = Path(__file__).resolve().parents[1]
with (worktree / {calls!r}).open('a') as handle:
    handle.write(json.dumps(sys.argv[1:]) + '\\n')
with (worktree / {niceness!r}).open('a') as handle:
    handle.write(json.dumps(os.nice(0)) + '\\n')
command = sys.argv[sys.argv.index('--') + 1:]
os.execvp(command[0], command)
'''


def write_canon_stub(worktree: Path) -> Path:
    """Write the stub at ``<worktree>/scripts/canon_run.py`` and return its path."""
    script = worktree / 'scripts' / 'canon_run.py'
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text(_STUB.format(interpreter=sys.executable, calls=CALLS_FILE, niceness=NICENESS_FILE))
    script.chmod(0o755)
    return script


def canon_calls(worktree: Path) -> list[list[str]] | None:
    """Every argv the stub recorded, in order; None when it never ran."""
    calls = worktree / CALLS_FILE
    if not calls.exists():
        return None
    return [json.loads(line) for line in calls.read_text().splitlines()]


def canon_niceness(worktree: Path) -> list[int] | None:
    """The niceness the stub ran at, per start, in order; None when it never ran."""
    niceness = worktree / NICENESS_FILE
    if not niceness.exists():
        return None
    return [json.loads(line) for line in niceness.read_text().splitlines()]
