"""Reject a ``complexity='simple'`` submission that declares no ``metadata.files``.

Why: ``plans/module-tagger-retirement-prd.md`` task δ (decision 2). Only the
author DECLARATION is gated; runtime vetoes such as hard-blocker tokens and
``force_full_path`` are dispatch-time. update_task writes are deliberately not
gated (PRD Open question 1).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from shared.declared_files import DECLARED_FILES_KEY, declared_files
from shared.task_complexity import SIMPLE_COMPLEXITY, is_simple_complexity

__all__ = ['simple_task_files_error']


def _declares_a_bare_str(metadata: Mapping[str, Any]) -> bool:
    """True iff ``metadata.files`` is a bare str, which the orchestrator does not yet read as one path.

    :func:`shared.declared_files.declared_files` reads it as one path, but the
    orchestrator does not yet: its scheduler gives such a task the synthetic
    ``task-<id>`` lock, which holds no lock on the file it edits (task 9209), and
    its simple_task briefing lists the str one character per file (task
    14946). So a simple submission declaring one is refused until both read
    declared_files; task 14946 then deletes this check.
    """
    return isinstance(metadata.get(DECLARED_FILES_KEY), str)


def simple_task_files_error(metadata: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return a ``SimpleTaskFilesRequired`` error dict iff *metadata* declares
    the simple path but names no file in a ``metadata.files`` list."""
    if not is_simple_complexity(metadata.get('complexity')):
        return None
    if declared_files(metadata) and not _declares_a_bare_str(metadata):
        return None
    return {
        'error': (
            "A complexity='simple' task must declare its target files in "
            'metadata.files, as a list, at submit time: it plans and edits '
            'under its dispatch-time lock, with no architect to derive scope.'
        ),
        'error_type': 'SimpleTaskFilesRequired',
        'complexity': SIMPLE_COMPLEXITY,
        'required_key': DECLARED_FILES_KEY,
        'hint': (
            'Put the specific FILE paths you will edit in metadata.files, as a '
            'list even for one path (a directory is rejected by the lock-charter '
            'guard, LockCharterViolation). files=[] does not satisfy this: no '
            "architect runs to defer to. Or omit complexity='simple' to take "
            'the full architect path, which derives scope from the plan.'
        ),
    }
