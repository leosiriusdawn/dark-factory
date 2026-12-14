"""The author-declared SIMPLE_TASK eligibility predicate and its contradiction veto."""

from __future__ import annotations

import re

from shared.task_complexity import is_simple_complexity

# Hard blockers in the description body — features, migrations, integration
# tests, architectural changes — veto the simple path even if the author
# declared complexity='simple'.  Token set is intentionally unchanged; tune
# later from observed false vetoes.
_SIMPLE_TASK_HARD_BLOCKERS_RE = re.compile(
    r'\b('
    r'architecture|migration|integration\s+test|design\s+.*\bnew\b|'
    r'implement\s+.*\bnew\s+feature\b'
    r')\b',
    re.IGNORECASE,
)


def has_simple_task_blocker(description: str) -> bool:
    """Return True iff *description* contains a hard-blocker contradiction token.

    This is the dispatch VETO — an author may declare ``complexity='simple'``
    but then describe a migration, integration-test run, new feature, or
    architectural change.  When True, ``is_declared_simple_task`` returns
    False and the task follows the full architect path regardless of the
    metadata field.  It is NOT a classifier; it is purely the contradiction
    guard.
    """
    return bool(_SIMPLE_TASK_HARD_BLOCKERS_RE.search(description))


def is_declared_simple_task(task: dict) -> bool:
    """Return True iff the task's author declared it as a simple task.

    The simple path is taken iff:
    - ``task['metadata']['complexity']`` normalises to ``'simple'``
      (case-insensitive, whitespace-stripped — author opt-in), AND
    - the task description contains no hard-blocker contradiction token.

    Priority and file count are intentionally NOT consulted — a task may be
    high-priority or span several files/modules and still follow the simple
    path as long as the *change* is mechanically simple.

    The outer dispatch conditions (``simple_task_enabled``,
    ``not initial_plan``, ``not auto_eval_redo``, ``not force_full_path``)
    are checked at the workflow gate, not here.
    """
    metadata = task.get('metadata') or {}
    if not is_simple_complexity(metadata.get('complexity')):
        return False
    description = str(task.get('description') or '')
    return not has_simple_task_blocker(description)
