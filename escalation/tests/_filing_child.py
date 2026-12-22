"""Subprocess child for test_filing.py's two-process checks (rows 7 and 10b).

Self-contained like ``_concurrent_queue_child.py``: it injects the worktree's
``src`` trees onto sys.path so it imports the in-tree packages.

Usage::

    python _filing_child.py <queue_dir> <prefix_sentinel_value> <count>
    python _filing_child.py <queue_dir> <child_tag> <count> promoted_l2

Prints ``ready`` and blocks on one line of stdin: the parent's start gate,
released once every child is ready, so the children's filings overlap.  Then,
for each ``i`` in ``range(count)``, files one draft through
``EscalationFiler.for_queue_dir(queue_dir).file_blocking``:

* ``open_l1`` (the default mode): a draft about
  ``SentinelSubject(<prefix member>, str(i))`` with ``FilingPolicy.open_l1()``,
  printing ``<i> <outcome class name>`` per line.
* ``promoted_l2``: a draft about ``TaskSubject(f'{child_tag}{i}')`` with
  ``root_cause=f'cause {i}'`` and ``FilingPolicy.promoted_l2()``, printing
  ``<i> <outcome class name> <outcome level>`` per line.  Two children with
  different tags race one root cause per ``i`` under different subjects, so
  only the root-cause lock can keep them to one L2.

Each ``i`` is a fresh subject (or root cause), so every iteration is a new race
between the children rather than only the first.  Exit 0 on success, non-zero
on any exception.
"""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent.parent
for _src in (_ROOT / 'escalation' / 'src', _ROOT / 'shared' / 'src'):
    if str(_src) not in sys.path:
        sys.path.insert(0, str(_src))


def main() -> None:
    # Imported here, after the module-level sys.path fix, so the in-tree
    # packages resolve without an E402 suppression.
    from escalation.categories import EscalationCategory
    from escalation.filing import (
        EscalationDraft,
        EscalationFiler,
        FilingPolicy,
        SentinelSubject,
        TaskSubject,
    )
    from escalation.models import Sentinel

    if len(sys.argv) not in (4, 5) or sys.argv[4:] not in ([], ['open_l1'], ['promoted_l2']):
        print(
            f'Usage: {sys.argv[0]} <queue_dir> <prefix_sentinel_value> <count> [open_l1]\n'
            f'       {sys.argv[0]} <queue_dir> <child_tag> <count> promoted_l2',
            file=sys.stderr,
        )
        sys.exit(1)
    queue_dir, count = Path(sys.argv[1]), int(sys.argv[3])
    filer = EscalationFiler.for_queue_dir(queue_dir)
    if sys.argv[4:] == ['promoted_l2']:
        tag = sys.argv[2]
        promoted = [
            EscalationDraft(
                subject=TaskSubject(f'{tag}{i}'), agent_role='escalation-watcher-auto',
                severity='blocking', category=EscalationCategory.DESIGN_CONCERN,
                summary='two-process promotion', root_cause=f'cause {i}', members=(f'esc-{tag}{i}-1',),
            )
            for i in range(count)
        ]
        print('ready', flush=True)
        sys.stdin.readline()
        for i, draft in enumerate(promoted):
            outcome = filer.file_blocking(draft, FilingPolicy.promoted_l2())
            print(i, type(outcome).__name__, outcome.level, flush=True)
        return
    value = Sentinel(sys.argv[2])
    drafts = [
        EscalationDraft(
            subject=SentinelSubject(value, str(i)), agent_role='orchestrator-x', severity='blocking',
            category=EscalationCategory.TASK_FAILURE, summary='two-process filing',
        )
        for i in range(count)
    ]
    print('ready', flush=True)
    sys.stdin.readline()
    for i, draft in enumerate(drafts):
        print(i, type(filer.file_blocking(draft, FilingPolicy.open_l1())).__name__, flush=True)


if __name__ == '__main__':
    main()
