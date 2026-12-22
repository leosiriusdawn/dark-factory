"""Subprocess child for test_filing.py's two-process row-7 check.

Self-contained like ``_concurrent_queue_child.py``: it injects the worktree's
``src`` trees onto sys.path so it imports the in-tree packages.

Usage::

    python _filing_child.py <queue_dir> <prefix_sentinel_value> <count>

Prints ``ready`` and blocks on one line of stdin: the parent's start gate,
released once every child is ready, so the children's filings overlap.  Then,
for each ``i`` in ``range(count)``, files one draft about
``SentinelSubject(<prefix member>, str(i))`` through
``EscalationFiler.for_queue_dir(queue_dir).file_blocking`` with
``FilingPolicy.open_l1()``, printing ``<i> <outcome class name>`` per line.
Each ``i`` is a fresh subject, so every iteration is a new race between the
children rather than only the first.  Exit 0 on success, non-zero on any
exception.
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
    from escalation.filing import EscalationDraft, EscalationFiler, FilingPolicy, SentinelSubject
    from escalation.models import Sentinel

    if len(sys.argv) != 4:
        print(f'Usage: {sys.argv[0]} <queue_dir> <prefix_sentinel_value> <count>', file=sys.stderr)
        sys.exit(1)
    queue_dir, value, count = Path(sys.argv[1]), Sentinel(sys.argv[2]), int(sys.argv[3])
    filer = EscalationFiler.for_queue_dir(queue_dir)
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
