"""Subprocess child for test_filing.py's two-process row-7 check.

Self-contained like ``_concurrent_queue_child.py``: it injects the worktree's
``src`` trees onto sys.path so it imports the in-tree packages.

Usage::

    python _filing_child.py <queue_dir> <sentinel_value> <count>

Files *count* identical drafts about the Sentinel member with value
*sentinel_value* through ``EscalationFiler.for_queue_dir(queue_dir).file_blocking``
with ``FilingPolicy.open_l1()``, printing one outcome class name per line.
Exit 0 on success, non-zero on any exception.
"""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent.parent
for _src in (_ROOT / 'escalation' / 'src', _ROOT / 'shared' / 'src'):
    if str(_src) not in sys.path:
        sys.path.insert(0, str(_src))

from escalation.categories import EscalationCategory  # noqa: E402  (import after path fix)
from escalation.filing import (  # noqa: E402  (import after path fix)
    EscalationDraft,
    EscalationFiler,
    FilingPolicy,
    SentinelSubject,
)
from escalation.models import Sentinel  # noqa: E402  (import after path fix)


def main() -> None:
    if len(sys.argv) != 4:
        print(f'Usage: {sys.argv[0]} <queue_dir> <sentinel_value> <count>', file=sys.stderr)
        sys.exit(1)
    queue_dir, value, count = Path(sys.argv[1]), Sentinel(sys.argv[2]), int(sys.argv[3])
    filer = EscalationFiler.for_queue_dir(queue_dir)
    draft = EscalationDraft(
        subject=SentinelSubject(value), agent_role='orchestrator-x', severity='blocking',
        category=EscalationCategory.TASK_FAILURE, summary='two-process filing',
    )
    for _ in range(count):
        print(type(filer.file_blocking(draft, FilingPolicy.open_l1())).__name__, flush=True)


if __name__ == '__main__':
    main()
