"""Build escalation records, and write them into a fixture queue, with every required field defaulted.

For the sitting-tooling and member-chain-sweep suites (task 6770). A non-test
sibling module, importable by bare name because conftest.py appends
scripts/tests/ to sys.path (see cli_subprocess_timeout for the convention).
The task id defaults to the id's middle token (``esc-50-1`` is task ``50``).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from escalation.models import Escalation


def escalation_record(esc_id: str, **fields: Any) -> Escalation:
    fields.setdefault('task_id', esc_id.split('-')[1])
    fields.setdefault('agent_role', 'escalation-watcher-auto')
    fields.setdefault('severity', 'blocking')
    fields.setdefault('category', 'design_concern')
    fields.setdefault('summary', f'summary of {esc_id}')
    fields.setdefault('level', 1)
    return Escalation(id=esc_id, **fields)


def write_escalation(queue: Path, esc_id: str, *, subdir: str = '', **fields: Any) -> Escalation:
    """The record, written as ``<queue>/<subdir>/<esc_id>.json`` (the queue root when *subdir* is empty)."""
    esc = escalation_record(esc_id, **fields)
    target = queue / subdir if subdir else queue
    target.mkdir(parents=True, exist_ok=True)
    (target / f'{esc_id}.json').write_text(esc.to_json())
    return esc
