"""No agent-facing prose spells the retired ``append`` flag of the MCP ``update_task`` wire.

The wire refuses ``append`` (``append_retired``) and states two axes instead:
``metadata_mode`` for metadata and ``text_mode='append'`` for ``details``/``prompt``
(``shared/src/shared/task_metadata_wire.py``). The surfaces below tell an agent how
to call it, so a stale spelling there prescribes a call the server refuses.
In-process ``Scheduler.update_task(append=True)`` callers never reach the wire and
are deliberately not scanned.
"""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.medium

REPO = Path(__file__).resolve().parents[2]
_RETIRED_FLAG = re.compile(r'append\s*=\s*(True|true)')
_PROMPT_MODULES = ('orchestrator/src/orchestrator/review_checkpoint.py',)
_DOC = 'docs/task-authoring.md'


def _surfaces() -> list[str]:
    files = [p for p in (REPO / 'skills').rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    files += [REPO / _DOC, *(REPO / m for m in _PROMPT_MODULES)]
    return [p.relative_to(REPO).as_posix() for p in files]


def test_no_agent_facing_surface_spells_append_true() -> None:
    offenders: list[str] = []
    for rel in _surfaces():
        try:
            text = (REPO / rel).read_text(encoding='utf-8')
        except UnicodeDecodeError:
            continue
        offenders.extend(
            f'{rel}:{n}' for n, line in enumerate(text.splitlines(), 1) if _RETIRED_FLAG.search(line)
        )
    assert not offenders, f'retired append flag in agent-facing prose: {offenders}'


def test_scan_covers_the_dispatched_review_prompt() -> None:
    assert _PROMPT_MODULES[0] in _surfaces()


# Built in two halves so this file does not itself hold the retired key's name.
_RETIRED_SCOPE_KEY = 'files' + '_to_modify'


@pytest.mark.defect('review:9199:de03d1352ed8')
def test_reference_doc_does_not_name_files_to_modify() -> None:
    """The task-authoring reference names only ``metadata.files`` for a task's scope.

    The retired scope key is gone from the write contract (S10/OQ-9), so the
    reference states the instruction without naming it, even as "retired".
    """
    lines = (REPO / _DOC).read_text(encoding='utf-8').splitlines()
    offenders = [f'{_DOC}:{n}' for n, line in enumerate(lines, 1) if _RETIRED_SCOPE_KEY in line]
    assert not offenders, f'retired scope key named in the reference doc: {offenders}'
