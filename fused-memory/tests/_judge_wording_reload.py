"""A fresh import of ``write_triage_judge_wording`` under another shipped prompt and exemplars.

The committed π and π2 traceability tests use it to show they read the prompt
each artifact measured, not the live ``JUDGE_SYSTEM_PROMPT``: the wording
module captures the shipped prompt at import, so only a fresh import sees a
substitute.

Substitute exemplars show the same of the worked examples: no historical
wording may render the live ``JUDGE_EXEMPLARS``.
"""
from __future__ import annotations

import contextlib
import sys
import types
from collections.abc import Iterator
from pathlib import Path

from _fm_helpers import load_script_module

from fused_memory.server import write_triage_judge
from fused_memory.server.write_triage_judge import JudgeExemplar

_SCRIPT = Path(__file__).parent.parent / 'scripts' / 'write_triage_judge_wording.py'
_THROWAWAY = 'write_triage_judge_wording_under_another_shipped_prompt'


@contextlib.contextmanager
def wording_imported_under(
    shipped_prompt: str, *, exemplars: tuple[JudgeExemplar, ...] | None = None,
) -> Iterator[types.ModuleType]:
    """Yield the wording module as imported while *shipped_prompt* is shipped.

    *exemplars*, when given, are the live ``JUDGE_EXEMPLARS`` for the length
    of the block too.
    """
    live_prompt = write_triage_judge.JUDGE_SYSTEM_PROMPT
    live_exemplars = write_triage_judge.JUDGE_EXEMPLARS
    write_triage_judge.JUDGE_SYSTEM_PROMPT = shipped_prompt
    if exemplars is not None:
        write_triage_judge.JUDGE_EXEMPLARS = exemplars
    try:
        yield load_script_module(_SCRIPT, _THROWAWAY)
    finally:
        sys.modules.pop(_THROWAWAY, None)
        write_triage_judge.JUDGE_SYSTEM_PROMPT = live_prompt
        write_triage_judge.JUDGE_EXEMPLARS = live_exemplars
