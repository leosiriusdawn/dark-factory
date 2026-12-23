"""The note-to-file escalation class's vocabulary: a filer-declared record that
requests nothing, so it is filed already resolved and archived, never pending
(plans/plan-deviation-recording-prd.md D2).

The write itself is the filing door's C2 step 6
(``escalation/filing.py::EscalationFiler._note``); this module holds only the
resolution text, the resolver and the MCP refusal for a non-info note.
"""

from __future__ import annotations

from typing import Any

NOTE_TO_FILE_RESOLUTION = 'note to file — archived unrouted at filing'
NOTE_TO_FILE_RESOLVER = 'escalation-server'


def note_to_file_refusal(severity: str) -> dict[str, Any] | None:
    """The refusal response for a note that is not info severity, else None."""
    if severity == 'info':
        return None
    return {
        'error': f'note_to_file=True requires severity=info, got {severity!r}',
        'code': 'note_to_file_requires_info',
    }
