"""The resume and charter provenance an agent invocation's events carry (task 3986)."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from shared.cli_invoke import AgentResult


def invocation_provenance_data(result: AgentResult) -> dict[str, Any]:
    """The invocation_end keys naming the returned attempt's resume, session and prompt.

    Every key is present even when nothing was recorded, so a rate over
    invocation_end rows always has its denominator.
    """
    return {
        'resumed': result.resumed,
        'session_id': result.session_id or None,
        'sysprompt_sha': result.sysprompt_sha,
        'permission_denials': dict(Counter(result.permission_denied_tools)),
    }


def cap_hit_resume_data(*, role: str, session_ids: Sequence[str]) -> dict[str, Any] | None:
    """The ``cap_hit_resume`` payload, or None when the loop dispatched no resume of its own."""
    if not session_ids:
        return None
    return {'role': role, 'session_ids': list(session_ids), 'count': len(session_ids)}
