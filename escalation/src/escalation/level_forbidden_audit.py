"""Makes each ``level_forbidden`` refusal visible: one WARNING carrying a per-tool running count (task 3986)."""

from __future__ import annotations

import logging
from collections import Counter
from typing import Any

logger = logging.getLogger(__name__)

LEVEL_FORBIDDEN_CODE = 'level_forbidden'


class LevelForbiddenAudit:
    """Counts and logs the level_forbidden responses one server instance returns.

    The count is process-local and resets on restart; each WARNING reports it.
    """

    def __init__(self) -> None:
        self._refusals: Counter[str] = Counter()

    def observe(
        self,
        response: dict[str, Any],
        *,
        tool: str,
        identity: str | None,
        escalation_id: str | None,
    ) -> dict[str, Any]:
        """Log *response* if it is a level_forbidden refusal, then return it unchanged."""
        if response.get('code') == LEVEL_FORBIDDEN_CODE:
            self._refusals[tool] += 1
            logger.warning(
                'level_forbidden: %s refused identity=%r escalation=%s (%d this process): %s',
                tool, identity, escalation_id, self._refusals[tool], response.get('error'),
            )
        return response
