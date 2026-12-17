"""The curator-retain marker: the Mem0 metadata key a human curator ruling stamps on a record it decided to keep, the predicate that reads it, and the refusal every delete of such a record raises.

The procedure that stamps and releases the marker is
``skills/curate-fused-memories/SKILL.md``.
"""

from __future__ import annotations

from collections.abc import Mapping

CURATOR_RETAIN_KEY: str = 'curator_retain'


def is_curator_retained(metadata: object) -> bool:
    """True when *metadata* carries the curator-retain marker.

    Any value other than an explicit ``False`` or ``None`` protects, so a
    mis-typed stamp never silently un-protects a record. A non-Mapping
    never protects.
    """
    if not isinstance(metadata, Mapping) or CURATOR_RETAIN_KEY not in metadata:
        return False
    value = metadata[CURATOR_RETAIN_KEY]
    return value is not False and value is not None


class CuratorRetainedError(Exception):
    """Raised when a delete names a record carrying the curator-retain marker.

    The message is the whole user-observable signal: at the MCP wire
    ``@mcp_tool_errors`` renders the exception as
    ``{'error': str(e), 'error_type': 'CuratorRetainedError'}``. There is no
    override parameter: the marker itself is the brake.

    :param retained: ``{memory_id: stored marker value}`` for every refused
                     record. Copied, never aliased.
    """

    def __init__(self, *, retained: Mapping[str, object]) -> None:
        self.retained = dict(retained)
        listed = ', '.join(
            f'{memory_id} ({CURATOR_RETAIN_KEY}={value!r})'
            for memory_id, value in self.retained.items()
        )
        super().__init__(
            f'refusing to delete {len(self.retained)} curator-retained memory '
            f'record(s): {listed}. A human curator ruling chose to keep them, '
            f'so nothing was deleted. Only a curator sitting that '
            f're-adjudicates the ruling removes the {CURATOR_RETAIN_KEY} '
            f'marker (see skills/curate-fused-memories/SKILL.md); if you '
            f'believe the ruling is stale, report it rather than delete.'
        )
