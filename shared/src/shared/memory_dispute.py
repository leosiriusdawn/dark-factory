"""The wire spelling of the memory dispute mark, and the one reader of its value.

fused-memory writes it
(``fused-memory/src/fused_memory/services/dispute_mark.py::mark_disputed``) onto
a record that a later ``add_memory`` was judged to contest but was not filed
under. Readers such as
``orchestrator/src/orchestrator/agents/memory_recall.py`` render it; the two
packages cannot import each other, so the spelling lives here.
"""

from collections.abc import Mapping
from typing import Any, Final

__all__ = ['DISPUTED_BY_METADATA_KEY', 'disputing_record_ids']

DISPUTED_BY_METADATA_KEY: Final = 'x_disputed_by'
"""On a disputed record: the list of ids of the later records that dispute it, oldest mark first.

The record is NOT replaced. ``add_memory`` discards a caller's value.
"""


def disputing_record_ids(metadata: Any) -> tuple[str, ...]:
    """The ids of the records that dispute the one carrying *metadata*, in stored order.

    Never raises: callers read raw payloads, so anything but a list names nobody
    and a member that is not a non-blank ``str`` is skipped.
    """
    if not isinstance(metadata, Mapping):
        return ()
    value = metadata.get(DISPUTED_BY_METADATA_KEY)
    if not isinstance(value, list):
        return ()
    return tuple(member for member in value if isinstance(member, str) and member.strip())
