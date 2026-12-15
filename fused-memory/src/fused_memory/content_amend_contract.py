"""Which in-place content amends a Mem0 record admits: a parent's text changes only by a removal-only redaction; the refusals name the supersede remedy.

The ruling and its rationale: ``plans/mem0-in-place-update-decision.md``,
"Addendum 2026-12 — a parent's text is frozen (task 7163)".
"""

from __future__ import annotations

import re
from collections.abc import Sequence

PARENT_CONTENT_AMEND_REFUSED = 'ParentContentAmendRefused'
REDACTION_ADDS_TEXT = 'RedactionAddsText'

REDACTION_LABEL_MAX_CHARS = 80

REDACTION_MARKER = re.compile(
    r'\[REDACTED(?:: ?[^\]\n]{1,' + str(REDACTION_LABEL_MAX_CHARS) + r'})?\]'
)


def is_removal_only(before: str, after: str) -> bool:
    """True when *after* is *before* with spans cut out and nothing added.

    The literal segments between redaction markers must occur in *before*
    in order and without overlapping. A head or tail cut needs no marker;
    an interior cut does, because two segments that were not adjacent in
    *before* cannot form one contiguous segment of *after*.
    """
    position = 0
    for segment in REDACTION_MARKER.split(after):
        found = before.find(segment, position)
        if found < 0:
            return False
        position = found + len(segment)
    return True


def removed_char_count(before: str, after: str) -> int:
    """How many characters of *before* a removal-only *after* cuts out.

    A marker and its label are not kept text, so the count is the scale of
    the cut whatever the labels say; it carries none of the removed text.
    """
    return len(before) - sum(len(segment) for segment in REDACTION_MARKER.split(after))


def parent_content_amend_refused(
    memory_id: str, child_ids: Sequence[str], *, truncated: bool,
) -> dict:
    """The RETURNED refusal of a content amend to a record that has children."""
    child_ids = list(child_ids)
    count = f'at least {len(child_ids)}' if truncated else str(len(child_ids))
    return {
        'error': (
            f'Memory {memory_id!r} has {count} child record(s) '
            f'({", ".join(child_ids)}) that were judged against its current '
            'text, so its content cannot be amended in place. Write the '
            'correction as a new memory: add_memory(..., '
            f"metadata={{'supersedes': [{memory_id!r}]}}). Metadata-only "
            'updates stay allowed. To remove a secret or a leaked fragment, '
            'pass redaction=true with content that only cuts text out.'
        ),
        'error_type': PARENT_CONTENT_AMEND_REFUSED,
        'store': 'mem0',
        'id': memory_id,
        'child_ids': child_ids,
        'truncated': truncated,
        'remedy': {'tool': 'add_memory', 'metadata': {'supersedes': [memory_id]}},
    }


def redaction_adds_text(memory_id: str) -> dict:
    """The RETURNED refusal of a redaction whose content is not removal-only."""
    return {
        'error': (
            f'Redaction of memory {memory_id!r} refused: the content must be '
            'the stored text with spans cut out, an interior cut replaced by '
            'a [REDACTED: <what>] marker, and nothing added.'
        ),
        'error_type': REDACTION_ADDS_TEXT,
        'store': 'mem0',
        'id': memory_id,
    }


PARENT_CONTENT_FROZEN_NOTE = (
    'A memory that has children (records whose metadata.parent_id names it) '
    'refuses an in-place content amend with error_type '
    + PARENT_CONTENT_AMEND_REFUSED
    + "; correct it with a new memory via add_memory(..., metadata={'supersedes': "
    "['<its id>']}) instead, while metadata-only updates stay allowed."
)
