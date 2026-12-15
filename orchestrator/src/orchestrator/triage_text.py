"""The caps on the free text a failure is triaged by (steward, L1 watcher, unblock_auto, agents re-reading a verdict), each applied with the house elision marker so a clip says it is one (task 5362)."""

from __future__ import annotations

from shared.elision import elide_at_word, elide_tail_at_word

# An escalation summary: the short key a drain lists.
SUMMARY_CHARS = 500
# A failure cause quoted into a block/hold reason, a summary or an event field.
CAUSE_CHARS = 1_000
# A multi-line passage: agent output, judge reasoning, a block detail quoted into a report.
PASSAGE_CHARS = 4_000
# A whole artifact, such as a plan dumped into an escalation detail.
DOCUMENT_CHARS = 40_000


def clip_summary(text: str) -> str:
    return elide_at_word(text, SUMMARY_CHARS)


def clip_cause(text: str) -> str:
    return elide_at_word(text, CAUSE_CHARS)


def clip_passage(text: str) -> str:
    return elide_at_word(text, PASSAGE_CHARS)


def tail_passage(text: str) -> str:
    return elide_tail_at_word(text, PASSAGE_CHARS)


def clip_document(text: str) -> str:
    return elide_at_word(text, DOCUMENT_CHARS)
