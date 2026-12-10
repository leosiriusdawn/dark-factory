"""Drops an off-by-N correction finding whose two task-count snapshots differ only by normal per-cycle drift."""

from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# Stale count-snapshot correction filter (task-1786)
# --------------------------------------------------------------------------- #

#: Per-cycle task-count drift bound used by filter_stale_count_snapshot_corrections.
#:
#: Rationale: in normal operation the authoritative Active Task Tree header
#: (fused-memory/src/fused_memory/reconciliation/task_filter.py::ACTIVE_TASK_TREE_HEADER) advances
#: by at most one task between consecutive snapshot writes (one task created or
#: completed per recon cycle).  The incident (run 929b4135 finding 2ebc814c) showed
#: a drift of exactly +1/+1, consistent with one task-creation event between the edge
#: write and the Stage-1 LLM read.  This constant bounds the "stale but correct" zone:
#: a componentwise delta ≤ 1 on a monotonically-increasing snapshot pair is explained
#: by normal task-count churn and must NOT be treated as a data-integrity error.
#:
#: Widen ONLY if operational evidence shows that cycles routinely create or complete
#: more than one task between snapshot writes — today's cadence does not justify >1.
STALE_SNAPSHOT_CADENCE_DELTA: int = 1

#: Correction-language triggers used by filter_stale_count_snapshot_corrections.
#: A flag's combined description+suggested_action text must contain at least one of
#: these substrings (or match the word-boundary 'incorrect' regex below) to qualify
#: as a potential correction finding.
#:
#: 'correct' alone is intentionally EXCLUDED: "snapshot X is correct" must NOT trigger
#: the gate.  'incorrect' is included via a word-boundary regex so that 'is correct'
#: does not fire.
_CORRECTION_LANGUAGE_SUBSTRINGS: tuple[str, ...] = (
    'off by',
    'off-by',
    'should be',
    'should read',
    'should now be',
    'corrected to',
    'is wrong',
    'actual count',
)

#: Word-boundary regex for 'incorrect' — matches the word 'incorrect' at a word
#: boundary, case-insensitively.  NOTE: this WILL match 'incorrect' inside the
#: phrase 'not incorrect' (the regex has no lookbehind exclusion for 'not').
#: That phrasing is vanishingly rare in LLM finding text, so the practical impact
#: is negligible; but the comment here is intentionally accurate about the behaviour.
#: The regex critically does NOT fire on bare 'is correct' because 'correct' alone
#: lacks the 'in' prefix — the \b boundary is anchored on the full word 'incorrect'.
_INCORRECT_WORD_RE: re.Pattern[str] = re.compile(r'\bincorrect\b', re.IGNORECASE)

#: Count-group regex: matches ≥2 integers joined by separators that appear in
#: task-count snapshot strings.  The separators allow optional status words
#: (done|cancelled|pending|in-progress|blocked|deferred|review|total|merge-deferred)
#: between the integers.
#:
#: The pattern requires at least 2 integers (arity≥2) so that stray single-digit
#: numerals (e.g. the '1' in 'off by 1') are structurally excluded from being
#: treated as a count-pair operand.
_COUNT_GROUP_RE: re.Pattern[str] = re.compile(
    r'\d+'                                           # first integer
    r'(?:'                                           # separator group (non-capturing)
    r'[\s,/]+'                                       # plain separator: space, comma, slash
    r'(?:'                                           # optional status-word interleave
    # Status-word alternation:
    #   cancell?ed  — matches both 'canceled' (US) and 'cancelled' (UK)
    #   in[-_ ]?progress — matches 'in-progress', 'in_progress', 'in progress'
    #   merge[-_ ]?deferred — matches 'merge-deferred', 'merge_deferred', 'merge deferred'
    r'(?:done|cancell?ed|pending|in[-_ ]?progress|blocked|deferred|review|total|merge[-_ ]?deferred)'
    r'[\s,/]+'
    r')?'
    r'\d+'                                           # subsequent integer
    r')+'                                            # one or more additional integer slots
,
    re.IGNORECASE,
)


def _extract_count_groups(text: str) -> list[tuple[int, ...]]:
    """Extract count-groups of arity ≥2 from *text*.

    Returns a list of tuples, each containing the integers found in one matched
    count-group.  Only groups with arity ≥ 2 (i.e. at least two integers) are
    returned; single-integer matches are structurally excluded by _COUNT_GROUP_RE.

    Example:
        '634 done / 607 total but should be 635 done / 608 total' →
        [(634, 607), (635, 608)]
    """
    groups: list[tuple[int, ...]] = []
    for match in _COUNT_GROUP_RE.finditer(text):
        integers = tuple(int(n) for n in re.findall(r'\d+', match.group()))
        if len(integers) >= 2:
            groups.append(integers)
    return groups


def _has_correction_language(text: str) -> bool:
    """Return True iff *text* contains at least one correction-language trigger."""
    lowered = text.lower()
    if any(sub in lowered for sub in _CORRECTION_LANGUAGE_SUBSTRINGS):
        return True
    return bool(_INCORRECT_WORD_RE.search(text))


def filter_stale_count_snapshot_corrections(
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop flags that are false 'off-by-N correction' findings on stale task-count snapshot edges.

    A flag is DROPPED iff all three conditions hold:
      (a) The combined ``description`` + ``suggested_action`` text contains
          correction language (fixed lexicon: 'off by', 'off-by', 'should be',
          'should read', 'should now be', 'corrected to', 'is wrong', 'actual count',
          or the word 'incorrect' at a word boundary — but NOT bare 'correct').
      (b) At least two count-groups of arity ≥ 2 are extractable from the combined
          text (paired snapshots like '634/607' or '634 done / 607 total').
          Requiring arity ≥ 2 structurally excludes stray digits like the '1' in
          'off by 1' from becoming a comparison operand.
      (c) After order-preserving deduplication, the combined text yields **exactly
          two distinct** arity-≥2 count-groups (if three or more distinct groups are
          found the flag is KEPT — a clean stale-drift correction references exactly
          two distinct numeric snapshots, though the proposed value may appear more
          than once across ``description`` and ``suggested_action``).  The two
          groups (treated as current and proposed) have equal arity, proposed ≥
          current componentwise (monotonic drift), and the maximum componentwise
          delta ≤ :data:`STALE_SNAPSHOT_CADENCE_DELTA`.

    The "exactly two distinct groups" constraint in condition (c) is intentional:
    if a flag's text contains three or more *distinct* arity-≥2 count-groups, the
    positional current/proposed identification (unique_groups[0] and unique_groups[1])
    could be confused by an incidental near-equal pair appearing before a genuine
    large-discrepancy pair.  Bailing to KEEP for these ambiguous texts avoids that
    failure mode while accommodating the common pattern where the proposed value is
    restated in both the description and the suggested_action.

    Otherwise the flag is KEPT (fail-open).  This conservative posture ensures that
    large discrepancies, count DECREASES, arity mismatches, reversed-order phrasings,
    and flags without extractable snapshot pairs are never silently discarded.

    It post-processes Stage 1's ``items_flagged``: the Stage 1 LLM finds stale
    snapshot edges through its own live ``search``/``get_entity`` calls mid-run,
    and this filter catches those findings before they reach ``dedup_flags`` and
    write a ``stage1_flag_marker`` or trigger a Stage 2 action.

    Pure, sync, no I/O — safe to call from any context.

    Args:
        flags: List of flag dicts from Stage 1 ``items_flagged``.

    Returns:
        Filtered list with false stale-snapshot-correction flags removed.
    """
    kept: list[dict[str, Any]] = []
    for flag in flags:
        description = flag.get('description') or ''
        suggested_action = flag.get('suggested_action') or ''
        combined = f'{description} {suggested_action}'.strip()

        # Condition (a): correction language present?
        if not _has_correction_language(combined):
            kept.append(flag)
            continue

        # Condition (b): ≥2 count-groups of arity ≥2 extractable?
        groups = _extract_count_groups(combined)
        if len(groups) < 2:
            kept.append(flag)
            continue

        # Condition (b, cont.): deduplicate groups (order-preserving) then require
        # EXACTLY two DISTINCT groups.  The same proposed value often appears in both
        # description ("should be 635/608") and suggested_action ("correct to 635/608"),
        # so naive len(groups) can be 3 for a clean stale-drift correction.  After
        # deduplication, a clean correction always has exactly 2 distinct groups.
        # Any other count (0, 1, or ≥3 distinct groups) means the text is degenerate
        # or ambiguous — bail to KEEP (fail-open).  Only when len==2 is a well-defined
        # positional current/proposed pair guaranteed; any other count risks:
        #   len==1: proposed restated identically in both fields → only one group, no
        #           "current" to compare against (was IndexError pre-fix)
        #   len≥3:  ambiguous text where positional groups[0]/groups[1] might pair an
        #           incidental near-equal prefix with a later large-discrepancy mention
        seen: set[tuple[int, ...]] = set()
        unique_groups: list[tuple[int, ...]] = []
        for g in groups:
            if g not in seen:
                seen.add(g)
                unique_groups.append(g)
        if len(unique_groups) != 2:
            kept.append(flag)
            continue

        current, proposed = unique_groups[0], unique_groups[1]

        # Condition (c): equal arity, monotonic, delta ≤ STALE_SNAPSHOT_CADENCE_DELTA?
        if len(current) != len(proposed):
            kept.append(flag)
            continue

        deltas = [p - c for c, p in zip(current, proposed, strict=True)]
        # Not monotonic (any decrease) → KEEP as potential integrity finding
        if any(d < 0 for d in deltas):
            kept.append(flag)
            continue

        # Delta too large → KEEP as potential integrity finding
        if max(deltas) > STALE_SNAPSHOT_CADENCE_DELTA:
            kept.append(flag)
            continue

        # All conditions met → DROP (stale-by-design, not erroneous)
        logger.debug(
            'filter_stale_count_snapshot_corrections: dropping stale snapshot correction flag '
            'task_id=%s flag_type=%s current=%s proposed=%s max_delta=%d',
            flag.get('task_id'), flag.get('flag_type'), current, proposed, max(deltas),
        )
        # do NOT append to kept — flag is dropped

    return kept
