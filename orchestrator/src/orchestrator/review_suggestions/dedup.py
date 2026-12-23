"""Dedup keys for review suggestions.

This module owns the review-suggestion dedup keys: the 16-char sha256-hex
shape (``sha256_16``), the per-suggestion identity hash
(``suggestion_hash``) and the ``#hash:<hex16>#`` payload marker used both in
the steward escalation fallback (``_escalate_suggestions`` in workflow.py)
and the curator path (``_route_review_suggestions_to_curator``).

Convention:  every call site that participates in review-suggestion dedup
should import from this module to avoid re-inlining the hash shape.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from typing import Any


def sha256_16(data: str) -> str:
    """Return the first 16 hex chars of the SHA-256 digest of *data*.

    Canonical shape contract: every 16-char sha256-hex token in this module
    (``suggestion_hash``, ``review_suggestion_payload_hash``) is produced
    through this helper.  Three fused-memory sites and one shared site use equivalent
    inline ``hashlib.sha256(...).hexdigest()[:16]`` expressions and share the
    same shape contract (stdlib-only — neither ``fused-memory`` nor ``shared``
    depends on ``orchestrator``, so routing through this helper is not
    possible without adding a new workspace dependency edge):

    * ``fused-memory/src/fused_memory/middleware/curator_types.py::CandidateTask.payload_hash``
      — curator decision-cache key; combine-on-combine drift guard.
    * ``fused-memory/src/fused_memory/middleware/candidate_key.py::compute_candidate_key``
      — the task "sameness" key; ``TaskCurator._normalize_key`` delegates to it
      for the R3 pre-LLM short-circuit.
    * ``fused-memory/src/fused_memory/middleware/followup_packing.py::_sha256_16``
      — behind ``member_text_fp`` and ``pack_key``, the follow-up packing keys.
    * ``shared/src/shared/followup_items.py::_sha256_16`` — behind ``item_key``
      and the follow-up bundle's server-derived ``suggestion_hash``.

    The ``cleanup_needed`` R4 snippet in ``skills/escalation-watcher/SKILL.md``
    also uses an equivalent inline expression for the same stdlib-only reason.

    Any change to the length or algorithm here must be mirrored at all mirror
    sites listed above.

    :raises ValueError: if *data* is empty — callers must ensure a non-empty
        payload (e.g. via a ``detail or summary or id`` fallback chain) before
        calling this function.
    """
    if not data:
        raise ValueError("sha256_16 requires non-empty input")
    return hashlib.sha256(data.encode()).hexdigest()[:16]


def suggestion_hash(suggestion: dict) -> str:
    """Stable 16-char hash over a review suggestion's identity fields.

    Keys the curator's ``(escalation_id, suggestion_hash)`` idempotency
    check (plan R4): recomputing it for the same suggestion yields the
    same key across retries.

    The output shape (16-char sha256-hex) is owned by :func:`sha256_16`.
    """
    payload = (
        '\x00'.join(
            str(suggestion.get(f, ''))
            for f in ('reviewer', 'location', 'category', 'description')
        )
        + '\x00'
    )
    return sha256_16(payload)


def review_suggestion_payload_hash(suggestions: list) -> str:
    """Return a stable 16-char hex hash over *suggestions*.

    Byte-identical to the inline expression in workflow.py:4835-4837::

        hashlib.sha256(
            json.dumps(suggestions, sort_keys=True).encode()
        ).hexdigest()[:16]

    Routed through :func:`sha256_16` to honour the canonical 16-char
    sha256-hex shape contract documented in that function's docstring.

    :raises ValueError: when *suggestions* is empty — hashing an empty
        suggestion list has no meaningful dedup value and likely indicates a
        caller bug.  (The guard mirrors sha256_16's own empty-input rejection.)
    """
    if not suggestions:
        raise ValueError(
            "review_suggestion_payload_hash requires a non-empty suggestions list"
        )
    return sha256_16(json.dumps(suggestions, sort_keys=True))


def hash_marker(content_hash: str) -> str:
    """Return the ``#hash:<content_hash>#`` prefix string.

    Used as the leading bytes of the ``detail`` field so that dedup lookups
    can use a cheap ``str.startswith`` check instead of parsing JSON.
    """
    return f'#hash:{content_hash}#'


def find_prior_review_suggestion(
    prior_escalations: Iterable[Any],
    content_hash: str,
) -> Any | None:
    """Return the first prior escalation that matches *content_hash*, or None.

    Predicate extracted verbatim from workflow.py:4840-4851::

        for prev in existing:
            if (
                prev.category == 'review_suggestions'
                and prev.detail
                and prev.detail.startswith(f'#hash:{content_hash}#')
            ):
                return prev

    :param prior_escalations: iterable of Escalation-like objects with
        ``category`` and ``detail`` attributes.
    :param content_hash: the 16-char hex hash to look for.
    :returns: the first matching record, or None if none found.
    """
    marker = hash_marker(content_hash)
    for prev in prior_escalations:
        if (
            getattr(prev, 'category', None) == 'review_suggestions'
            and prev.detail
            and prev.detail.startswith(marker)
        ):
            return prev
    return None
