"""Corroborates that tasks exist, each in its OWN project, through one get_task path.

Taskmaster ids are per-project, so a task is looked up under the root of the
project that names it. Every caller shares :func:`corroborate_task_lookups`
and supplies only what counts as confirmation for one lookup. It also owns
the presence-only fetch and the title-agreement test that corroborating
callers share.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

from shared.mcp_envelope import error_envelope

from fused_memory.reconciliation.flag_identity import normalize_description

logger = logging.getLogger(__name__)

#: Keys whose presence on a get_task result dict identifies it as an actual
#: task record (as opposed to e.g. an unrelated empty dict).  Mirrors the
#: shape of both the MCP-wrapper task envelope and the raw sqlite backend row.
_TASK_IDENTITY_KEYS: frozenset[str] = frozenset({'id', 'task_id', 'title', 'status'})


def confirm_task_present(get_task_result: object) -> bool:
    """Fail-safe classifier: True ONLY when get_task POSITIVELY confirms presence.

    True iff the result is a plain task-record dict (no ``'error'`` /
    ``'error_type'`` key) carrying at least one task-identity key (``id``,
    ``task_id``, ``title`` or ``status``) as evidence it is an actual task
    rather than an unrelated empty dict.

    A not-found or inconclusive error dict, ``None``, an empty dict and a
    non-dict value are all False: an uncertain or absent result must never be
    treated as corroboration that a task exists.
    """
    if not isinstance(get_task_result, dict):
        return False
    if 'error' in get_task_result or 'error_type' in get_task_result:
        return False
    return any(key in get_task_result for key in _TASK_IDENTITY_KEYS)


async def safe_get_task(taskmaster: Any, task_id: Any, project_root: str) -> Any:
    """Fetch ONE task, normalising any exception to an error dict.

    A result the backend returns (task dict and error dict alike) passes
    through untouched, and ``(task_id, project_root)`` are forwarded
    positionally in that order. ANY exception becomes
    ``shared/src/shared/mcp_envelope.py::error_envelope``'s
    ``{'error', 'error_type'}`` dict, carrying the exception's declared
    ``McpErrorType`` code, so a classifier reads the raised path exactly as it
    reads the MCP wrapper's own error-dict path, and callers can use a PLAIN
    ``asyncio.gather``.
    """
    try:
        return await taskmaster.get_task(task_id, project_root)
    except Exception as exc:
        return error_envelope(exc)


async def safe_get_task_or_none(
    taskmaster: Any,
    task_id: Any,
    project_root: str,
    *,
    log_event: str,
) -> Any:
    """Fetch ONE task, failing SAFE to ``None`` and WARNing under *log_event*.

    The sibling of :func:`safe_get_task` for the filters that classify a
    lookup by PRESENCE of a task body rather than by an error dict: a caller
    that cannot read a body cannot positively confirm anything, so it KEEPS the
    flag.  ``None`` says exactly that, where an ``{'error', 'error_type'}``
    dict would be one more shape each such caller has to recognise as "no
    body".

    *log_event* is the caller's own event name, so a WARNING still identifies
    which filter degraded.  WARN, not debug: a swallowed lookup error is a real
    degraded outcome and must be visible without raising the log level — a
    broad handler returning an empty value with NO ``WARN+`` log is signature
    (b) of ``tests/repo_guards/test_silent_fallthrough_gate.py``.

    ``CancelledError`` / ``KeyboardInterrupt`` / ``SystemExit`` need no explicit
    re-raise clause: all three are ``BaseException`` subclasses, which a bare
    ``except Exception`` already lets propagate.
    """
    try:
        return await taskmaster.get_task(task_id, project_root)
    except Exception as exc:
        logger.warning('%s task_id=%s error=%s', log_event, task_id, exc)
        return None  # KEEP flag on error (fail-safe)


class LookupVerdict(Enum):
    """What one :class:`TaskLookup` established.

    UNCONFIRMED means "we asked and the answer did not confirm"; UNRESOLVABLE
    means "we could not ask" (no root for the project, or no taskmaster).
    """

    CONFIRMED = 'confirmed'
    UNCONFIRMED = 'unconfirmed'
    UNRESOLVABLE = 'unresolvable'


@dataclass(frozen=True)
class TaskLookup:
    """One task to corroborate in its OWN project, and what counts as confirmation.

    *accept* classifies the raw (or exception-normalised) ``get_task`` result;
    :func:`confirm_task_present` is the plain "the task exists" rule.
    """

    project_id: str | None
    task_id: str
    accept: Callable[[object], bool]


def _lookup_root(known_projects: Mapping[str, str], project_id: str | None) -> str | None:
    if not isinstance(project_id, str) or not project_id.strip():
        return None
    return known_projects.get(project_id) or None


def _classify_lookup(lookup: TaskLookup, result: object) -> LookupVerdict:
    try:
        accepted = lookup.accept(result)
    except Exception:
        logger.debug(
            'reconciliation.corroborate_task_lookups: accept predicate raised for '
            'project_id=%s task_id=%s — treating as unconfirmed',
            lookup.project_id, lookup.task_id, exc_info=True,
        )
        return LookupVerdict.UNCONFIRMED
    return LookupVerdict.CONFIRMED if accepted else LookupVerdict.UNCONFIRMED


async def corroborate_task_lookups(
    taskmaster: Any,
    known_projects: Mapping[str, str] | None,
    lookups: Sequence[TaskLookup],
) -> tuple[LookupVerdict, ...]:
    """Corroborate each lookup against its own project's root; one verdict per lookup.

    Every resolvable lookup goes out in ONE plain ``asyncio.gather`` of
    :func:`safe_get_task` (which already normalises exceptions). Confirmation
    fails closed — a raising ``accept`` is UNCONFIRMED — and the pass never
    raises: an unexpected fault logs a WARNING and degrades to all-UNRESOLVABLE.
    """
    all_unresolvable = (LookupVerdict.UNRESOLVABLE,) * len(lookups)
    if not taskmaster or not known_projects or not lookups:
        return all_unresolvable
    try:
        resolvable: list[tuple[int, str]] = []
        for index, lookup in enumerate(lookups):
            root = _lookup_root(known_projects, lookup.project_id)
            if root:
                resolvable.append((index, root))
        results: list[Any] = await asyncio.gather(
            *[
                safe_get_task(taskmaster, lookups[index].task_id, root)
                for index, root in resolvable
            ]
        )
        verdicts: list[LookupVerdict] = list(all_unresolvable)
        for (index, _root), result in zip(resolvable, results, strict=True):
            verdicts[index] = _classify_lookup(lookups[index], result)
        return tuple(verdicts)
    except Exception:
        logger.warning(
            'reconciliation.corroborate_task_lookups: corroboration pass failed for '
            '%d lookup(s) — degrading to unresolvable.',
            len(lookups),
            exc_info=True,
        )
        return all_unresolvable


#: Hard ceiling on the length of any STRING value in a sanitized
#: ``cited_tasks`` entry (task 4381 amendment).  No longer bounds a persisted
#: row (task 4712 retired that write); it now bounds only the in-memory
#: value ``flag_dedup.py::_resolve_live_cross_project_fix_task`` compares on every
#: cycle.  An LLM emitting a pathologically long ``title`` (a pasted stack
#: trace, a whole task description) would otherwise hand
#: ``flag_dedup.py::_cited_task_corroborated`` an unbounded string to normalise and
#: compare.  200 characters comfortably exceeds every real task title in
#: this factory (the longest are ~130), so truncation only ever fires on
#: junk.
#:
#: **Truncation parity (task 4864).**  Truncation used to be a silent
#: matching hazard: the citation was cut to this bound while the live record's
#: ``title`` was compared at full length, so the gate's own sanitizer could
#: mutate a perfectly good citation into one that could never corroborate the
#: task it was copied from.  :func:`titles_corroborate` now truncates BOTH
#: sides to this bound before normalising, which makes the sanitizer's
#: mutation provably lossless for MATCHING at any value of this constant —
#: the invariant holds however the cap is later tuned, rather than depending
#: on it exceeding every real title.  The documented consequence is that two
#: titles differing ONLY past character 200 compare equal; that is the cap's
#: intended semantics (it is a bound on how much title the gate reads at
#: all), not a prefix match — a SHORT cited title is still compared in full
#: against the truncated live title, so a long live title that merely begins
#: with a short citation does NOT corroborate.
MAX_CITED_TASK_STR_CHARS: int = 200


def titles_corroborate(cited_title: object, live_title: object) -> bool:
    """True iff a cited title and a live task title name the SAME task.

    Both sides are truncated to :data:`MAX_CITED_TASK_STR_CHARS` and then
    normalised with :func:`normalize_description` (casefold +
    whitespace-collapse) before comparison.

    **Truncating BOTH sides is the point** (task 4864).  ``flag_dedup.py::_sanitize_cited_tasks``
    already cut the citation to that bound, but the live record read back from
    the backend is not cut, so comparing them at different lengths let the
    gate's own sanitizer mutate a good citation into one that could never
    match.  Truncating symmetrically makes that mutation lossless for matching
    at ANY cap value, so the invariant survives future tuning of the constant
    instead of resting on "200 exceeds every real title".

    This is a symmetric truncated-equality test, NOT a prefix match: a short
    cited title is compared in full against the truncated live title, so a long
    live title that merely BEGINS with a short citation does not corroborate.
    The one documented consequence is that two titles differing only PAST the
    cap compare equal — that is what a cap on how much title the gate reads
    means, and it is bounded by the cap rather than open-ended.

    Fails safe (``False``) on a missing, blank or non-``str`` value on either
    side, so a caller that suppresses only on positive confirmation never
    suppresses on a missing title.

    Pure, sync, no I/O — never raises.
    """
    if not isinstance(cited_title, str) or not isinstance(live_title, str):
        return False
    normalized_cited = normalize_description(
        cited_title[:MAX_CITED_TASK_STR_CHARS]
    )
    normalized_live = normalize_description(
        live_title[:MAX_CITED_TASK_STR_CHARS]
    )
    if not normalized_cited or not normalized_live:
        return False
    return normalized_cited == normalized_live
