"""Drop filters whose drop rests on a live task read that refutes the flag's premise."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from fused_memory.reconciliation.flag_identity import FamilyMatch, FlagTypeFamily
from fused_memory.reconciliation.task_corroboration import safe_get_task, safe_get_task_or_none

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# Terminal-metadata guard helpers (task-1725)
# --------------------------------------------------------------------------- #

#: The finding that a task has stale / left-over metadata blobs.
STALE_METADATA_FAMILY = FlagTypeFamily(
    name='stale_metadata',
    spellings=frozenset({'stale_metadata', 'task_metadata_stale'}),
    drift_tokens=frozenset({'stale'}),
)

#: Task statuses that represent terminal states with no further execution need.
#: A task in one of these states will never re-execute, so its metadata blobs
#: have no execution-time consumer and stale_metadata flags for it are noise.
#:
#: Deliberately excludes ``'deferred'`` and ``'blocked'``: although the steward
#: treats those as terminal decisions, a deferred or blocked task *may* resume
#: and still have live execution-time need for its metadata.  Add them here only
#: if it is confirmed that deferred/blocked tasks are permanently non-executable
#: in this deployment.
TERMINAL_STATUSES: frozenset[str] = frozenset({
    'cancelled',
    'done',
})


def _extract_terminal_status(result: object) -> str:
    """Extract task status from a get_task result, mirroring task_interceptor._extract_status.

    Checks top-level ``status`` first, then ``data['status']``, else returns
    ``'unknown'``.  Returns ``'unknown'`` for any non-dict input.

    This is a local copy of the extraction logic to honour the no-import-inversion
    convention (reconciliation must not import from middleware).

    **Sibling copies** — keep in sync if the get_task response shape ever changes:

    * ``middleware/task_interceptor._extract_status`` (~line 3292) — canonical source
    """
    if not isinstance(result, dict):
        return 'unknown'
    status = result.get('status')
    if isinstance(status, str) and status:
        return status
    data = result.get('data')
    if isinstance(data, dict):
        nested = data.get('status')
        if isinstance(nested, str) and nested:
            return nested
    return 'unknown'


async def filter_terminal_metadata_flags(
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop stale_metadata flags for tasks that are in a terminal state.

    For each flag whose ``flag_type`` :data:`STALE_METADATA_FAMILY` matches
    (case/separator/word-order variants included) and that carries a
    ``task_id``, calls ``taskmaster.get_task(task_id, project_root)`` and DROPS
    the flag iff the extracted status is in ``TERMINAL_STATUSES``
    (``'cancelled'`` or ``'done'``).

    **Fail-safe direction**: this filter DROPS flags, so it drops ONLY on
    positively-confirmed terminal status.  get_task errors, non-dict results,
    ``'unknown'`` status, or any non-terminal status => KEEP the flag.  This
    is the conservative default: a transient get_task failure costs at most one
    extra dedup cycle and self-heals next cycle.

    Non-stale-metadata flags and stale-metadata flags without a ``task_id``
    are passed through unchanged without any get_task call.

    Degrades to a no-op pass-through when ``taskmaster`` or ``project_root`` is
    falsy (mirrors filter_false_absence_flags).

    Args:
        taskmaster: Object with an async ``get_task(task_id, project_root)``
            method, typically ``self.taskmaster`` in MemoryConsolidator.
        project_root: Project root path passed through to get_task.
        flags: List of flag dicts from Stage 1 ``items_flagged``.

    Returns:
        Filtered list with stale_metadata flags for terminal tasks removed.
    """
    if not taskmaster or not project_root:
        return list(flags)

    # Split flags into those requiring a get_task lookup and pass-throughs.
    check_positions: list[int] = []
    check_task_ids: list[Any] = []

    for i, flag in enumerate(flags):
        if STALE_METADATA_FAMILY.matches(flag.get('flag_type')) and flag.get('task_id') is not None:
            check_positions.append(i)
            check_task_ids.append(flag.get('task_id'))

    STALE_METADATA_FAMILY.log_drift(
        flags, log_event='reconciliation.terminal_metadata_filter_possible_drift',
    )

    if not check_positions:
        return list(flags)

    # Fails SAFE to None (KEEP the flag), NOT to safe_get_task's error dict:
    # this filter classifies a lookup by whether a task body came back.
    lookup_results: list[Any] = await asyncio.gather(
        *[
            safe_get_task_or_none(
                taskmaster,
                tid,
                project_root,
                log_event='reconciliation.terminal_metadata_filter_get_task_error',
            )
            for tid in check_task_ids
        ]
    )
    results_by_pos: dict[int, Any] = dict(zip(check_positions, lookup_results, strict=True))

    kept: list[dict[str, Any]] = []
    for i, flag in enumerate(flags):
        if i not in results_by_pos:
            kept.append(flag)
            continue

        result = results_by_pos[i]
        status = _extract_terminal_status(result)
        task_id = flag.get('task_id')

        if status in TERMINAL_STATUSES:
            logger.info(
                'reconciliation.terminal_metadata_flag_dropped task_id=%s status=%s',
                task_id, status,
            )
            # drop: task is terminal; metadata blobs have no execution-time consumer
        else:
            kept.append(flag)

    return kept


# --------------------------------------------------------------------------- #
# Stale-bulk-get_statuses guard helpers (task-3007)
# --------------------------------------------------------------------------- #

#: The finding that the SQLite backend's bulk ``get_statuses`` returned a
#: census that is stale relative to a live/scoped read.  The canonical spelling
#: the Stage-1/Stage-3 harness emits is ``stale_bulk_get_statuses_recurrence``;
#: the recurrence-less ``stale_bulk_get_statuses`` is a genuinely-distinct
#: token multiset, so it is listed too.
STALE_BULK_GET_STATUSES_FAMILY = FlagTypeFamily(
    name='stale_bulk_get_statuses',
    spellings=frozenset({'stale_bulk_get_statuses_recurrence', 'stale_bulk_get_statuses'}),
    drift_tokens=frozenset({'statuses'}),
)


async def filter_stale_bulk_get_statuses_flags(
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop ``stale_bulk_get_statuses_recurrence`` flags whose divergence does not reproduce live.

    The recurring "stale bulk get_statuses" finding is a MISDIAGNOSIS of benign
    capture-time-vs-live read-skew in the reconciliation harness: the cycle-start
    UNSCOPED status census is captured once and frozen for the whole multi-minute
    cycle, then compared against LIVE reads (a live ``get_task`` / scoped
    ``get_statuses``) minutes later.  A task that transitions ``pending -> done``
    after cycle-start capture but during the cycle therefore appears one way in
    the frozen census and another in a live read — a capture-time artifact that
    cannot persist.  The SQLite backend read path has no cache/TTL/materialized
    view, and scoped and unscoped ``get_statuses`` run the identical unpinnable
    autocommit-connection path, so within one process they cannot persistently
    disagree (verified: tasks 2455/2651/2694 already hardened the connection
    layer, and existing tests prove bulk+scoped reads observe committed writes).

    For each flag whose ``flag_type`` :data:`STALE_BULK_GET_STATUSES_FAMILY`
    matches and that carries a ``task_id``, this filter re-runs the flag's OWN
    A/B claim LIVE — a fresh unscoped ``taskmaster.get_statuses(project_root)``
    and a fresh scoped ``taskmaster.get_statuses(project_root, ids=[tid])`` —
    and DROPS the flag iff the two now AGREE on the cited task (both report the
    same non-None status), proving the alleged divergence was a benign
    capture-time artifact that does not reproduce.

    **Fail-safe direction is KEEP**: this filter drops ONLY on positively-confirmed
    live agreement.  A live-reproduced divergence, a cited status absent/None on
    either read, a read error, a missing ``task_id``, or a falsy
    ``taskmaster``/``project_root`` all KEEP the flag — so a hypothetical genuine
    backend regression is surfaced, never silenced.  A transient read failure
    costs at most one extra dedup cycle and self-heals next cycle.

    Non-matching flag types, and matching flags without a ``task_id``, are passed
    through unchanged without any ``get_statuses`` call.  Degrades to a no-op
    pass-through when ``taskmaster`` or ``project_root`` is falsy (mirrors
    :func:`filter_terminal_metadata_flags` / :func:`filter_false_absence_flags`).

    Args:
        taskmaster: Object with an async ``get_statuses(project_root, ids=None)``
            method, typically ``self.taskmaster`` in MemoryConsolidator (a raw
            ``SqliteTaskBackend``).
        project_root: Project root path passed through to ``get_statuses``.
        flags: List of flag dicts from Stage 1 ``items_flagged``.

    Returns:
        Filtered list with non-reproducing stale-bulk-get_statuses flags removed.
    """
    if not taskmaster or not project_root:
        return list(flags)

    check_positions: list[int] = []
    for i, flag in enumerate(flags):
        if (
            STALE_BULK_GET_STATUSES_FAMILY.matches(flag.get('flag_type'))
            and flag.get('task_id') is not None
        ):
            check_positions.append(i)

    STALE_BULK_GET_STATUSES_FAMILY.log_drift(
        flags, log_event='reconciliation.stale_bulk_get_statuses_filter_possible_drift',
    )

    if not check_positions:
        return list(flags)

    # The UNSCOPED bulk census is identical for every flag within one filter
    # invocation, so fetch it ONCE and share it across all per-task scoped
    # re-checks — otherwise each matching flag would re-read the entire project
    # census (N full-census reads for N flags).  Fail-safe: any error fetching
    # the shared census KEEPS every flag (mirrors the per-flag KEEP-on-error).
    try:
        bulk = await taskmaster.get_statuses(project_root)
    except Exception as exc:
        logger.debug(
            'reconciliation.stale_bulk_get_statuses_filter_bulk_read_error error=%s',
            exc,
        )
        return list(flags)  # KEEP all flags on bulk-census read error (fail-safe)
    bulk_map: dict[Any, Any] = bulk if isinstance(bulk, dict) else {}

    async def _safe_ab_check(task_id: Any) -> tuple[bool, str | None]:
        """Re-run the flag's own bulk-vs-scoped A/B check LIVE.

        Returns ``(should_drop, agreed_status)``.  Compares the cited task's
        status in the shared unscoped ``bulk_map`` against a fresh per-task
        scoped read.  DROP only when both report a non-None status for the cited
        task AND those statuses are equal.  Any exception on the scoped read, a
        missing/None cited status on either read, or a live divergence => KEEP
        (fail-closed).
        """
        tid = str(task_id)
        try:
            scoped = await taskmaster.get_statuses(project_root, ids=[tid])
        except Exception as exc:
            logger.debug(
                'reconciliation.stale_bulk_get_statuses_filter_read_error task_id=%s error=%s',
                tid, exc,
            )
            return False, None  # KEEP flag on error (fail-safe)
        bulk_status = bulk_map.get(tid)
        scoped_status = scoped.get(tid) if isinstance(scoped, dict) else None
        if bulk_status is not None and bulk_status == scoped_status:
            return True, bulk_status  # live reads AGREE → benign artifact → DROP
        return False, None  # divergence / missing status → KEEP

    check_task_ids = [flags[i].get('task_id') for i in check_positions]
    lookup_results: list[tuple[bool, str | None]] = await asyncio.gather(
        *[_safe_ab_check(tid) for tid in check_task_ids]
    )
    results_by_pos: dict[int, tuple[bool, str | None]] = dict(
        zip(check_positions, lookup_results, strict=True)
    )

    kept: list[dict[str, Any]] = []
    for i, flag in enumerate(flags):
        decision = results_by_pos.get(i)
        if decision is not None and decision[0]:
            logger.info(
                'reconciliation.stale_bulk_get_statuses_flag_dropped task_id=%s status=%s',
                flag.get('task_id'), decision[1],
            )
            continue  # DROP: alleged divergence did not reproduce live
        kept.append(flag)

    return kept


# --------------------------------------------------------------------------- #
# Absence guard helpers
# --------------------------------------------------------------------------- #

#: Flag types that assert a task is absent or phantom.  Held EXACT because
#: PRD S13 D3 pins it, pending the esc-9734-1 follow-up.  EXACT does not
#: protect delete_memory here: filter_false_absence_flags is fail-closed only
#: for a flag it admits, so a respelling it does not admit reaches Stage 2
#: without the get_task check, guarded only by Stage 2's own pre-check.
TASK_ABSENCE_FAMILY = FlagTypeFamily(
    name='task_absence',
    spellings=frozenset({'task_absent', 'phantom_task', 'orphaned_knowledge'}),
    drift_tokens=frozenset({'absent', 'phantom', 'orphan'}),
    match=FamilyMatch.EXACT,
)

#: Phrase produced by the sqlite backend when a task ID is not found.
#: Matched case-insensitively to tolerate minor message variations.
_NOT_FOUND_PHRASE: str = 'no tasks found for id'


async def filter_false_absence_flags(
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop absence-asserting flags that cannot be positively confirmed absent.

    For each flag whose ``flag_type`` is one of :data:`TASK_ABSENCE_FAMILY`'s
    spellings, verbatim, and that carries a ``task_id``, calls
    ``taskmaster.get_task(task_id, project_root)`` and keeps the flag ONLY when
    ``confirm_task_absent`` returns ``True`` (task positively absent).  Flags that are present, inconclusive, or whose lookup
    raises are dropped — fail-closed, because delete_memory is irreversible.

    **Raised-exception path** (production RAW backend): The sqlite backend (and
    its TaskInterceptor middleware) RAISES ``TaskmasterError(
    'TASKMASTER_TOOL_ERROR', 'No tasks found for ID(s): N')`` on absence rather
    than returning a dict.  When get_task raises, the exception is normalised to
    ``{'error': str(exc), 'error_type': type(exc).__name__}`` and passed to
    ``confirm_task_absent``.  If that returns True (the not-found phrase is in
    ``str(exc)``), the flag is kept (task positively absent); otherwise it is
    dropped (fail-closed: TASKMASTER_UNAVAILABLE / timeout / generic raise →
    inconclusive → drop).

    Non-absence flags and absence flags without a ``task_id`` are passed through
    unchanged without issuing any get_task call.

    Degrades to a no-op pass-through when ``taskmaster`` or ``project_root`` is
    falsy (e.g. stage running without a configured Taskmaster backend).

    Structured drop observations are logged via
    ``logger.info('reconciliation.false_absence_flag_dropped', ...)`` with
    ``task_id`` and the reason (``'present'``, ``'inconclusive'``).

    Args:
        taskmaster: Object with an async ``get_task(task_id, project_root)``
            method, typically ``self.taskmaster`` in MemoryConsolidator.
        project_root: Project root path passed through to get_task.
        flags: List of flag dicts from Stage 1 ``items_flagged``.

    Returns:
        Filtered list with false-absence flags removed.
    """
    if not taskmaster or not project_root:
        return list(flags)
    TASK_ABSENCE_FAMILY.log_drift(
        flags, log_event='reconciliation.false_absence_filter_possible_drift',
    )

    async def _safe_get_task_for_root(task_id: Any) -> Any:
        """Fetch task with normalised exception handling, for THIS filter's root.

        Delegates to ``task_corroboration.py::safe_get_task``, binding the
        single fixed *project_root* this filter was called with (that binding
        is the only reason it remains a closure — task 4381 amendment
        superseded the former "keep the two in sync" NOTE by extracting the
        shared body, so the normalised ``{'error', 'error_type'}`` shape
        ``confirm_task_absent`` classifies can no longer drift between call
        sites).
        """
        return await safe_get_task(taskmaster, task_id, project_root)

    # Split flags into those requiring a get_task lookup and pass-throughs.
    # Track original position so the output list preserves input order.
    check_positions: list[int] = []  # indices of flags needing lookup
    check_task_ids: list[Any] = []

    for i, flag in enumerate(flags):
        flag_type = flag.get('flag_type')
        if TASK_ABSENCE_FAMILY.matches(flag_type) and flag.get('task_id') is not None:
            check_positions.append(i)
            check_task_ids.append(flag.get('task_id'))

    # Issue all get_task calls concurrently (typically only a handful per cycle).
    lookup_results: list[Any] = await asyncio.gather(
        *[_safe_get_task_for_root(tid) for tid in check_task_ids]
    )
    results_by_pos: dict[int, Any] = dict(zip(check_positions, lookup_results, strict=True))

    kept: list[dict[str, Any]] = []
    for i, flag in enumerate(flags):
        if i not in results_by_pos:
            # Non-absence flag or absence flag without task_id — pass through.
            kept.append(flag)
            continue

        result = results_by_pos[i]
        flag_type = flag.get('flag_type')
        task_id = flag.get('task_id')
        if confirm_task_absent(result):
            kept.append(flag)
        else:
            reason = 'present' if isinstance(result, dict) and 'error' not in result else 'inconclusive'
            logger.info(
                'reconciliation.false_absence_flag_dropped task_id=%s flag_type=%s reason=%s',
                task_id, flag_type, reason,
            )
            # drop: task is present or result is inconclusive

    return kept


def confirm_task_absent(get_task_result: object) -> bool:
    """Fail-closed classifier: True ONLY when get_task POSITIVELY confirms absence.

    Recognises the not-found signal produced by the SQLite task backend /
    get_task MCP wrapper: a dict where **both** of the following hold:

    * ``error_type`` is ``'TaskmasterError'`` or ``'TaskNotFoundError'`` —
      tightens the match to the structured backend error class(es) rather
      than relying on a phrase alone. ``TaskNotFoundError`` is the more
      specific ``TaskmasterError`` subclass that ``get_task`` raises on a
      definitive zero-row absence (task-2521); ``TaskmasterError`` itself is
      kept for backward compatibility with any caller still surfacing the
      base type (e.g. an older MCP wrapper).
    * The ``error`` string contains 'No tasks found for ID(s)' (case-insensitive).

    Requiring the structured ``error_type`` reduces the risk of misclassifying
    an unrelated backend message that happens to embed the not-found phrase,
    while still matching the MCP-wrapper ``{error, error_type}`` dict and the
    normalised ``{'error': str(exc), 'error_type': type(exc).__name__}`` dict
    produced by filter_false_absence_flags for raised TaskmasterErrors (base
    or the TaskNotFoundError subclass).

    All other inputs — a valid task record, a generic/inconclusive error, None,
    an empty dict, or a non-dict value — return False (fail-closed).  The
    fail-closed contract is intentional: delete_memory is irreversible, so an
    inconclusive lookup must block deletion exactly like a present task.

    Args:
        get_task_result: The raw value returned by taskmaster.get_task() (or
            mcp__fused-memory__get_task).  Expected to be either a task dict
            (present) or an error dict (absent / inconclusive).

    Returns:
        True if and only if the result is a dict whose ``error_type`` is
        ``'TaskmasterError'`` or ``'TaskNotFoundError'`` and whose ``error``
        string contains the canonical not-found phrase.  False in all other
        cases.
    """
    if not isinstance(get_task_result, dict):
        return False
    error = get_task_result.get('error')
    if not isinstance(error, str):
        return False
    error_type = get_task_result.get('error_type', '')
    return error_type in {'TaskmasterError', 'TaskNotFoundError'} and _NOT_FOUND_PHRASE in error.lower()
