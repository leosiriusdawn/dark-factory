"""Drops a never-tracked systemic_pattern finding once a filed, non-cancelled task's text already covers it."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

from fused_memory.reconciliation.flag_identity import FlagTypeFamily
from fused_memory.reconciliation.tracked_task_terms import (
    NON_CANCELLED_TASK_STATUSES,
    CoverageMatch,
    asserts_never_tracked,
    extract_tracked_task_terms,
    match_extracted_tracked_tasks,
    significant_terms,
)

logger = logging.getLogger(__name__)


# --------------------------------------------------------------------------- #
# Already-tracked systemic-pattern guard (task-2416)
# --------------------------------------------------------------------------- #


def _match_already_tracked_candidates(
    project_ids: list[str],
    project_task_lists: list[list[Any] | None],
    candidate_terms: list[set[str]],
    min_key_terms: int,
    match_coverage: float,
    min_task_term_precision: float,
) -> dict[int, CoverageMatch]:
    """Return ``{candidate index -> best covering task}`` for the drops to make.

    The whole CPU-bound half of :func:`filter_already_tracked_systemic_patterns`
    — key-term extraction over every fetched task's title+description, then the
    O(candidates x tasks) set-intersection sweep — as ONE pure, synchronous
    function the caller hands to :func:`asyncio.to_thread` (task 4381
    amendment), because run inline it stalls the whole reconciliation event
    loop for seconds on any cycle that has a never-tracked candidate.

    Since task 4864 this is a thin composition of
    :func:`extract_tracked_task_terms` and
    :func:`match_extracted_tracked_tasks` — behaviour identical, but the two
    halves are separately callable so ``flag_dedup.py::dedup_flags``' discovery path can
    memoise the expensive extraction across a batch instead of repeating it per
    flag.  Those two docstrings carry the measurements and the full semantics.

    *project_task_lists* is positionally aligned with *project_ids*; a ``None``
    entry means that project's lookup FAILED and is skipped (its tasks cannot
    contribute evidence).

    Pure, sync, no I/O, no logging — never raises.
    """
    tracked = [
        entry
        for per_project in extract_tracked_task_terms(
            project_ids, project_task_lists,
        )
        if per_project is not None
        for entry in per_project
    ]
    return match_extracted_tracked_tasks(
        tracked,
        candidate_terms,
        min_key_terms,
        match_coverage,
        min_task_term_precision,
    )


#: The ``flag_type`` spellings of a systemic-pattern finding.  The filter drops
#: one only after a tracked task's text is found to cover it, so respellings
#: are admitted as members.
SYSTEMIC_PATTERN_FAMILY = FlagTypeFamily(
    name='systemic_pattern',
    spellings=frozenset({'systemic_pattern'}),
    drift_tokens=frozenset({'systemic'}),
)


def _is_systemic_pattern_candidate(flag: dict[str, Any]) -> bool:
    """Return True iff *flag* is a never-tracked systemic_pattern candidate.

    A flag qualifies iff its ``category`` is ``'systemic_pattern'`` OR
    :data:`SYSTEMIC_PATTERN_FAMILY` matches its ``flag_type`` (LLM-authored
    flags may carry the finding kind under either field — checking both is
    robust to shaping/naming drift) AND its ``description`` asserts
    never-tracked language per :func:`asserts_never_tracked`.

    Pure, sync, no I/O.
    """
    if not (
        flag.get('category') == 'systemic_pattern'
        or SYSTEMIC_PATTERN_FAMILY.matches(flag.get('flag_type'))
    ):
        return False
    return asserts_never_tracked(flag.get('description') or '')


async def filter_already_tracked_systemic_patterns(
    taskmaster: Any,
    known_projects: Mapping[str, str] | None,
    flags: list[dict[str, Any]],
    *,
    min_key_terms: int = 4,
    match_coverage: float = 0.75,
    min_task_term_precision: float = 0.2,
) -> list[dict[str, Any]]:
    """Drop systemic_pattern 'never tracked' findings already covered by a filed task.

    Hardens against the e61b38f9/1938 false-positive incident: Stage 1 asserted
    an idea ("diff project_status_correction cache vs live get_statuses every
    cycle") was never converted to a tracked task, despite dark_factory task
    1938 (done, merged 2026-07-01) already implementing it — the false finding
    spawned duplicate dark_factory task 2412.

    A flag is a CANDIDATE iff :func:`_is_systemic_pattern_candidate` returns
    True for it.  Non-candidate flags always pass through unchanged, and when
    there are ZERO candidates in the batch this returns immediately WITHOUT
    issuing any ``get_tasks`` call at all.

    A candidate whose :func:`significant_terms` count is below
    ``min_key_terms`` is KEPT unconditionally, with no match attempted —
    too few distinctive terms to trust a coverage match.  Otherwise, fetches
    each known project's non-cancelled tasks ONCE via ``taskmaster.get_tasks(
    project_root, statuses=NON_CANCELLED_TASK_STATUSES)`` and precomputes
    each task's key terms from ``title`` + ``description``
    (:func:`significant_terms`).  A candidate is DROPPED iff some tracked
    task's key terms cover at least ``match_coverage`` (fraction) of the
    candidate's own key terms (extracted from its ``description``):
    ``|finding_terms ∩ task_terms| / |finding_terms|``, AND that same task's
    own terms are not so broad that the overlap is incidental —
    ``|finding_terms ∩ task_terms| / |task_terms|`` must also be at least
    ``min_task_term_precision`` (default 0.2).  This precision floor guards
    against a verbose, unrelated task whose large title+description happens
    to sweep up most of a narrow finding's key terms by coincidence
    (reviewer_comprehensive, task 2416 amendment pass): such a task's own
    term set is large relative to the overlap, so its precision is low even
    when its coverage of the finding clears ``match_coverage``. Both
    thresholds are evaluated per tracked task and maximised (by coverage)
    over all *qualifying* tasks.  Order-preserving: surviving flags keep
    their original relative order.

    **"Filed and not cancelled", NOT done-only (task 4381).**  This
    SUPERSEDES task 2416's original ``statuses=['done']`` pin and its
    "task 2412 cannot self-suppress its own duplicate finding" rationale.
    Under Leo's 2026-08-17 ruling (esc-3841-1) a task that has merely been
    FILED — pending, blocked, in-progress, review, deferred, infra-hold,
    merge-deferred or done — now DOES suppress, because the finding's own
    complaint is literally that no task was filed; answering it with "one is
    filed but has not landed yet" is a correct answer.  The accepted
    consequence, stated rather than discovered later: a finding that itself
    spawned a still-pending task now self-suppresses on the next cycle.  The
    live repro was exactly this shape — dark_factory 3833/3839 were
    blocked/pending, which is why the observed flag survived the done-only
    filter.  ``cancelled`` is the one excluded status: a cancelled task means
    the work was explicitly abandoned, so letting it suppress would silence
    the complaint forever.  The vocabulary is DERIVED from
    :data:`NON_CANCELLED_TASK_STATUSES` (itself derived from
    ``shared.task_statuses.TaskStatus``), and a task whose ``status`` is
    ``'cancelled'`` is ALSO skipped client-side, so a backend that ignores
    the ``statuses`` kwarg still cannot cause a false suppression.

    **All known projects are queried** — unlike ``flag_dedup.py::dedup_flags``'
    cross-project fix-task gate, which is deliberately FOREIGN-project-only.
    The distinction matters: that gate matches on cited-task IDENTITY, where
    a finding's own subject task is routinely its own first citation, so a
    same-project match would make every such flag self-suppress.  This filter
    matches on TEXT coverage, where a same-project match is genuine evidence
    — the original 1938/2412 incident was entirely intra-dark_factory.

    **Fail-open** in every direction, mirroring
    ``flag_filters/task_state_refutations.py::filter_terminal_metadata_flags``'s drop-only-on-positive-
    confirmation posture (losing a genuine systemic-pattern signal is worse
    than one extra dedup cycle):

    * A falsy ``taskmaster`` or ``known_projects`` degrades to a no-op
      ``list(flags)`` pass-through with no ``get_tasks`` call — e.g. a
      harness/test that never populates the cross-project routing map.
    * A ``get_tasks`` exception (other than ``asyncio.CancelledError`` /
      ``KeyboardInterrupt`` / ``SystemExit``, which re-raise) is logged and
      that ONE project is skipped; the remaining projects still contribute,
      so a single unreachable backend cannot blind the whole filter.  When
      EVERY project errors the result is KEEP-all, which preserves the
      original single-project contract exactly.
    * A malformed result (not a dict, or missing/None/non-list ``'tasks'``)
      is treated as zero tasks for that project — every candidate survives
      the matching loop with coverage 0.

    A structured ``logger.info('reconciliation.systemic_pattern_already_tracked_dropped',
    ...)`` is emitted per dropped flag with the matched task's owning
    project_id and id plus the finding's key terms, mirroring the sibling
    filters' drop observability.

    Args:
        taskmaster: Object with an async ``get_tasks(project_root, *,
            statuses=[...])`` method, typically ``self.taskmaster`` in
            MemoryConsolidator.
        known_projects: The harness cross-project routing map
            ``{project_id: project_root}`` (``self.known_projects`` on any
            stage), matching ``flag_dedup.py::filter_false_phantom_task_creation_flags``'
            parameter shape.
        flags: List of flag dicts from Stage 1 ``items_flagged``.
        min_key_terms: Minimum distinct key terms a candidate must have
            before a match is even attempted (default 4).
        match_coverage: Minimum key-term coverage fraction required to drop a
            candidate (default 0.75).
        min_task_term_precision: Minimum fraction of a qualifying task's OWN
            key terms that must be part of the overlap (default 0.2) — a
            precision floor that keeps a large, generic task description from
            coincidentally outweighing a narrow finding's coverage match.

    Returns:
        Filtered list with already-tracked systemic_pattern flags removed.
    """
    if not taskmaster or not known_projects:
        # Degrade to a no-op pass-through — mirrors filter_terminal_metadata_flags
        # / filter_false_absence_flags (task 2416 step-8).
        return list(flags)
    SYSTEMIC_PATTERN_FAMILY.log_drift(
        flags, log_event='reconciliation.systemic_pattern_filter_possible_drift',
    )

    candidate_positions: list[int] = []
    candidate_terms: list[set[str]] = []
    for i, flag in enumerate(flags):
        if _is_systemic_pattern_candidate(flag):
            candidate_positions.append(i)
            candidate_terms.append(significant_terms(flag.get('description') or ''))

    if not candidate_positions:
        # No candidates at all — skip the get_tasks fan-out entirely, not just
        # the matching loop below (scope guard, task 2416 step-6).  This guard
        # is what bounds the added cost of querying N projects with 8 statuses
        # instead of 1 project with 1: a batch with no never-tracked
        # systemic_pattern candidate (the common case) issues no I/O at all.
        return list(flags)

    lookup_projects = [
        (project_id, root) for project_id, root in known_projects.items() if root
    ]
    if not lookup_projects:
        return list(flags)

    async def _safe_get_tasks(project_root: str) -> list[Any] | None:
        """Fetch one project's non-cancelled tasks; None iff the lookup FAILED.

        Per-project fail-open (task 4381): one unreachable backend must not
        blind the filter to every other known project.  A malformed-but-
        successful result is normalised to ``[]`` (zero tasks) rather than
        None, so it is not miscounted as an error by the all-projects-failed
        KEEP-all check.
        """
        try:
            result = await taskmaster.get_tasks(
                project_root, statuses=NON_CANCELLED_TASK_STATUSES,
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception as exc:
            # WARN, not info: one project's backend being unreachable degrades
            # this filter's coverage, and the silent-fallthrough gate requires
            # a degraded empty/None return to be audible at WARN+.
            logger.warning(
                'reconciliation.systemic_pattern_already_tracked_get_tasks_error '
                'project_root=%s error=%s',
                project_root, exc,
            )
            return None
        # Tolerate a malformed result (not a dict, or missing/None/non-list
        # 'tasks') — degrades to "zero tasks", so every candidate KEEPS below.
        tasks = result.get('tasks') if isinstance(result, dict) else None
        return list(tasks) if isinstance(tasks, list) else []

    # PLAIN gather (no return_exceptions) — _safe_get_tasks already normalises
    # every failure to None, which is what tests/test_gather_convention_guard.py
    # requires of any gather under src/fused_memory.
    project_results = await asyncio.gather(
        *(_safe_get_tasks(root) for _project_id, root in lookup_projects)
    )

    if all(result is None for result in project_results):
        # EVERY known project errored — fail-open KEEP-all, preserving the
        # single-project KEEP-all-on-error contract this filter shipped with.
        return list(flags)

    # Term extraction + the coverage sweep are pure CPU over every fetched
    # task's title+description across every known project — seconds of blocking
    # work on a big backlog — so they run OFF the event loop (task 4381
    # amendment).  See _match_already_tracked_candidates for the measurements.
    matches = await asyncio.to_thread(
        _match_already_tracked_candidates,
        [project_id for project_id, _root in lookup_projects],
        project_results,
        candidate_terms,
        min_key_terms,
        match_coverage,
        min_task_term_precision,
    )
    # Release every project's task payload now that only the slim term sets
    # inside the matcher were needed — these lists are multi-MB per project.
    del project_results

    drop_positions: set[int] = set()
    for index, match in matches.items():
        drop_positions.add(candidate_positions[index])
        logger.info(
            'reconciliation.systemic_pattern_already_tracked_dropped '
            'matched_project_id=%s matched_task_id=%s coverage=%.2f '
            'finding_terms=%s',
            match.project_id, match.task_id, match.coverage,
            sorted(candidate_terms[index]),
        )

    return [flag for i, flag in enumerate(flags) if i not in drop_positions]
