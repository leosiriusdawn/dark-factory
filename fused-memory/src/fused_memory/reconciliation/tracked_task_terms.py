"""Matches a finding's key terms against the text of already-filed, non-abandoned tasks."""
from __future__ import annotations

import re
from typing import Any, NamedTuple

from shared.task_statuses import TaskStatus

#: Task statuses that mean the work was ABANDONED rather than merely filed
#: (task 4381 amendment).  This is the NAMED SEAM the two
#: cross-project guards share (:func:`extract_tracked_task_terms` and
#: ``flag_dedup.py::_cited_fix_task_live``), and it exists because the semantics being
#: encoded are "this status means the work was FILED and not abandoned" —
#: which a "everything except CANCELLED" derivation gets backwards for any
#: future abandonment-flavoured member (``rejected``, ``wontfix``,
#: ``obsolete``).  Such a status would otherwise SILENTLY gain suppression
#: power over a never-tracked finding, which is exactly the permanent-
#: silencing failure mode the CANCELLED exclusion exists to prevent.  Adding
#: one is now a one-line edit here rather than a behavioural change nobody
#: reviewed.
ABANDONED_TASK_STATUSES: frozenset[TaskStatus] = frozenset({TaskStatus.CANCELLED})

#: The raw string values of :data:`ABANDONED_TASK_STATUSES`, for comparing
#: against a backend-supplied ``status`` string.  (``TaskStatus`` is a
#: ``StrEnum``, so this is equality-compatible with the members themselves;
#: the explicit projection keeps the intent legible at the call site.)
ABANDONED_TASK_STATUS_VALUES: frozenset[str] = frozenset(
    s.value for s in ABANDONED_TASK_STATUSES
)


#: Every task status EXCEPT ``cancelled`` — the "filed and not cancelled"
#: vocabulary ``flag_filters/systemic_pattern.py::filter_already_tracked_systemic_patterns`` queries with,
#: superseding task 2416's original ``statuses=['done']`` pin under Leo's
#: 2026-08-17 ruling (task 4381 / esc-3841-1): a task that has merely been
#: FILED already answers a finding whose complaint is that no task was filed,
#: while a CANCELLED one must never suppress or the complaint is silenced
#: forever.
#:
#: DERIVED from ``shared.task_statuses.TaskStatus`` (the closed status
#: vocabulary) minus the NAMED abandonment set
#: :data:`ABANDONED_TASK_STATUSES`, rather than hardcoded as a literal or
#: spelled as an inline ``is not CANCELLED`` test.  A status added to the
#: vocabulary later is therefore included here automatically, while a future
#: ABANDONMENT status is excluded by a one-line edit at the named seam instead
#: of silently gaining suppression power over never-tracked findings (task 4381
#: amendment).  Sorted for a stable, assertable ordering.
NON_CANCELLED_TASK_STATUSES: list[str] = sorted(
    s.value for s in TaskStatus if s not in ABANDONED_TASK_STATUSES
)


#: Fixed lexicon of phrases that assert an idea/pattern was never converted
#: into a tracked task.  Case-insensitive substring match
#: (:func:`asserts_never_tracked`), mirroring
#: ``flag_filters/count_snapshot.py::_CORRECTION_LANGUAGE_SUBSTRINGS``' fixed-lexicon approach.
#:
#: **Every entry MUST retain a negation token** ('no ', 'never', or 'not ').
#: Because matching is plain case-insensitive substring containment, an
#: entry that drops its negation matches the OPPOSITE claim: e.g. 'fix task
#: has been filed' (no negation) matches 'A fix task has been filed for
#: this recurring finding' — a finding announcing that a task DOES exist —
#: which would let this filter DROP a real, unresolved complaint and
#: silence it permanently. This is why 'has been filed', 'task has been
#: filed' and 'fix task has been filed' are deliberately NOT entries here,
#: even though they would otherwise widen coverage.
#:
#: The seven task-4711 entries below ('no task has been filed' ..
#: 'task has not been filed') were added to reach the "no fix task has
#: been filed" complaint class — the wording of Leo's 2026-08-17 ruling on
#: gate 3841, from the originating know_live flag e3527208 / dark_factory
#: task 598 — which the original five "never .../no tracked task" entries
#: did not match. Two other candidates were considered and deliberately
#: EXCLUDED as over-broad: 'untracked' (matches unrelated findings like
#: 'The git working tree has untracked files ...' — cf. flag_types
#: untracked_process_gap, git_working_tree_missing_operator_decision) and
#: 'no task' (matches 'This flag has no task_id attached, so Stage 2
#: cannot route it.'). See TestNeverTrackedLexiconWidening in
#: tests/reconciliation/test_systemic_pattern.py for the reproduced counterexamples backing both
#: exclusions.
#:
#: task-4711 REVIEW-AMENDMENT narrowing: the entries below are not the
#: literal wording first landed. 'no fix task has been filed' was dropped
#: — it is entirely subsumed by 'no fix task has been' (any text
#: containing the former already contains the latter), so keeping both was
#: dead weight in the frozenset. The bare 'no fix task', 'no follow-up
#: task' and 'not been filed' entries were over-broad generics of exactly
#: the kind excluded above, reproduced as false candidates: 'no fix task'
#: matched 'The flag has no fix task id recorded in metadata.';
#: 'no follow-up task' matched 'No follow-up task ordering is enforced by
#: the scheduler.'; 'not been filed' matched 'The escalation record shows
#: the decision has not been filed yet.' (subject is a decision, not a
#: task). Anchoring each to '...has been'/'task has not been filed'
#: preserves the originating wording (still reachable as a substring)
#: while excluding all three counterexamples. An unhyphenated 'no follow
#: up task has been' variant sits alongside the hyphenated one since
#: matching is plain substring containment with no whitespace/punctuation
#: normalisation.
#:
#: _STOPWORDS is deliberately NOT extended with 'fix' even though it is now
#: boilerplate from the "no fix task has been filed" wrapper: stopwording a
#: term shrinks the denominator of every candidate's coverage computation,
#: which makes the filter strictly LOOSER (more false drops) for every
#: caller of significant_terms, not just this widened class.
_NEVER_TRACKED_PHRASES: frozenset[str] = frozenset({
    'never converted to a tracked task',
    'was never converted to a task',
    'never tracked',
    'never filed as a task',
    'no tracked task',
    # task 4711 additions, re-anchored by the review-amendment pass — see
    # the docstring above for the negation-token invariant and the
    # deliberately excluded/narrowed 'untracked', 'no task', bare 'no fix
    # task', bare 'no follow-up task' and bare 'not been filed'.
    'no task has been filed',
    'no fix task has been',
    'no follow-up task has been',
    'no follow up task has been',
    'no task exists',
    'never been filed',
    'task has not been filed',
})

#: Small English + domain stopword set for significant_terms.  The domain
#: words (e.g. 'never', 'tracked', 'task', 'idea') are deliberately excluded
#: from the key-term set because they are boilerplate from the never-tracked
#: assertion wrapper itself, not part of the distinctive idea a candidate
#: finding is about — keeping them would dilute coverage matching against an
#: unrelated done task that happens to also mention "task".
_STOPWORDS: frozenset[str] = frozenset({
    # Common English stopwords.
    'the', 'a', 'an', 'and', 'or', 'of', 'to', 'in', 'on', 'at', 'for',
    'is', 'are', 'was', 'were', 'be', 'been', 'being', 'this', 'that',
    'these', 'those', 'with', 'as', 'by', 'from', 'it', 'its', 'into',
    'over', 'than', 'then', 'not', 'no', 'but', 'if', 'so', 'do', 'does',
    'has', 'have', 'had', 'will', 'would', 'should', 'could', 'can', 'may',
    'about', 'each', 'every', 'any', 'all', 'more', 'most', 'such', 'via',
    'once', 'again', 'also', 'out', 'up', 'down',
    # Domain / boilerplate words from the never-tracked assertion wrapper.
    'never', 'tracked', 'track', 'task', 'tasks', 'converted', 'convert',
    'idea', 'pattern', 'systemic', 'filed', 'file', 'finding', 'findings',
})

#: Splits on runs of non-alphanumeric characters — underscore and punctuation
#: are both treated as separators so identifier-style terms like
#: 'project_status_correction' or 'get_statuses' split into their component
#: words, which is what lets them overlap with a done task's prose title/
#: description.
_TERM_SPLIT_RE: re.Pattern[str] = re.compile(r'[^a-z0-9]+')


class CoverageMatch(NamedTuple):
    """The best already-tracked task covering one systemic-pattern candidate."""

    project_id: str
    task_id: Any
    coverage: float
    #: The matched task's ``status`` as the bulk listing reported it, or
    #: ``None`` when it carried none (task 4864 amendment).  Read only by the
    #: discovery path's non-``done`` preference — see
    #: :func:`match_extracted_tracked_tasks`' *prefer_non_done*.  Defaulted so
    #: every pre-existing construction of this tuple is unaffected.
    status: str | None = None


class TrackedTask(NamedTuple):
    """One already-filed task, reduced to exactly what coverage matching needs.

    :func:`extract_tracked_task_terms` turns a fetched task dict into one of
    these and drops the dict, so a project's multi-MB payload becomes
    garbage-collectable as soon as its terms are extracted — including when a
    caller RETAINS the result for a whole batch, as ``flag_dedup.py::dedup_flags``'
    discovery memo does.
    """

    project_id: str
    task_id: Any
    status: str | None
    terms: set[str]


def extract_tracked_task_terms(
    project_ids: list[str],
    project_task_lists: list[list[Any] | None],
) -> list[list[TrackedTask] | None]:
    """Extract each task's key terms, per project, aligned with *project_ids*.

    The EXPENSIVE half of coverage matching, split out of
    ``flag_filters/systemic_pattern.py::_match_already_tracked_candidates`` so a caller matching MANY
    candidates against the SAME backlog pays for it once rather than once per
    candidate (task 4864 amendment).  Measured against the live dark_factory
    backlog, term extraction alone is ~0.6s of blocking CPU for ~4.2k tasks /
    ~8MB of description text, multiplied by the number of known projects
    queried; memoising the raw task lists instead of these terms does NOT
    avoid that cost, it only avoids the re-fetch.

    A ``None`` entry in *project_task_lists* means that project's lookup
    FAILED and is preserved as ``None`` in the result, so a caller can still
    distinguish "every project errored" from "every project is empty" after
    the raw lists are gone.  Tasks that are not dicts, that carry an ABANDONED
    status (:data:`ABANDONED_TASK_STATUS_VALUES` — belt-and-braces, since the
    query already excludes them, so that a backend ignoring the ``statuses``
    kwarg still cannot permanently silence a complaint), or whose title +
    description yield no key terms at all cannot match and are dropped here.

    Pure, sync, no I/O, no logging — safe to hand to :func:`asyncio.to_thread`
    — and never raises.
    """
    extracted: list[list[TrackedTask] | None] = []
    for project_id, tasks in zip(project_ids, project_task_lists, strict=True):
        if tasks is None:
            extracted.append(None)
            continue
        tracked: list[TrackedTask] = []
        for task in tasks:
            if not isinstance(task, dict):
                continue
            status = task.get('status')
            if isinstance(status, str) and status in ABANDONED_TASK_STATUS_VALUES:
                continue
            task_terms = significant_terms(
                f"{task.get('title') or ''} {task.get('description') or ''}"
            )
            if not task_terms:
                continue
            tracked.append(TrackedTask(
                project_id,
                task.get('id'),
                status if isinstance(status, str) else None,
                task_terms,
            ))
        extracted.append(tracked)
    return extracted


def match_extracted_tracked_tasks(
    tracked: list[TrackedTask],
    candidate_terms: list[set[str]],
    min_key_terms: int,
    match_coverage: float,
    min_task_term_precision: float,
    *,
    prefer_non_done: bool = False,
) -> dict[int, CoverageMatch]:
    """Return ``{candidate index -> best covering task}`` over pre-extracted *tracked*.

    The CHEAP half of coverage matching: the O(candidates x tasks)
    set-intersection sweep, with no term extraction at all (that is
    :func:`extract_tracked_task_terms`, whose result a batching caller
    memoises).

    A candidate with fewer than *min_key_terms* distinct terms (or none at all,
    which would otherwise divide by zero) is never matched — too little signal
    to trust a coverage match.  A task qualifies only when it covers at least
    *match_coverage* of the candidate's terms AND at least
    *min_task_term_precision* of the task's own terms come from that overlap.

    Among qualifying tasks the highest coverage wins, ties going to the first
    seen.  When *prefer_non_done* is set, a non-``done`` qualifying task
    outranks a ``done`` one REGARDLESS of coverage (task 4864 amendment): the
    discovery path feeds its single match to a gate whose ``done`` branch is
    bounded to ``flag_dedup.py::_MAX_DONE_FIX_TASK_SUPPRESSION_CYCLES`` cycles, so letting
    a marginally-better ``done`` task beat a still-open one would burn that
    ceiling and re-assert the finding — logging "the cited fix task is done yet
    the finding keeps recurring" — while an OPEN fix task for it sits in the
    same backlog.  Off by default, so
    ``flag_filters/systemic_pattern.py::filter_already_tracked_systemic_patterns``, which only asks whether
    the idea is tracked AT ALL, keeps its pure highest-coverage semantics.

    Pure, sync, no I/O, no logging (the caller owns the drop log so it stays on
    the event loop) — never raises.
    """
    def _rank(match: CoverageMatch) -> tuple[int, float]:
        """Sort key ``(open_rank, coverage)``.

        *open_rank* is constant unless *prefer_non_done*, in which case a
        ``done`` task ranks below every non-``done`` one at any coverage.
        """
        open_rank = (
            0 if (prefer_non_done and match.status == TaskStatus.DONE.value) else 1
        )
        return (open_rank, match.coverage)

    matches: dict[int, CoverageMatch] = {}
    for index, finding_terms in enumerate(candidate_terms):
        if not finding_terms or len(finding_terms) < min_key_terms:
            continue
        best: CoverageMatch | None = None
        for entry in tracked:
            overlap = len(finding_terms & entry.terms)
            coverage = overlap / len(finding_terms)
            if coverage < match_coverage:
                continue
            # Precision floor: an overlap that clears match_coverage can still
            # be incidental if the task's own description is large and generic
            # (reviewer_comprehensive, task 2416 amendment) — a qualifying task
            # must also derive a meaningful share of its own terms from the
            # overlap, not just happen to contain it somewhere in a much
            # larger, unrelated body of text.
            if overlap / len(entry.terms) < min_task_term_precision:
                continue
            match = CoverageMatch(
                entry.project_id, entry.task_id, coverage, entry.status,
            )
            if best is None or _rank(match) > _rank(best):
                best = match
        if best is not None:
            matches[index] = best
    return matches


def asserts_never_tracked(text: str) -> bool:
    """Return True iff *text* asserts that an idea/pattern was never tracked as a task.

    Case-insensitive substring match against the fixed lexicon
    :data:`_NEVER_TRACKED_PHRASES`, mirroring ``flag_filters/count_snapshot.py::_has_correction_language``'s
    fixed-lexicon substring approach.

    Pure, sync, no I/O.
    """
    if not text:
        return False
    lowered = text.lower()
    return any(phrase in lowered for phrase in _NEVER_TRACKED_PHRASES)


def significant_terms(text: str) -> set[str]:
    """Extract the distinctive lowercase key terms from *text*.

    Lowercases *text*, splits on runs of non-alphanumeric characters (see
    :data:`_TERM_SPLIT_RE`), then drops stopwords (:data:`_STOPWORDS`) and
    tokens shorter than 3 characters.  Returns a deduped set — callers only
    ever measure set overlap (coverage), never sequence.

    Pure, sync, no I/O.
    """
    if not text:
        return set()
    tokens = _TERM_SPLIT_RE.split(text.lower())
    return {t for t in tokens if len(t) >= 3 and t not in _STOPWORDS}
