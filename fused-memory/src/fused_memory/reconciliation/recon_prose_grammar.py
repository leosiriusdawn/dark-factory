"""The lexical grammar for recon-authored prose: count snapshots, temporal, batch-plan
and proposed-resolution framing, the task-reference grammar, status and completion
markers, clause boundaries, and live-task-status framing.

It imports only the standard library.
"""

from __future__ import annotations

import re

# --------------------------------------------------------------------------- #
# Count-snapshot detection
# --------------------------------------------------------------------------- #

# Matches lines containing >=2 occurrences of `\d+ <status>` on a single line,
# separated by at least one ',' or '/' delimiter.
# Non-DOTALL so the two tokens cannot span a newline.
# The delimiter requirement distinguishes count-snapshot lines (e.g. '1505 done / 148 cancelled',
# '3355 done, 290 cancelled') from incidental two-token sentences that lack delimiters
# (e.g. '2 review comments and 3 pending follow-ups').
COUNT_SNAPSHOT_RE: re.Pattern[str] = re.compile(
    r'\b\d+\s+(?:done|cancell?ed|pending|in[-_ ]?progress|blocked|deferred|review|total|merge[-_ ]?deferred)\b'
    r'[^,/\n]*[,/][^,/\n]*'
    r'\b\d+\s+(?:done|cancell?ed|pending|in[-_ ]?progress|blocked|deferred|review|total|merge[-_ ]?deferred)\b',
    re.IGNORECASE,
)


def is_count_snapshot(text: str) -> bool:
    """Return True when text contains a count-snapshot pattern (>=2 digit+status tokens)."""
    return bool(COUNT_SNAPSHOT_RE.search(text))


def strip_snapshot_lines(text: str) -> tuple[str, int]:
    """Remove count-snapshot lines from text.

    Splits on newline, drops lines where is_count_snapshot is True, rejoins,
    and returns (filtered_text, num_dropped).
    """
    lines = text.split('\n')
    kept = [line for line in lines if not is_count_snapshot(line)]
    dropped = len(lines) - len(kept)
    return '\n'.join(kept), dropped


# --------------------------------------------------------------------------- #
# Mixed temporal-framing detection (task 1950)
# --------------------------------------------------------------------------- #

# Recon-stage temporal_facts writes must describe resulting state only. A
# single write that mixes PRIOR/superseded-state framing ("was X", "previously
# used Y") with RESULTING/current-state framing ("now overlays Z") causes
# Graphiti's extraction pipeline to atomize the content into multiple
# co-current edges — one for the stale fragment, one for the accurate
# fragment — which are then self-contradictory (incident: episode 8e2cec60,
# edges 8fb94dc2 stale + 5d080132 accurate).
#
# Detection is deterministic lexical matching (word-boundary alternation over
# a fixed marker list), mirroring is_count_snapshot above and
# fused-memory/src/fused_memory/reconciliation/task_filter.py::detect_task_dump_contamination
# rather than semantic/LLM classification: no fragile thresholds, fully
# unit-testable. This may
# occasionally false-positive on prose that combines both marker classes
# without describing an actual state transition; the impact is bounded — a
# rejected recon write is simply rephrased and retried, the same tolerance
# documented for the sibling detectors in this module.
#
# Requiring BOTH marker classes to co-occur keeps well-formed resulting-
# state-only writes (no prior marker) and single-marker facts (only 'now' or
# only 'was', with no paired transition) passing — i.e. the detector fails
# open on under-firing by design.
PRIOR_STATE_RE: re.Pattern[str] = re.compile(
    r'\b(?:was|were|previously|formerly|originally|used to|no longer|had been|'
    r'prior to|deprecated|stale)\b',
    re.IGNORECASE,
)

RESULTING_STATE_RE: re.Pattern[str] = re.compile(
    r'\b(?:now|currently|after the fix|updated to|changed to|switched to|'
    r'migrated to|resulting)\b',
    re.IGNORECASE,
)


def is_mixed_temporal_framing(text: str) -> bool:
    """Return True when text co-mentions a PRIOR/superseded-state marker AND a
    RESULTING/current-state marker — the "was X, now Y" transition-prose shape
    that causes Graphiti extraction to emit self-contradictory co-current edges.
    """
    return bool(PRIOR_STATE_RE.search(text)) and bool(RESULTING_STATE_RE.search(text))


# --------------------------------------------------------------------------- #
# Batch-plan framing detection (task 2022)
# --------------------------------------------------------------------------- #
#
# A batch-queue / decompose-and-queue plan episode (e.g. "Merge-queue
# modularization and invariant-enforcement batch were queued together as df
# 1985-2002", incident episode 128442e1) describes multiple tasks as queued
# together as a unit. When such an episode is ingested via add_episode
# without temporal_context='planning', Graphiti extracts its many completion
# edges as ordinary factual edges — polluting default search even though most
# of the batch is still undone. This detector is the ingest-time signal used
# to auto-upgrade temporal_context to 'planning' for exactly this shape.
#
# Detection is deterministic lexical matching (word-boundary alternation over
# a fixed marker list plus a numeric range/enumeration check), mirroring
# is_count_snapshot and is_mixed_temporal_framing above rather than
# semantic/LLM classification: no fragile thresholds, fully unit-testable.
# This may occasionally false-positive on prose that combines a batch/queue
# marker with an unrelated multi-task enumeration; the impact is bounded — a
# mis-tagged episode is merely hidden from default search (recoverable via
# include_planned=True, and promoted to factual once a related task is marked
# done), the same tolerance documented for the sibling detectors in this
# module.
#
# Requiring BOTH marker classes to co-occur keeps ordinary single-task facts
# (no enumeration) and prose that merely contains a number range (no batch/
# queue marker) passing — i.e. the detector fails open on under-firing by
# design, matching the sibling detectors' philosophy.
BATCH_PLAN_ACTION_RE: re.Pattern[str] = re.compile(
    r'\b(?:queued|queue|queueing|decomposed|decompose|batch|batched)\b',
    re.IGNORECASE,
)

# Two-number range like '1985-2002' or '1985 to 2002'. Requires each side to
# have >=2 digits so short incidental numbers (e.g. '1-2 days') don't count.
TASK_ID_RANGE_RE: re.Pattern[str] = re.compile(
    r'\b\d{2,}\s*(?:[-–—]|\bto\b)\s*\d{2,}\b',
    re.IGNORECASE,
)

# Individual multi-digit id tokens, used to detect an enumeration of >=3
# distinct task-id-shaped numbers (e.g. 'tasks 1985, 1986, 1987').
TASK_ID_TOKEN_RE: re.Pattern[str] = re.compile(r'\b\d{2,}\b')


def is_batch_plan_framing(text: str) -> bool:
    """Return True when text co-mentions a batch-queue/decompose marker AND a
    multi-task enumeration — a task-id range like '1985-2002' OR an
    enumeration of >=3 task-id tokens — the batch-queue / decompose-and-queue
    plan-episode shape that must be auto-tagged temporal_context='planning'
    at ingest (see is_batch_plan_framing module docstring above).
    """
    if not BATCH_PLAN_ACTION_RE.search(text):
        return False
    if TASK_ID_RANGE_RE.search(text):
        return True
    return len(TASK_ID_TOKEN_RE.findall(text)) >= 3


# Degenerate-input guard for extract_batch_plan_task_ids: a mis-detected or
# malformed range (e.g. '10000000-99999999') would otherwise materialize a
# multi-million-element set on the reconciliation promotion hot path (task
# 2033). Real task-id batches span tens of ids, so this cap is comfortably
# above any legitimate batch; a range wider than the cap contributes only its
# two endpoints instead of the full inclusive span.
_MAX_BATCH_RANGE_SPAN = 1000


def extract_batch_plan_task_ids(text: str) -> set[int]:
    """Extract the concrete set of enumerated task ids from batch-plan text.

    Reuses the same TASK_ID_RANGE_RE / TASK_ID_TOKEN_RE regexes that
    is_batch_plan_framing uses to detect the batch-plan shape, so extraction
    and detection stay in lockstep. Intended to be called only after
    is_batch_plan_framing(text) has already returned True for the same text
    (task 2033's promotion-time gate: a batch-plan episode is withheld from
    promotion while any id in this set is still active).

    For each task-id range match (e.g. '1985-2002' or '1985 to 2002'), the
    two endpoints are expanded to the full inclusive set of ids — UNLESS the
    span exceeds _MAX_BATCH_RANGE_SPAN, in which case only the two endpoints
    are added (see _MAX_BATCH_RANGE_SPAN docstring above). Every standalone
    multi-digit token in the text (including ones inside a matched range) is
    also added. Returns the union of both passes.

    Pure: no I/O, no side effects.
    """
    ids: set[int] = set()

    for match in TASK_ID_RANGE_RE.finditer(text):
        lo_str, hi_str = TASK_ID_TOKEN_RE.findall(match.group(0))[:2]
        lo, hi = int(lo_str), int(hi_str)
        if lo > hi:
            lo, hi = hi, lo
        if hi - lo <= _MAX_BATCH_RANGE_SPAN:
            ids.update(range(lo, hi + 1))
        else:
            ids.update({lo, hi})

    for token in TASK_ID_TOKEN_RE.findall(text):
        ids.add(int(token))

    return ids


# --------------------------------------------------------------------------- #
# Task-reference grammar, terminal-outcome markers and clause boundaries
# --------------------------------------------------------------------------- #
#
# TASK_REF_RE anchors on an explicit task reference ('task N'/'df N'/'#N'/
# 'task/N'), never bare digits, so dates, commit hashes and ports are not read
# as task ids. TERMINAL_OUTCOME_RE leaves out bare 'closed'/'resolved'/
# 'finished': they describe non-task things just as often (an office closed, a
# disagreement resolved, a meeting finished), and no cheap phrase-level
# qualifier reliably disambiguates them.
#
# REFERENCE GRAMMAR (task 3403). The separator between the anchor and the digits
# is '\s*[#/]?\s*', so the grammar admits 'task 94', 'df 94', '#94', 'task #94',
# 'task # 94' AND the slash form 'task/94' — the orchestrator's own branch-name
# convention, the spelling that appears in every merge commit subject ('Merge
# task/3698 into main') and throughout recon prose about branches and worktrees.
# Until the slash was admitted that entire spelling was invisible to every
# consumer of this regex; it was the second half of the task-3403 defect (probe
# memory 80d3f4c9-c334-490e-ab14-443b8aebb5c1). Prior art for the same reference
# form, with the same anchoring discipline, is audit_found_on_main_provenance.py.
#
# '[#/]' is deliberately a CHARACTER CLASS, not a second alternation arm with a
# group of its own: TASK_REF_RE.groups must stay 1. Consumers call int(m) over
# TASK_REF_RE.findall(clause) — a second group makes findall return tuples, and
# that raises — and stale_priority_override_edge_sweep reads .group(1).
#
# The anchors stay '\btask\b' / '\bdf\b' — NOT 'task\w*', and the '/' is not
# folded into the anchor. That is what keeps 'get_task', 'task_knowledge_sync'
# and the PLURAL path segment in '.worktrees/tasks/94/plan.json' from reading as
# references; audit_duplicate_memories' untasked-snapshot accounting depends on
# it. The trailing '\b' on the digit group is what stops 'task/339' being read
# out of 'task/3399'.
#
# The bare '#' arm refuses a '#' preceded by a foreign-number cue word ('PR
# #4521', 'issue #123', 'MR #7') and a '#' attached to a word or path
# ('PR#4521', 'owner/repo#12', 'dark_factory#2748'), task 4853. A PR, issue or
# GitHub number is never a task id, and 'project#N' belongs to consumers that
# know the project registry. Python lookbehinds must be fixed-width, so one is
# generated per cue in _FOREIGN_NUMBER_CUES and per cue-to-'#' gap in
# _FOREIGN_CUE_GAPS ('PR #1', 'PR  #1', 'issue:#1', 'issue: #1'); the leading
# (?=#) keeps them from running at positions that hold no '#'. Residuals: a
# wider gap ('PR   #1', 'PRs:  #1', 'PR (#1)'), and in a coordinated list ('PRs
# #1 and #2') only the first number is excluded.
_FOREIGN_NUMBER_CUES: tuple[str, ...] = (
    'pr', 'prs', 'pull', 'request', 'issue', 'issues', 'gh', 'mr',
)
_FOREIGN_CUE_GAPS: tuple[str, ...] = (r'\s', r'\s\s', ':', r':\s')
TASK_REF_RE: re.Pattern[str] = re.compile(
    r'(?:\btask\b|\bdf\b|(?=#)(?<![\w/])'
    + ''.join(
        rf'(?<!\b{cue}{gap})'
        for cue in _FOREIGN_NUMBER_CUES
        for gap in _FOREIGN_CUE_GAPS
    )
    + r'#)\s*[#/]?\s*(\d+)\b',
    re.IGNORECASE,
)

# Out-of-module importer: reconciliation/stale_gate_citation_guard.py
# (retrospective cue after a gate-citation id list).
TERMINAL_OUTCOME_RE: re.Pattern[str] = re.compile(
    r'\b(?:merged|landed|merge\s+commit|done|cancell?ed|completed|shipped)\b',
    re.IGNORECASE,
)

# Negation guard: a negated terminal outcome ("not yet merged", "hasn't landed")
# is a consistent NON-terminal statement, not a contradiction. Spans matching
# this are stripped from a clause before running TERMINAL_OUTCOME_RE against it,
# so a task described only as "not yet merged" isn't mis-tagged terminal.
# The second alternative is a terminal verb whose object is 'nothing' ("has
# landed nothing"), the same denial with the negation after the verb.
NEGATED_TERMINAL_RE: re.Pattern[str] = re.compile(
    r"\b(?:not|never|hasn't|has\s+not|yet\s+to\s+be)\s+(?:yet\s+|been\s+)*"
    r'(?:merged|landed|done|cancell?ed|completed|shipped)\b'
    r'|\b(?:merged|landed|done|cancell?ed|completed|shipped)\s+nothing\b',
    re.IGNORECASE,
)

# Rationale: docs/recon-prose-grammar.md §"WIDE_CLAUSE_BOUNDARY_RE".
WIDE_CLAUSE_BOUNDARY_RE: re.Pattern[str] = re.compile(r'\.(?!\w)|[;\n!?]')

# Rationale: docs/recon-prose-grammar.md §"STRICT_CLAUSE_BOUNDARY_RE".
STRICT_CLAUSE_BOUNDARY_RE: re.Pattern[str] = re.compile(r'[.;\n!?]')


# --------------------------------------------------------------------------- #
# Live task-status current-fact framing detection (task 2628)
# --------------------------------------------------------------------------- #
#
# Stage-1 reify finding 82c8a42a flagged a recurring anti-pattern: recon-stage
# writes (decisions_and_rationale / observations_and_summaries, and their
# entities_and_relations / temporal_facts siblings) frame a point-in-time
# snapshot of LIVE task-table fields (status=, claimant_run_id=, heartbeat_at=,
# pid=) — or a clear paraphrase ("is actively driven by", "confirmed
# LIVE/in-progress") — as a STANDING/current fact rather than a timestamped
# point-in-time check. These go stale within hours (2026-07-14 instances:
# task 5207 / Graphiti episode 2df7dda7, edges 3b56747d + 124a6d36 since
# invalidated; task 5208 / mem0 memory bc2126d4-bf07-47aa-9ea0-f8a3bf706222).
#
# This detector no longer gates any write: a write naming a task now gets that
# task's live status back in the reply (plans/live-task-facts-at-recall-prd.md).
# It survives as a report-only classifier for the corpus audits
# (scripts/audit_duplicate_memories.py, scripts/memory_eval_staleness_sweep.py).
#
# Detection is deterministic lexical matching (word-boundary alternation over
# fixed marker lists), not semantic/LLM classification: no fragile thresholds,
# fully unit-testable. It may occasionally false-positive on prose that
# coincidentally uses one of the paraphrase markers without describing task
# liveness at all; a report-only consumer tolerates that.
#
# The task's own prescribed durable form ("a liveness/status check was
# performed at <timestamp> and reported <value>") necessarily still mentions
# the live field/value, so a naive field-token match would wrongly block the
# correct form. POINT_IN_TIME_CHECK_RE is the exemption: it recognizes the
# timestamped point-in-time-check framing — a "liveness/status/live check"
# noun phrase co-occurring anywhere in the text with a check
# verb/"as of" (order-independent, via lookahead), or a check verb or "as
# of" immediately followed by a digit (a date/timestamp token, e.g.
# "at 2026-07-14..." or "as of 2026-07-14..."). The digit lookahead is
# required on these two bare/standalone alternatives so a vague "as of the
# latest run" or "checked at some point" cannot exempt genuine current-fact
# framing merely by containing the words "as of" / "<verb> at" with no
# actual timestamp attached — that would make the guard trivially
# bypassable. Requiring LIVE_TASK_STATUS_RE to match AND
# POINT_IN_TIME_CHECK_RE to NOT match mirrors is_mixed_temporal_framing's
# two-marker requirement, and the exemption is intentionally generous: a broad
# exemption only widens under-firing, while a narrow one would over-fire on the
# very durable form the task prescribes.
LIVE_TASK_STATUS_RE: re.Pattern[str] = re.compile(
    r'\b(?:status|claimant_run_id|heartbeat_at|pid)\s*=|'
    r'\bactively\s+driven\s+by\b|'
    r'\bconfirmed\s+(?:live|in[-\s]?progress)\b|'
    r'\bcurrently\s+(?:live|in[-\s]?progress|claimed|running)\b',
    re.IGNORECASE,
)

POINT_IN_TIME_CHECK_RE: re.Pattern[str] = re.compile(
    r'(?=.*\b(?:liveness|status|live)\s+check\b)'
    r'(?=.*\b(?:performed|ran|checked|verified|observed|reported|recorded|sampled|as\s+of)\b)|'
    r'\b(?:performed|checked|verified|observed|reported|recorded|sampled)\s+at\s+(?=\d)|'
    r'\bas\s+of\s+(?=\d)',
    re.IGNORECASE | re.DOTALL,
)


def frames_live_task_status_as_current_fact(text: str) -> bool:
    """Return True when `text` frames a LIVE task-table field/value (status=,
    claimant_run_id=, heartbeat_at=, pid=, or a paraphrase like "actively
    driven by" / "confirmed LIVE") as a standing/current fact rather than a
    timestamped point-in-time check.

    Fails open on under-firing: only fires on a clear live-status marker with
    no point-in-time-check exemption present — see module comment above.
    """
    return bool(LIVE_TASK_STATUS_RE.search(text)) and not POINT_IN_TIME_CHECK_RE.search(text)


# --------------------------------------------------------------------------- #
# Future/aspirational framing (task 2824)
# --------------------------------------------------------------------------- #
#
# Future/aspirational framing exemption: a completion word governed by a
# forward-looking modal ("will land", "planned to resolve", "intended to
# enforce", "going to be merged") describes work that has NOT completed. The
# span deliberately extends THROUGH the governed completion verb so stripping
# it removes the completion evidence — mirroring how NEGATED_TERMINAL_RE
# swallows its own terminal verb. The intervening run is a bounded ({0,3})
# CLOSED filler vocabulary (not arbitrary \w+) so the modal->verb bridge can't
# run away and over-strip a genuine completion clause elsewhere in the text.
FUTURE_ASPIRATIONAL_RE: re.Pattern[str] = re.compile(
    r'\b(?:will|going\s+to|plans?\s+to|planned\s+to|intends?\s+to|intended\s+to|'
    r'aims?\s+to|meant\s+to|hopes?\s+to|expects?\s+to|scheduled\s+to|slated\s+to|'
    r'supposed\s+to|needs?\s+to|to\s+be|should|would|shall)\b'
    r'(?:\s+(?:be|been|get|soon|also|now|already|just|then|finally|'
    r'eventually|not|yet|still)){0,3}'
    r'\s+(?:land(?:ed|s|ing)?|merg(?:ed|es?|ing)|resolv(?:ed|es?|ing)|'
    r'complet(?:ed|es?|ing)|fix(?:ed|es|ing)?|ship(?:ped|s|ping)?|'
    r'enforc(?:ed|es?|ing)|done|close[ds]?|closing)\b',
    re.IGNORECASE,
)


# --------------------------------------------------------------------------- #
# Proposed/conditional resolution-option framing detection (task 2447)
# --------------------------------------------------------------------------- #
#
# A task description's "RESOLUTION OPTIONS (architect call — pick one, land
# as a RED/GREEN pair): (a) ..." section describes proposed/imperative fix
# prose, not verified current-state behavior. When such a description is
# ingested via add_episode without temporal_context='planning' (episode
# 7882dcdc, causation_id 3427792c-4ab5-4893-b52e-82bbbe576a1d, sourced from
# task 2444's description), Graphiti's extraction pipeline atomizes an
# unchosen proposed option into an unqualified present-tense edge (e.g.
# "entry.verify_task is awaited before the registry transition to FINALIZING
# occurs") that contradicts verified current code. This detector is the
# ingest-time signal used to auto-upgrade temporal_context to 'planning' for
# exactly this shape (sibling to is_batch_plan_framing above, task 2022).
#
# Detection is deterministic lexical matching (word-boundary alternation over
# a fixed set of STRUCTURALLY SPECIFIC, multi-word anchor phrases), mirroring
# is_batch_plan_framing and the other detectors in this module rather than
# semantic/LLM classification: no fragile thresholds, fully unit-testable.
# This may occasionally false-positive on prose that coincidentally contains
# one of the anchor phrases without actually proposing a resolution; the
# impact is bounded — a mis-tagged episode is merely hidden from default
# search (recoverable via include_planned=True), the same tolerance
# documented for the sibling detectors in this module.
#
# Deliberately does NOT fire on bare modal verbs (should/would/could/propose)
# in isolation — those are ubiquitous in legitimate current-state facts
# ("X should fire after the await" can describe verified behavior) and a
# bare-modal detector would massively over-fire, hiding large amounts of real
# fact. This mirrors task 2276's documented decision to drop generic markers
# ('closed'/'resolved') that "describe non-task things just as often." The
# real incident text matches on "resolution options" AND "architect call".
#
# NOTE (amendment, reviewer_comprehensive precision finding, task 2447): a
# bare "resolution options" was the weakest anchor here — add_episode applies
# this detector to ALL ingested content, not just task descriptions, so the
# unqualified substring would also auto-tag unrelated current-state prose
# like "We evaluated the display resolution options" or "the merge-conflict
# resolution options were reviewed" as planning. Every real task-description
# incident shape pairs "resolution options" with an "architect call" / "pick
# one" structural cue in the same text (see the incident text and fixtures
# below), so the bare substring is replaced with a whole-text lookahead
# conjunction requiring that co-occurrence (same technique POINT_IN_TIME_CHECK_RE
# above already uses) instead of firing on the substring alone. "architect
# call" and "pick one" remain load-bearing anchors and continue to fire on
# their own. As with every detector in this module, a residual false
# positive is bounded and recoverable via include_planned=True.
#
# The "architect call" anchor's apostrophe is a character class (['’])
# rather than a bare ASCII "'" so it matches both the straight apostrophe and
# the Unicode right single quote (U+2019) LLM-generated prose commonly emits
# for possessives ("architect's call" / "architect’s call").
PROPOSED_RESOLUTION_ANCHOR_RE: re.Pattern[str] = re.compile(
    r"(?=.*\bresolution\s+options?\b)(?=.*(?:\barchitect(?:['’]s)?\s+call\b|\bpick\s+one\b))|"
    r"architect(?:['’]s)?\s+call|"
    r'proposed\s+(?:fix|resolution|approach|change|option|design)|'
    r'candidate\s+(?:fix|resolution|approach)(?:es)?|'
    r'not[-\s]yet[-\s]implemented',
    re.IGNORECASE,
)


def is_proposed_resolution_framing(text: str) -> bool:
    """Return True when text frames a proposed/conditional resolution option
    (e.g. "RESOLUTION OPTIONS (architect call ...)", "Proposed fix: ...",
    "candidate fixes") rather than verified current-state fact — the
    ingest-time shape that must be auto-tagged temporal_context='planning'
    (see module comment above).
    """
    return bool(PROPOSED_RESOLUTION_ANCHOR_RE.search(text))
