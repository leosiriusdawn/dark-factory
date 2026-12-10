"""Drops a finding once one cited task's live text already records every memory id it cites — the core the cluster-growth and recorded-caveat gates share."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from fused_memory.reconciliation.flag_identity import FlagTypeFamily, parse_flag_subject
from fused_memory.reconciliation.flag_shape import collect_str_values
from fused_memory.reconciliation.task_corroboration import safe_get_task_or_none

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Accounted duplicate-cluster-growth guard (task-3476)
# ---------------------------------------------------------------------------

#: The duplicate-cluster-growth finding (task 3476).  ``spellings`` are the two
#: the run-df364849-21e9-4f54-b802-a126a49eba97 / finding-96a14765 incident
#: produced; they are observed samples, not a closed set (``grep -rn
#: cluster_growth fused-memory/`` returned zero hits before task 3476), so the
#: family also admits any unseen spelling carrying both the ``cluster`` and
#: ``growth`` tokens (``'mem0_duplicate_cluster_growth'``,
#: ``'memory_cluster_growth_detected'``).
#:
#: That token arm is deliberately BROADER than the sibling families
#: (``flag_filters/task_state_refutations.py::STALE_METADATA_FAMILY``,
#: ``flag_filters/task_state_refutations.py::STALE_BULK_GET_STATUSES_FAMILY``,
#: ``flag_filters/authorship.py::AUTHORSHIP_SUSPICION_FAMILY``), which match only canonical variants
#: of their spellings and carry no ``unseen_spelling_tokens``.  Over-matching
#: is safe HERE in a way it is not for ``flag_dedup.py::filter_suppressed``, whose family
#: collisions can hide a genuinely-recurring finding for cycles: this family
#: only ever admits a flag to :func:`filter_accounted_cluster_growth_flags`,
#: which DROPS solely after positively confirming that EVERY cited memory UUID
#: is already written into the referenced task's own description body.  A
#: mis-classified flag_type can therefore only ever reclassify a finding that
#: is, by construction, already accounted for -- never silence an unaccounted
#: one.
CLUSTER_GROWTH_FAMILY = FlagTypeFamily(
    name='cluster_growth',
    spellings=frozenset({
        'procedural_knowledge_cluster_growth',
        'duplicate_procedural_knowledge_cluster_growth',
    }),
    drift_tokens=frozenset({'cluster'}),
    unseen_spelling_tokens=frozenset({'cluster', 'growth'}),
)


def _flag_cited_memory_ids(flag: dict[str, Any]) -> list[str]:
    """Return the memory ids *flag* structurally cites, in citation order (task 3476).

    Reads ONLY ``flag['cited_memories'][].memory_id`` -- the schema-required,
    server-verified citation channel (``cli_stage_runner``'s finding schema
    requires ``memory_id`` + ``store``; the ids are re-resolved by
    ``verify_cited_memories``).  Deliberately NOT a UUID regex over the
    finding's free text: Stage-1 prose routinely embeds NON-memory uuids (run
    ids, finding ids, causation ids) that will never appear in the cited
    task's text, so a prose extractor would make the caller's all-present test
    permanently unsatisfiable and the guard a silent no-op.

    Entries whose ``store`` is not ``'mem0'`` are INCLUDED, conservatively: an
    unmatched graph-edge uuid can only fail the all-present test and force a
    KEEP, which is the fail-safe direction.  That holds because the caller
    additionally requires every cited id to be DISCRIMINATING
    (:func:`_is_discriminating_memory_id`) -- shape is NOT validated here,
    since a caller that wants the raw citation list should get the raw list.

    Total over malformed LLM-authored input -- a non-list ``cited_memories``, a
    non-dict entry, or a missing/non-``str``/blank ``memory_id`` is skipped
    rather than raised on.  Results are deduped, keeping first position.

    Pure, sync, no I/O.
    """
    entries = flag.get('cited_memories')
    if not isinstance(entries, list):
        return []
    seen: set[str] = set()
    ids: list[str] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        memory_id = entry.get('memory_id')
        if not isinstance(memory_id, str):
            continue
        memory_id = memory_id.strip()
        if not memory_id or memory_id in seen:
            continue
        seen.add(memory_id)
        ids.append(memory_id)
    return ids


#: A cited memory id confirms a drop only if finding it inside a task body is
#: EVIDENCE of tracking rather than coincidence.  The body test is a
#: case-insensitive substring scan, and ``cited_memories[].memory_id`` reaches
#: this module unvalidated -- ``verify_cited_memories`` never resolves a
#: ``store != 'mem0'`` entry, and KEEPS a citation whose lookup ERRORS, so
#: during a Qdrant outage unverified ids arrive too.  A degenerate id
#: (``'mem0'``, ``'3'``) would then match almost any prose and turn the guard's
#: positive confirmation into the false DROP it exists to exclude.  Mem0 point
#: ids and Graphiti uuids are both UUID-shaped; the length arm keeps the guard
#: working for any other store whose ids are simply long (task 3476 amendment).
_UUID_SHAPED_MEMORY_ID_RE = re.compile(
    r'\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z',
    re.IGNORECASE,
)

#: Inclusive lower bound for the non-UUID arm of
#: :func:`_is_discriminating_memory_id`.  Sixteen hex-ish characters is already
#: far past anything that occurs in a task body by chance, while staying short
#: enough to admit non-UUID store ids.
_MIN_DISCRIMINATING_MEMORY_ID_LEN = 16


def _is_discriminating_memory_id(memory_id: str) -> bool:
    """True iff *memory_id* appearing in a task body is evidence, not coincidence.

    UUID-shaped, or at least :data:`_MIN_DISCRIMINATING_MEMORY_ID_LEN`
    characters long.  See that constant's note for why the guard needs this at
    all.

    Pure, sync, no I/O.
    """
    return (
        _UUID_SHAPED_MEMORY_ID_RE.match(memory_id) is not None
        or len(memory_id) >= _MIN_DISCRIMINATING_MEMORY_ID_LEN
    )


def _accounting_unconfirmable_reason(
    memory_ids: list[str],
    task_ids: list[str],
) -> str | None:
    """Why a flag cannot be confirmed accounted-for in its task's text, or ``None``.

    ``None`` means the flag is a CANDIDATE: it cites something discriminating
    to look for and somewhere to look.  Every other result names a reason the
    guard must simply KEEP the flag, and exists to be LOGGED -- each is a way
    :func:`_drop_flags_accounted_in_task_text` becomes a permanent silent
    no-op that the drift log cannot see, because in all three the ``flag_type``
    matched perfectly well.

    Order matters only for the log's legibility: a flag citing nothing is
    reported as citing nothing rather than as citing nothing discriminating.

    Pure, sync, no I/O.
    """
    if not memory_ids:
        return 'no_cited_memory_ids'
    if not all(_is_discriminating_memory_id(m) for m in memory_ids):
        return 'non_discriminating_memory_id'
    if not task_ids:
        return 'no_resolvable_task_id'
    return None


def _flag_candidate_task_ids(flag: dict[str, Any]) -> list[str]:
    """Return every task id *flag* points at, in resolution order (task 3476).

    Two channels, top-level first, each value decomposed by
    :func:`~fused_memory.reconciliation.flag_identity.parse_flag_subject`:

    1. ``flag['task_id']``.
    2. ``flag['cited_tasks'][].task_id``, non-dict entries skipped.
       ``project_id`` is deliberately NOT filtered on; see
       :func:`filter_accounted_cluster_growth_flags`' docstring.

    Total over malformed LLM-authored input.  Results are deduped ACROSS both
    channels, keeping first position; returns ``[]`` when nothing resolvable
    is present.

    Pure, sync, no I/O.
    """
    raws = [flag.get('task_id')]
    cited_tasks = flag.get('cited_tasks')
    if isinstance(cited_tasks, list):
        raws.extend(entry.get('task_id') for entry in cited_tasks if isinstance(entry, dict))
    return list(dict.fromkeys(tid for raw in raws for tid in parse_flag_subject(raw).components))


@dataclass(frozen=True)
class _TaskTextAccountingGate:
    """One flag family whose findings are moot once their task's live text records them.

    Consumed by :func:`_drop_flags_accounted_in_task_text`.  Each field is one
    way the gates built on it differ: which flags are candidates, which task
    text is read, and the full name of each event the gate logs.
    """

    family: FlagTypeFamily
    task_text: Callable[[dict[str, Any]], str]
    drift_event: str
    unconfirmable_event: str
    get_task_error_event: str
    dropped_event: str


async def _drop_flags_accounted_in_task_text(
    gate: _TaskTextAccountingGate,
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop each *gate* candidate that ONE cited task's live text fully accounts for.

    The shared mechanism of :func:`filter_accounted_cluster_growth_flags` and
    :func:`filter_already_recorded_caveat_flags`; their docstrings own each
    gate's rationale.  A candidate (family match, at least one cited memory id,
    every one discriminating, at least one task id) is DROPPED iff some single
    task's ``gate.task_text`` contains every cited id, case-insensitively.
    Every other outcome KEEPS it.  Each distinct task id is looked up once per
    call, and a batch with no candidates does no I/O.
    """
    if not taskmaster or not project_root:
        # Degrade to a no-op pass-through -- mirrors filter_terminal_metadata_flags
        # / filter_style_only_authorship_flags.  No text is readable, so nothing
        # can be positively confirmed accounted for.
        return list(flags)

    candidate_positions: list[int] = []
    cited_by_pos: dict[int, list[str]] = {}
    task_ids_by_pos: dict[int, list[str]] = {}
    unconfirmable: list[str] = []

    for i, flag in enumerate(flags):
        flag_type = flag.get('flag_type')
        if not gate.family.matches(flag_type):
            continue
        memory_ids = _flag_cited_memory_ids(flag)
        task_ids = _flag_candidate_task_ids(flag)
        reason = _accounting_unconfirmable_reason(memory_ids, task_ids)
        if reason is not None:
            unconfirmable.append(
                f'{reason} flag_type={flag_type} task_id={flag.get("task_id")}'
            )
            continue
        candidate_positions.append(i)
        cited_by_pos[i] = memory_ids
        task_ids_by_pos[i] = task_ids

    gate.family.log_drift(flags, log_event=gate.drift_event)

    # The drift log above sees only ONE of the ways this guard goes silently
    # no-op.  A flag whose flag_type matched perfectly well but that cites
    # nothing usable is invisible to it, and if the family ever settles into
    # putting the UUID only in prose (which this module deliberately refuses to
    # parse) the guard is permanently ineffective with nothing in the logs
    # saying so.  Same aggregate-per-call shape as the drift log.
    if unconfirmable:
        logger.info(
            '%s skipped=%s — flag_type matched but the finding carries nothing '
            'to confirm against; these flags are KEPT',
            gate.unconfirmable_event,
            unconfirmable,
        )

    if not candidate_positions:
        # No candidates at all — skip every lookup, so a normal cycle (in which
        # this family is rare) does zero I/O.
        return list(flags)

    # Resolve each distinct task id exactly ONCE per call, however many flags
    # in the batch cite it.
    wanted_task_ids: list[str] = []
    seen_task_ids: set[str] = set()
    for i in candidate_positions:
        for tid in task_ids_by_pos[i]:
            if tid not in seen_task_ids:
                seen_task_ids.add(tid)
                wanted_task_ids.append(tid)

    # Fails SAFE to None (KEEP the flag), NOT to safe_get_task's error dict:
    # a task whose text is unreadable can neither confirm a drop nor veto one.
    lookup_results: list[Any] = await asyncio.gather(
        *[
            safe_get_task_or_none(
                taskmaster,
                tid,
                project_root,
                log_event=gate.get_task_error_event,
            )
            for tid in wanted_task_ids
        ]
    )
    text_by_task: dict[str, str] = {}
    for tid, result in zip(wanted_task_ids, lookup_results, strict=True):
        if not isinstance(result, dict):
            continue
        text_by_task[tid] = gate.task_text(result).casefold()

    kept: list[dict[str, Any]] = []
    for i, flag in enumerate(flags):
        if i not in cited_by_pos:
            kept.append(flag)
            continue
        memory_ids = [m.casefold() for m in cited_by_pos[i]]
        matched_task_id = next(
            (
                tid
                for tid in task_ids_by_pos[i]
                if tid in text_by_task
                and all(uid in text_by_task[tid] for uid in memory_ids)
            ),
            None,
        )
        if matched_task_id is None:
            kept.append(flag)
            continue
        logger.info(
            '%s task_id=%s matched_task_id=%s memory_ids=%s',
            gate.dropped_event, flag.get('task_id'), matched_task_id, cited_by_pos[i],
        )
    return kept


def _task_body_text(record: dict[str, Any]) -> str:
    """A task's ``description`` and ``details``, newline-joined."""
    return f"{record.get('description') or ''}\n{record.get('details') or ''}"


_CLUSTER_GROWTH_ACCOUNTING_GATE = _TaskTextAccountingGate(
    family=CLUSTER_GROWTH_FAMILY,
    task_text=_task_body_text,
    drift_event='reconciliation.accounted_cluster_growth_filter_possible_drift',
    unconfirmable_event='reconciliation.accounted_cluster_growth_filter_unconfirmable_candidates',
    get_task_error_event='reconciliation.accounted_cluster_growth_filter_get_task_error',
    dropped_event='reconciliation.accounted_cluster_growth_flag_dropped',
)


async def filter_accounted_cluster_growth_flags(
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop duplicate-cluster-growth flags already accounted for by their task.

    Stage 1 emits a "cluster has grown beyond what gate task N tracks" finding
    by diffing a newly-observed Mem0 cluster member against a title-derived /
    REMEMBERED COUNT rather than against the gate task's CURRENT description
    body -- so an addendum appended to the body since the title was written
    reads as unaccounted growth.

    In remediation run ``df364849-21e9-4f54-b802-a126a49eba97`` (finding
    ``96a14765``; follow-up ``1ff1b00e``) 2 of 3 such flags were FALSE
    POSITIVES.  Re-verified live 2026-09-06: task 3417's description still
    lists ``03b783d5-dc00-441a-af9d-05b0e636b668`` verbatim as PRIMARY entry
    #3 of 3, while its TITLE still reads "(3 primary + 3 secondary entries)";
    task 3468's "Cluster UUIDs (mem0)" list has the same shape.  ``details``
    also carries UUIDs the description does not, which is why the body under
    test is ``description`` + ``details``.

    **The drop rule.**  A flag is a CANDIDATE iff
    :data:`CLUSTER_GROWTH_FAMILY` matches its ``flag_type`` AND it cites
    at least one memory id, EVERY one of them discriminating
    (:func:`_is_discriminating_memory_id`), AND at least one task id resolves.
    A candidate is DROPPED iff SOME single candidate task's current body
    contains EVERY one of its cited memory UUIDs (case-insensitive
    substring).  Bodies are never
    UNIONED across tasks: "uuid-A is in 3417 and uuid-B is in 3468" does not
    establish that the cluster is fully tracked anywhere -- only one task
    listing the whole cited set does.  A candidate id that errors or resolves
    to no body simply contributes nothing, so it can neither confirm a drop nor
    veto a sibling id that does.

    **Candidate task ids are used WITHOUT filtering on ``project_id``.**  Unlike
    ``flag_dedup.py::_cited_task_corroborated``, which must title-match because per-project
    sequential task ids collide across projects constantly, the thing matched
    here is a Mem0 point-id: a globally unique random UUID.  A task body that
    literally contains one IS that memory's tracker whichever project owns the
    task, so cross-project id collision cannot produce a false drop.

    **Fail-safe direction is KEEP.**  This filter drops the only signal that an
    un-gated duplicate cluster is growing, so it drops ONLY on positive
    confirmation.  Every other outcome keeps the flag: partial presence (one
    cited UUID absent -- that is GENUINE growth), a ``get_task`` error or
    ``TaskNotFoundError``, a non-dict or body-less result, zero cited memories,
    a cited id too short to discriminate (which would otherwise "confirm"
    against ordinary prose), no resolvable task id, and a falsy
    ``taskmaster``/``project_root``.  The asymmetry is deliberate -- a false
    KEEP costs one redundant flag that dedup and suppression already handle and
    that self-heals next cycle, whereas a false DROP silently loses the signal
    entirely.

    Non-candidate flags pass through with no ``get_task`` call at all, and a
    batch with zero candidates returns before any I/O.

    Args:
        taskmaster: Object with an async ``get_task(task_id, project_root)``
            method, typically ``self.taskmaster`` in MemoryConsolidator.
        project_root: Project root path passed through to get_task.
        flags: List of flag dicts from Stage 1 ``items_flagged``.

    Returns:
        A new list, in input order, with accounted-for growth flags removed.
        The input list is never mutated and surviving flags are unmodified.
    """
    return await _drop_flags_accounted_in_task_text(
        _CLUSTER_GROWTH_ACCOUNTING_GATE, taskmaster, project_root, flags,
    )


# ---------------------------------------------------------------------------
# Already-recorded caveat guard (task 5271)
# ---------------------------------------------------------------------------

#: The Stage-1 "task N's metadata still lacks the evidence caveat" finding, as
#: spelled in pump_web_ui run e8913eb1, finding 3b15dd73.
PREMATURE_WIDENING_CAVEAT_FAMILY = FlagTypeFamily(
    name='premature_widening_caveat',
    spellings=frozenset({'premature_widening_evidence_caveat'}),
    drift_tokens=frozenset({'caveat'}),
)


def _task_metadata_text(record: dict[str, Any]) -> str:
    """Every ``str`` value under *record*'s ``metadata``, newline-joined (``''`` if none)."""
    return '\n'.join(collect_str_values(record.get('metadata')))


_ALREADY_RECORDED_CAVEAT_GATE = _TaskTextAccountingGate(
    family=PREMATURE_WIDENING_CAVEAT_FAMILY,
    task_text=_task_metadata_text,
    drift_event='reconciliation.already_recorded_caveat_filter_possible_drift',
    unconfirmable_event='reconciliation.already_recorded_caveat_filter_unconfirmable_candidates',
    get_task_error_event='reconciliation.already_recorded_caveat_filter_get_task_error',
    dropped_event='reconciliation.already_recorded_caveat_flag_dropped',
)


async def filter_already_recorded_caveat_flags(
    taskmaster: Any,
    project_root: str,
    flags: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Drop premature-widening-caveat flags whose caveat the task's live metadata records.

    A Mem0 memory's "caveat still needs appending" clause stays true only
    until the caveat lands, yet Stage 1 kept re-flagging task 18 from it after
    its ``metadata.memory_hints`` already carried the caveat (pump_web_ui run
    e8913eb1, finding 3b15dd73).  A flag is DROPPED iff some cited task's
    CURRENT ``metadata`` (every ``str`` value beneath it) contains EVERY memory
    id the flag cites, each one discriminating.  The live entry paraphrases
    its source memory, so the id is matched, not the caveat text.  Only
    ``metadata`` is scanned, because the finding claims ``metadata`` lacks the
    caveat.  Task ids resolve in the running *project_root* only, which is safe
    because a Mem0 UUID is globally unique: a colliding id can only fail the
    match.

    **Fail direction is KEEP** on any erroring or inconclusive ``get_task``,
    deliberately the opposite of the fail-closed
    ``flag_filters/task_state_refutations.py::filter_false_absence_flags``.  That sibling guards an irreversible
    ``delete_memory``; here a wrong KEEP costs one extra cycle, while a wrong
    DROP would silence a genuinely missing caveat on every cycle.

    **Known false-drop shape.**  The id's presence is taken as proof that the
    caveat landed; the caveat itself is never read.  A task whose metadata
    already named the caveat-source memory for another reason, such as being
    filed from it before the caveat was written, is dropped on every cycle
    even though the caveat is missing.  Only prose distinguishes the two
    entries, and metadata entries carry no timestamp to compare with the
    memory's ``created_at``, so the shape is accepted rather than parsed out.

    Shares its drop rule with :func:`filter_accounted_cluster_growth_flags`
    via :func:`_drop_flags_accounted_in_task_text`.  Returns a new list in
    input order; the input list and surviving flags are never mutated.
    """
    return await _drop_flags_accounted_in_task_text(
        _ALREADY_RECORDED_CAVEAT_GATE, taskmaster, project_root, flags,
    )
